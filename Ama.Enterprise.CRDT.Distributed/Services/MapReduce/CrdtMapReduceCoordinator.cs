namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Default implementation of <see cref="ICrdtMapReduceCoordinator"/> orchestrating routing planning,
/// on-demand local shard hydration and mapping, remote batch fan-out with failover, and final reduction.
/// </summary>
public sealed class CrdtMapReduceCoordinator : ICrdtMapReduceCoordinator
{
    private readonly IServiceProvider serviceProvider;
    private readonly ReplicaContext replicaContext;
    private readonly IMapReduceRoutingPlanner routingPlanner;
    private readonly IMapReduceRemoteBatchDispatcher remoteBatchDispatcher;
    private readonly IShardOnDemandHydrator shardOnDemandHydrator;
    private readonly ICrdtSerializer serializer;
    private readonly IEnumerable<ICrdtMapReduceExecutor> executors;
    private readonly IDistributedCrdtTelemetry telemetry;

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtMapReduceCoordinator"/> class.
    /// </summary>
    /// <param name="serviceProvider">The scoped service provider used to resolve typed Map/Reduce handlers.</param>
    /// <param name="replicaContext">The local replica context.</param>
    /// <param name="routingPlanner">The routing planner building local and remote execution batches.</param>
    /// <param name="remoteBatchDispatcher">The remote batch dispatcher executing parallel RPC fan-out and failover.</param>
    /// <param name="shardOnDemandHydrator">The shared on-demand shard hydrator.</param>
    /// <param name="serializer">The CRDT serializer.</param>
    /// <param name="executors">The registered Map/Reduce execution adapters.</param>
    /// <param name="telemetry">The distributed CRDT telemetry service.</param>
    public CrdtMapReduceCoordinator(
        IServiceProvider serviceProvider,
        ReplicaContext replicaContext,
        IMapReduceRoutingPlanner routingPlanner,
        IMapReduceRemoteBatchDispatcher remoteBatchDispatcher,
        IShardOnDemandHydrator shardOnDemandHydrator,
        ICrdtSerializer serializer,
        IEnumerable<ICrdtMapReduceExecutor> executors,
        IDistributedCrdtTelemetry telemetry)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.routingPlanner = routingPlanner ?? throw new ArgumentNullException(nameof(routingPlanner));
        this.remoteBatchDispatcher = remoteBatchDispatcher ?? throw new ArgumentNullException(nameof(remoteBatchDispatcher));
        this.shardOnDemandHydrator = shardOnDemandHydrator ?? throw new ArgumentNullException(nameof(shardOnDemandHydrator));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.executors = executors ?? throw new ArgumentNullException(nameof(executors));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
    }

    /// <inheritdoc />
    public async Task<CrdtMapReduceResultDto<TResult>> ExecuteMapReduceAsync<TState, TInput, TAccumulate, TResult>(
        ICrdtDocumentOrchestrator orchestrator,
        string? documentTypeAlias,
        TInput input,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(input);

        var handler = serviceProvider.GetService<ICrdtMapReduce<TState, TInput, TAccumulate, TResult>>()
            ?? throw new InvalidOperationException(
                $"No Map/Reduce or Cluster Query handler is registered for ({typeof(TState).Name}, {typeof(TInput).Name}, {typeof(TAccumulate).Name}, {typeof(TResult).Name}). " +
                "Register it using AddDistributedCrdtMapReduce or AddDistributedCrdtQuery.");

        var jobAlias = ResolveMapReduceJobAlias<TState, TInput, TAccumulate, TResult>();
        var resolvedTypeAlias = string.IsNullOrWhiteSpace(documentTypeAlias) ? typeof(TState).Name : documentTypeAlias;

        var plan = await routingPlanner
            .BuildRoutingPlanAsync<TState>(orchestrator, resolvedTypeAlias, scope, cancellationToken)
            .ConfigureAwait(false);

        if (plan.TotalDocumentsTargeted == 0)
        {
            var emptyCombined = handler.Combine(input, Array.Empty<TAccumulate>());
            var emptyResult = handler.Reduce(input, emptyCombined);
            telemetry.RecordOrchestratorMapReduceExecuted(jobAlias, 0);
            return new CrdtMapReduceResultDto<TResult>(
                emptyResult,
                TotalDocumentsTargeted: 0,
                LocalDocumentsEvaluated: 0,
                RemoteDocumentsEvaluated: 0,
                RemotePeersContacted: 0,
                WasShortCircuited: false,
                UnreachableDocumentIds: Array.Empty<string>());
        }

        if (plan.UnreachableDocumentIds.Count > 0 && !scope.AllowPartialResultsOnPeerFailure)
        {
            throw new InvalidOperationException(
                $"Cannot execute Map/Reduce job '{jobAlias}': no active replicas found for document(s) [{string.Join(", ", plan.UnreachableDocumentIds)}].");
        }

        var allNodeAccumulators = new List<TAccumulate>();
        var localDocsEvaluated = 0;
        var remoteDocsEvaluated = 0;
        var remotePeersContacted = 0;
        var wasShortCircuited = false;

        if (plan.LocalDocumentBatch.Count > 0)
        {
            var localOutcome = await EvaluateLocalBatchAsync(
                orchestrator,
                resolvedTypeAlias,
                input,
                handler,
                scope,
                plan,
                cancellationToken).ConfigureAwait(false);

            localDocsEvaluated = localOutcome.EvaluatedDocumentCount;
            wasShortCircuited = localOutcome.WasShortCircuited;

            if (localOutcome.HasCombinedAccumulator)
            {
                allNodeAccumulators.Add(localOutcome.CombinedAccumulator!);
            }
        }

        if (!wasShortCircuited && plan.RemoteBatchesByReplicaId.Count > 0)
        {
            var remoteOutcome = await remoteBatchDispatcher.DispatchRemoteBatchesAsync(
                jobAlias,
                resolvedTypeAlias,
                input,
                handler,
                scope,
                plan.RemoteBatchesByReplicaId,
                plan.DocumentCandidateReplicas,
                plan.UnreachableDocumentIds,
                cancellationToken).ConfigureAwait(false);

            remoteDocsEvaluated = remoteOutcome.RemoteDocumentsEvaluated;
            remotePeersContacted = remoteOutcome.RemotePeersContacted;
            wasShortCircuited = remoteOutcome.WasShortCircuited;

            for (var i = 0; i < remoteOutcome.Accumulators.Count; i++)
            {
                allNodeAccumulators.Add(remoteOutcome.Accumulators[i]);
            }
        }

        var finalAccumulator = allNodeAccumulators.Count == 1
            ? allNodeAccumulators[0]
            : handler.Combine(input, allNodeAccumulators);

        var finalResult = handler.Reduce(input, finalAccumulator);
        telemetry.RecordOrchestratorMapReduceExecuted(jobAlias, remotePeersContacted);

        return new CrdtMapReduceResultDto<TResult>(
            finalResult,
            TotalDocumentsTargeted: plan.TotalDocumentsTargeted,
            LocalDocumentsEvaluated: localDocsEvaluated,
            RemoteDocumentsEvaluated: remoteDocsEvaluated,
            RemotePeersContacted: remotePeersContacted,
            WasShortCircuited: wasShortCircuited,
            UnreachableDocumentIds: plan.UnreachableDocumentIds.AsReadOnly());
    }

    private static void AddFallbackRemoteDocument(
        IDictionary<string, IList<string>> remoteBatchesByReplicaId,
        string fallbackReplicaId,
        string documentId)
    {
        if (!remoteBatchesByReplicaId.TryGetValue(fallbackReplicaId, out var batchList))
        {
            batchList = new List<string>();
            remoteBatchesByReplicaId[fallbackReplicaId] = batchList;
        }

        batchList.Add(documentId);
    }

    private string ResolveMapReduceJobAlias<TState, TInput, TAccumulate, TResult>()
    {
        foreach (var executor in executors)
        {
            if (executor.StateType == typeof(TState) &&
                executor.InputType == typeof(TInput) &&
                executor.AccumulateType == typeof(TAccumulate) &&
                executor.ResultType == typeof(TResult))
            {
                return executor.JobAlias;
            }
        }

        throw new InvalidOperationException(
            $"No ICrdtMapReduceExecutor is registered for ({typeof(TState).Name}, {typeof(TInput).Name}, {typeof(TAccumulate).Name}, {typeof(TResult).Name}).");
    }

    private async Task<LocalBatchEvaluationOutcome<TAccumulate>> EvaluateLocalBatchAsync<TState, TInput, TAccumulate, TResult>(
        ICrdtDocumentOrchestrator orchestrator,
        string resolvedTypeAlias,
        TInput input,
        ICrdtMapReduce<TState, TInput, TAccumulate, TResult> handler,
        CrdtMapReduceScopeDto scope,
        MapReduceRoutingPlanDto<TState> plan,
        CancellationToken cancellationToken)
        where TState : class, new()
    {
        var localAccumulators = new List<TAccumulate>(plan.LocalDocumentBatch.Count);
        var shardHydrationCache = new Dictionary<string, bool>(StringComparer.Ordinal);
        IReadOnlyList<TrackedClusterPeerStateDto>? trackedPeersSnapshot = null;
        HashSet<string>? localExcludedReplicaSet = null;
        var localReplicaId = replicaContext.ReplicaId;
        var localDocsEvaluated = 0;
        var wasShortCircuited = false;

        for (var i = 0; i < plan.LocalDocumentBatch.Count; i++)
        {
            var localItem = plan.LocalDocumentBatch[i];
            var docId = localItem.DocumentId;
            var shardId = localItem.ShardId;

            var hydration = await shardOnDemandHydrator
                .EnsureLocalShardHydratedAsync(orchestrator, shardId, shardHydrationCache, trackedPeersSnapshot, cancellationToken)
                .ConfigureAwait(false);
            trackedPeersSnapshot = hydration.TrackedPeersSnapshot;

            if (!hydration.IsHydrated && scope.RoutingMode != CrdtMapReduceRoutingMode.AllReplicas)
            {
                localExcludedReplicaSet ??= new HashSet<string>(StringComparer.Ordinal) { localReplicaId };
                var unhydratedFallbackReplica = await routingPlanner
                    .TryResolveFallbackReplicaAsync(docId, shardId, plan.DocumentCandidateReplicas, localExcludedReplicaSet, cancellationToken)
                    .ConfigureAwait(false);

                if (unhydratedFallbackReplica is not null)
                {
                    AddFallbackRemoteDocument(plan.RemoteBatchesByReplicaId, unhydratedFallbackReplica, docId);
                    continue;
                }
            }

            var liveDoc = localItem.LiveDocument;
            if (liveDoc is null)
            {
                var promoted = await orchestrator.ResolveOrPromoteLocalDocumentAsync(docId, resolvedTypeAlias, cancellationToken).ConfigureAwait(false);
                liveDoc = promoted as IDistributedCrdtDocument<TState>;
            }

            if (liveDoc is not null)
            {
                var docData = liveDoc.ReadData();
                var context = new CrdtMapContext<TState>(
                    docId,
                    liveDoc.ShardId,
                    localReplicaId,
                    docData,
                    liveDoc);

                var mapValueTask = handler.MapDocumentAsync(context, input, cancellationToken);
                var acc = mapValueTask.IsCompletedSuccessfully
                    ? mapValueTask.Result
                    : await mapValueTask.ConfigureAwait(false);
                localAccumulators.Add(acc);
                localDocsEvaluated++;

                if (handler.CanShortCircuit(input, acc))
                {
                    wasShortCircuited = true;
                    break;
                }

                continue;
            }

            var storedBytes = await orchestrator.TryLoadStoredDocumentSnapshotBytesAsync(docId, resolvedTypeAlias, cancellationToken).ConfigureAwait(false);
            if (storedBytes is { Length: > 0 })
            {
                var storedDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(storedBytes);
                if (storedDoc.Data is not null)
                {
                    var demotedContext = new CrdtMapContext<TState>(
                        docId,
                        shardId,
                        localReplicaId,
                        storedDoc,
                        liveDocumentHandle: null);

                    var mapValueTask = handler.MapDocumentAsync(demotedContext, input, cancellationToken);
                    var acc = mapValueTask.IsCompletedSuccessfully
                        ? mapValueTask.Result
                        : await mapValueTask.ConfigureAwait(false);
                    localAccumulators.Add(acc);
                    localDocsEvaluated++;

                    if (handler.CanShortCircuit(input, acc))
                    {
                        wasShortCircuited = true;
                        break;
                    }

                    continue;
                }
            }

            if (scope.RoutingMode != CrdtMapReduceRoutingMode.AllReplicas)
            {
                localExcludedReplicaSet ??= new HashSet<string>(StringComparer.Ordinal) { localReplicaId };
                var fallbackReplica = await routingPlanner
                    .TryResolveFallbackReplicaAsync(docId, shardId, plan.DocumentCandidateReplicas, localExcludedReplicaSet, cancellationToken)
                    .ConfigureAwait(false);

                if (fallbackReplica is not null)
                {
                    AddFallbackRemoteDocument(plan.RemoteBatchesByReplicaId, fallbackReplica, docId);
                    continue;
                }
            }

            plan.UnreachableDocumentIds.Add(docId);
        }

        if (localAccumulators.Count == 0)
        {
            return new LocalBatchEvaluationOutcome<TAccumulate>(
                HasCombinedAccumulator: false,
                CombinedAccumulator: default,
                EvaluatedDocumentCount: localDocsEvaluated,
                WasShortCircuited: wasShortCircuited);
        }

        var localCombined = localAccumulators.Count == 1
            ? localAccumulators[0]
            : handler.Combine(input, localAccumulators);

        return new LocalBatchEvaluationOutcome<TAccumulate>(
            HasCombinedAccumulator: true,
            CombinedAccumulator: localCombined,
            EvaluatedDocumentCount: localDocsEvaluated,
            WasShortCircuited: wasShortCircuited);
    }

    private readonly record struct LocalBatchEvaluationOutcome<TAccumulate>(
        bool HasCombinedAccumulator,
        TAccumulate? CombinedAccumulator,
        int EvaluatedDocumentCount,
        bool WasShortCircuited) : IEquatable<LocalBatchEvaluationOutcome<TAccumulate>>
    {
        public bool Equals(LocalBatchEvaluationOutcome<TAccumulate> other)
        {
            return HasCombinedAccumulator == other.HasCombinedAccumulator &&
                   EvaluatedDocumentCount == other.EvaluatedDocumentCount &&
                   WasShortCircuited == other.WasShortCircuited &&
                   EqualityComparer<TAccumulate?>.Default.Equals(CombinedAccumulator, other.CombinedAccumulator);
        }

        public override int GetHashCode()
        {
            return HashCode.Combine(
                HasCombinedAccumulator,
                EvaluatedDocumentCount,
                WasShortCircuited,
                CombinedAccumulator is null ? 0 : EqualityComparer<TAccumulate>.Default.GetHashCode(CombinedAccumulator));
        }
    }
}