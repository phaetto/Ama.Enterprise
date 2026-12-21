namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="IMapReduceRemoteBatchDispatcher"/> executing parallel RPC fan-out,
/// incremental short-circuit cancellation, and multi-round replica failover.
/// </summary>
public sealed class MapReduceRemoteBatchDispatcher : IMapReduceRemoteBatchDispatcher
{
    private readonly ReplicaContext replicaContext;
    private readonly IClusterStateTracker clusterStateTracker;
    private readonly IMapReduceRoutingPlanner routingPlanner;
    private readonly ICrdtSerializer serializer;
    private readonly IP2pRpcCorrelator rpcCorrelator;
    private readonly IScopeMeshResolver scopeMeshResolver;
    private readonly DistributedCrdtOptions options;
    private readonly IDirectMessageSender? directMessageSender;

    /// <summary>
    /// Initializes a new instance of the <see cref="MapReduceRemoteBatchDispatcher"/> class.
    /// </summary>
    /// <param name="replicaContext">The local replica context.</param>
    /// <param name="clusterStateTracker">The cluster state tracker.</param>
    /// <param name="routingPlanner">The routing planner providing fallback replica selection.</param>
    /// <param name="serializer">The CRDT serializer.</param>
    /// <param name="rpcCorrelator">The P2P RPC correlator.</param>
    /// <param name="scopeMeshResolver">The scope mesh resolver providing wire scope identifiers.</param>
    /// <param name="options">The distributed CRDT configuration options.</param>
    /// <param name="directMessageSender">Optional direct message sender when P2P networking is configured.</param>
    public MapReduceRemoteBatchDispatcher(
        ReplicaContext replicaContext,
        IClusterStateTracker clusterStateTracker,
        IMapReduceRoutingPlanner routingPlanner,
        ICrdtSerializer serializer,
        IP2pRpcCorrelator rpcCorrelator,
        IScopeMeshResolver scopeMeshResolver,
        IOptions<DistributedCrdtOptions> options,
        IDirectMessageSender? directMessageSender = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.clusterStateTracker = clusterStateTracker ?? throw new ArgumentNullException(nameof(clusterStateTracker));
        this.routingPlanner = routingPlanner ?? throw new ArgumentNullException(nameof(routingPlanner));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.rpcCorrelator = rpcCorrelator ?? throw new ArgumentNullException(nameof(rpcCorrelator));
        this.scopeMeshResolver = scopeMeshResolver ?? throw new ArgumentNullException(nameof(scopeMeshResolver));
        this.options = options.Value;
        this.directMessageSender = directMessageSender;
    }

    /// <inheritdoc />
    public async Task<MapReduceRemoteDispatchOutcomeDto<TAccumulate>> DispatchRemoteBatchesAsync<TState, TInput, TAccumulate, TResult>(
        string jobAlias,
        string documentTypeAlias,
        TInput input,
        ICrdtMapReduce<TState, TInput, TAccumulate, TResult> handler,
        CrdtMapReduceScopeDto scope,
        IDictionary<string, IList<string>> initialRemoteBatches,
        IDictionary<string, IReadOnlyList<string>> documentCandidateReplicas,
        IList<string> unreachableDocumentIds,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(jobAlias);
        ArgumentException.ThrowIfNullOrWhiteSpace(documentTypeAlias);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(initialRemoteBatches);
        ArgumentNullException.ThrowIfNull(documentCandidateReplicas);
        ArgumentNullException.ThrowIfNull(unreachableDocumentIds);

        if (initialRemoteBatches.Count == 0)
        {
            return new MapReduceRemoteDispatchOutcomeDto<TAccumulate>(
                Array.Empty<TAccumulate>(),
                RemoteDocumentsEvaluated: 0,
                RemotePeersContacted: 0,
                WasShortCircuited: false);
        }

        var serializedInput = serializer.SerializeToBytes(input);
        var maxRetries = Math.Max(1, options.RpcMaxRetries);
        var rpcTimeout = TimeSpan.FromMilliseconds(Math.Max(1, options.RpcTimeoutMilliseconds));
        var retryDelayMs = Math.Max(0, options.RpcRetryDelayMilliseconds);
        var wireScopeId = scopeMeshResolver.GetWireScopeId();
        var senderReplicaId = replicaContext.ReplicaId;

        var remoteAccumulators = new List<TAccumulate>(initialRemoteBatches.Count);
        var triedReplicasPerDoc = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
        var currentBatches = new Dictionary<string, List<string>>(initialRemoteBatches.Count, StringComparer.Ordinal);
        foreach (var kvp in initialRemoteBatches)
        {
            if (kvp.Value is { Count: > 0 })
            {
                currentBatches[kvp.Key] = new List<string>(kvp.Value);
            }
        }

        var contactedPeersSet = new HashSet<string>(StringComparer.Ordinal);
        var remoteDocsEvaluated = 0;
        var wasShortCircuited = false;
        Exception? lastRemoteException = null;

        for (var attempt = 0; attempt < maxRetries && currentBatches.Count > 0 && !wasShortCircuited; attempt++)
        {
            if (attempt > 0 && retryDelayMs > 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(retryDelayMs * attempt), cancellationToken).ConfigureAwait(false);
            }

            using var remoteCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var batchEntries = new List<KeyValuePair<string, List<string>>>(currentBatches);
            var batchTasks = new Task<RemoteBatchAttemptOutcome>[batchEntries.Count];

            for (var i = 0; i < batchEntries.Count; i++)
            {
                var targetReplicaId = batchEntries[i].Key;
                var docBatch = batchEntries[i].Value;
                contactedPeersSet.Add(targetReplicaId);

                for (var d = 0; d < docBatch.Count; d++)
                {
                    var docId = docBatch[d];
                    if (!triedReplicasPerDoc.TryGetValue(docId, out var triedSet))
                    {
                        triedSet = new HashSet<string>(StringComparer.Ordinal);
                        triedReplicasPerDoc[docId] = triedSet;
                    }

                    triedSet.Add(targetReplicaId);
                }

                batchTasks[i] = DispatchSingleBatchAsync(
                    targetReplicaId,
                    senderReplicaId,
                    wireScopeId,
                    jobAlias,
                    documentTypeAlias,
                    docBatch,
                    serializedInput,
                    rpcTimeout,
                    remoteCts.Token);
            }

            var pendingTasks = new List<Task<RemoteBatchAttemptOutcome>>(batchTasks);
            var failedOrMissingDocs = new List<string>();
            var successDocsThisRound = new HashSet<string>(StringComparer.Ordinal);

            while (pendingTasks.Count > 0)
            {
                var completedTask = await Task.WhenAny(pendingTasks).ConfigureAwait(false);
                pendingTasks.Remove(completedTask);

                var outcome = await completedTask.ConfigureAwait(false);
                if (outcome.IsSuccess)
                {
                    remoteDocsEvaluated += outcome.EvaluatedDocumentCount;

                    HashSet<string>? missingSet = null;
                    if (outcome.MissingDocumentIds is { Count: > 0 })
                    {
                        missingSet = new HashSet<string>(outcome.MissingDocumentIds, StringComparer.Ordinal);
                        failedOrMissingDocs.AddRange(outcome.MissingDocumentIds);
                    }

                    for (var r = 0; r < outcome.RequestedDocumentIds.Count; r++)
                    {
                        var reqDocId = outcome.RequestedDocumentIds[r];
                        if (missingSet is null || !missingSet.Contains(reqDocId))
                        {
                            successDocsThisRound.Add(reqDocId);
                        }
                    }

                    if (outcome.HasAccumulator)
                    {
                        var peerAcc = serializer.DeserializeFromBytes<TAccumulate>(outcome.SerializedAccumulator);
                        if (peerAcc is not null)
                        {
                            remoteAccumulators.Add(peerAcc);
                            if (handler.CanShortCircuit(input, peerAcc))
                            {
                                wasShortCircuited = true;
                                await remoteCts.CancelAsync().ConfigureAwait(false);
                                break;
                            }
                        }
                    }
                }
                else
                {
                    if (outcome.Exception is not null)
                    {
                        lastRemoteException = outcome.Exception;
                    }
                    else if (!string.IsNullOrWhiteSpace(outcome.ErrorMessage))
                    {
                        lastRemoteException = new InvalidOperationException(outcome.ErrorMessage);
                    }

                    if (!wasShortCircuited)
                    {
                        failedOrMissingDocs.AddRange(outcome.RequestedDocumentIds);
                    }
                }
            }

            foreach (var succeededDocId in successDocsThisRound)
            {
                unreachableDocumentIds.Remove(succeededDocId);
            }

            currentBatches.Clear();

            if (wasShortCircuited || failedOrMissingDocs.Count == 0)
            {
                break;
            }

            if (scope.RoutingMode == CrdtMapReduceRoutingMode.AllReplicas)
            {
                for (var i = 0; i < failedOrMissingDocs.Count; i++)
                {
                    if (!unreachableDocumentIds.Contains(failedOrMissingDocs[i]))
                    {
                        unreachableDocumentIds.Add(failedOrMissingDocs[i]);
                    }
                }

                break;
            }

            for (var i = 0; i < failedOrMissingDocs.Count; i++)
            {
                var failedDocId = failedOrMissingDocs[i];
                if (successDocsThisRound.Contains(failedDocId))
                {
                    continue;
                }

                if (!triedReplicasPerDoc.TryGetValue(failedDocId, out var triedSet))
                {
                    triedSet = new HashSet<string>(StringComparer.Ordinal);
                    triedReplicasPerDoc[failedDocId] = triedSet;
                }

                if (attempt < maxRetries - 1 &&
                    routingPlanner.TrySelectFallbackReplica(failedDocId, documentCandidateReplicas, triedSet, out var nextReplica))
                {
                    AddToRetryBatch(currentBatches, nextReplica!, failedDocId);
                }
                else if (attempt < maxRetries - 1)
                {
                    triedSet.Clear();
                    if (routingPlanner.TrySelectFallbackReplica(failedDocId, documentCandidateReplicas, triedSet, out var retryReplica))
                    {
                        AddToRetryBatch(currentBatches, retryReplica!, failedDocId);
                    }
                    else if (!unreachableDocumentIds.Contains(failedDocId))
                    {
                        unreachableDocumentIds.Add(failedDocId);
                    }
                }
                else if (!unreachableDocumentIds.Contains(failedDocId))
                {
                    unreachableDocumentIds.Add(failedDocId);
                }
            }
        }

        var remotePeersContacted = contactedPeersSet.Count;

        if (!wasShortCircuited && unreachableDocumentIds.Count > 0 && !scope.AllowPartialResultsOnPeerFailure)
        {
            if (lastRemoteException is not null)
            {
                throw new InvalidOperationException(
                    $"Map/Reduce job '{jobAlias}' failed for document(s) [{string.Join(", ", unreachableDocumentIds)}]: {lastRemoteException.Message}",
                    lastRemoteException);
            }

            throw new TimeoutException(
                $"Map/Reduce job '{jobAlias}' could not reach any replica for document(s) [{string.Join(", ", unreachableDocumentIds)}].");
        }

        return new MapReduceRemoteDispatchOutcomeDto<TAccumulate>(
            remoteAccumulators,
            remoteDocsEvaluated,
            remotePeersContacted,
            wasShortCircuited);
    }

    private static void AddToRetryBatch(
        IDictionary<string, List<string>> currentBatches,
        string targetReplicaId,
        string documentId)
    {
        if (!currentBatches.TryGetValue(targetReplicaId, out var list))
        {
            list = new List<string>();
            currentBatches[targetReplicaId] = list;
        }

        if (!list.Contains(documentId))
        {
            list.Add(documentId);
        }
    }

    private async Task<RemoteBatchAttemptOutcome> DispatchSingleBatchAsync(
        string targetReplicaId,
        string senderReplicaId,
        string? wireScopeId,
        string jobAlias,
        string documentTypeAlias,
        IReadOnlyList<string> documentBatch,
        byte[] serializedInput,
        TimeSpan rpcTimeout,
        CancellationToken cancellationToken)
    {
        if (directMessageSender is null)
        {
            return new RemoteBatchAttemptOutcome(
                IsSuccess: false,
                HasAccumulator: false,
                EvaluatedDocumentCount: 0,
                SerializedAccumulator: Array.Empty<byte>(),
                RequestedDocumentIds: documentBatch,
                MissingDocumentIds: null,
                ErrorMessage: "No direct message sender is configured for remote Map/Reduce RPC dispatch.",
                Exception: null);
        }

        var peerIdStr = clusterStateTracker.GetPeerIdByReplicaId(targetReplicaId);
        if (string.IsNullOrWhiteSpace(peerIdStr) || !Guid.TryParse(peerIdStr, out var peerGuid))
        {
            return new RemoteBatchAttemptOutcome(
                IsSuccess: false,
                HasAccumulator: false,
                EvaluatedDocumentCount: 0,
                SerializedAccumulator: Array.Empty<byte>(),
                RequestedDocumentIds: documentBatch,
                MissingDocumentIds: null,
                ErrorMessage: $"No active network peer ID found for replica '{targetReplicaId}'.",
                Exception: null);
        }

        var correlationId = Guid.NewGuid();
        var req = new CrdtMapReduceRequestDto
        {
            CorrelationId = correlationId,
            JobAlias = jobAlias,
            DocumentTypeAlias = documentTypeAlias,
            DocumentIds = documentBatch as IList<string> ?? new List<string>(documentBatch),
            SerializedInput = serializedInput
        };

        var reqBytes = serializer.SerializeToBytes(req);
        var wrapper = new CrdtMessageWrapper(
            "Cluster",
            "CrdtMapReduceReq",
            reqBytes,
            senderReplicaId,
            documentTypeAlias,
            wireScopeId);
        var wrapperBytes = serializer.SerializeToBytes(wrapper);

        try
        {
            var waitTask = rpcCorrelator.RegisterRequestAsync<CrdtMapReduceResponseDto>(correlationId, rpcTimeout, cancellationToken);
            await directMessageSender.SendDirectAsync(new PeerId(peerGuid), wrapperBytes, cancellationToken).ConfigureAwait(false);
            var response = await waitTask.ConfigureAwait(false);

            return new RemoteBatchAttemptOutcome(
                IsSuccess: response.IsSuccess,
                HasAccumulator: response.HasAccumulator,
                EvaluatedDocumentCount: response.EvaluatedDocumentCount,
                SerializedAccumulator: response.SerializedAccumulator ?? Array.Empty<byte>(),
                RequestedDocumentIds: documentBatch,
                MissingDocumentIds: response.MissingDocumentIds,
                ErrorMessage: response.ErrorMessage,
                Exception: null);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return new RemoteBatchAttemptOutcome(
                IsSuccess: false,
                HasAccumulator: false,
                EvaluatedDocumentCount: 0,
                SerializedAccumulator: Array.Empty<byte>(),
                RequestedDocumentIds: documentBatch,
                MissingDocumentIds: null,
                ErrorMessage: "Map/Reduce RPC cancelled.",
                Exception: null);
        }
        catch (Exception ex)
        {
            return new RemoteBatchAttemptOutcome(
                IsSuccess: false,
                HasAccumulator: false,
                EvaluatedDocumentCount: 0,
                SerializedAccumulator: Array.Empty<byte>(),
                RequestedDocumentIds: documentBatch,
                MissingDocumentIds: null,
                ErrorMessage: ex.Message,
                Exception: ex);
        }
    }

    private readonly record struct RemoteBatchAttemptOutcome(
        bool IsSuccess,
        bool HasAccumulator,
        int EvaluatedDocumentCount,
        byte[] SerializedAccumulator,
        IReadOnlyList<string> RequestedDocumentIds,
        IList<string>? MissingDocumentIds,
        string? ErrorMessage,
        Exception? Exception) : IEquatable<RemoteBatchAttemptOutcome>
    {
        public bool Equals(RemoteBatchAttemptOutcome other)
        {
            return IsSuccess == other.IsSuccess &&
                   HasAccumulator == other.HasAccumulator &&
                   EvaluatedDocumentCount == other.EvaluatedDocumentCount &&
                   SerializedAccumulator.AsSpan().SequenceEqual(other.SerializedAccumulator) &&
                   string.Equals(ErrorMessage, other.ErrorMessage, StringComparison.Ordinal) &&
                   ReferenceEquals(Exception, other.Exception);
        }

        public override int GetHashCode()
        {
            var hash = new HashCode();
            hash.Add(IsSuccess);
            hash.Add(HasAccumulator);
            hash.Add(EvaluatedDocumentCount);
            hash.AddBytes(SerializedAccumulator);
            hash.Add(ErrorMessage, StringComparer.Ordinal);
            return hash.ToHashCode();
        }
    }
}