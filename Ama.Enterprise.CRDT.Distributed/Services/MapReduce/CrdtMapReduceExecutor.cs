namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Strongly-typed AOT execution adapter for <see cref="ICrdtMapReduce{TState, TInput, TAccumulate, TResult}"/>.
/// </summary>
internal sealed class CrdtMapReduceExecutor<TState, TInput, TAccumulate, TResult> : ICrdtMapReduceExecutor
    where TState : class, new()
{
    public CrdtMapReduceExecutor(string jobAlias)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(jobAlias);
        JobAlias = jobAlias;
    }

    /// <inheritdoc />
    public string JobAlias { get; }

    /// <inheritdoc />
    public Type StateType => typeof(TState);

    /// <inheritdoc />
    public Type InputType => typeof(TInput);

    /// <inheritdoc />
    public Type AccumulateType => typeof(TAccumulate);

    /// <inheritdoc />
    public Type ResultType => typeof(TResult);

    /// <inheritdoc />
    public async Task<CrdtMapReduceExecutionOutcomeDto> ExecuteSerializedLocalBatchAsync(
        IServiceProvider scopedProvider,
        IReadOnlyList<string> targetDocumentIds,
        byte[] serializedInput,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scopedProvider);
        ArgumentNullException.ThrowIfNull(targetDocumentIds);
        ArgumentNullException.ThrowIfNull(serializedInput);

        var serializer = scopedProvider.GetRequiredService<ICrdtSerializer>();
        var orchestrator = scopedProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var handler = scopedProvider.GetRequiredService<ICrdtMapReduce<TState, TInput, TAccumulate, TResult>>();
        var replicaContext = scopedProvider.GetRequiredService<ReplicaContext>();
        var shardIdProvider = scopedProvider.GetRequiredService<IShardIdProvider>();
        var distributionManager = scopedProvider.GetRequiredService<IShardDistributionManager>();
        var versionVectorManager = scopedProvider.GetService<IShardVersionVectorManager>();
        var clusterStateTracker = scopedProvider.GetService<IClusterStateTracker>();
        var pullCoordinator = scopedProvider.GetService<ICrdtSnapshotPullCoordinator>();

        var input = serializer.DeserializeFromBytes<TInput>(serializedInput);
        if (input is null)
        {
            return new CrdtMapReduceExecutionOutcomeDto(
                IsSuccess: false,
                HasAccumulator: false,
                EvaluatedDocumentCount: 0,
                SerializedAccumulator: Array.Empty<byte>(),
                MissingDocumentIds: null,
                ErrorMessage: $"Failed to deserialize input of type '{typeof(TInput).Name}' for job '{JobAlias}'.");
        }

        var resolvedTypeAlias = ResolveDocumentTypeAlias(scopedProvider);
        var concreteOrchestrator = orchestrator as CrdtDocumentOrchestrator;
        var localAccumulators = new List<TAccumulate>(targetDocumentIds.Count);
        List<string>? missingDocumentIds = null;
        Dictionary<string, bool>? shardLocalityCache = null;
        Dictionary<string, bool>? shardHydrationCache = null;
        IReadOnlyList<TrackedClusterPeerStateDto>? trackedPeersSnapshot = null;

        async ValueTask<bool> IsShardLocalCachedAsync(string targetShardId)
        {
            shardLocalityCache ??= new Dictionary<string, bool>(StringComparer.Ordinal);
            if (shardLocalityCache.TryGetValue(targetShardId, out var cachedLocal))
            {
                return cachedLocal;
            }

            var computedLocal = await distributionManager.IsShardLocalAsync(targetShardId, cancellationToken).ConfigureAwait(false);
            shardLocalityCache[targetShardId] = computedLocal;
            return computedLocal;
        }

        async ValueTask<bool> EnsureLocalShardHydratedAsync(string targetShardId)
        {
            if (string.IsNullOrWhiteSpace(targetShardId) ||
                string.Equals(targetShardId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal) ||
                versionVectorManager is null ||
                clusterStateTracker is null)
            {
                return true;
            }

            shardHydrationCache ??= new Dictionary<string, bool>(StringComparer.Ordinal);
            if (shardHydrationCache.TryGetValue(targetShardId, out var cachedHydrated))
            {
                return cachedHydrated;
            }

            trackedPeersSnapshot ??= clusterStateTracker.GetTrackedPeerStates();
            var needsHydration = IsLocalShardEmptyBehindTrackedPeers(
                targetShardId,
                replicaContext.ReplicaId,
                versionVectorManager,
                trackedPeersSnapshot) ||
                (pullCoordinator is not null && pullCoordinator.HasActivePullLease(targetShardId));

            if (!needsHydration)
            {
                shardHydrationCache[targetShardId] = true;
                return true;
            }

            if (pullCoordinator is not null)
            {
                await pullCoordinator.PullShardAsync(orchestrator, targetShardId, cancellationToken).ConfigureAwait(false);
                trackedPeersSnapshot = clusterStateTracker.GetTrackedPeerStates();
            }

            var isHydratedNow = !IsLocalShardEmptyBehindTrackedPeers(
                targetShardId,
                replicaContext.ReplicaId,
                versionVectorManager,
                trackedPeersSnapshot);
            shardHydrationCache[targetShardId] = isHydratedNow;
            return isHydratedNow;
        }

        for (var i = 0; i < targetDocumentIds.Count; i++)
        {
            var docId = targetDocumentIds[i];

            var liveDoc = concreteOrchestrator is not null
                ? concreteOrchestrator.TryGetLocalDocumentFast<TState>(docId, resolvedTypeAlias)
                : orchestrator.TryGetLocalDocument<TState>(docId);

            var shardId = liveDoc is not null
                ? liveDoc.ShardId
                : (shardIdProvider.GetShardId<TState>(docId) ?? docId);

            var isShardLocal = await IsShardLocalCachedAsync(shardId).ConfigureAwait(false);
            if (isShardLocal)
            {
                var isHydrated = await EnsureLocalShardHydratedAsync(shardId).ConfigureAwait(false);
                if (!isHydrated)
                {
                    missingDocumentIds ??= new List<string>();
                    missingDocumentIds.Add(docId);
                    continue;
                }

                if (liveDoc is null)
                {
                    liveDoc = concreteOrchestrator is not null
                        ? concreteOrchestrator.TryGetLocalDocumentFast<TState>(docId, resolvedTypeAlias)
                        : orchestrator.TryGetLocalDocument<TState>(docId);
                }

                if (liveDoc is null)
                {
                    var promotedDoc = await orchestrator.ResolveOrPromoteLocalDocumentAsync(docId, resolvedTypeAlias, cancellationToken).ConfigureAwait(false);
                    liveDoc = promotedDoc as IDistributedCrdtDocument<TState>;
                }
            }

            if (liveDoc is not null)
            {
                var docData = liveDoc.ReadData();
                var context = new CrdtMapContext<TState>(
                    docId,
                    liveDoc.ShardId,
                    replicaContext.ReplicaId,
                    docData,
                    liveDoc);

                var mapValueTask = handler.MapDocumentAsync(context, input, cancellationToken);
                var acc = mapValueTask.IsCompletedSuccessfully
                    ? mapValueTask.Result
                    : await mapValueTask.ConfigureAwait(false);
                localAccumulators.Add(acc);

                if (handler.CanShortCircuit(input, acc))
                {
                    break;
                }

                continue;
            }

            // Fallback to stored snapshot ONLY if this replica still owns the shard according to its local ring.
            // If this replica demoted the shard during rebalancing, we must NOT evaluate a stale or shared-storage
            // checkpoint with an outdated local replica view; report it as missing so the coordinator fails over
            // to the current shard owner.
            if (isShardLocal)
            {
                var storedBytes = await orchestrator
                    .TryLoadStoredDocumentSnapshotBytesAsync(docId, resolvedTypeAlias, cancellationToken)
                    .ConfigureAwait(false);

                if (storedBytes is { Length: > 0 })
                {
                    var storedDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(storedBytes);
                    if (storedDoc.Data is not null)
                    {
                        var demotedContext = new CrdtMapContext<TState>(
                            docId,
                            shardId,
                            replicaContext.ReplicaId,
                            storedDoc,
                            liveDocumentHandle: null);

                        var mapValueTask = handler.MapDocumentAsync(demotedContext, input, cancellationToken);
                        var acc = mapValueTask.IsCompletedSuccessfully
                            ? mapValueTask.Result
                            : await mapValueTask.ConfigureAwait(false);
                        localAccumulators.Add(acc);

                        if (handler.CanShortCircuit(input, acc))
                        {
                            break;
                        }

                        continue;
                    }
                }
            }

            missingDocumentIds ??= new List<string>();
            missingDocumentIds.Add(docId);
        }

        if (localAccumulators.Count == 0)
        {
            return new CrdtMapReduceExecutionOutcomeDto(
                IsSuccess: true,
                HasAccumulator: false,
                EvaluatedDocumentCount: 0,
                SerializedAccumulator: Array.Empty<byte>(),
                MissingDocumentIds: missingDocumentIds,
                ErrorMessage: null);
        }

        var combinedAccumulator = localAccumulators.Count == 1
            ? localAccumulators[0]
            : handler.Combine(input, localAccumulators);

        var serializedAccumulator = serializer.SerializeToBytes(combinedAccumulator);

        return new CrdtMapReduceExecutionOutcomeDto(
            IsSuccess: true,
            HasAccumulator: true,
            EvaluatedDocumentCount: localAccumulators.Count,
            SerializedAccumulator: serializedAccumulator,
            MissingDocumentIds: missingDocumentIds,
            ErrorMessage: null);
    }

    private static string? ResolveDocumentTypeAlias(IServiceProvider scopedProvider)
    {
        var factoryRegistry = scopedProvider.GetService<IDocumentFactoryRegistry>();
        if (factoryRegistry is not null && factoryRegistry.TryGetPrimaryAlias(typeof(TState), out var primaryAlias))
        {
            return primaryAlias;
        }

        foreach (var factory in scopedProvider.GetServices<IDocumentFactory>())
        {
            if (factory.StateType == typeof(TState))
            {
                return factory.TypeAlias;
            }
        }

        return null;
    }

    private static bool IsLocalShardEmptyBehindTrackedPeers(
        string shardId,
        string localReplicaId,
        IShardVersionVectorManager versionVectorManager,
        IReadOnlyList<TrackedClusterPeerStateDto> trackedPeers)
    {
        var localSnap = versionVectorManager.GetShardSnapshot(shardId);
        if (localSnap.TryGetValue(shardId, out var localDvv) && !IsVersionVectorEmpty(localDvv))
        {
            return false;
        }

        for (var i = 0; i < trackedPeers.Count; i++)
        {
            var peer = trackedPeers[i];
            if (string.IsNullOrWhiteSpace(peer.ReplicaId) ||
                string.Equals(peer.ReplicaId, localReplicaId, StringComparison.Ordinal) ||
                string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) ||
                peer.State is null ||
                !peer.State.TryGetValue(shardId, out var peerDvv))
            {
                continue;
            }

            if (!IsVersionVectorEmpty(peerDvv))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsVersionVectorEmpty(DottedVersionVector dvv)
    {
        if (dvv.Versions is not null)
        {
            foreach (var v in dvv.Versions.Values)
            {
                if (v > 0)
                {
                    return false;
                }
            }
        }

        if (dvv.Dots is not null)
        {
            foreach (var dots in dvv.Dots.Values)
            {
                if (dots is { Count: > 0 })
                {
                    return false;
                }
            }
        }

        return true;
    }
}