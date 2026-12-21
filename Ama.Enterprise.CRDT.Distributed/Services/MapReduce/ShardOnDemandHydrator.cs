namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;

/// <summary>
/// Scoped service shared by <see cref="CrdtMapReduceCoordinator"/> and <see cref="CrdtMapReduceExecutor{TState, TInput, TAccumulate, TResult}"/>
/// that detects locally owned but unhydrated shards behind tracked cluster peers and pulls them on demand via <see cref="ICrdtSnapshotPullCoordinator"/>.
/// </summary>
public sealed class ShardOnDemandHydrator : IShardOnDemandHydrator
{
    private readonly ReplicaContext replicaContext;
    private readonly IShardVersionVectorManager? versionVectorManager;
    private readonly IClusterStateTracker? clusterStateTracker;
    private readonly ICrdtSnapshotPullCoordinator? pullCoordinator;

    /// <summary>
    /// Initializes a new instance of the <see cref="ShardOnDemandHydrator"/> class.
    /// </summary>
    /// <param name="replicaContext">The local replica context.</param>
    /// <param name="versionVectorManager">Optional shard version vector manager.</param>
    /// <param name="clusterStateTracker">Optional cluster state tracker.</param>
    /// <param name="pullCoordinator">Optional snapshot pull coordinator.</param>
    public ShardOnDemandHydrator(
        ReplicaContext replicaContext,
        IShardVersionVectorManager? versionVectorManager = null,
        IClusterStateTracker? clusterStateTracker = null,
        ICrdtSnapshotPullCoordinator? pullCoordinator = null)
    {
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.versionVectorManager = versionVectorManager;
        this.clusterStateTracker = clusterStateTracker;
        this.pullCoordinator = pullCoordinator;
    }

    /// <inheritdoc />
    public async ValueTask<bool> EnsureLocalShardHydratedAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string targetShardId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        var singleCheckCache = new Dictionary<string, bool>(1, StringComparer.Ordinal);
        var outcome = await EnsureLocalShardHydratedAsync(
            orchestrator,
            targetShardId,
            singleCheckCache,
            trackedPeersSnapshot: null,
            cancellationToken).ConfigureAwait(false);

        return outcome.IsHydrated;
    }

    /// <inheritdoc />
    public async ValueTask<ShardHydrationResultDto> EnsureLocalShardHydratedAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string targetShardId,
        IDictionary<string, bool> shardHydrationCache,
        IReadOnlyList<TrackedClusterPeerStateDto>? trackedPeersSnapshot,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(shardHydrationCache);

        if (string.IsNullOrWhiteSpace(targetShardId) ||
            string.Equals(targetShardId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal) ||
            versionVectorManager is null ||
            clusterStateTracker is null)
        {
            return new ShardHydrationResultDto(true, trackedPeersSnapshot);
        }

        if (shardHydrationCache.TryGetValue(targetShardId, out var cachedHydrated))
        {
            return new ShardHydrationResultDto(cachedHydrated, trackedPeersSnapshot);
        }

        var localReplicaId = replicaContext.ReplicaId;
        var peersSnapshot = trackedPeersSnapshot ?? clusterStateTracker.GetTrackedPeerStates();
        var needsHydration = IsLocalShardEmptyBehindTrackedPeers(
            targetShardId,
            localReplicaId,
            versionVectorManager,
            peersSnapshot) ||
            (pullCoordinator is not null && pullCoordinator.HasActivePullLease(targetShardId));

        if (!needsHydration)
        {
            shardHydrationCache[targetShardId] = true;
            return new ShardHydrationResultDto(true, peersSnapshot);
        }

        if (pullCoordinator is not null)
        {
            await pullCoordinator.PullShardAsync(orchestrator, targetShardId, cancellationToken).ConfigureAwait(false);
            peersSnapshot = clusterStateTracker.GetTrackedPeerStates();
        }

        var isHydratedNow = !IsLocalShardEmptyBehindTrackedPeers(
            targetShardId,
            localReplicaId,
            versionVectorManager,
            peersSnapshot);
        shardHydrationCache[targetShardId] = isHydratedNow;

        return new ShardHydrationResultDto(isHydratedNow, peersSnapshot);
    }

    /// <summary>
    /// Determines whether the local shard's version vector is empty while any other connected peer tracks non-empty causal history for that shard.
    /// </summary>
    /// <param name="shardId">The shard identifier.</param>
    /// <param name="localReplicaId">The local replica identifier.</param>
    /// <param name="versionVectorManager">The shard version vector manager.</param>
    /// <param name="trackedPeers">The snapshot of tracked cluster peer states.</param>
    /// <returns><see langword="true"/> if the local shard is empty and behind at least one connected peer; otherwise, <see langword="false"/>.</returns>
    internal static bool IsLocalShardEmptyBehindTrackedPeers(
        string shardId,
        string localReplicaId,
        IShardVersionVectorManager versionVectorManager,
        IReadOnlyList<TrackedClusterPeerStateDto> trackedPeers)
    {
        ArgumentNullException.ThrowIfNull(versionVectorManager);
        ArgumentNullException.ThrowIfNull(trackedPeers);

        var localSnap = versionVectorManager.GetShardSnapshot(shardId);
        if (localSnap.TryGetValue(shardId, out var localDvv) && !localDvv.IsEmpty())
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

            if (!peerDvv.IsEmpty())
            {
                return true;
            }
        }

        return false;
    }
}