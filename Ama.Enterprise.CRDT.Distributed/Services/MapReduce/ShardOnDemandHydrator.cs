namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;

/// <summary>
/// Shared per-execution helper that detects locally owned but unhydrated shards behind tracked cluster peers
/// and hydrates them on demand via <see cref="ICrdtSnapshotPullCoordinator"/> before Map/Reduce evaluation.
/// </summary>
internal sealed class ShardOnDemandHydrator
{
    private readonly ICrdtDocumentOrchestrator orchestrator;
    private readonly string localReplicaId;
    private readonly IShardVersionVectorManager? versionVectorManager;
    private readonly IClusterStateTracker? clusterStateTracker;
    private readonly ICrdtSnapshotPullCoordinator? pullCoordinator;
    private Dictionary<string, bool>? shardHydrationCache;
    private IReadOnlyList<TrackedClusterPeerStateDto>? trackedPeersSnapshot;

    /// <summary>
    /// Initializes a new instance of the <see cref="ShardOnDemandHydrator"/> class.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="localReplicaId">The local replica identifier.</param>
    /// <param name="versionVectorManager">Optional shard version vector manager.</param>
    /// <param name="clusterStateTracker">Optional cluster state tracker.</param>
    /// <param name="pullCoordinator">Optional snapshot pull coordinator.</param>
    public ShardOnDemandHydrator(
        ICrdtDocumentOrchestrator orchestrator,
        string localReplicaId,
        IShardVersionVectorManager? versionVectorManager,
        IClusterStateTracker? clusterStateTracker,
        ICrdtSnapshotPullCoordinator? pullCoordinator)
    {
        this.orchestrator = orchestrator ?? throw new ArgumentNullException(nameof(orchestrator));
        this.localReplicaId = localReplicaId ?? throw new ArgumentNullException(nameof(localReplicaId));
        this.versionVectorManager = versionVectorManager;
        this.clusterStateTracker = clusterStateTracker;
        this.pullCoordinator = pullCoordinator;
    }

    /// <summary>
    /// Ensures the specified local shard has been hydrated if its local version vector is empty while at least one
    /// connected cluster peer advertises non-empty state for that shard, caching the result for the current execution.
    /// </summary>
    /// <param name="targetShardId">The target shard identifier.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns><see langword="true"/> if the shard is hydrated or requires no remote hydration; otherwise, <see langword="false"/>.</returns>
    public async ValueTask<bool> EnsureLocalShardHydratedAsync(string targetShardId, CancellationToken cancellationToken = default)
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
            localReplicaId,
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
            localReplicaId,
            versionVectorManager,
            trackedPeersSnapshot);
        shardHydrationCache[targetShardId] = isHydratedNow;
        return isHydratedNow;
    }

    /// <summary>
    /// Determines whether the local shard's version vector is empty while any other connected peer tracks non-empty causal history for that shard.
    /// </summary>
    /// <param name="shardId">The shard identifier.</param>
    /// <param name="localReplicaId">The local replica identifier.</param>
    /// <param name="versionVectorManager">The shard version vector manager.</param>
    /// <param name="trackedPeers">The snapshot of tracked cluster peer states.</param>
    /// <returns><see langword="true"/> if the local shard is empty and behind at least one connected peer; otherwise, <see langword="false"/>.</returns>
    public static bool IsLocalShardEmptyBehindTrackedPeers(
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