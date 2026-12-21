namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;

/// <summary>
/// Default scoped implementation of <see cref="ISnapshotPullPeerSelector"/> scoring connected peers by
/// graceful departure status, active lease load balancing, and causal version vector magnitude.
/// </summary>
public sealed class SnapshotPullPeerSelector : ISnapshotPullPeerSelector
{
    private readonly ReplicaContext replicaContext;
    private readonly IClusterStateTracker clusterStateTracker;
    private readonly IShardVersionVectorManager versionVectorManager;
    private readonly IVersionVectorSyncService syncService;
    private readonly IScopeMeshResolver scopeMeshResolver;
    private readonly ICrdtStringPool stringPool;
    private readonly IPeerRegistry? peerRegistry;
    private readonly ConcurrentDictionary<string, int> activePeerLeaseCounts = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> departingPeerReplicas = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new instance of the <see cref="SnapshotPullPeerSelector"/> class.
    /// </summary>
    /// <param name="replicaContext">The local CRDT replica context.</param>
    /// <param name="clusterStateTracker">The cluster state tracker holding remote peer version vectors.</param>
    /// <param name="versionVectorManager">The local shard version vector manager.</param>
    /// <param name="syncService">The version vector causal comparison service.</param>
    /// <param name="scopeMeshResolver">The scope mesh and topology authorization resolver.</param>
    /// <param name="stringPool">The optional CRDT string pool.</param>
    /// <param name="peerRegistry">The optional P2P peer registry.</param>
    public SnapshotPullPeerSelector(
        ReplicaContext replicaContext,
        IClusterStateTracker clusterStateTracker,
        IShardVersionVectorManager versionVectorManager,
        IVersionVectorSyncService syncService,
        IScopeMeshResolver scopeMeshResolver,
        ICrdtStringPool? stringPool = null,
        IPeerRegistry? peerRegistry = null)
    {
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.clusterStateTracker = clusterStateTracker ?? throw new ArgumentNullException(nameof(clusterStateTracker));
        this.versionVectorManager = versionVectorManager ?? throw new ArgumentNullException(nameof(versionVectorManager));
        this.syncService = syncService ?? throw new ArgumentNullException(nameof(syncService));
        this.scopeMeshResolver = scopeMeshResolver ?? throw new ArgumentNullException(nameof(scopeMeshResolver));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.peerRegistry = peerRegistry;
    }

    /// <inheritdoc />
    public void MarkPeerDeparting(string peerReplicaId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerReplicaId);
        departingPeerReplicas[stringPool.GetOrAdd(peerReplicaId)] = 1;
    }

    /// <inheritdoc />
    public bool IsPeerDeparting(string peerReplicaId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerReplicaId);
        return departingPeerReplicas.ContainsKey(peerReplicaId);
    }

    /// <inheritdoc />
    public void AcquirePeerLease(string peerReplicaId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerReplicaId);
        var pooledId = stringPool.GetOrAdd(peerReplicaId);
        activePeerLeaseCounts.AddOrUpdate(pooledId, 1, static (_, current) => current + 1);
    }

    /// <inheritdoc />
    public void ReleasePeerLease(string peerReplicaId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerReplicaId);

        while (activePeerLeaseCounts.TryGetValue(peerReplicaId, out var current))
        {
            if (current <= 1)
            {
                if (activePeerLeaseCounts.TryRemove(new KeyValuePair<string, int>(peerReplicaId, current)))
                {
                    return;
                }
            }
            else if (activePeerLeaseCounts.TryUpdate(peerReplicaId, current - 1, current))
            {
                return;
            }
        }
    }

    /// <inheritdoc />
    public int GetActiveLeaseCount(string peerReplicaId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerReplicaId);
        return activePeerLeaseCounts.TryGetValue(peerReplicaId, out var count) ? Math.Max(0, count) : 0;
    }

    /// <inheritdoc />
    public bool AnyTrackedPeerReportsShard(
        string shardId,
        IReadOnlyList<TrackedClusterPeerStateDto>? preloadedTrackedPeers = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(shardId);

        var trackedPeers = preloadedTrackedPeers ?? clusterStateTracker.GetTrackedPeerStates();
        for (int i = 0; i < trackedPeers.Count; i++)
        {
            var peer = trackedPeers[i];
            if (!string.IsNullOrWhiteSpace(peer.ReplicaId) &&
                !string.Equals(peer.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal) &&
                !string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) &&
                peer.State != null &&
                peer.State.ContainsKey(shardId))
            {
                return true;
            }
        }

        return false;
    }

    /// <inheritdoc />
    public bool IsShardBehindAnyTrackedPeer(
        string shardId,
        DottedVersionVector? preloadedLocalDvv = null,
        IReadOnlyList<TrackedClusterPeerStateDto>? preloadedTrackedPeers = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(shardId);

        var localDvv = preloadedLocalDvv;
        if (localDvv == null)
        {
            var localSnap = versionVectorManager.GetShardSnapshot(shardId);
            localSnap.TryGetValue(shardId, out localDvv);
        }

        localDvv ??= new DottedVersionVector();
        var trackedPeers = preloadedTrackedPeers ?? clusterStateTracker.GetTrackedPeerStates();
        for (int i = 0; i < trackedPeers.Count; i++)
        {
            var peer = trackedPeers[i];
            if (string.IsNullOrWhiteSpace(peer.ReplicaId) ||
                string.Equals(peer.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal) ||
                string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) ||
                peer.State == null ||
                !peer.State.TryGetValue(shardId, out var peerDvv))
            {
                continue;
            }

            if (IsLocalDvvBehindRemote(localDvv, peer.ReplicaId, peerDvv, shardId))
            {
                return true;
            }
        }

        return false;
    }

    /// <inheritdoc />
    public async ValueTask<SnapshotPullPeerCandidateDto?> SelectBestSourcePeerAsync(
        string shardId,
        IReadOnlySet<string> excludedReplicaIds,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(shardId);
        ArgumentNullException.ThrowIfNull(excludedReplicaIds);

        var localSnap = versionVectorManager.GetShardSnapshot(shardId);
        localSnap.TryGetValue(shardId, out var localDvv);
        localDvv ??= new DottedVersionVector();

        var activeMeshPeerSet = await TryGetActiveMeshPeerSetAsync(cancellationToken).ConfigureAwait(false);
        var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(replicaContext.ReplicaId);

        var trackedPeers = clusterStateTracker.GetTrackedPeerStates();
        if (trackedPeers.Count == 0)
        {
            return null;
        }

        var startOffset = Random.Shared.Next(trackedPeers.Count);
        SnapshotPullPeerCandidateDto? bestCandidate = null;

        for (int idx = 0; idx < trackedPeers.Count; idx++)
        {
            var peer = trackedPeers[(idx + startOffset) % trackedPeers.Count];
            if (string.IsNullOrWhiteSpace(peer.ReplicaId) ||
                string.Equals(peer.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal) ||
                excludedReplicaIds.Contains(peer.ReplicaId) ||
                clusterStateTracker.IsReplicaTombstoned(peer.ReplicaId))
            {
                continue;
            }

            if (string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) ||
                !Guid.TryParse(peer.ActiveNetworkPeerId, out var peerGuid) ||
                peerGuid == Guid.Empty)
            {
                continue;
            }

            if (activeMeshPeerSet != null && !activeMeshPeerSet.Contains(peerGuid))
            {
                continue;
            }

            if (peer.State == null || !peer.State.TryGetValue(shardId, out var peerShardDvv))
            {
                continue;
            }

            if (!IsLocalDvvBehindRemote(localDvv, peer.ReplicaId, peerShardDvv, shardId))
            {
                continue;
            }

            var canAccept = await scopeMeshResolver.CanAcceptScopeFromPeerAsync(
                logicalScopeId,
                peer.ActiveNetworkPeerId,
                null,
                "CrdtSnapshot",
                cancellationToken).ConfigureAwait(false);
            if (!canAccept)
            {
                continue;
            }

            var isDeparting = departingPeerReplicas.ContainsKey(peer.ReplicaId);
            activePeerLeaseCounts.TryGetValue(peer.ReplicaId, out var activeLeases);
            var versionScore = ComputeDvvMagnitude(peerShardDvv);

            var candidate = new SnapshotPullPeerCandidateDto(
                peer.ReplicaId,
                new PeerId(peerGuid),
                isDeparting,
                Math.Max(0, activeLeases),
                versionScore);

            if (bestCandidate == null || IsBetterPeerCandidate(candidate, bestCandidate.Value))
            {
                bestCandidate = candidate;
            }
        }

        return bestCandidate;
    }

    /// <inheritdoc />
    public void Clear()
    {
        activePeerLeaseCounts.Clear();
        departingPeerReplicas.Clear();
    }

    private bool IsLocalDvvBehindRemote(
        DottedVersionVector localDvv,
        string peerReplicaId,
        DottedVersionVector peerDvv,
        string shardId)
    {
        if (peerDvv.IsEmpty())
        {
            return false;
        }

        var req = syncService.CalculateRequirement(
            replicaContext.ReplicaId,
            localDvv,
            peerReplicaId,
            peerDvv,
            shardId);
        if (req.IsBehind)
        {
            return true;
        }

        // Cold-start or amnesia recovery where the remote peer holds causal history for our own replica ID while our local shard DVV is empty.
        return localDvv.IsEmpty() && !peerDvv.IsEmpty();
    }

    private static bool IsBetterPeerCandidate(SnapshotPullPeerCandidateDto candidate, SnapshotPullPeerCandidateDto currentBest)
    {
        if (candidate.IsDeparting != currentBest.IsDeparting)
        {
            return candidate.IsDeparting;
        }

        if (candidate.ActiveLeaseCount != currentBest.ActiveLeaseCount)
        {
            return candidate.ActiveLeaseCount < currentBest.ActiveLeaseCount;
        }

        return candidate.VersionMagnitude > currentBest.VersionMagnitude;
    }

    private static long ComputeDvvMagnitude(DottedVersionVector dvv)
    {
        long sum = 0;
        if (dvv.Versions != null)
        {
            foreach (var v in dvv.Versions.Values)
            {
                if (v > 0)
                {
                    sum += v;
                }
            }
        }

        if (dvv.Dots != null)
        {
            foreach (var dots in dvv.Dots.Values)
            {
                if (dots != null)
                {
                    sum += dots.Count;
                }
            }
        }

        return sum;
    }

    private async ValueTask<HashSet<Guid>?> TryGetActiveMeshPeerSetAsync(CancellationToken cancellationToken)
    {
        if (peerRegistry == null)
        {
            return null;
        }

        var boundMeshIds = scopeMeshResolver.GetBoundMeshIds(replicaContext.ReplicaId);
        if (boundMeshIds.Count == 0)
        {
            return null;
        }

        var hasAnyRegisteredPeer = false;
        var activePeersSet = new HashSet<Guid>();

        foreach (var meshId in boundMeshIds)
        {
            var allPeers = await peerRegistry.GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
            foreach (var _ in allPeers)
            {
                hasAnyRegisteredPeer = true;
                break;
            }

            var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
            foreach (var activePeer in activePeers)
            {
                activePeersSet.Add(activePeer.Id.Value);
            }
        }

        return hasAnyRegisteredPeer ? activePeersSet : null;
    }
}