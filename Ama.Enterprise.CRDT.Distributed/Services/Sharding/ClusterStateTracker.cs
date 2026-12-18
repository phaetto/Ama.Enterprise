namespace Ama.Enterprise.CRDT.Distributed.Services.Sharding;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Microsoft.Extensions.Logging;

/// <summary>
/// Thread-safe implementation tracking remote CRDT replica version vectors, O(1) bidirectional network-to-replica bindings,
/// topology epoch stamps, and offline replica states for safe Global Minimum Version Vector (GMVV) journal trimming.
/// </summary>
public sealed class ClusterStateTracker : IClusterStateTracker, IDisposable
{
    private readonly IClusterStateObserver[] observers;
    private readonly ILogger<ClusterStateTracker> logger;
    private readonly ICrdtStringPool stringPool;
    private readonly ReplicaContext? replicaContext;
    private readonly IDocumentCommandStripePool? stripePool;

    private readonly Dictionary<string, PeerStateEntry> peerStates = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> networkIdToReplicaId = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> replicaIdToNetworkId = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> tombstonedReplicas = new(StringComparer.Ordinal);
    private readonly object syncRoot = new();
    private long topologyVersion = 1;

    private readonly Meter meter;
    private readonly Counter<long> stateUpdatesCounter;
    private readonly Counter<long> tombstonedPeersCounter;
    private readonly Counter<long> peerRemovalsCounter;
    private readonly Counter<long> expiredTombstonesCounter;

    public ClusterStateTracker(
        IEnumerable<IClusterStateObserver> observers,
        ILogger<ClusterStateTracker> logger,
        IMeterFactory? meterFactory = null,
        ICrdtStringPool? stringPool = null,
        ReplicaContext? replicaContext = null,
        IDocumentCommandStripePool? stripePool = null)
    {
        ArgumentNullException.ThrowIfNull(observers);
        this.observers = observers as IClusterStateObserver[] ?? new List<IClusterStateObserver>(observers).ToArray();
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.replicaContext = replicaContext;
        this.stripePool = stripePool;

        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.ClusterStateTracker") ?? new Meter("Ama.Enterprise.CRDT.Distributed.ClusterStateTracker");
        this.stateUpdatesCounter = this.meter.CreateCounter<long>("crdt.cluster.state_updates", "updates", "Number of cluster state updates");
        this.tombstonedPeersCounter = this.meter.CreateCounter<long>("crdt.cluster.tombstoned_peers", "peers", "Number of explicitly tombstoned replicas");
        this.peerRemovalsCounter = this.meter.CreateCounter<long>("crdt.cluster.peer_removals", "peers", "Number of network peers intentionally disconnected preserving states");
        this.expiredTombstonesCounter = this.meter.CreateCounter<long>("crdt.cluster.expired_tombstones", "peers", "Number of explicitly tombstoned replicas purged entirely after evaluating cooldown limits");
    }

    /// <inheritdoc />
    public long TopologyVersion => Volatile.Read(ref topologyVersion);

    /// <inheritdoc />
    public void UpdatePeerState(string peerReplicaId, string peerId, ShardVersionVectorMap globalState)
    {
        if (string.IsNullOrWhiteSpace(peerReplicaId)) throw new ArgumentException("Peer Replica ID cannot be null or empty.", nameof(peerReplicaId));
        if (string.IsNullOrWhiteSpace(peerId)) throw new ArgumentException("Peer ID cannot be null or empty.", nameof(peerId));
        ArgumentNullException.ThrowIfNull(globalState);

        peerReplicaId = stringPool.GetOrAdd(peerReplicaId);
        peerId = stringPool.GetOrAdd(peerId);

        if (replicaContext != null && !string.IsNullOrWhiteSpace(replicaContext.ReplicaId) &&
            string.Equals(peerReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal))
        {
            logger.LogCritical(
                "[{ReplicaId}] Duplicate replica ID collision detected! Rejecting peer state update from network peer '{PeerId}' claiming the local replica ID.",
                replicaContext.ReplicaId,
                peerId);
            return;
        }

        bool topologyChanged = false;

        lock (syncRoot)
        {
            if (tombstonedReplicas.ContainsKey(peerReplicaId))
            {
                return;
            }

            // 1. O(1) eviction of any stale network PeerId previously bound to this ReplicaId (enforce strict 1:1 relationship)
            if (replicaIdToNetworkId.TryGetValue(peerReplicaId, out var existingPeerId) &&
                !string.Equals(existingPeerId, peerId, StringComparison.Ordinal))
            {
                networkIdToReplicaId.Remove(existingPeerId);
                topologyChanged = true;
            }

            // 2. O(1) handling if the current network PeerId was previously mapped to a DIFFERENT ReplicaId
            if (!networkIdToReplicaId.TryGetValue(peerId, out var oldReplicaId) ||
                !string.Equals(oldReplicaId, peerReplicaId, StringComparison.Ordinal))
            {
                if (oldReplicaId != null)
                {
                    replicaIdToNetworkId.Remove(oldReplicaId);
                    peerStates.Remove(oldReplicaId);
                }

                topologyChanged = true;
            }

            ShardVersionVectorMap targetState;
            if (peerStates.TryGetValue(peerReplicaId, out var existingEntry))
            {
                targetState = existingEntry.State;
                foreach (var incomingShardKvp in globalState)
                {
                    var pooledShardKey = stringPool.GetOrAdd(incomingShardKvp.Key);
                    var sanitizedIncomingDvv = CloneDvv(incomingShardKvp.Value);
                    if (targetState.TryGetValue(pooledShardKey, out var existingDvv))
                    {
                        existingDvv.Merge(sanitizedIncomingDvv);
                    }
                    else
                    {
                        targetState[pooledShardKey] = sanitizedIncomingDvv;
                    }
                }
            }
            else
            {
                targetState = CloneShardVersionVectorMap(globalState);
            }

            peerStates[peerReplicaId] = new PeerStateEntry(targetState, DateTime.UtcNow);
            networkIdToReplicaId[peerId] = peerReplicaId;
            replicaIdToNetworkId[peerReplicaId] = peerId;

            if (topologyChanged)
            {
                Interlocked.Increment(ref topologyVersion);
            }
        }

        stateUpdatesCounter.Add(1, new KeyValuePair<string, object?>("replica_id", peerReplicaId));

        if (topologyChanged)
        {
            NotifyObservers();
        }
    }

    /// <inheritdoc />
    public IReadOnlyList<ShardVersionVectorMap> GetClusterStates()
    {
        lock (syncRoot)
        {
            if (peerStates.Count == 0)
            {
                return Array.Empty<ShardVersionVectorMap>();
            }

            var result = new List<ShardVersionVectorMap>(peerStates.Count);
            foreach (var entry in peerStates.Values)
            {
                result.Add(CloneShardVersionVectorMap(entry.State));
            }

            return result;
        }
    }

    /// <inheritdoc />
    public IReadOnlyList<TrackedClusterPeerStateDto> GetTrackedPeerStates()
    {
        lock (syncRoot)
        {
            if (peerStates.Count == 0)
            {
                return Array.Empty<TrackedClusterPeerStateDto>();
            }

            var result = new List<TrackedClusterPeerStateDto>(peerStates.Count);
            foreach (var kvp in peerStates)
            {
                var replicaId = kvp.Key;
                if (tombstonedReplicas.ContainsKey(replicaId))
                {
                    continue;
                }

                replicaIdToNetworkId.TryGetValue(replicaId, out var activePeerId);
                result.Add(new TrackedClusterPeerStateDto(
                    replicaId,
                    activePeerId,
                    CloneShardVersionVectorMap(kvp.Value.State),
                    kvp.Value.LastSeen));
            }

            return result;
        }
    }

    /// <inheritdoc />
    public ShardVersionVectorMap? TryGetPeerState(string replicaId)
    {
        if (string.IsNullOrWhiteSpace(replicaId))
        {
            return null;
        }

        lock (syncRoot)
        {
            return peerStates.TryGetValue(replicaId, out var entry)
                ? CloneShardVersionVectorMap(entry.State)
                : null;
        }
    }

    /// <inheritdoc />
    public IReadOnlyList<string> GetActiveReplicaIds()
    {
        lock (syncRoot)
        {
            if (replicaIdToNetworkId.Count == 0)
            {
                return Array.Empty<string>();
            }

            var result = new List<string>(replicaIdToNetworkId.Count);
            foreach (var replicaId in replicaIdToNetworkId.Keys)
            {
                result.Add(replicaId);
            }

            return result;
        }
    }

    /// <inheritdoc />
    public string? GetPeerIdByReplicaId(string replicaId)
    {
        if (string.IsNullOrWhiteSpace(replicaId))
        {
            return null;
        }

        lock (syncRoot)
        {
            return replicaIdToNetworkId.TryGetValue(replicaId, out var peerId) ? peerId : null;
        }
    }

    /// <inheritdoc />
    public string? GetReplicaIdByPeerId(string peerId)
    {
        if (string.IsNullOrWhiteSpace(peerId))
        {
            return null;
        }

        lock (syncRoot)
        {
            return networkIdToReplicaId.TryGetValue(peerId, out var replicaId) ? replicaId : null;
        }
    }

    /// <inheritdoc />
    public void RemovePeerByNetworkId(string peerId)
    {
        if (string.IsNullOrWhiteSpace(peerId)) throw new ArgumentException("Peer ID cannot be null or empty.", nameof(peerId));

        peerId = stringPool.GetOrAdd(peerId);
        bool removed = false;

        lock (syncRoot)
        {
            // ONLY unmap the network routing. We intentionally DO NOT remove the replica from `peerStates` here!
            // If we remove the CRDT state early, the GMVV will trim the journal and cause amnesia for offline peers.
            // The state remains safely bounded until `GetAndTombstoneExpiredPeers` handles the TTL timeout inherently.
            if (networkIdToReplicaId.Remove(peerId, out var mappedReplicaId))
            {
                if (replicaIdToNetworkId.TryGetValue(mappedReplicaId, out var currentPeerForReplica) &&
                    string.Equals(currentPeerForReplica, peerId, StringComparison.Ordinal))
                {
                    replicaIdToNetworkId.Remove(mappedReplicaId);
                }

                Interlocked.Increment(ref topologyVersion);
                removed = true;
            }
        }

        if (removed)
        {
            peerRemovalsCounter.Add(1);
            NotifyObservers();
        }
    }

    /// <inheritdoc />
    public void TombstoneReplica(string replicaId)
    {
        if (string.IsNullOrWhiteSpace(replicaId))
        {
            return;
        }

        replicaId = stringPool.GetOrAdd(replicaId);
        bool topologyChanged = false;

        lock (syncRoot)
        {
            if (tombstonedReplicas.TryAdd(replicaId, DateTime.UtcNow))
            {
                tombstonedPeersCounter.Add(1, new KeyValuePair<string, object?>("replica_id", replicaId));
                topologyChanged = true;
            }

            if (peerStates.Remove(replicaId))
            {
                topologyChanged = true;
            }

            if (replicaIdToNetworkId.Remove(replicaId, out var mappedPeerId))
            {
                networkIdToReplicaId.Remove(mappedPeerId);
                topologyChanged = true;
            }

            if (topologyChanged)
            {
                Interlocked.Increment(ref topologyVersion);
            }
        }

        if (topologyChanged)
        {
            NotifyObservers();
        }
    }

    /// <inheritdoc />
    public string? TombstonePeerByNetworkId(string peerId)
    {
        if (string.IsNullOrWhiteSpace(peerId))
        {
            return null;
        }

        string? replicaIdToTombstone = null;

        lock (syncRoot)
        {
            if (networkIdToReplicaId.TryGetValue(peerId, out var replicaId))
            {
                replicaIdToTombstone = replicaId;
            }
        }

        if (replicaIdToTombstone != null)
        {
            TombstoneReplica(replicaIdToTombstone);
            return replicaIdToTombstone;
        }

        return null;
    }

    /// <inheritdoc />
    public bool IsReplicaTombstoned(string replicaId)
    {
        if (string.IsNullOrWhiteSpace(replicaId))
        {
            return false;
        }

        lock (syncRoot)
        {
            return tombstonedReplicas.ContainsKey(replicaId);
        }
    }

    /// <inheritdoc />
    public IReadOnlyList<string> GetAndTombstoneExpiredPeers(TimeSpan ttl)
    {
        if (ttl <= TimeSpan.Zero)
        {
            return Array.Empty<string>();
        }

        var now = DateTime.UtcNow;
        List<string>? expiredReplicas = null;

        lock (syncRoot)
        {
            foreach (var kvp in peerStates)
            {
                if (now - kvp.Value.LastSeen > ttl)
                {
                    expiredReplicas ??= new List<string>();
                    expiredReplicas.Add(kvp.Key);
                }
            }
        }

        if (expiredReplicas is null)
        {
            return Array.Empty<string>();
        }

        for (int i = 0; i < expiredReplicas.Count; i++)
        {
            TombstoneReplica(expiredReplicas[i]);
        }

        return expiredReplicas;
    }

    /// <inheritdoc />
    public void CleanupExpiredTombstones(TimeSpan cooldown)
    {
        if (cooldown <= TimeSpan.Zero)
        {
            return;
        }

        var now = DateTime.UtcNow;

        lock (syncRoot)
        {
            List<string>? keysToRemove = null;
            foreach (var kvp in tombstonedReplicas)
            {
                if (now - kvp.Value > cooldown)
                {
                    keysToRemove ??= new List<string>();
                    keysToRemove.Add(kvp.Key);
                }
            }

            if (keysToRemove is null)
            {
                return;
            }

            for (int i = 0; i < keysToRemove.Count; i++)
            {
                var key = keysToRemove[i];
                tombstonedReplicas.Remove(key);
                expiredTombstonesCounter.Add(1, new KeyValuePair<string, object?>("replica_id", key));
            }
        }
    }

    /// <inheritdoc />
    public ClusterStateSnapshotDto ExportState()
    {
        lock (syncRoot)
        {
            var dto = new ClusterStateSnapshotDto();

            // Deliberately skipping networkIdToReplicaId export, as Peer IDs are ephemeral session concepts
            // and should never survive across node reboots or long-term storage boundaries.

            foreach (var kvp in tombstonedReplicas)
            {
                dto.TombstonedReplicas.Add(kvp.Key, kvp.Value);
            }

            foreach (var kvp in peerStates)
            {
                var safeMap = new ShardVersionVectorMap();

                foreach (var shardKvp in kvp.Value.State)
                {
                    var pooledShardKey = stringPool.GetOrAdd(shardKvp.Key);
                    safeMap[pooledShardKey] = CloneDvv(shardKvp.Value);
                }

                dto.PeerStates[stringPool.GetOrAdd(kvp.Key)] = new ClusterPeerStateDto
                {
                    State = safeMap,
                    LastSeen = kvp.Value.LastSeen
                };
            }

            return dto;
        }
    }

    /// <inheritdoc />
    public void InitializeState(ClusterStateSnapshotDto state, TimeSpan cooldown)
    {
        ArgumentNullException.ThrowIfNull(state);

        lock (syncRoot)
        {
            networkIdToReplicaId.Clear();
            replicaIdToNetworkId.Clear();
            // Deliberately skipping networkIdToReplicaId import to prevent poisoning live routing
            // with dead ephemeral session identifiers loaded from storage.

            tombstonedReplicas.Clear();
            foreach (var kvp in state.TombstonedReplicas)
            {
                tombstonedReplicas[stringPool.GetOrAdd(kvp.Key)] = kvp.Value;
            }

            peerStates.Clear();
            foreach (var kvp in state.PeerStates)
            {
                if (replicaContext != null && !string.IsNullOrWhiteSpace(replicaContext.ReplicaId) &&
                    string.Equals(kvp.Key, replicaContext.ReplicaId, StringComparison.Ordinal))
                {
                    continue;
                }

                var safeMap = new ShardVersionVectorMap();

                foreach (var shardKvp in kvp.Value.State)
                {
                    var pooledShardKey = stringPool.GetOrAdd(shardKvp.Key);
                    safeMap[pooledShardKey] = CloneDvv(shardKvp.Value);
                }

                peerStates[stringPool.GetOrAdd(kvp.Key)] = new PeerStateEntry(
                    safeMap,
                    kvp.Value.LastSeen);
            }

            Interlocked.Increment(ref topologyVersion);
        }

        // Immediately purge tombstones that expired while offline evaluating limits.
        if (cooldown > TimeSpan.Zero)
        {
            CleanupExpiredTombstones(cooldown);
        }
    }

    public void Dispose()
    {
        meter.Dispose();
    }

    private void NotifyObservers()
    {
        if (observers.Length == 0)
        {
            return;
        }

        using var observerScope = stripePool is not null
            ? stripePool.EnterObserverCallbackScope()
            : default;

        for (int i = 0; i < observers.Length; i++)
        {
            try
            {
                observers[i].OnClusterTopologyChanged();
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "An error occurred executing cluster state topology observer.");
            }
        }
    }

    private ShardVersionVectorMap CloneShardVersionVectorMap(ShardVersionVectorMap source)
    {
        var map = new ShardVersionVectorMap();
        foreach (var shardKvp in source)
        {
            map[stringPool.GetOrAdd(shardKvp.Key)] = CloneDvv(shardKvp.Value);
        }

        return map;
    }

    private DottedVersionVector CloneDvv(DottedVersionVector dvv)
    {
        var versionsCount = dvv.Versions?.Count ?? 0;
        var safeVersions = new Dictionary<string, long>(versionsCount, StringComparer.Ordinal);
        if (versionsCount > 0)
        {
            foreach (var kvp in dvv.Versions!)
            {
                if (kvp.Value > 0)
                {
                    safeVersions[stringPool.GetOrAdd(kvp.Key)] = kvp.Value;
                }
            }
        }

        var dotsCount = dvv.Dots?.Count ?? 0;
        var safeDots = new Dictionary<string, ISet<long>>(dotsCount, StringComparer.Ordinal);
        if (dotsCount > 0)
        {
            foreach (var kvp in dvv.Dots!)
            {
                if (kvp.Value.Count > 0)
                {
                    safeDots[stringPool.GetOrAdd(kvp.Key)] = new HashSet<long>(kvp.Value);
                }
            }
        }

        return new DottedVersionVector(safeVersions, safeDots);
    }

    private readonly record struct PeerStateEntry : IEquatable<PeerStateEntry>
    {
        public ShardVersionVectorMap State { get; }
        public DateTime LastSeen { get; }

        public PeerStateEntry(ShardVersionVectorMap state, DateTime lastSeen)
        {
            State = state ?? throw new ArgumentNullException(nameof(state));
            LastSeen = lastSeen;
        }

        public bool Equals(PeerStateEntry other)
        {
            return LastSeen == other.LastSeen && Equals(State, other.State);
        }

        public override int GetHashCode()
        {
            return HashCode.Combine(State, LastSeen);
        }
    }
}