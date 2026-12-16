namespace Ama.Enterprise.CRDT.Distributed.Services.Sharding;

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

/// <summary>
/// Implements consistent hashing to dynamically distribute CRDT shards across active cluster replicas.
/// Caches the immutable consistent hash ring snapshot against <see cref="IPeerRegistry.TopologyVersion"/> and
/// <see cref="IClusterStateTracker.TopologyVersion"/> so hot-path shard lookups execute lock-free in O(log V).
/// </summary>
public sealed class ConsistentHashShardDistributionManager : IShardDistributionManager, IRingEpochGuardedShardDistributionManager
{
    private readonly IClusterStateTracker clusterTracker;
    private readonly string localReplicaId;
    private readonly IServiceProvider serviceProvider;
    private readonly string[] boundMeshIds;
    private readonly int replicationFactor;
    private readonly int virtualNodes;
    private readonly bool enableSharding;

    private IPeerRegistry? cachedPeerRegistry;
    private IScopeTopologyProvider? cachedTopologyProvider;
    private CrdtScopeContext? cachedScopeContext;
    private volatile bool servicesResolved;

    private readonly object syncRoot = new();
    private volatile RingSnapshot currentSnapshot;

    public ConsistentHashShardDistributionManager(
        IClusterStateTracker clusterTracker,
        ReplicaContext replicaContext,
        IServiceProvider serviceProvider,
        IEnumerable<DistributedCrdtP2pRegistration> p2pRegistrations,
        IOptions<DistributedCrdtOptions> options)
    {
        ArgumentNullException.ThrowIfNull(replicaContext);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(p2pRegistrations);
        if (string.IsNullOrWhiteSpace(replicaContext.ReplicaId))
        {
            throw new ArgumentException("Replica ID cannot be null or empty.", nameof(replicaContext));
        }

        this.clusterTracker = clusterTracker ?? throw new ArgumentNullException(nameof(clusterTracker));
        this.localReplicaId = replicaContext.ReplicaId;
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));

        this.replicationFactor = Math.Max(1, options.Value.ShardReplicationFactor);
        this.virtualNodes = Math.Max(1, options.Value.VirtualNodesPerReplica);
        this.enableSharding = options.Value.EnableSharding;

        var scopeContext = this.serviceProvider.GetService<CrdtScopeContext>();
        var hostReplicaId = !string.IsNullOrWhiteSpace(scopeContext?.HostReplicaId)
            ? scopeContext.HostReplicaId
            : this.localReplicaId;

        var meshSet = new HashSet<string>(StringComparer.Ordinal);
        foreach (var registration in p2pRegistrations)
        {
            if (!string.IsNullOrWhiteSpace(registration.MeshId) &&
                (string.Equals(registration.ReplicaId, this.localReplicaId, StringComparison.Ordinal) ||
                 string.Equals(registration.ReplicaId, hostReplicaId, StringComparison.Ordinal)))
            {
                meshSet.Add(registration.MeshId);
            }
        }

        this.boundMeshIds = meshSet.Count > 0 ? [.. meshSet] : [];

        var initialReplicaSet = new HashSet<string>(StringComparer.Ordinal) { this.localReplicaId };
        this.currentSnapshot = new RingSnapshot(
            peerRegistryEpoch: -1,
            clusterTrackerEpoch: -1,
            replicaSet: initialReplicaSet,
            allReplicas: [this.localReplicaId],
            ringKeys: [],
            ringValues: []);
    }

    /// <inheritdoc />
    public bool CanUseRingTopologyEpochGuard
    {
        get
        {
            EnsureServicesResolved();
            return cachedTopologyProvider is null or DefaultScopeTopologyProvider;
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> IsShardLocalAsync(string shardId, CancellationToken cancellationToken = default)
    {
        if (!enableSharding || IsSystemRegistryShard(shardId))
        {
            return ValueTask.FromResult(true);
        }

        if (string.IsNullOrWhiteSpace(shardId))
        {
            return ValueTask.FromResult(false);
        }

        if (TryGetValidCachedSnapshot(out var snapshot))
        {
            return ValueTask.FromResult(IsShardLocalInSnapshot(shardId, snapshot));
        }

        return IsShardLocalSlowAsync(shardId, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<string>> GetTargetNodesForShardAsync(string shardId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            return ValueTask.FromResult<IReadOnlyList<string>>([]);
        }

        if (TryGetValidCachedSnapshot(out var snapshot))
        {
            return ValueTask.FromResult(ResolveTargetsFromSnapshot(shardId, snapshot));
        }

        return GetTargetNodesForShardSlowAsync(shardId, cancellationToken);
    }

    private async ValueTask<bool> IsShardLocalSlowAsync(string shardId, CancellationToken cancellationToken)
    {
        var snapshot = await EnsureRingUpdatedAsync(cancellationToken).ConfigureAwait(false);
        return IsShardLocalInSnapshot(shardId, snapshot);
    }

    private async ValueTask<IReadOnlyList<string>> GetTargetNodesForShardSlowAsync(string shardId, CancellationToken cancellationToken)
    {
        var snapshot = await EnsureRingUpdatedAsync(cancellationToken).ConfigureAwait(false);
        return ResolveTargetsFromSnapshot(shardId, snapshot);
    }

    private bool TryGetValidCachedSnapshot(out RingSnapshot snapshot)
    {
        EnsureServicesResolved();
        snapshot = currentSnapshot;

        var trackerEpoch = clusterTracker.TopologyVersion;
        if (trackerEpoch <= 0 || snapshot.ClusterTrackerEpoch != trackerEpoch)
        {
            return false;
        }

        var peerRegistry = cachedPeerRegistry;
        if (peerRegistry is null)
        {
            return snapshot.PeerRegistryEpoch == 0;
        }

        // Custom/default DefaultScopeTopologyProvider uses pure epoch caching; custom IScopeTopologyProvider implementations
        // may depend on external dynamic policy state, so only bypass async policy evaluation for DefaultScopeTopologyProvider or null.
        if (cachedTopologyProvider is not null and not DefaultScopeTopologyProvider)
        {
            return false;
        }

        var registryEpoch = peerRegistry.TopologyVersion;
        return registryEpoch > 0 && snapshot.PeerRegistryEpoch == registryEpoch;
    }

    private bool IsShardLocalInSnapshot(string shardId, RingSnapshot snapshot)
    {
        var targets = ResolveTargetsFromSnapshot(shardId, snapshot);
        for (int i = 0; i < targets.Count; i++)
        {
            if (string.Equals(targets[i], localReplicaId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private IReadOnlyList<string> ResolveTargetsFromSnapshot(string shardId, RingSnapshot snapshot)
    {
        if (!enableSharding || IsSystemRegistryShard(shardId))
        {
            return snapshot.AllReplicas;
        }

        if (snapshot.RingKeys.Length == 0 || snapshot.AllReplicas.Count <= 1 || replicationFactor >= snapshot.AllReplicas.Count)
        {
            if (replicationFactor >= snapshot.AllReplicas.Count && snapshot.AllReplicas.Count <= 1)
            {
                return snapshot.AllReplicas;
            }

            if (snapshot.RingKeys.Length == 0 || snapshot.AllReplicas.Count <= 1)
            {
                return snapshot.AllReplicas;
            }
        }

        var currentKeys = snapshot.RingKeys;
        var currentValues = snapshot.RingValues;
        var targetCount = Math.Min(replicationFactor, snapshot.AllReplicas.Count);

        var hash = ComputeHash(shardId);
        var targets = new List<string>(targetCount);

        int index = Array.BinarySearch(currentKeys, hash);
        if (index < 0)
        {
            index = ~index;
        }

        if (index >= currentKeys.Length)
        {
            index = 0;
        }

        for (int i = 0; i < currentKeys.Length && targets.Count < targetCount; i++)
        {
            var replica = currentValues[(index + i) % currentKeys.Length];

            bool alreadyAdded = false;
            for (int j = 0; j < targets.Count; j++)
            {
                if (string.Equals(targets[j], replica, StringComparison.Ordinal))
                {
                    alreadyAdded = true;
                    break;
                }
            }

            if (!alreadyAdded)
            {
                targets.Add(replica);
            }
        }

        return targets;
    }

    private void EnsureServicesResolved()
    {
        if (servicesResolved)
        {
            return;
        }

        cachedPeerRegistry = serviceProvider.GetService<IPeerRegistry>();
        cachedTopologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        cachedScopeContext = serviceProvider.GetService<CrdtScopeContext>();
        servicesResolved = true;
    }

    private async ValueTask<RingSnapshot> EnsureRingUpdatedAsync(CancellationToken cancellationToken)
    {
        EnsureServicesResolved();

        var peerRegistry = cachedPeerRegistry;
        var topologyProvider = cachedTopologyProvider;
        var scopeContext = cachedScopeContext;

        var preRegistryEpoch = peerRegistry?.TopologyVersion ?? 0;
        var preTrackerEpoch = clusterTracker.TopologyVersion;

        var snap = currentSnapshot;
        if (preTrackerEpoch > 0 &&
            snap.ClusterTrackerEpoch == preTrackerEpoch &&
            (topologyProvider is null or DefaultScopeTopologyProvider) &&
            ((peerRegistry is null && snap.PeerRegistryEpoch == 0) ||
             (preRegistryEpoch > 0 && snap.PeerRegistryEpoch == preRegistryEpoch)))
        {
            return snap;
        }

        var activeReplicaIds = new HashSet<string>(StringComparer.Ordinal) { localReplicaId };
        var logicalScopeId = !string.IsNullOrWhiteSpace(scopeContext?.ScopeId) ? scopeContext.ScopeId : localReplicaId;

        if (peerRegistry != null && boundMeshIds.Length > 0)
        {
            for (int m = 0; m < boundMeshIds.Length; m++)
            {
                var meshId = boundMeshIds[m];
                var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                foreach (var peer in activePeers)
                {
                    var peerIdStr = peer.Id.Value.ToString();
                    if (topologyProvider is not null and not DefaultScopeTopologyProvider)
                    {
                        var accessCtx = new ScopeAccessContext(logicalScopeId, peerIdStr, meshId, "ShardRing");
                        var canReplicate = await topologyProvider.CanReplicateScopeToPeerAsync(accessCtx, cancellationToken).ConfigureAwait(false);
                        var canAccept = await topologyProvider.CanAcceptScopeFromPeerAsync(accessCtx, cancellationToken).ConfigureAwait(false);
                        if (!canReplicate || !canAccept)
                        {
                            continue;
                        }
                    }

                    var replicaId = clusterTracker.GetReplicaIdByPeerId(peerIdStr);
                    if (!string.IsNullOrWhiteSpace(replicaId))
                    {
                        activeReplicaIds.Add(replicaId);
                    }
                }
            }
        }

        var postRegistryEpoch = peerRegistry?.TopologyVersion ?? 0;
        var postTrackerEpoch = clusterTracker.TopologyVersion;

        // Only stamp cacheable epochs if neither registry nor tracker mutated mid-read
        var stampedRegistryEpoch = (peerRegistry is null)
            ? 0
            : (preRegistryEpoch > 0 && preRegistryEpoch == postRegistryEpoch ? postRegistryEpoch : -1);
        var stampedTrackerEpoch = (preTrackerEpoch > 0 && preTrackerEpoch == postTrackerEpoch) ? postTrackerEpoch : -1;

        lock (syncRoot)
        {
            var existing = currentSnapshot;
            if (activeReplicaIds.SetEquals(existing.ReplicaSet))
            {
                if (existing.PeerRegistryEpoch != stampedRegistryEpoch || existing.ClusterTrackerEpoch != stampedTrackerEpoch)
                {
                    existing = new RingSnapshot(
                        stampedRegistryEpoch,
                        stampedTrackerEpoch,
                        existing.ReplicaSet,
                        existing.AllReplicas,
                        existing.RingKeys,
                        existing.RingValues);
                    currentSnapshot = existing;
                }

                return existing;
            }

            var sortedReplicas = activeReplicaIds.OrderBy(r => r, StringComparer.Ordinal).ToArray();

            if (!enableSharding)
            {
                var unshardedSnapshot = new RingSnapshot(
                    stampedRegistryEpoch,
                    stampedTrackerEpoch,
                    activeReplicaIds,
                    sortedReplicas,
                    [],
                    []);
                currentSnapshot = unshardedSnapshot;
                return unshardedSnapshot;
            }

            var newRing = new SortedDictionary<uint, string>();

            for (int r = 0; r < sortedReplicas.Length; r++)
            {
                var replica = sortedReplicas[r];
                for (int i = 0; i < virtualNodes; i++)
                {
                    var vnodeKey = $"{replica}:vn:{i}";
                    var hash = ComputeHash(vnodeKey);

                    while (newRing.ContainsKey(hash))
                    {
                        hash++;
                    }

                    newRing[hash] = replica;
                }
            }

            var ringKeys = new uint[newRing.Count];
            var ringValues = new string[newRing.Count];

            int idx = 0;
            foreach (var kvp in newRing)
            {
                ringKeys[idx] = kvp.Key;
                ringValues[idx] = kvp.Value;
                idx++;
            }

            var updatedSnapshot = new RingSnapshot(
                stampedRegistryEpoch,
                stampedTrackerEpoch,
                activeReplicaIds,
                sortedReplicas,
                ringKeys,
                ringValues);
            currentSnapshot = updatedSnapshot;
            return updatedSnapshot;
        }
    }

    private static bool IsSystemRegistryShard(string shardId)
    {
        return !string.IsNullOrWhiteSpace(shardId) &&
               (string.Equals(shardId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal) ||
                string.Equals(shardId, nameof(CrdtRegistryState), StringComparison.Ordinal) ||
                shardId.EndsWith($"_{Constants.SystemRegistryDocumentId}", StringComparison.Ordinal) ||
                shardId.EndsWith($":{Constants.SystemRegistryDocumentId}", StringComparison.Ordinal));
    }

    private static uint ComputeHash(string input)
    {
        var maxByteCount = Encoding.UTF8.GetMaxByteCount(input.Length);
        byte[]? rentedBytes = null;
        Span<byte> utf8Bytes = maxByteCount <= 256
            ? stackalloc byte[maxByteCount]
            : (rentedBytes = ArrayPool<byte>.Shared.Rent(maxByteCount));

        try
        {
            var bytesWritten = Encoding.UTF8.GetBytes(input.AsSpan(), utf8Bytes);
            Span<byte> hashBytes = stackalloc byte[32];
            SHA256.HashData(utf8Bytes[..bytesWritten], hashBytes);
            return BitConverter.ToUInt32(hashBytes);
        }
        finally
        {
            if (rentedBytes is not null)
            {
                ArrayPool<byte>.Shared.Return(rentedBytes);
            }
        }
    }

    private sealed class RingSnapshot(
        long peerRegistryEpoch,
        long clusterTrackerEpoch,
        HashSet<string> replicaSet,
        IReadOnlyList<string> allReplicas,
        uint[] ringKeys,
        string[] ringValues)
    {
        public long PeerRegistryEpoch { get; } = peerRegistryEpoch;
        public long ClusterTrackerEpoch { get; } = clusterTrackerEpoch;
        public HashSet<string> ReplicaSet { get; } = replicaSet;
        public IReadOnlyList<string> AllReplicas { get; } = allReplicas;
        public uint[] RingKeys { get; } = ringKeys;
        public string[] RingValues { get; } = ringValues;
    }
}