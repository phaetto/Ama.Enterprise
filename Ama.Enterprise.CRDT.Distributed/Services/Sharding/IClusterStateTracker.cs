namespace Ama.Enterprise.CRDT.Distributed.Services.Sharding;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Tracks the last known synchronization bounds (Global Dotted Version Vectors mapped by shards) for all connected and recently seen peers.
/// Used to coordinate shard topology rings and aggregate metrics for safe Global Minimum Version Vector (GMVV) journal trimming limits.
/// </summary>
/// <example>
/// <code>
/// var epoch = tracker.TopologyVersion;
/// var trackedPeers = tracker.GetTrackedPeerStates();
/// </code>
/// </example>
public interface IClusterStateTracker
{
    /// <summary>
    /// Gets a monotonically increasing version stamp incremented whenever active replica membership,
    /// <c>PeerId &lt;-&gt; ReplicaId</c> bindings, or tombstone states change.
    /// A return value of <c>0</c> indicates that epoch tracking is not implemented by a custom/mock tracker, disabling epoch caching.
    /// </summary>
    long TopologyVersion => 0;

    /// <summary>
    /// Updates the tracked boundaries matching the extracted global synchronizations.
    /// </summary>
    /// <param name="peerReplicaId">The remote peer node replica identifier.</param>
    /// <param name="peerId">The remote network peer identifier.</param>
    /// <param name="globalState">The most recent bounds broadcasted matching underlying global structural maps natively.</param>
    void UpdatePeerState(string peerReplicaId, string peerId, ShardVersionVectorMap globalState);

    /// <summary>
    /// Retrieves a complete snapshot containing every tracked peer's shard version vector map.
    /// </summary>
    IReadOnlyList<ShardVersionVectorMap> GetClusterStates();

    /// <summary>
    /// Retrieves runtime snapshots of all non-tombstoned tracked remote replicas, including both currently connected replicas
    /// (with their active <see cref="TrackedClusterPeerStateDto.ActiveNetworkPeerId"/>) and temporarily offline replicas
    /// retained within the peer eviction TTL window so Global Minimum Version Vector (GMVV) journal trimming never drops unseen operations.
    /// </summary>
    /// <returns>A read-only list of tracked remote peer states.</returns>
    /// <example>
    /// <code>
    /// foreach (var peer in tracker.GetTrackedPeerStates())
    /// {
    ///     // Include peer.State[shardId] in GMVV calculation
    /// }
    /// </code>
    /// </example>
    IReadOnlyList<TrackedClusterPeerStateDto> GetTrackedPeerStates();

    /// <summary>
    /// Retrieves the last known shard version vector map for a specific remote replica identifier, or null if unknown.
    /// </summary>
    /// <param name="replicaId">The remote replica identifier.</param>
    /// <returns>The tracked shard version vector map for the replica, or null if not tracked.</returns>
    /// <example>
    /// <code>
    /// var peerState = tracker.TryGetPeerState("Replica-2");
    /// </code>
    /// </example>
    ShardVersionVectorMap? TryGetPeerState(string replicaId);

    /// <summary>
    /// Retrieves the list of currently active remote replica identifiers explicitly tracked by the cluster matrix.
    /// Enables dynamic discovery of topological shifts natively.
    /// </summary>
    /// <returns>A read-only list of active replica IDs.</returns>
    IReadOnlyList<string> GetActiveReplicaIds();

    /// <summary>
    /// Retrieves the network Peer ID associated with a given Replica ID.
    /// </summary>
    /// <param name="replicaId">The specific replica identifier.</param>
    /// <returns>The corresponding network Peer ID, or null if not found.</returns>
    string? GetPeerIdByReplicaId(string replicaId);

    /// <summary>
    /// Retrieves the CRDT Replica ID associated with a given network Peer ID natively bridging generic states.
    /// </summary>
    /// <param name="peerId">The specific network peer identifier.</param>
    /// <returns>The corresponding CRDT Replica ID, or null if not found.</returns>
    string? GetReplicaIdByPeerId(string peerId);

    /// <summary>
    /// Safely unmaps a disconnected network peer ID without causing CRDT amnesia. 
    /// The CRDT state remains preserved until the TTL expires allowing for safe offline recovery.
    /// </summary>
    /// <param name="peerId">The remote network peer identifier.</param>
    void RemovePeerByNetworkId(string peerId);

    /// <summary>
    /// Permanently tombstones a replica, tracking its ID so any future incoming messages from it are categorically rejected
    /// enforcing strict cluster continuity and preventing split-brain amnesia anomalies natively.
    /// </summary>
    /// <param name="replicaId">The identifier of the replica to tombstone.</param>
    void TombstoneReplica(string replicaId);

    /// <summary>
    /// Instantly tombstones a peer based on its network ID, typically used during graceful P2P departures.
    /// </summary>
    /// <param name="peerId">The remote network peer identifier.</param>
    /// <returns>The CRDT Replica ID if a mapping existed; otherwise, null.</returns>
    string? TombstonePeerByNetworkId(string peerId);

    /// <summary>
    /// Checks whether the specified replica identifier has been explicitly tombstoned by the cluster.
    /// </summary>
    /// <param name="replicaId">The replica identifier to check.</param>
    /// <returns><c>true</c> if tombstoned; otherwise, <c>false</c>.</returns>
    bool IsReplicaTombstoned(string replicaId);

    /// <summary>
    /// Identifies and tombstones peers that have not updated their state within the specified Time-To-Live (TTL) limit natively avoiding network amnesia edge cases.
    /// </summary>
    /// <param name="ttl">The time-to-live duration determining expiration.</param>
    /// <returns>A list of replica identifiers that were actively tombstoned.</returns>
    IReadOnlyList<string> GetAndTombstoneExpiredPeers(TimeSpan ttl);

    /// <summary>
    /// Purges tombstoned replicas entirely from the memory state matrices once they exceed the assigned cooldown.
    /// Resolves global version vector storage bloat specifically when scaling multi-node networks constantly natively.
    /// </summary>
    /// <param name="cooldown">The required elapsed timespan duration before entirely forgiving an old tombstoned replica trace.</param>
    void CleanupExpiredTombstones(TimeSpan cooldown);

    /// <summary>
    /// Exports the full in-memory tracker state extracting structural maps explicitly preventing node restart amnesia inherently natively.
    /// </summary>
    /// <returns>The generated structured AOT representation.</returns>
    ClusterStateSnapshotDto ExportState();

    /// <summary>
    /// Initializes the tracker state from a previously exported snapshot during startup without notifying observers.
    /// </summary>
    /// <param name="state">The loaded structural state to apply.</param>
    /// <param name="cooldown">The required elapsed timespan duration used to evaluate and purge expired tombstones immediately upon loading.</param>
    void InitializeState(ClusterStateSnapshotDto state, TimeSpan cooldown);
}