namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using Ama.CRDT.Models;

/// <summary>
/// Runtime snapshot of a tracked remote CRDT replica's last known shard version vector state,
/// including its active network peer identifier (when currently connected) or <see langword="null"/>
/// when temporarily offline within the configured peer eviction TTL window.
/// </summary>
public readonly record struct TrackedClusterPeerStateDto : IEquatable<TrackedClusterPeerStateDto>
{
    /// <summary>
    /// Gets the remote CRDT replica identifier.
    /// </summary>
    public string ReplicaId { get; }

    /// <summary>
    /// Gets the active P2P network peer identifier if currently connected, or <see langword="null"/> if temporarily offline.
    /// </summary>
    public string? ActiveNetworkPeerId { get; }

    /// <summary>
    /// Gets a defensive copy of the remote replica's last known shard version vector map.
    /// </summary>
    public ShardVersionVectorMap State { get; }

    /// <summary>
    /// Gets the UTC timestamp when the remote replica last reported state.
    /// </summary>
    public DateTime LastSeen { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="TrackedClusterPeerStateDto"/> struct.
    /// </summary>
    /// <param name="replicaId">The remote CRDT replica identifier.</param>
    /// <param name="activeNetworkPeerId">The active P2P network peer identifier if connected, or <see langword="null"/> if offline.</param>
    /// <param name="state">The remote replica's shard version vector map.</param>
    /// <param name="lastSeen">The UTC timestamp when the replica last reported state.</param>
    public TrackedClusterPeerStateDto(
        string replicaId,
        string? activeNetworkPeerId,
        ShardVersionVectorMap state,
        DateTime lastSeen)
    {
        if (string.IsNullOrWhiteSpace(replicaId))
        {
            throw new ArgumentException("Replica ID cannot be null or whitespace.", nameof(replicaId));
        }

        ArgumentNullException.ThrowIfNull(state);

        ReplicaId = replicaId;
        ActiveNetworkPeerId = activeNetworkPeerId;
        State = state;
        LastSeen = lastSeen;
    }

    /// <inheritdoc />
    public bool Equals(TrackedClusterPeerStateDto other)
    {
        return string.Equals(ReplicaId, other.ReplicaId, StringComparison.Ordinal) &&
               string.Equals(ActiveNetworkPeerId, other.ActiveNetworkPeerId, StringComparison.Ordinal) &&
               LastSeen == other.LastSeen &&
               Equals(State, other.State);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            StringComparer.Ordinal.GetHashCode(ReplicaId ?? string.Empty),
            ActiveNetworkPeerId is null ? 0 : StringComparer.Ordinal.GetHashCode(ActiveNetworkPeerId),
            LastSeen,
            State);
    }
}