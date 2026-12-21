namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Represents an eligible remote peer candidate selected for a paged CRDT shard snapshot pull.
/// </summary>
/// <param name="ReplicaId">The logical CRDT replica identifier of the remote peer.</param>
/// <param name="PeerId">The active P2P network peer identifier.</param>
/// <param name="IsDeparting">Indicates whether the remote peer has announced graceful departure.</param>
/// <param name="ActiveLeaseCount">The number of concurrent snapshot pull leases currently assigned to this peer.</param>
/// <param name="VersionMagnitude">The causal version magnitude reported by this peer for the target shard.</param>
public readonly record struct SnapshotPullPeerCandidateDto(
    string ReplicaId,
    PeerId PeerId,
    bool IsDeparting,
    int ActiveLeaseCount,
    long VersionMagnitude) : IEquatable<SnapshotPullPeerCandidateDto>
{
    /// <inheritdoc />
    public bool Equals(SnapshotPullPeerCandidateDto other) =>
        string.Equals(ReplicaId, other.ReplicaId, StringComparison.Ordinal) &&
        PeerId.Equals(other.PeerId) &&
        IsDeparting == other.IsDeparting &&
        ActiveLeaseCount == other.ActiveLeaseCount &&
        VersionMagnitude == other.VersionMagnitude;

    /// <inheritdoc />
    public override int GetHashCode() =>
        HashCode.Combine(
            ReplicaId != null ? StringComparer.Ordinal.GetHashCode(ReplicaId) : 0,
            PeerId,
            IsDeparting,
            ActiveLeaseCount,
            VersionMagnitude);
}