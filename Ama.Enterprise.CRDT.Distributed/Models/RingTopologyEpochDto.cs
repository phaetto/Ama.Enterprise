namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Captures an immutable snapshot of the peer registry epoch, cluster state tracker epoch,
/// and system registry document mutation version used to skip redundant topology scans in O(1).
/// </summary>
public readonly record struct RingTopologyEpochDto : IEquatable<RingTopologyEpochDto>
{
    /// <summary>
    /// Gets an uninitialized topology epoch snapshot.
    /// </summary>
    public static RingTopologyEpochDto Uninitialized => new(-1, -1, -1);

    /// <summary>
    /// Gets the monotonic topology version stamp from the underlying peer registry, or 0 when no peer registry is configured.
    /// </summary>
    public long PeerTopologyVersion { get; }

    /// <summary>
    /// Gets the monotonic topology version stamp from the cluster state tracker.
    /// </summary>
    public long ClusterTopologyVersion { get; }

    /// <summary>
    /// Gets the monotonic state mutation version of the system document registry.
    /// </summary>
    public long RegistryMutationVersion { get; }

    /// <summary>
    /// Gets a value indicating whether both the peer registry and cluster tracker epochs carry valid cacheable version stamps.
    /// </summary>
    public bool IsRingTopologyValid => PeerTopologyVersion >= 0 && ClusterTopologyVersion > 0;

    /// <summary>
    /// Gets a value indicating whether the system document registry state version stamp is valid.
    /// </summary>
    public bool IsRegistryVersionValid => RegistryMutationVersion > 0;

    /// <summary>
    /// Initializes a new instance of the <see cref="RingTopologyEpochDto"/> struct.
    /// </summary>
    /// <param name="peerTopologyVersion">The monotonic peer registry topology version.</param>
    /// <param name="clusterTopologyVersion">The monotonic cluster state tracker topology version.</param>
    /// <param name="registryMutationVersion">The monotonic system registry mutation version.</param>
    public RingTopologyEpochDto(
        long peerTopologyVersion,
        long clusterTopologyVersion,
        long registryMutationVersion)
    {
        PeerTopologyVersion = peerTopologyVersion;
        ClusterTopologyVersion = clusterTopologyVersion;
        RegistryMutationVersion = registryMutationVersion;
    }

    /// <summary>
    /// Determines whether the consistent-hash ring membership epochs match another epoch snapshot.
    /// </summary>
    /// <param name="other">The other epoch snapshot to compare against.</param>
    /// <returns><see langword="true"/> if both snapshots have valid ring epochs and identical peer and cluster versions; otherwise, <see langword="false"/>.</returns>
    public bool HasSameRingTopology(RingTopologyEpochDto other)
    {
        return IsRingTopologyValid &&
               other.IsRingTopologyValid &&
               PeerTopologyVersion == other.PeerTopologyVersion &&
               ClusterTopologyVersion == other.ClusterTopologyVersion;
    }

    /// <inheritdoc />
    public bool Equals(RingTopologyEpochDto other)
    {
        return PeerTopologyVersion == other.PeerTopologyVersion &&
               ClusterTopologyVersion == other.ClusterTopologyVersion &&
               RegistryMutationVersion == other.RegistryMutationVersion;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(PeerTopologyVersion, ClusterTopologyVersion, RegistryMutationVersion);
    }
}