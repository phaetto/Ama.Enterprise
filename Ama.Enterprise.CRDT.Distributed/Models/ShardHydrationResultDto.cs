namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Represents the outcome of an on-demand local shard hydration check during a Map/Reduce execution pass.
/// </summary>
/// <param name="IsHydrated">Indicates whether the target shard is hydrated locally or requires no remote pull.</param>
/// <param name="TrackedPeersSnapshot">The reusable snapshot of tracked cluster peer states for subsequent shard checks in the same batch.</param>
public readonly record struct ShardHydrationResultDto(
    bool IsHydrated,
    IReadOnlyList<TrackedClusterPeerStateDto>? TrackedPeersSnapshot) : IEquatable<ShardHydrationResultDto>
{
    /// <inheritdoc />
    public bool Equals(ShardHydrationResultDto other)
    {
        if (IsHydrated != other.IsHydrated)
        {
            return false;
        }

        if (ReferenceEquals(TrackedPeersSnapshot, other.TrackedPeersSnapshot))
        {
            return true;
        }

        if (TrackedPeersSnapshot is null ||
            other.TrackedPeersSnapshot is null ||
            TrackedPeersSnapshot.Count != other.TrackedPeersSnapshot.Count)
        {
            return false;
        }

        for (var i = 0; i < TrackedPeersSnapshot.Count; i++)
        {
            if (!TrackedPeersSnapshot[i].Equals(other.TrackedPeersSnapshot[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(IsHydrated);

        if (TrackedPeersSnapshot is not null)
        {
            for (var i = 0; i < TrackedPeersSnapshot.Count; i++)
            {
                hash.Add(TrackedPeersSnapshot[i]);
            }
        }

        return hash.ToHashCode();
    }
}