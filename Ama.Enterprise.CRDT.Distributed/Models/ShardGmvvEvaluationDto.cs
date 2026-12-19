namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Represents the evaluated Global Minimum Version Vector (GMVV) bounds for a single CRDT shard
/// across the local replica and all eligible remote peers participating in that shard.
/// </summary>
public readonly record struct ShardGmvvEvaluationDto : IEquatable<ShardGmvvEvaluationDto>
{
    private static readonly IReadOnlyDictionary<string, long> EmptyVector = new Dictionary<string, long>(0, StringComparer.Ordinal);

    /// <summary>
    /// Gets an empty evaluation result indicating that no eligible remote peers participated in the shard GMVV calculation.
    /// </summary>
    public static ShardGmvvEvaluationDto NoEligiblePeers => new(false, EmptyVector);

    /// <summary>
    /// Gets a value indicating whether at least one eligible remote peer participated in calculating <see cref="GlobalMinimumVersionVector"/>.
    /// </summary>
    public bool HasEligiblePeers { get; }

    /// <summary>
    /// Gets the calculated Global Minimum Version Vector mapping replica identifiers to their minimum safe contiguous shard clock.
    /// </summary>
    public IReadOnlyDictionary<string, long> GlobalMinimumVersionVector { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="ShardGmvvEvaluationDto"/> struct.
    /// </summary>
    /// <param name="hasEligiblePeers">Indicates whether at least one eligible remote peer participated in the calculation.</param>
    /// <param name="globalMinimumVersionVector">The calculated Global Minimum Version Vector.</param>
    public ShardGmvvEvaluationDto(
        bool hasEligiblePeers,
        IReadOnlyDictionary<string, long> globalMinimumVersionVector)
    {
        HasEligiblePeers = hasEligiblePeers;
        GlobalMinimumVersionVector = globalMinimumVersionVector ?? EmptyVector;
    }

    /// <inheritdoc />
    public bool Equals(ShardGmvvEvaluationDto other)
    {
        if (HasEligiblePeers != other.HasEligiblePeers)
        {
            return false;
        }

        var left = GlobalMinimumVersionVector ?? EmptyVector;
        var right = other.GlobalMinimumVersionVector ?? EmptyVector;

        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left.Count != right.Count)
        {
            return false;
        }

        foreach (var kvp in left)
        {
            if (!right.TryGetValue(kvp.Key, out var otherValue) || kvp.Value != otherValue)
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var vector = GlobalMinimumVersionVector ?? EmptyVector;
        var hash = new HashCode();
        hash.Add(HasEligiblePeers);
        hash.Add(vector.Count);
        foreach (var kvp in vector)
        {
            hash.Add(StringComparer.Ordinal.GetHashCode(kvp.Key) ^ kvp.Value.GetHashCode());
        }

        return hash.ToHashCode();
    }
}