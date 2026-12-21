namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Represents the outcome of extracting incremental delta keys from a CRDT document intent or patch mutation.
/// </summary>
/// <param name="IsDelta">Indicates whether the mutation can be processed incrementally without a full non-delta state version increment.</param>
/// <param name="DeltaKeys">The extracted delta keys affected by the mutation, if any.</param>
public readonly record struct DocumentDeltaExtractionResultDto(
    bool IsDelta,
    IReadOnlyList<string>? DeltaKeys) : IEquatable<DocumentDeltaExtractionResultDto>
{
    /// <inheritdoc />
    public bool Equals(DocumentDeltaExtractionResultDto other)
    {
        if (IsDelta != other.IsDelta)
        {
            return false;
        }

        if (ReferenceEquals(DeltaKeys, other.DeltaKeys))
        {
            return true;
        }

        if (DeltaKeys is null || other.DeltaKeys is null || DeltaKeys.Count != other.DeltaKeys.Count)
        {
            return false;
        }

        for (int i = 0; i < DeltaKeys.Count; i++)
        {
            if (!string.Equals(DeltaKeys[i], other.DeltaKeys[i], StringComparison.Ordinal))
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
        hash.Add(IsDelta);

        if (DeltaKeys is not null)
        {
            hash.Add(DeltaKeys.Count);
            for (int i = 0; i < DeltaKeys.Count; i++)
            {
                hash.Add(DeltaKeys[i], StringComparer.Ordinal);
            }
        }

        return hash.ToHashCode();
    }
}