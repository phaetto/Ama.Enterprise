namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;

/// <summary>
/// Represents a retained metadata snapshot for a locally demoted CRDT shard, allowing new consistent-hash ring owners
/// to pull checkpointed document bytes and consistent causal bounds without proactive demotion push storms.
/// </summary>
public readonly record struct DemotedShardHandoffEntryDto(
    string ShardId,
    DottedVersionVector FinalDvv,
    IReadOnlyList<string> DocumentKeys,
    long RecordedAtTicks) : IEquatable<DemotedShardHandoffEntryDto>
{
    /// <inheritdoc />
    public bool Equals(DemotedShardHandoffEntryDto other)
    {
        if (!string.Equals(ShardId, other.ShardId, StringComparison.Ordinal) ||
            RecordedAtTicks != other.RecordedAtTicks ||
            !Equals(FinalDvv, other.FinalDvv))
        {
            return false;
        }

        if (ReferenceEquals(DocumentKeys, other.DocumentKeys))
        {
            return true;
        }

        if (DocumentKeys is null || other.DocumentKeys is null || DocumentKeys.Count != other.DocumentKeys.Count)
        {
            return false;
        }

        for (int i = 0; i < DocumentKeys.Count; i++)
        {
            if (!string.Equals(DocumentKeys[i], other.DocumentKeys[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            ShardId,
            FinalDvv,
            DocumentKeys?.Count ?? 0,
            RecordedAtTicks);
    }
}