namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.CRDT.Models;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Message containing a broadcasted CRDT patch.
/// </summary>
public sealed record CrdtPatchMessage(string? ReplicaId, CrdtPatch Patch) : IEquatable<CrdtPatchMessage>, IExtensibleDistributedPayload
{
    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }

    /// <inheritdoc />
    public bool Equals(CrdtPatchMessage? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return string.Equals(ReplicaId, other.ReplicaId, StringComparison.Ordinal) &&
               ArePatchesEqual(Patch, other.Patch);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(ReplicaId, StringComparer.Ordinal);
        if (Patch.Operations is { } operations)
        {
            hash.Add(operations.Count);
            for (int i = 0; i < operations.Count; i++)
            {
                hash.Add(operations[i]);
            }
        }
        else
        {
            hash.Add(-1);
        }

        return hash.ToHashCode();
    }

    private static bool ArePatchesEqual(CrdtPatch left, CrdtPatch right)
    {
        var leftOps = left.Operations;
        var rightOps = right.Operations;

        if (ReferenceEquals(leftOps, rightOps))
        {
            return true;
        }

        if (leftOps is null || rightOps is null || leftOps.Count != rightOps.Count)
        {
            return false;
        }

        for (int i = 0; i < leftOps.Count; i++)
        {
            if (!leftOps[i].Equals(rightOps[i]))
            {
                return false;
            }
        }

        return true;
    }
}