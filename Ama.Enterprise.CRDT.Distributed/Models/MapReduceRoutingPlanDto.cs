namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Represents the computed local and remote execution batches and failover replica mappings for a distributed Map/Reduce job.
/// </summary>
/// <typeparam name="TState">The CRDT document state type.</typeparam>
/// <param name="TotalDocumentsTargeted">The total number of distinct non-deleted documents targeted by the job scope.</param>
/// <param name="LocalDocumentBatch">The documents scheduled for evaluation on the local replica.</param>
/// <param name="RemoteBatchesByReplicaId">The document identifier batches grouped by target remote replica identifier.</param>
/// <param name="DocumentCandidateReplicas">The ordered candidate replicas per document identifier used for automatic failover.</param>
/// <param name="UnreachableDocumentIds">The document identifiers for which no active local or remote replica could be resolved.</param>
public readonly record struct MapReduceRoutingPlanDto<TState>(
    int TotalDocumentsTargeted,
    IList<MapReduceLocalCandidateDto<TState>> LocalDocumentBatch,
    IDictionary<string, IList<string>> RemoteBatchesByReplicaId,
    IDictionary<string, IReadOnlyList<string>> DocumentCandidateReplicas,
    IList<string> UnreachableDocumentIds) : IEquatable<MapReduceRoutingPlanDto<TState>>
    where TState : class, new()
{
    /// <inheritdoc />
    public bool Equals(MapReduceRoutingPlanDto<TState> other)
    {
        if (TotalDocumentsTargeted != other.TotalDocumentsTargeted)
        {
            return false;
        }

        if (!AreListsEqual(LocalDocumentBatch, other.LocalDocumentBatch) ||
            !AreStringListsEqual(UnreachableDocumentIds, other.UnreachableDocumentIds) ||
            !AreMutableBatchMapsEqual(RemoteBatchesByReplicaId, other.RemoteBatchesByReplicaId) ||
            !AreReadOnlyBatchMapsEqual(DocumentCandidateReplicas, other.DocumentCandidateReplicas))
        {
            return false;
        }

        return true;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(TotalDocumentsTargeted);
        hash.Add(LocalDocumentBatch?.Count ?? 0);
        hash.Add(RemoteBatchesByReplicaId?.Count ?? 0);
        hash.Add(DocumentCandidateReplicas?.Count ?? 0);
        hash.Add(UnreachableDocumentIds?.Count ?? 0);

        if (LocalDocumentBatch is not null)
        {
            for (var i = 0; i < LocalDocumentBatch.Count; i++)
            {
                hash.Add(LocalDocumentBatch[i]);
            }
        }

        if (UnreachableDocumentIds is not null)
        {
            for (var i = 0; i < UnreachableDocumentIds.Count; i++)
            {
                hash.Add(UnreachableDocumentIds[i], StringComparer.Ordinal);
            }
        }

        return hash.ToHashCode();
    }

    private static bool AreListsEqual(
        IList<MapReduceLocalCandidateDto<TState>>? left,
        IList<MapReduceLocalCandidateDto<TState>>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        for (var i = 0; i < left.Count; i++)
        {
            if (!left[i].Equals(right[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static bool AreStringListsEqual(IList<string>? left, IList<string>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        for (var i = 0; i < left.Count; i++)
        {
            if (!string.Equals(left[i], right[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private static bool AreReadOnlyStringListsEqual(IReadOnlyList<string>? left, IReadOnlyList<string>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        for (var i = 0; i < left.Count; i++)
        {
            if (!string.Equals(left[i], right[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private static bool AreMutableBatchMapsEqual(
        IDictionary<string, IList<string>>? left,
        IDictionary<string, IList<string>>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        foreach (var kvp in left)
        {
            if (!right.TryGetValue(kvp.Key, out var rightList) || !AreStringListsEqual(kvp.Value, rightList))
            {
                return false;
            }
        }

        return true;
    }

    private static bool AreReadOnlyBatchMapsEqual(
        IDictionary<string, IReadOnlyList<string>>? left,
        IDictionary<string, IReadOnlyList<string>>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        foreach (var kvp in left)
        {
            if (!right.TryGetValue(kvp.Key, out var rightList) || !AreReadOnlyStringListsEqual(kvp.Value, rightList))
            {
                return false;
            }
        }

        return true;
    }
}