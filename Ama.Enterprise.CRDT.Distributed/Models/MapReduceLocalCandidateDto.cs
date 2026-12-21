namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Represents a CRDT document candidate assigned for local Map/Reduce evaluation on the current replica.
/// </summary>
/// <typeparam name="TState">The CRDT document state type.</typeparam>
/// <param name="DocumentId">The raw document identifier.</param>
/// <param name="ShardId">The resolved shard identifier for the document.</param>
/// <param name="LiveDocument">The already-promoted in-memory document handle, if currently resident.</param>
public readonly record struct MapReduceLocalCandidateDto<TState>(
    string DocumentId,
    string ShardId,
    IDistributedCrdtDocument<TState>? LiveDocument) : IEquatable<MapReduceLocalCandidateDto<TState>>
    where TState : class, new()
{
    /// <inheritdoc />
    public bool Equals(MapReduceLocalCandidateDto<TState> other)
    {
        return string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal) &&
               string.Equals(ShardId, other.ShardId, StringComparison.Ordinal) &&
               ReferenceEquals(LiveDocument, other.LiveDocument);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(DocumentId, StringComparer.Ordinal);
        hash.Add(ShardId, StringComparer.Ordinal);
        if (LiveDocument is not null)
        {
            hash.Add(System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(LiveDocument));
        }

        return hash.ToHashCode();
    }
}