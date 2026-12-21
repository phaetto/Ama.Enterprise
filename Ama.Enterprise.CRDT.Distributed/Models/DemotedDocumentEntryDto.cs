namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Pairs a composite registry key with an active distributed CRDT document instance scheduled for shard demotion.
/// </summary>
/// <param name="CompositeKey">The composite registry key (<c>typeAlias:documentId</c>) identifying the document.</param>
/// <param name="Document">The distributed CRDT document instance being demoted from active memory.</param>
public readonly record struct DemotedDocumentEntryDto(
    string CompositeKey,
    IDistributedCrdtDocument Document) : IEquatable<DemotedDocumentEntryDto>
{
    /// <inheritdoc />
    public bool Equals(DemotedDocumentEntryDto other) =>
        string.Equals(CompositeKey, other.CompositeKey, StringComparison.Ordinal) &&
        ReferenceEquals(Document, other.Document);

    /// <inheritdoc />
    public override int GetHashCode() =>
        HashCode.Combine(
            CompositeKey is not null ? StringComparer.Ordinal.GetHashCode(CompositeKey) : 0,
            Document);
}