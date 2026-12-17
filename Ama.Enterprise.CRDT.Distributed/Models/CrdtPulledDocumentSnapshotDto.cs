namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Represents an individual serialized CRDT document snapshot returned inside a paged shard pull response.
/// </summary>
public sealed record CrdtPulledDocumentSnapshotDto : IEquatable<CrdtPulledDocumentSnapshotDto>, IExtensibleDistributedPayload
{
    private readonly string documentId = string.Empty;
    private readonly string? typeAlias;

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtPulledDocumentSnapshotDto"/> class.
    /// </summary>
    public CrdtPulledDocumentSnapshotDto()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtPulledDocumentSnapshotDto"/> class.
    /// </summary>
    /// <param name="documentId">The logical document identifier.</param>
    /// <param name="typeAlias">The registered document type alias, or <c>null</c> for the system registry document.</param>
    /// <param name="snapshotData">The serialized CRDT document snapshot bytes.</param>
    public CrdtPulledDocumentSnapshotDto(string documentId, string? typeAlias, byte[] snapshotData)
    {
        ArgumentNullException.ThrowIfNull(documentId);
        ArgumentNullException.ThrowIfNull(snapshotData);

        DocumentId = documentId;
        TypeAlias = typeAlias;
        SnapshotData = snapshotData;
    }

    /// <summary>
    /// Gets the logical document identifier.
    /// </summary>
    [JsonPropertyName("d")]
    public string DocumentId
    {
        get => documentId;
        init => documentId = string.IsNullOrEmpty(value) ? string.Empty : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets the registered document type alias, or <c>null</c> for the system registry document.
    /// </summary>
    [JsonPropertyName("t")]
    public string? TypeAlias
    {
        get => typeAlias;
        init => typeAlias = string.IsNullOrEmpty(value) ? value : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets the serialized CRDT document snapshot payload bytes.
    /// </summary>
    [JsonPropertyName("s")]
    public byte[] SnapshotData { get; init; } = Array.Empty<byte>();

    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }

    /// <inheritdoc />
    public bool Equals(CrdtPulledDocumentSnapshotDto? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        var snapshotEqual = ReferenceEquals(SnapshotData, other.SnapshotData) ||
                            (SnapshotData is not null && other.SnapshotData is not null && SnapshotData.SequenceEqual(other.SnapshotData));

        return string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal) &&
               string.Equals(TypeAlias, other.TypeAlias, StringComparison.Ordinal) &&
               snapshotEqual;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(DocumentId, StringComparer.Ordinal);
        hash.Add(TypeAlias, StringComparer.Ordinal);
        hash.Add(SnapshotData?.Length ?? 0);
        return hash.ToHashCode();
    }
}