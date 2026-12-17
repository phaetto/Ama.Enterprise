namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// P2P RPC response payload returning a bounded page of serialized CRDT document snapshots and the authoritative shard version vector for a pulled shard.
/// </summary>
public sealed record CrdtSnapshotPullResponseDto : IEquatable<CrdtSnapshotPullResponseDto>, IExtensibleDistributedPayload
{
    private readonly string responderReplicaId = string.Empty;
    private readonly string shardId = string.Empty;

    /// <summary>
    /// Gets the correlation ID matching the originating snapshot pull request.
    /// </summary>
    [JsonPropertyName("c")]
    public Guid CorrelationId { get; init; }

    /// <summary>
    /// Gets the replica identifier of the responder serving this snapshot page.
    /// </summary>
    [JsonPropertyName("r")]
    public string ResponderReplicaId
    {
        get => responderReplicaId;
        init => responderReplicaId = string.IsNullOrEmpty(value) ? string.Empty : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets the shard identifier covered by this snapshot pull response.
    /// </summary>
    [JsonPropertyName("s")]
    public string ShardId
    {
        get => shardId;
        init => shardId = string.IsNullOrEmpty(value) ? string.Empty : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets the execution status of the snapshot pull request.
    /// </summary>
    [JsonPropertyName("st")]
    public CrdtSnapshotPullStatus Status { get; init; } = CrdtSnapshotPullStatus.Ok;

    /// <summary>
    /// Gets the responder's consistent causal version vector state for the pulled shard.
    /// </summary>
    [JsonPropertyName("cs")]
    public ShardVersionVectorMap? ConsistentShardState { get; init; }

    /// <summary>
    /// Gets the complete ordered list of composite document keys belonging to the shard batch so the receiver can advance its shard DVV barrier once all pages merge.
    /// </summary>
    [JsonPropertyName("sd")]
    public IList<string>? ShardDocumentIds { get; init; }

    /// <summary>
    /// Gets the batch slice of serialized CRDT document snapshots for the requested page.
    /// </summary>
    [JsonPropertyName("d")]
    public IList<CrdtPulledDocumentSnapshotDto> Documents { get; init; } = Array.Empty<CrdtPulledDocumentSnapshotDto>();

    /// <summary>
    /// Gets the cursor index for the next page of documents, or <c>null</c> when all documents for the shard have been returned.
    /// </summary>
    [JsonPropertyName("nc")]
    public int? NextPageCursor { get; init; }

    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }

    /// <inheritdoc />
    public bool Equals(CrdtSnapshotPullResponseDto? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        var shardDocsEqual = ReferenceEquals(ShardDocumentIds, other.ShardDocumentIds) ||
                             (ShardDocumentIds is not null && other.ShardDocumentIds is not null && ShardDocumentIds.SequenceEqual(other.ShardDocumentIds, StringComparer.Ordinal));

        var pulledDocsEqual = ReferenceEquals(Documents, other.Documents) ||
                              (Documents is not null && other.Documents is not null && Documents.SequenceEqual(other.Documents));

        return CorrelationId.Equals(other.CorrelationId) &&
               string.Equals(ResponderReplicaId, other.ResponderReplicaId, StringComparison.Ordinal) &&
               string.Equals(ShardId, other.ShardId, StringComparison.Ordinal) &&
               Status == other.Status &&
               AreShardMapsEqual(ConsistentShardState, other.ConsistentShardState) &&
               shardDocsEqual &&
               pulledDocsEqual &&
               NextPageCursor == other.NextPageCursor;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(CorrelationId);
        hash.Add(ResponderReplicaId, StringComparer.Ordinal);
        hash.Add(ShardId, StringComparer.Ordinal);
        hash.Add(Status);
        hash.Add(ConsistentShardState?.Count ?? 0);
        hash.Add(ShardDocumentIds?.Count ?? 0);
        hash.Add(Documents?.Count ?? 0);
        hash.Add(NextPageCursor);
        return hash.ToHashCode();
    }

    private static bool AreShardMapsEqual(ShardVersionVectorMap? left, ShardVersionVectorMap? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        if (left.Equals(right))
        {
            return true;
        }

        foreach (var kvp in left)
        {
            if (!right.TryGetValue(kvp.Key, out var rightValue) || !Equals(kvp.Value, rightValue))
            {
                return false;
            }
        }

        return true;
    }
}