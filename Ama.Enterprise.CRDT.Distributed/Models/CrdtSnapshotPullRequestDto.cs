namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// P2P RPC request payload sent by a behind or newly promoted replica to pull a bounded page of serialized CRDT document snapshots for a specific shard.
/// </summary>
public sealed record CrdtSnapshotPullRequestDto : IEquatable<CrdtSnapshotPullRequestDto>, IExtensibleDistributedPayload
{
    private readonly string requesterReplicaId = string.Empty;
    private readonly string shardId = string.Empty;

    /// <summary>
    /// Gets the correlation ID used to match the asynchronous P2P network response.
    /// </summary>
    [JsonPropertyName("c")]
    public Guid CorrelationId { get; init; }

    /// <summary>
    /// Gets the replica identifier of the node requesting the snapshot page.
    /// </summary>
    [JsonPropertyName("r")]
    public string RequesterReplicaId
    {
        get => requesterReplicaId;
        init => requesterReplicaId = string.IsNullOrEmpty(value) ? string.Empty : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets the target shard identifier being pulled.
    /// </summary>
    [JsonPropertyName("s")]
    public string ShardId
    {
        get => shardId;
        init => shardId = string.IsNullOrEmpty(value) ? string.Empty : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets an optional explicit filter of composite or logical document identifiers to pull within the shard.
    /// When <c>null</c> or empty, all active (and optionally retained demoted) documents belonging to the shard are paged.
    /// </summary>
    [JsonPropertyName("d")]
    public IList<string>? DocumentIds { get; init; }

    /// <summary>
    /// Gets the zero-based cursor index into the shard's ordered document list from which this page should start.
    /// </summary>
    [JsonPropertyName("pc")]
    public int PageCursor { get; init; }

    /// <summary>
    /// Gets the maximum number of documents to include in the returned page.
    /// </summary>
    [JsonPropertyName("md")]
    public int MaxDocuments { get; init; } = 25;

    /// <summary>
    /// Gets the soft maximum total serialized snapshot byte budget for the returned page.
    /// If the first document at <see cref="PageCursor"/> exceeds this size on its own, it is still returned as a single-document page so paging always progresses.
    /// </summary>
    [JsonPropertyName("mb")]
    public int MaxPayloadBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>
    /// Gets a value indicating whether the responder may serve checkpointed documents from local storage if the shard was recently demoted during a ring rebalance.
    /// </summary>
    [JsonPropertyName("dm")]
    public bool IncludeStoredDemotedDocuments { get; init; } = true;

    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }

    /// <inheritdoc />
    public bool Equals(CrdtSnapshotPullRequestDto? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        var docsEqual = ReferenceEquals(DocumentIds, other.DocumentIds) ||
                        (DocumentIds is not null && other.DocumentIds is not null && DocumentIds.SequenceEqual(other.DocumentIds, StringComparer.Ordinal));

        return CorrelationId.Equals(other.CorrelationId) &&
               string.Equals(RequesterReplicaId, other.RequesterReplicaId, StringComparison.Ordinal) &&
               string.Equals(ShardId, other.ShardId, StringComparison.Ordinal) &&
               docsEqual &&
               PageCursor == other.PageCursor &&
               MaxDocuments == other.MaxDocuments &&
               MaxPayloadBytes == other.MaxPayloadBytes &&
               IncludeStoredDemotedDocuments == other.IncludeStoredDemotedDocuments;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(CorrelationId);
        hash.Add(RequesterReplicaId, StringComparer.Ordinal);
        hash.Add(ShardId, StringComparer.Ordinal);
        hash.Add(DocumentIds?.Count ?? 0);
        hash.Add(PageCursor);
        hash.Add(MaxDocuments);
        hash.Add(MaxPayloadBytes);
        hash.Add(IncludeStoredDemotedDocuments);
        return hash.ToHashCode();
    }
}