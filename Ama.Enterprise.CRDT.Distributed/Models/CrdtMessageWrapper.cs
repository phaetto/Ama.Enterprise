namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Envelope wrapper for generic CRDT messages sent over the P2P gossip network.
/// </summary>
public sealed record CrdtMessageWrapper(
    string? DocumentId,
    string? MessageType,
    byte[]? Payload,
    string SenderReplicaId,
    string? DocumentTypeAlias = null,
    string? ScopeId = null) : IEquatable<CrdtMessageWrapper>, IExtensibleDistributedPayload
{
    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }

    /// <inheritdoc />
    public bool Equals(CrdtMessageWrapper? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal) &&
               string.Equals(MessageType, other.MessageType, StringComparison.Ordinal) &&
               ArePayloadsEqual(Payload, other.Payload) &&
               string.Equals(SenderReplicaId, other.SenderReplicaId, StringComparison.Ordinal) &&
               string.Equals(DocumentTypeAlias, other.DocumentTypeAlias, StringComparison.Ordinal) &&
               string.Equals(ScopeId, other.ScopeId, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(DocumentId, StringComparer.Ordinal);
        hash.Add(MessageType, StringComparer.Ordinal);
        if (Payload is not null)
        {
            hash.Add(Payload.Length);
            hash.AddBytes(Payload);
        }
        else
        {
            hash.Add(-1);
        }

        hash.Add(SenderReplicaId, StringComparer.Ordinal);
        hash.Add(DocumentTypeAlias, StringComparer.Ordinal);
        hash.Add(ScopeId, StringComparer.Ordinal);
        return hash.ToHashCode();
    }

    private static bool ArePayloadsEqual(byte[]? left, byte[]? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null)
        {
            return false;
        }

        return left.AsSpan().SequenceEqual(right);
    }
}