namespace Ama.Enterprise.P2p.Models.Core;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;

/// <summary>
/// Data structure encapsulating a peer's identity and authentication payload during Phase 2 handshake negotiations.
/// </summary>
public readonly record struct PeerHandshakePayload : IEquatable<PeerHandshakePayload>, IExtensibleDistributedPayload
{
    private readonly byte[]? handshakeData;

    /// <summary>
    /// Gets or initializes the peer node identity and endpoint.
    /// </summary>
    public PeerNode Node { get; init; }

    /// <summary>
    /// Gets or initializes the raw authentication handshake bytes (for example, certificate or session token bytes).
    /// </summary>
    public byte[] HandshakeData
    {
        get => handshakeData ?? [];
        init => handshakeData = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>
    /// Gets or initializes unknown JSON properties captured during deserialization.
    /// </summary>
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; init; }

    /// <summary>
    /// Gets or initializes unknown trailing binary elements captured during MessagePack deserialization.
    /// </summary>
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; init; }

    /// <inheritdoc />
    IDictionary<string, JsonElement>? IExtensibleDistributedPayload.JsonExtensionData
    {
        get => JsonExtensionData;
        set => throw new NotSupportedException($"{nameof(PeerHandshakePayload)} is immutable.");
    }

    /// <inheritdoc />
    IList<ReadOnlyMemory<byte>>? IExtensibleDistributedPayload.BinaryExtensionData
    {
        get => BinaryExtensionData;
        set => throw new NotSupportedException($"{nameof(PeerHandshakePayload)} is immutable.");
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerHandshakePayload"/> struct.
    /// </summary>
    /// <param name="node">The peer node identity and endpoint.</param>
    /// <param name="handshakeData">The raw authentication handshake bytes.</param>
    [JsonConstructor]
    public PeerHandshakePayload(PeerNode node, byte[] handshakeData)
    {
        ArgumentNullException.ThrowIfNull(handshakeData);

        Node = node;
        this.handshakeData = handshakeData;
        JsonExtensionData = null;
        BinaryExtensionData = null;
    }

    /// <inheritdoc />
    public bool Equals(PeerHandshakePayload other)
    {
        return Node.Equals(other.Node) &&
               HandshakeData.AsSpan().SequenceEqual(other.HandshakeData);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Node);

        var data = HandshakeData;
        hash.Add(data.Length);
        if (data.Length > 0)
        {
            hash.AddBytes(data);
        }

        return hash.ToHashCode();
    }
}