namespace Ama.Enterprise.P2p.Models.Core;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;

/// <summary>
/// Represents a known peer node in the P2P mesh network, combining its identity and data-plane endpoint.
/// </summary>
public readonly record struct PeerNode : IEquatable<PeerNode>, IExtensibleDistributedPayload
{
    /// <summary>
    /// Gets the unique identifier of the peer.
    /// </summary>
    public PeerId Id { get; init; }

    /// <summary>
    /// Gets the network endpoint of the peer.
    /// </summary>
    public PeerEndpoint Endpoint { get; init; }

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
        set => throw new NotSupportedException($"{nameof(PeerNode)} is immutable.");
    }

    /// <inheritdoc />
    IList<ReadOnlyMemory<byte>>? IExtensibleDistributedPayload.BinaryExtensionData
    {
        get => BinaryExtensionData;
        set => throw new NotSupportedException($"{nameof(PeerNode)} is immutable.");
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerNode"/> struct.
    /// </summary>
    /// <param name="id">The peer identifier.</param>
    /// <param name="endpoint">The network endpoint.</param>
    [JsonConstructor]
    public PeerNode(PeerId id, PeerEndpoint endpoint)
    {
        Id = id;
        Endpoint = endpoint ?? throw new ArgumentNullException(nameof(endpoint));
        JsonExtensionData = null;
        BinaryExtensionData = null;
    }

    /// <inheritdoc />
    public bool Equals(PeerNode other)
    {
        return Id.Equals(other.Id) && EqualityComparer<PeerEndpoint>.Default.Equals(Endpoint, other.Endpoint);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(Id, Endpoint);
    }
}