namespace Ama.Enterprise.P2p.Models.Core;

using System;
using System.Text.Json.Serialization;
using Ama.Enterprise.P2p.Models.Algorithms;

/// <summary>
/// Defines a protocol envelope that carries mesh routing metadata, protocol version, sender identity, and an application payload.
/// Configured with AOT-friendly JSON polymorphism so transports can serialize and deserialize concrete network messages without reflection.
/// </summary>
/// <example>
/// <code>
/// public sealed record CustomMeshMessage(
///     string MeshId,
///     string ProtocolVersion,
///     Guid MessageId,
///     PeerId SenderId,
///     ReadOnlyMemory&lt;byte&gt; Payload) : IMeshMessage
/// {
///     [JsonExtensionData]
///     public IDictionary&lt;string, JsonElement&gt;? JsonExtensionData { get; set; }
///
///     [JsonIgnore]
///     public IList&lt;ReadOnlyMemory&lt;byte&gt;&gt;? BinaryExtensionData { get; set; }
/// }
/// </code>
/// </example>
[JsonPolymorphic(TypeDiscriminatorPropertyName = "$type", IgnoreUnrecognizedTypeDiscriminators = true, UnknownDerivedTypeHandling = JsonUnknownDerivedTypeHandling.FallBackToBaseType)]
[JsonDerivedType(typeof(GossipMessage), "gossip")]
public interface IMeshMessage : IExtensibleDistributedPayload
{
    /// <summary>
    /// Gets the unique identifier of the target P2P mesh network.
    /// </summary>
    string MeshId { get; }

    /// <summary>
    /// Gets the protocol version of the message used to verify compatibility across transports.
    /// </summary>
    string ProtocolVersion { get; }

    /// <summary>
    /// Gets the stable unique identifier of the message used for tracking and deduplication.
    /// </summary>
    Guid MessageId { get; }

    /// <summary>
    /// Gets the identifier of the peer that created this message.
    /// </summary>
    PeerId SenderId { get; }

    /// <summary>
    /// Gets the serialized application payload bytes carried by this envelope.
    /// </summary>
    ReadOnlyMemory<byte> Payload => ReadOnlyMemory<byte>.Empty;
}