namespace Ama.Enterprise.P2p.Mqtt.Models;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Lightweight Phase 1 MQTT discovery payload carrying a peer's mesh membership and opaque Phase 2 handshake address.
/// </summary>
public sealed record MqttDiscoveryMessage : IExtensibleDistributedPayload
{
    /// <summary>
    /// Gets the explicit mesh context identifier isolating the targeted topology.
    /// </summary>
    public string MeshId { get; init; } = string.Empty;

    /// <summary>
    /// Gets the globally unique identifier associated with the originating node.
    /// </summary>
    public string ClientId { get; init; } = string.Empty;

    /// <summary>
    /// Gets the control-plane handshake address advertised by the originating node for Phase 2 handshakes.
    /// </summary>
    public string HandshakeAddress { get; init; } = string.Empty;

    /// <summary>
    /// Gets the specific topic intended to capture Phase 1 return ping traces directly.
    /// </summary>
    public string ReplyToTopic { get; init; } = string.Empty;

    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }
}