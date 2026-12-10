namespace Ama.Enterprise.P2p.Models.Discovery;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Represents a lightweight Phase 1 multicast payload used to advertise a peer's mesh membership and Phase 2 handshake address.
/// </summary>
public sealed record UdpDiscoveryMessage : IExtensibleDistributedPayload
{
    /// <summary>
    /// Gets or sets the target mesh identifier preventing cross-talk across environments.
    /// </summary>
    public string MeshId { get; init; } = string.Empty;

    /// <summary>
    /// Gets or sets the control-plane handshake address advertised by the originating node for Phase 2 handshakes.
    /// </summary>
    public string HandshakeAddress { get; init; } = string.Empty;

    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }
}