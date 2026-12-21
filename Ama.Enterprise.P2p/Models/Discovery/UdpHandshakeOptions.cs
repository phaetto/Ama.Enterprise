namespace Ama.Enterprise.P2p.Models.Discovery;

using System;

/// <summary>
/// Configuration options for the isolated unicast UDP handshaker.
/// </summary>
public sealed record UdpHandshakeOptions
{
    private TimeSpan handshakeTimeout = TimeSpan.FromSeconds(5);
    private int maxConcurrentHandshakes = 64;

    /// <summary>
    /// Gets or sets the local UDP port to listen for incoming handshake requests.
    /// </summary>
    public int ListenPort { get; set; } = 8081;

    /// <summary>
    /// Gets or sets an optional hostname or IP address advertised in <see cref="Services.Discovery.UdpPeerHandshaker.LocalHandshakeAddress"/>.
    /// When <see langword="null"/> or whitespace, <c>0.0.0.0</c> is advertised so LAN/multicast peers can substitute the observed packet source IP.
    /// </summary>
    public string? AdvertisedHost { get; set; }

    /// <summary>
    /// Gets or sets the timeout for individual node handshake attempts.
    /// </summary>
    public TimeSpan HandshakeTimeout
    {
        get => handshakeTimeout;
        set => handshakeTimeout = value > TimeSpan.Zero
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Handshake timeout must be strictly positive.");
    }

    /// <summary>
    /// Gets or sets the maximum number of inbound UDP handshake requests processed concurrently.
    /// Defaults to 64.
    /// </summary>
    public int MaxConcurrentHandshakes
    {
        get => maxConcurrentHandshakes;
        set => maxConcurrentHandshakes = value > 0
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Max concurrent handshakes must be strictly positive.");
    }
}