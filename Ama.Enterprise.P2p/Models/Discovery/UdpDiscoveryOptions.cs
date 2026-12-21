namespace Ama.Enterprise.P2p.Models.Discovery;

using System;

/// <summary>
/// Configuration options for UDP multicast peer discovery.
/// </summary>
public sealed record UdpDiscoveryOptions
{
    private TimeSpan discoveryInterval = TimeSpan.FromSeconds(30);
    private TimeSpan discoveryTimeout = TimeSpan.FromSeconds(5);
    private string multicastAddress = "239.0.0.1";
    private int maxConcurrentReverseHandshakes = 64;

    /// <summary>
    /// Gets or sets the UDP multicast address.
    /// </summary>
    public string MulticastAddress
    {
        get => multicastAddress;
        set => multicastAddress = string.IsNullOrWhiteSpace(value)
            ? throw new ArgumentException("Multicast address cannot be null or whitespace.", nameof(value))
            : value;
    }

    /// <summary>
    /// Gets or sets the UDP multicast port.
    /// </summary>
    public int MulticastPort { get; set; } = 5000;

    /// <summary>
    /// Gets or sets the interval between active discovery multicast broadcasts.
    /// </summary>
    public TimeSpan DiscoveryInterval
    {
        get => discoveryInterval;
        set => discoveryInterval = value > TimeSpan.Zero
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Discovery interval must be strictly positive.");
    }

    /// <summary>
    /// Gets or sets the timeout for listening to multicast responses.
    /// </summary>
    public TimeSpan DiscoveryTimeout
    {
        get => discoveryTimeout;
        set => discoveryTimeout = value > TimeSpan.Zero
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Discovery timeout must be strictly positive.");
    }

    /// <summary>
    /// Gets or sets the maximum number of concurrent passive reverse handshakes processed at once.
    /// Defaults to 64.
    /// </summary>
    public int MaxConcurrentReverseHandshakes
    {
        get => maxConcurrentReverseHandshakes;
        set => maxConcurrentReverseHandshakes = value > 0
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Max concurrent reverse handshakes must be strictly positive.");
    }
}