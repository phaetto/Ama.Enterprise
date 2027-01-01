namespace Ama.Enterprise.P2p.Models.Transports;

using System;

/// <summary>
/// Configuration options explicitly bound for configuring active UDP datagram connectivity.
/// </summary>
public sealed class UdpTransportOptions : IEquatable<UdpTransportOptions>
{
    /// <summary>
    /// Gets or sets the target listening hostname or IP address mapping.
    /// Explicitly supports '+' to bind across all available local interfaces natively.
    /// </summary>
    public string ListenHost { get; set; } = "+";

    /// <summary>
    /// Gets or sets the local listening port bounding incoming decentralized P2P payload allocations.
    /// Specify <c>0</c> to bind an OS-assigned ephemeral port.
    /// </summary>
    public int ListenPort { get; set; } = 0;

    /// <summary>
    /// Gets or sets the timeout applied to outbound UDP datagram send operations before evicting an unreachable peer.
    /// Defaults to 5 seconds.
    /// </summary>
    public TimeSpan SendTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the maximum number of inbound UDP datagrams processed concurrently.
    /// Defaults to 256.
    /// </summary>
    public int MaxConcurrentDatagrams { get; set; } = 256;

    /// <inheritdoc />
    public bool Equals(UdpTransportOptions? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;

        return ListenHost == other.ListenHost &&
               ListenPort == other.ListenPort &&
               SendTimeout.Equals(other.SendTimeout) &&
               MaxConcurrentDatagrams == other.MaxConcurrentDatagrams;
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as UdpTransportOptions);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(ListenHost, ListenPort, SendTimeout, MaxConcurrentDatagrams);
}