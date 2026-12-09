namespace Ama.Enterprise.P2p.AspNetCore.Models;

using System;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Represents a remote peer endpoint reachable over ASP.NET Core HTTP or HTTPS.
/// </summary>
public sealed record AspNetCorePeerEndpoint : PeerEndpoint, IEquatable<AspNetCorePeerEndpoint>
{
    /// <summary>
    /// Gets the routable hostname or IP address of the remote peer.
    /// </summary>
    public string Host { get; init; }

    /// <summary>
    /// Gets the destination port of the remote peer.
    /// </summary>
    public int Port { get; init; }

    /// <summary>
    /// Initializes a new instance of the <see cref="AspNetCorePeerEndpoint"/> class.
    /// </summary>
    /// <param name="host">The routable hostname or IP address of the remote peer.</param>
    /// <param name="port">The destination port of the remote peer.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="host"/> is null, empty, or whitespace.</exception>
    public AspNetCorePeerEndpoint(string host, int port)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new ArgumentException("Host cannot be null or empty.", nameof(host));
        }

        Host = host;
        Port = port;
    }

    /// <inheritdoc />
    public bool Equals(AspNetCorePeerEndpoint? other)
    {
        if (other is null) return false;
        return string.Equals(Host, other.Host, StringComparison.OrdinalIgnoreCase) && Port == other.Port;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(StringComparer.OrdinalIgnoreCase.GetHashCode(Host), Port);
    }
}