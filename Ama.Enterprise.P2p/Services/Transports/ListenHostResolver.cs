namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Resolves configured transport listener host strings (IP literals, <c>localhost</c>, or DNS hostnames) to bindable <see cref="IPAddress"/> instances.
/// </summary>
internal static class ListenHostResolver
{
    /// <summary>
    /// Resolves a non-wildcard listener host string to an <see cref="IPAddress"/> suitable for socket binding.
    /// </summary>
    /// <param name="listenHost">The configured listen host (IPv4/IPv6 literal, <c>localhost</c>, or DNS hostname).</param>
    /// <param name="cancellationToken">Token used to cancel asynchronous DNS resolution.</param>
    /// <returns>The resolved <see cref="IPAddress"/>.</returns>
    public static async ValueTask<IPAddress> ResolveListenAddressAsync(string listenHost, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(listenHost);

        var normalized = listenHost.Trim();
        if (normalized.Length >= 2 && normalized[0] == '[' && normalized[^1] == ']')
        {
            normalized = normalized[1..^1];
        }

        if (IPAddress.TryParse(normalized, out var literalAddress))
        {
            return literalAddress;
        }

        var isLocalhost = string.Equals(normalized, "localhost", StringComparison.OrdinalIgnoreCase);

        try
        {
            var addresses = await Dns.GetHostAddressesAsync(normalized, cancellationToken).ConfigureAwait(false);
            if (addresses.Length == 0)
            {
                if (isLocalhost)
                {
                    return IPAddress.Loopback;
                }

                throw new SocketException((int)SocketError.HostNotFound);
            }

            for (int i = 0; i < addresses.Length; i++)
            {
                var candidate = addresses[i];
                if (candidate.AddressFamily == AddressFamily.InterNetwork)
                {
                    return candidate;
                }
            }

            var fallback = addresses[0];
            return fallback.IsIPv4MappedToIPv6 ? fallback.MapToIPv4() : fallback;
        }
        catch (SocketException) when (isLocalhost)
        {
            return IPAddress.Loopback;
        }
    }
}