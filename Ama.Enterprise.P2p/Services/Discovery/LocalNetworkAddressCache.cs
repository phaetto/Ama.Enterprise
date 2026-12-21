namespace Ama.Enterprise.P2p.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Threading;

/// <summary>
/// Caches local network interface unicast IP addresses with a monotonic TTL to detect self-originated multicast traffic without per-packet OS enumeration.
/// </summary>
internal static class LocalNetworkAddressCache
{
    private static readonly long CacheTtlTimestampTicks = (long)(30.0 * Stopwatch.Frequency);
    private static Snapshot? currentSnapshot;

    /// <summary>
    /// Determines whether the specified <see cref="IPAddress"/> belongs to a local loopback, wildcard, or network interface on this machine.
    /// </summary>
    /// <param name="address">The address to evaluate.</param>
    /// <returns><see langword="true"/> if the address belongs to the local host; otherwise, <see langword="false"/>.</returns>
    public static bool IsLocalAddress(IPAddress? address)
    {
        if (address is null)
        {
            return false;
        }

        var normalized = NormalizeIpAddress(address);
        if (IPAddress.IsLoopback(normalized) ||
            normalized.Equals(IPAddress.Any) ||
            normalized.Equals(IPAddress.IPv6Any))
        {
            return true;
        }

        var now = Stopwatch.GetTimestamp();
        var snapshot = Volatile.Read(ref currentSnapshot);
        if (snapshot is null || (now - snapshot.CreatedTimestamp) >= CacheTtlTimestampTicks)
        {
            snapshot = RefreshSnapshot(now);
        }

        return snapshot.Addresses.Contains(normalized);
    }

    private static Snapshot RefreshSnapshot(long timestamp)
    {
        var addresses = new HashSet<IPAddress>();

        try
        {
            var interfaces = NetworkInterface.GetAllNetworkInterfaces();
            for (int i = 0; i < interfaces.Length; i++)
            {
                IPInterfaceProperties properties;
                try
                {
                    properties = interfaces[i].GetIPProperties();
                }
                catch (NetworkInformationException)
                {
                    continue;
                }

                var unicastAddresses = properties.UnicastAddresses;
                for (int j = 0; j < unicastAddresses.Count; j++)
                {
                    var unicast = unicastAddresses[j].Address;
                    if (unicast is not null)
                    {
                        addresses.Add(NormalizeIpAddress(unicast));
                    }
                }
            }
        }
        catch (Exception ex) when (ex is NetworkInformationException or PlatformNotSupportedException)
        {
            try
            {
                var hostAddresses = Dns.GetHostAddresses(Dns.GetHostName());
                for (int i = 0; i < hostAddresses.Length; i++)
                {
                    addresses.Add(NormalizeIpAddress(hostAddresses[i]));
                }
            }
            catch (SocketException)
            {
            }
        }

        var updated = new Snapshot(addresses, timestamp);
        Volatile.Write(ref currentSnapshot, updated);
        return updated;
    }

    private static IPAddress NormalizeIpAddress(IPAddress address)
    {
        if (address.IsIPv4MappedToIPv6)
        {
            return address.MapToIPv4();
        }

        if (address.AddressFamily == AddressFamily.InterNetworkV6 && address.ScopeId != 0)
        {
            Span<byte> bytes = stackalloc byte[16];
            if (address.TryWriteBytes(bytes, out _))
            {
                return new IPAddress(bytes);
            }
        }

        return address;
    }

    private sealed class Snapshot(HashSet<IPAddress> addresses, long createdTimestamp)
    {
        public HashSet<IPAddress> Addresses { get; } = addresses;

        public long CreatedTimestamp { get; } = createdTimestamp;
    }
}