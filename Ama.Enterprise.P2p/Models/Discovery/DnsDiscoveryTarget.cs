namespace Ama.Enterprise.P2p.Models.Discovery;

using System;
using System.Globalization;
using System.Net;

/// <summary>
/// Represents a DNS hostname or URL and port combination used for peer discovery.
/// </summary>
public readonly record struct DnsDiscoveryTarget : IEquatable<DnsDiscoveryTarget>
{
    /// <summary>
    /// The default target port used when a target string does not specify a port.
    /// </summary>
    public const int DefaultPort = 8081;

    /// <summary>
    /// Gets the normalized DNS hostname or IP address to resolve.
    /// </summary>
    public string Hostname { get; }

    /// <summary>
    /// Gets the target port that the underlying handshaker connects to for resolved IPs.
    /// Ignored when <see cref="UseSrvRecords"/> is <see langword="true"/>.
    /// </summary>
    public int Port { get; }

    /// <summary>
    /// Gets a value indicating whether to query DNS SRV records for this target to discover hostnames and ports dynamically.
    /// </summary>
    public bool UseSrvRecords { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="DnsDiscoveryTarget"/> struct with an explicit port.
    /// </summary>
    /// <param name="hostnameOrUrl">The DNS hostname, IP address, or URL to resolve.</param>
    /// <param name="port">The target port to use for handshaking.</param>
    /// <param name="useSrvRecords">Whether to query DNS SRV records for this target.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="hostnameOrUrl"/> is null, whitespace, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="port"/> is outside the valid port range.</exception>
    public DnsDiscoveryTarget(string hostnameOrUrl, int port, bool useSrvRecords = false)
    {
        ParseCore(hostnameOrUrl, explicitPort: port, defaultPort: port, useSrvRecords, out var resolvedHost, out var resolvedPort);
        Hostname = resolvedHost;
        Port = resolvedPort;
        UseSrvRecords = useSrvRecords;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DnsDiscoveryTarget"/> struct by parsing a URL, <c>host:port</c> string, or bare hostname.
    /// </summary>
    /// <param name="urlOrHostPort">The URL, <c>host:port</c> combination, IP address, or hostname to resolve.</param>
    /// <param name="useSrvRecords">Whether to query DNS SRV records for this target.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="urlOrHostPort"/> is null, whitespace, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when a parsed port is outside the valid port range.</exception>
    public DnsDiscoveryTarget(string urlOrHostPort, bool useSrvRecords = false)
    {
        ParseCore(urlOrHostPort, explicitPort: null, defaultPort: useSrvRecords ? 0 : DefaultPort, useSrvRecords, out var resolvedHost, out var resolvedPort);
        Hostname = resolvedHost;
        Port = resolvedPort;
        UseSrvRecords = useSrvRecords;
    }

    private DnsDiscoveryTarget(string hostname, int port, bool useSrvRecords, bool skipParsing)
    {
        Hostname = hostname;
        Port = port;
        UseSrvRecords = useSrvRecords;
    }

    /// <summary>
    /// Parses a URL, <c>host:port</c> combination, IP address, or bare hostname into a <see cref="DnsDiscoveryTarget"/>.
    /// </summary>
    /// <param name="urlOrHostPort">The URL, <c>host:port</c> string, IP address, or hostname to parse.</param>
    /// <param name="defaultPort">The fallback port used when <paramref name="urlOrHostPort"/> does not specify a port.</param>
    /// <param name="useSrvRecords">Whether to query DNS SRV records for this target.</param>
    /// <returns>A normalized <see cref="DnsDiscoveryTarget"/> instance.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="urlOrHostPort"/> is null, whitespace, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the resolved port is outside the valid port range.</exception>
    public static DnsDiscoveryTarget Parse(string urlOrHostPort, int defaultPort = DefaultPort, bool useSrvRecords = false)
    {
        ParseCore(urlOrHostPort, explicitPort: null, defaultPort: useSrvRecords ? 0 : defaultPort, useSrvRecords, out var resolvedHost, out var resolvedPort);
        return new DnsDiscoveryTarget(resolvedHost, resolvedPort, useSrvRecords, skipParsing: true);
    }

    /// <inheritdoc />
    public bool Equals(DnsDiscoveryTarget other)
    {
        return string.Equals(Hostname, other.Hostname, StringComparison.OrdinalIgnoreCase)
            && Port == other.Port
            && UseSrvRecords == other.UseSrvRecords;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Hostname, StringComparer.OrdinalIgnoreCase);
        hash.Add(Port);
        hash.Add(UseSrvRecords);
        return hash.ToHashCode();
    }

    /// <inheritdoc />
    public override string ToString()
    {
        if (UseSrvRecords)
        {
            return $"{Hostname} (SRV)";
        }

        return Hostname.Contains(':', StringComparison.Ordinal)
            ? $"[{Hostname}]:{Port}"
            : $"{Hostname}:{Port}";
    }

    private static void ParseCore(
        string urlOrHostPort,
        int? explicitPort,
        int defaultPort,
        bool useSrvRecords,
        out string host,
        out int port)
    {
        if (string.IsNullOrWhiteSpace(urlOrHostPort))
        {
            throw new ArgumentException("Hostname or URL cannot be null or whitespace.", nameof(urlOrHostPort));
        }

        var trimmed = urlOrHostPort.Trim();

        if (trimmed.Contains("://", StringComparison.Ordinal))
        {
            if (!Uri.TryCreate(trimmed, UriKind.Absolute, out var uri) || string.IsNullOrWhiteSpace(uri.DnsSafeHost))
            {
                throw new ArgumentException($"Invalid DNS discovery URL: '{urlOrHostPort}'.", nameof(urlOrHostPort));
            }

            host = uri.DnsSafeHost;
            port = explicitPort ?? (uri.Port >= 0 ? uri.Port : defaultPort);
        }
        else if (!trimmed.StartsWith('[') && IPAddress.TryParse(trimmed, out _))
        {
            host = trimmed;
            port = explicitPort ?? defaultPort;
        }
        else
        {
            var slashIndex = trimmed.IndexOf('/');
            var authority = slashIndex >= 0 ? trimmed[..slashIndex] : trimmed;

            if (string.IsNullOrWhiteSpace(authority))
            {
                throw new ArgumentException($"Invalid DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
            }

            if (authority.StartsWith('['))
            {
                var closingBracket = authority.IndexOf(']');
                if (closingBracket <= 1)
                {
                    throw new ArgumentException($"Invalid bracketed host in DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                }

                host = authority[1..closingBracket];
                var remainder = authority[(closingBracket + 1)..];

                if (remainder.Length == 0)
                {
                    port = explicitPort ?? defaultPort;
                }
                else if (remainder[0] == ':' && int.TryParse(remainder[1..], NumberStyles.None, CultureInfo.InvariantCulture, out var parsedBracketedPort))
                {
                    port = explicitPort ?? parsedBracketedPort;
                }
                else
                {
                    throw new ArgumentException($"Invalid port in DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                }
            }
            else
            {
                var firstColon = authority.IndexOf(':');
                var lastColon = authority.LastIndexOf(':');

                if (firstColon < 0)
                {
                    host = authority;
                    port = explicitPort ?? defaultPort;
                }
                else if (firstColon == lastColon && firstColon > 0)
                {
                    host = authority[..firstColon];
                    var portSegment = authority[(firstColon + 1)..];

                    if (string.IsNullOrWhiteSpace(host))
                    {
                        throw new ArgumentException($"Invalid hostname in DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                    }

                    if (!int.TryParse(portSegment, NumberStyles.None, CultureInfo.InvariantCulture, out var parsedPort))
                    {
                        throw new ArgumentException($"Invalid port in DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                    }

                    port = explicitPort ?? parsedPort;
                }
                else
                {
                    throw new ArgumentException($"Invalid DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                }
            }
        }

        if (string.IsNullOrWhiteSpace(host))
        {
            throw new ArgumentException($"Invalid hostname in DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
        }

        var minPort = useSrvRecords ? 0 : 1;
        if (port < minPort || port > 65535)
        {
            throw new ArgumentOutOfRangeException(
                nameof(port),
                port,
                $"Port must be between {minPort} and 65535.");
        }
    }
}