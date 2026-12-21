namespace Ama.Enterprise.P2p.Models.Discovery;

using System;
using System.Globalization;
using Ama.Enterprise.P2p.Models.Core;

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

        return $"{HandshakeAddressParser.FormatHost(Hostname)}:{Port.ToString(CultureInfo.InvariantCulture)}";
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

        var trimmed = urlOrHostPort.AsSpan().Trim();
        if (HandshakeAddressParser.ContainsWhitespaceOrControl(trimmed))
        {
            throw new ArgumentException($"Invalid DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
        }

        var minPort = useSrvRecords ? 0 : 1;
        var authorityMinPort = explicitPort.HasValue ? 0 : minPort;
        var schemeIndex = trimmed.IndexOf("://", StringComparison.Ordinal);

        if (schemeIndex >= 0)
        {
            var schemeSpan = trimmed[..schemeIndex];
            if (!HandshakeAddressParser.IsValidScheme(schemeSpan))
            {
                throw new ArgumentException($"Invalid DNS discovery URL: '{urlOrHostPort}'.", nameof(urlOrHostPort));
            }

            var remainder = trimmed[(schemeIndex + 3)..];
            var suffixIndex = remainder.IndexOfAny('/', '?', '#');
            var authoritySpan = suffixIndex >= 0 ? remainder[..suffixIndex] : remainder;

            if (!HandshakeAddressParser.TryParseAuthority(
                authoritySpan,
                requirePort: false,
                out host,
                out var parsedUrlPort,
                out var isUrlPortRangeError,
                minPort: authorityMinPort,
                normalizeHostToLower: true,
                allowWildcardHost: false))
            {
                if (isUrlPortRangeError && explicitPort is null)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(port),
                        $"Port in DNS discovery target '{urlOrHostPort}' must be between {minPort} and 65535.");
                }

                throw new ArgumentException($"Invalid DNS discovery URL: '{urlOrHostPort}'.", nameof(urlOrHostPort));
            }

            var schemeDefaultPort = HandshakeAddressParser.GetDefaultPortForScheme(schemeSpan);
            port = explicitPort ?? parsedUrlPort ?? schemeDefaultPort ?? defaultPort;
        }
        else if (HandshakeAddressParser.TryParseUnbracketedIpv6Literal(trimmed, out var ipv6Literal))
        {
            host = ipv6Literal;
            port = explicitPort ?? defaultPort;
        }
        else
        {
            var suffixIndex = trimmed.IndexOfAny('/', '?', '#');
            var authoritySpan = suffixIndex >= 0 ? trimmed[..suffixIndex] : trimmed;

            if (!HandshakeAddressParser.TryParseAuthority(
                authoritySpan,
                requirePort: false,
                out host,
                out var parsedPort,
                out var isPortRangeError,
                minPort: authorityMinPort,
                normalizeHostToLower: false,
                allowWildcardHost: false))
            {
                if (isPortRangeError && explicitPort is null)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(port),
                        $"Port in DNS discovery target '{urlOrHostPort}' must be between {minPort} and 65535.");
                }

                throw new ArgumentException($"Invalid DNS discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
            }

            port = explicitPort ?? parsedPort ?? defaultPort;
        }

        if (port < minPort || port > 65535)
        {
            throw new ArgumentOutOfRangeException(
                nameof(port),
                port,
                $"Port must be between {minPort} and 65535.");
        }
    }
}