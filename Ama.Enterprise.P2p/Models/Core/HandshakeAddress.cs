namespace Ama.Enterprise.P2p.Models.Core;

using System;
using System.Net;

/// <summary>
/// Represents a normalized control-plane address used during Phase 2 peer handshaking.
/// Supports full URI locators (such as <c>udp://10.0.0.5:9001</c>, <c>https://node-a.example.com:8443/prefix</c>,
/// and <c>mqtt://peer-1</c>) as well as bare <c>host:port</c> and <c>[ipv6]:port</c> locators.
/// </summary>
public readonly record struct HandshakeAddress : IEquatable<HandshakeAddress>
{
    private readonly string? value;

    /// <summary>
    /// Initializes a new instance of the <see cref="HandshakeAddress"/> struct from a raw address string.
    /// </summary>
    /// <param name="value">The control-plane handshake address string to parse and normalize.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="value"/> is null, empty, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when an explicit port is outside the valid range (1-65535).</exception>
    public HandshakeAddress(string value)
    {
        this.value = HandshakeAddressParser.ParseHandshakeAddress(value, nameof(value));
    }

    private HandshakeAddress(string normalizedValue, bool skipValidation)
    {
        this.value = normalizedValue;
    }

    /// <summary>
    /// Gets the normalized control-plane address string, or <see cref="string.Empty"/> when empty.
    /// </summary>
    public string Value => value ?? string.Empty;

    /// <summary>
    /// Gets a value indicating whether this handshake address is empty.
    /// </summary>
    public bool IsEmpty => string.IsNullOrEmpty(value);

    /// <summary>
    /// Gets a value indicating whether this address includes an explicit URI scheme (for example, <c>udp</c>, <c>https</c>, or <c>mqtt</c>).
    /// </summary>
    public bool HasScheme => !IsEmpty && Value.Contains("://", StringComparison.Ordinal);

    /// <summary>
    /// Gets the normalized lowercase URI scheme if present; otherwise, <see langword="null"/>.
    /// </summary>
    public string? Scheme
    {
        get
        {
            if (IsEmpty)
            {
                return null;
            }

            var schemeIndex = Value.IndexOf("://", StringComparison.Ordinal);
            return schemeIndex > 0 ? Value[..schemeIndex] : null;
        }
    }

    /// <summary>
    /// Parses and normalizes a raw handshake address string.
    /// </summary>
    /// <param name="value">The address string to parse.</param>
    /// <returns>A normalized <see cref="HandshakeAddress"/> instance.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="value"/> is null, empty, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when an explicit port is outside the valid range (1-65535).</exception>
    public static HandshakeAddress Parse(string value)
    {
        return new HandshakeAddress(HandshakeAddressParser.ParseHandshakeAddress(value, nameof(value)), skipValidation: true);
    }

    /// <summary>
    /// Attempts to parse and normalize a raw handshake address string.
    /// </summary>
    /// <param name="value">The address string to parse.</param>
    /// <param name="address">When this method returns <see langword="true"/>, contains the parsed <see cref="HandshakeAddress"/>.</param>
    /// <returns><see langword="true"/> if parsing succeeded; otherwise, <see langword="false"/>.</returns>
    public static bool TryParse(string? value, out HandshakeAddress address)
    {
        if (HandshakeAddressParser.TryParseHandshakeAddress(value, out var normalized, out _, out _))
        {
            address = new HandshakeAddress(normalized, skipValidation: true);
            return true;
        }

        address = default;
        return false;
    }

    /// <summary>
    /// Creates a <see cref="HandshakeAddress"/> from a host, port, optional scheme, and optional path.
    /// </summary>
    /// <param name="host">The hostname or IP address (IPv6 addresses may be bracketed or unbracketed).</param>
    /// <param name="port">The port number in the range 1-65535.</param>
    /// <param name="scheme">Optional URI scheme (for example, <c>udp</c>, <c>http</c>, or <c>https</c>).</param>
    /// <param name="path">Optional URI path (only allowed when <paramref name="scheme"/> is provided).</param>
    /// <returns>A normalized <see cref="HandshakeAddress"/> instance.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="host"/>, <paramref name="scheme"/>, or <paramref name="path"/> is invalid.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="port"/> is outside 1-65535.</exception>
    public static HandshakeAddress FromHostPort(string host, int port, string? scheme = null, string? path = null)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new ArgumentException("Host cannot be null or whitespace.", nameof(host));
        }

        if (port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(port), port, "Port must be between 1 and 65535.");
        }

        var trimmedHost = host.Trim();
        if (trimmedHost.StartsWith('[') && trimmedHost.EndsWith(']') && trimmedHost.Length > 2)
        {
            trimmedHost = trimmedHost[1..^1];
        }

        var formattedHost = HandshakeAddressParser.FormatHost(trimmedHost.ToLowerInvariant());

        if (string.IsNullOrWhiteSpace(scheme))
        {
            if (!string.IsNullOrWhiteSpace(path))
            {
                throw new ArgumentException("A path cannot be specified without a URI scheme.", nameof(path));
            }

            return Parse($"{formattedHost}:{port}");
        }

        var normalizedPath = HandshakeAddressParser.NormalizePathInput(path);
        return Parse($"{scheme.Trim()}://{formattedHost}:{port}{normalizedPath}");
    }

    /// <summary>
    /// Creates a <see cref="HandshakeAddress"/> from an <see cref="IPEndPoint"/>, optional scheme, and optional path.
    /// </summary>
    /// <param name="endPoint">The IP endpoint.</param>
    /// <param name="scheme">Optional URI scheme (for example, <c>udp</c>, <c>http</c>, or <c>https</c>).</param>
    /// <param name="path">Optional URI path (only allowed when <paramref name="scheme"/> is provided).</param>
    /// <returns>A normalized <see cref="HandshakeAddress"/> instance.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="endPoint"/> is null.</exception>
    public static HandshakeAddress FromEndPoint(IPEndPoint endPoint, string? scheme = null, string? path = null)
    {
        ArgumentNullException.ThrowIfNull(endPoint);

        var ip = endPoint.Address.IsIPv4MappedToIPv6
            ? endPoint.Address.MapToIPv4()
            : endPoint.Address;

        return FromHostPort(ip.ToString(), endPoint.Port, scheme, path);
    }

    /// <summary>
    /// Creates a <see cref="HandshakeAddress"/> from an explicit scheme and opaque target identifier (for example, <c>mqtt</c> and a client ID).
    /// </summary>
    /// <param name="scheme">The URI scheme.</param>
    /// <param name="target">The non-empty target locator.</param>
    /// <returns>A normalized <see cref="HandshakeAddress"/> instance.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="scheme"/> or <paramref name="target"/> is null, empty, or invalid.</exception>
    public static HandshakeAddress FromSchemeAndTarget(string scheme, string target)
    {
        if (string.IsNullOrWhiteSpace(scheme))
        {
            throw new ArgumentException("Scheme cannot be null or whitespace.", nameof(scheme));
        }

        if (string.IsNullOrWhiteSpace(target))
        {
            throw new ArgumentException("Target cannot be null or whitespace.", nameof(target));
        }

        return Parse($"{scheme.Trim()}://{target.Trim()}");
    }

    /// <summary>
    /// Attempts to create an absolute <see cref="Uri"/> from this handshake address.
    /// </summary>
    /// <param name="uri">When this method returns <see langword="true"/>, contains the parsed <see cref="Uri"/>.</param>
    /// <returns><see langword="true"/> if this address has a scheme and can be represented as an absolute URI; otherwise, <see langword="false"/>.</returns>
    public bool TryGetUri(out Uri? uri)
    {
        if (!HasScheme)
        {
            uri = null;
            return false;
        }

        return Uri.TryCreate(Value, UriKind.Absolute, out uri);
    }

    /// <summary>
    /// Attempts to extract the opaque target component for a specific URI scheme (for example, extracting <c>peer-1</c> from <c>mqtt://peer-1</c>).
    /// </summary>
    /// <param name="expectedScheme">The expected URI scheme (case-insensitive).</param>
    /// <param name="target">When this method returns <see langword="true"/>, contains the substring following <c>{scheme}://</c>.</param>
    /// <returns><see langword="true"/> if the address matches <paramref name="expectedScheme"/> and has a non-empty target; otherwise, <see langword="false"/>.</returns>
    public bool TryGetSchemeTarget(string expectedScheme, out string target)
    {
        if (string.IsNullOrWhiteSpace(expectedScheme) || IsEmpty)
        {
            target = string.Empty;
            return false;
        }

        var schemeIndex = Value.IndexOf("://", StringComparison.Ordinal);
        if (schemeIndex <= 0)
        {
            target = string.Empty;
            return false;
        }

        var currentScheme = Value.AsSpan(0, schemeIndex);
        if (!currentScheme.Equals(expectedScheme.AsSpan().Trim(), StringComparison.OrdinalIgnoreCase))
        {
            target = string.Empty;
            return false;
        }

        var extracted = Value[(schemeIndex + 3)..];
        if (string.IsNullOrEmpty(extracted))
        {
            target = string.Empty;
            return false;
        }

        target = extracted;
        return true;
    }

    /// <summary>
    /// Attempts to extract the unbracketed host and port from a host/port URI or bare <c>host:port</c> address.
    /// </summary>
    /// <param name="host">When this method returns <see langword="true"/>, contains the hostname or unbracketed IP address.</param>
    /// <param name="port">When this method returns <see langword="true"/>, contains the resolved port in the range 1-65535.</param>
    /// <param name="defaultPort">Optional fallback port used when the address has no explicit port and no well-known scheme default.</param>
    /// <returns><see langword="true"/> if a valid host and port were extracted; otherwise, <see langword="false"/>.</returns>
    public bool TryGetHostAndPort(out string host, out int port, int defaultPort = 0)
    {
        return HandshakeAddressParser.TryExtractHostAndPort(Value, defaultPort, out host, out port);
    }

    /// <summary>
    /// Attempts to extract the URI path component from this handshake address.
    /// </summary>
    /// <param name="path">When this method returns <see langword="true"/>, contains the path (or <see cref="string.Empty"/> if none).</param>
    /// <returns><see langword="true"/> if this address is non-empty; otherwise, <see langword="false"/>.</returns>
    public bool TryGetPath(out string path)
    {
        return HandshakeAddressParser.TryExtractPath(Value, out path);
    }

    /// <summary>
    /// Determines whether this address specifies a wildcard host (<c>0.0.0.0</c>, <c>::</c>, or <c>*</c>)
    /// that should be replaced with an observed remote IP address during LAN/multicast discovery.
    /// </summary>
    /// <returns><see langword="true"/> if the host is a wildcard address; otherwise, <see langword="false"/>.</returns>
    public bool HasWildcardHost()
    {
        return HandshakeAddressParser.HasWildcardHost(Value);
    }

    /// <summary>
    /// Returns a new <see cref="HandshakeAddress"/> with any wildcard host (<c>0.0.0.0</c>, <c>::</c>, or <c>*</c>)
    /// replaced by <paramref name="fallbackHost"/>, preserving scheme, port, and path.
    /// Non-wildcard and non-IP addresses (such as explicit hostnames or <c>mqtt://</c> locators) are returned unchanged.
    /// </summary>
    /// <param name="fallbackHost">The observed fallback IP address.</param>
    /// <returns>The updated <see cref="HandshakeAddress"/>, or the current instance if no substitution was needed.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="fallbackHost"/> is null.</exception>
    public HandshakeAddress WithFallbackHost(IPAddress fallbackHost)
    {
        ArgumentNullException.ThrowIfNull(fallbackHost);

        return HandshakeAddressParser.TrySubstituteWildcardHost(Value, fallbackHost, out var updated)
            ? new HandshakeAddress(updated, skipValidation: true)
            : this;
    }

    /// <inheritdoc />
    public bool Equals(HandshakeAddress other)
    {
        return string.Equals(Value, other.Value, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return StringComparer.Ordinal.GetHashCode(Value);
    }

    /// <inheritdoc />
    public override string ToString()
    {
        return Value;
    }
}