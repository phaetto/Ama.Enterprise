namespace Ama.Enterprise.P2p.Models.Core;

using System;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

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
        this.value = ParseCore(value);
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
        return new HandshakeAddress(ParseCore(value), skipValidation: true);
    }

    /// <summary>
    /// Attempts to parse and normalize a raw handshake address string.
    /// </summary>
    /// <param name="value">The address string to parse.</param>
    /// <param name="address">When this method returns <see langword="true"/>, contains the parsed <see cref="HandshakeAddress"/>.</param>
    /// <returns><see langword="true"/> if parsing succeeded; otherwise, <see langword="false"/>.</returns>
    public static bool TryParse(string? value, out HandshakeAddress address)
    {
        if (TryParseCore(value, out var normalized, out _, out _))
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

        var formattedHost = FormatHost(trimmedHost.ToLowerInvariant());

        if (string.IsNullOrWhiteSpace(scheme))
        {
            if (!string.IsNullOrWhiteSpace(path))
            {
                throw new ArgumentException("A path cannot be specified without a URI scheme.", nameof(path));
            }

            return Parse($"{formattedHost}:{port}");
        }

        var normalizedPath = NormalizePathInput(path);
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
        if (IsEmpty)
        {
            host = string.Empty;
            port = 0;
            return false;
        }

        var schemeIndex = Value.IndexOf("://", StringComparison.Ordinal);
        string? scheme = null;
        ReadOnlySpan<char> authority;

        if (schemeIndex > 0)
        {
            scheme = Value[..schemeIndex];
            if (!IsHostPortScheme(scheme))
            {
                host = string.Empty;
                port = 0;
                return false;
            }

            var remainder = Value.AsSpan(schemeIndex + 3);
            var suffixIndex = remainder.IndexOfAny('/', '?');
            authority = suffixIndex >= 0 ? remainder[..suffixIndex] : remainder;
        }
        else
        {
            authority = Value.AsSpan();
        }

        if (!TryParseAuthority(authority, requirePort: scheme is null, out var parsedHost, out var explicitPort, out _))
        {
            host = string.Empty;
            port = 0;
            return false;
        }

        var resolvedPort = explicitPort ?? GetDefaultPortForScheme(scheme) ?? defaultPort;
        if (resolvedPort is < 1 or > 65535)
        {
            host = string.Empty;
            port = 0;
            return false;
        }

        host = parsedHost;
        port = resolvedPort;
        return true;
    }

    /// <summary>
    /// Attempts to extract the URI path component from this handshake address.
    /// </summary>
    /// <param name="path">When this method returns <see langword="true"/>, contains the path (or <see cref="string.Empty"/> if none).</param>
    /// <returns><see langword="true"/> if this address is non-empty; otherwise, <see langword="false"/>.</returns>
    public bool TryGetPath(out string path)
    {
        if (IsEmpty)
        {
            path = string.Empty;
            return false;
        }

        var schemeIndex = Value.IndexOf("://", StringComparison.Ordinal);
        if (schemeIndex < 0)
        {
            path = string.Empty;
            return true;
        }

        var scheme = Value[..schemeIndex];
        if (!IsHostPortScheme(scheme))
        {
            path = string.Empty;
            return true;
        }

        var remainder = Value.AsSpan(schemeIndex + 3);
        var slashIndex = remainder.IndexOf('/');
        if (slashIndex < 0)
        {
            path = string.Empty;
            return true;
        }

        var queryIndex = remainder.IndexOf('?');
        if (queryIndex >= 0 && queryIndex < slashIndex)
        {
            path = string.Empty;
            return true;
        }

        path = queryIndex > slashIndex
            ? remainder[slashIndex..queryIndex].ToString()
            : remainder[slashIndex..].ToString();

        return true;
    }

    /// <summary>
    /// Determines whether this address specifies a wildcard host (<c>0.0.0.0</c>, <c>::</c>, or <c>*</c>)
    /// that should be replaced with an observed remote IP address during LAN/multicast discovery.
    /// </summary>
    /// <returns><see langword="true"/> if the host is a wildcard address; otherwise, <see langword="false"/>.</returns>
    public bool HasWildcardHost()
    {
        if (IsEmpty)
        {
            return false;
        }

        var schemeIndex = Value.IndexOf("://", StringComparison.Ordinal);
        ReadOnlySpan<char> authority;
        if (schemeIndex > 0)
        {
            var scheme = Value[..schemeIndex];
            if (!IsHostPortScheme(scheme))
            {
                return false;
            }

            var remainder = Value.AsSpan(schemeIndex + 3);
            var suffixIndex = remainder.IndexOfAny('/', '?');
            authority = suffixIndex >= 0 ? remainder[..suffixIndex] : remainder;
        }
        else
        {
            authority = Value.AsSpan();
        }

        if (!TryParseAuthority(authority, requirePort: schemeIndex < 0, out var host, out _, out _))
        {
            return false;
        }

        return IsWildcardHostString(host);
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

        if (IsEmpty)
        {
            return this;
        }

        var normalizedIp = fallbackHost.IsIPv4MappedToIPv6
            ? fallbackHost.MapToIPv4()
            : fallbackHost;

        if (normalizedIp.Equals(IPAddress.Any) || normalizedIp.Equals(IPAddress.IPv6Any))
        {
            return this;
        }

        var schemeIndex = Value.IndexOf("://", StringComparison.Ordinal);
        string? scheme = null;
        ReadOnlySpan<char> authority;
        ReadOnlySpan<char> suffix = ReadOnlySpan<char>.Empty;

        if (schemeIndex > 0)
        {
            scheme = Value[..schemeIndex];
            if (!IsHostPortScheme(scheme))
            {
                return this;
            }

            var remainder = Value.AsSpan(schemeIndex + 3);
            var suffixIndex = remainder.IndexOfAny('/', '?');
            if (suffixIndex >= 0)
            {
                authority = remainder[..suffixIndex];
                suffix = remainder[suffixIndex..];
            }
            else
            {
                authority = remainder;
            }
        }
        else
        {
            authority = Value.AsSpan();
        }

        if (!TryParseAuthority(authority, requirePort: scheme is null, out var host, out var explicitPort, out _))
        {
            return this;
        }

        if (!IsWildcardHostString(host))
        {
            return this;
        }

        var formattedReplacementHost = FormatHost(normalizedIp.ToString().ToLowerInvariant());
        var portPart = explicitPort.HasValue ? $":{explicitPort.Value.ToString(CultureInfo.InvariantCulture)}" : string.Empty;
        var updated = scheme is not null
            ? $"{scheme}://{formattedReplacementHost}{portPart}{suffix.ToString()}"
            : $"{formattedReplacementHost}{portPart}";

        return new HandshakeAddress(updated, skipValidation: true);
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

    private static string ParseCore(string value)
    {
        if (!TryParseCore(value, out var normalized, out var errorMessage, out var isPortRangeError))
        {
            if (isPortRangeError)
            {
                throw new ArgumentOutOfRangeException(nameof(value), errorMessage);
            }

            throw new ArgumentException(errorMessage, nameof(value));
        }

        return normalized;
    }

    private static bool TryParseCore(
        string? rawValue,
        out string normalized,
        out string errorMessage,
        out bool isPortRangeError)
    {
        normalized = string.Empty;
        errorMessage = string.Empty;
        isPortRangeError = false;

        if (string.IsNullOrWhiteSpace(rawValue))
        {
            errorMessage = "Handshake address cannot be null or whitespace.";
            return false;
        }

        var trimmed = rawValue.AsSpan().Trim();
        for (var i = 0; i < trimmed.Length; i++)
        {
            var ch = trimmed[i];
            if (char.IsWhiteSpace(ch) || char.IsControl(ch))
            {
                errorMessage = $"Handshake address '{rawValue}' cannot contain whitespace or control characters.";
                return false;
            }
        }

        var schemeIndex = trimmed.IndexOf("://", StringComparison.Ordinal);
        if (schemeIndex >= 0)
        {
            var schemeSpan = trimmed[..schemeIndex];
            if (!IsValidScheme(schemeSpan))
            {
                errorMessage = $"Invalid URI scheme in handshake address '{rawValue}'.";
                return false;
            }

            var remainder = trimmed[(schemeIndex + 3)..];
            if (remainder.IsEmpty)
            {
                errorMessage = $"Handshake address '{rawValue}' is missing a target after the scheme.";
                return false;
            }

            var scheme = schemeSpan.ToString().ToLowerInvariant();
            if (IsHostPortScheme(scheme))
            {
                if (remainder.IndexOf('#') >= 0)
                {
                    errorMessage = $"Handshake address '{rawValue}' cannot contain URI fragments.";
                    return false;
                }

                var suffixIndex = remainder.IndexOfAny('/', '?');
                var authoritySpan = suffixIndex >= 0 ? remainder[..suffixIndex] : remainder;
                var suffixSpan = suffixIndex >= 0 ? remainder[suffixIndex..] : ReadOnlySpan<char>.Empty;

                if (!TryParseAuthority(authoritySpan, requirePort: false, out var host, out var explicitPort, out isPortRangeError))
                {
                    errorMessage = isPortRangeError
                        ? $"Port in handshake address '{rawValue}' must be between 1 and 65535."
                        : $"Invalid authority in handshake address '{rawValue}'.";
                    return false;
                }

                var formattedHost = FormatHost(host);
                var portPart = explicitPort.HasValue ? $":{explicitPort.Value.ToString(CultureInfo.InvariantCulture)}" : string.Empty;
                var normalizedSuffix = NormalizeSuffix(suffixSpan);

                normalized = $"{scheme}://{formattedHost}{portPart}{normalizedSuffix}";
                return true;
            }

            var opaqueTarget = remainder.TrimEnd('/');
            if (opaqueTarget.IsEmpty)
            {
                errorMessage = $"Handshake address '{rawValue}' has an empty target.";
                return false;
            }

            normalized = $"{scheme}://{opaqueTarget.ToString()}";
            return true;
        }

        if (trimmed.IndexOfAny('/', '?', '#') >= 0)
        {
            errorMessage = $"Bare handshake address '{rawValue}' cannot contain path, query, or fragment components without a URI scheme.";
            return false;
        }

        if (!TryParseAuthority(trimmed, requirePort: true, out var bareHost, out var barePort, out isPortRangeError))
        {
            errorMessage = isPortRangeError
                ? $"Port in handshake address '{rawValue}' must be between 1 and 65535."
                : $"Invalid handshake address '{rawValue}'. Expected a URI with scheme (for example, 'https://host' or 'mqtt://peer-1') or a bare 'host:port' locator.";
            return false;
        }

        var formattedBareHost = FormatHost(bareHost);
        normalized = $"{formattedBareHost}:{barePort!.Value.ToString(CultureInfo.InvariantCulture)}";
        return true;
    }

    private static bool TryParseAuthority(
        ReadOnlySpan<char> authority,
        bool requirePort,
        out string host,
        out int? port,
        out bool isPortRangeError)
    {
        host = string.Empty;
        port = null;
        isPortRangeError = false;

        if (authority.IsEmpty)
        {
            return false;
        }

        if (authority[0] == '[')
        {
            var closingBracket = authority.IndexOf(']');
            if (closingBracket <= 1)
            {
                return false;
            }

            var ipv6Span = authority[1..closingBracket];
            if (!IPAddress.TryParse(ipv6Span, out var parsedIp) || parsedIp.AddressFamily != AddressFamily.InterNetworkV6)
            {
                return false;
            }

            host = parsedIp.ToString().ToLowerInvariant();
            var remainder = authority[(closingBracket + 1)..];
            if (remainder.IsEmpty)
            {
                return !requirePort;
            }

            if (remainder[0] != ':' || remainder.Length == 1)
            {
                return false;
            }

            return TryParsePort(remainder[1..], out port, out isPortRangeError);
        }

        var firstColon = authority.IndexOf(':');
        var lastColon = authority.LastIndexOf(':');
        if (firstColon != lastColon)
        {
            return false;
        }

        if (firstColon < 0)
        {
            if (requirePort)
            {
                return false;
            }

            if (!IsValidHostToken(authority))
            {
                return false;
            }

            host = authority.ToString().ToLowerInvariant();
            return true;
        }

        var hostSpan = authority[..firstColon];
        var portSpan = authority[(firstColon + 1)..];
        if (!IsValidHostToken(hostSpan) || portSpan.IsEmpty)
        {
            return false;
        }

        if (!TryParsePort(portSpan, out port, out isPortRangeError))
        {
            return false;
        }

        host = hostSpan.ToString().ToLowerInvariant();
        return true;
    }

    private static bool TryParsePort(ReadOnlySpan<char> portSpan, out int? port, out bool isPortRangeError)
    {
        port = null;
        isPortRangeError = false;

        if (!int.TryParse(portSpan, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
        {
            return false;
        }

        if (parsed is < 1 or > 65535)
        {
            isPortRangeError = true;
            return false;
        }

        port = parsed;
        return true;
    }

    private static bool IsValidScheme(ReadOnlySpan<char> scheme)
    {
        if (scheme.IsEmpty || !char.IsAsciiLetter(scheme[0]))
        {
            return false;
        }

        for (var i = 1; i < scheme.Length; i++)
        {
            var ch = scheme[i];
            if (!char.IsAsciiLetterOrDigit(ch) && ch is not ('+' or '-' or '.'))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsValidHostToken(ReadOnlySpan<char> host)
    {
        if (host.IsEmpty)
        {
            return false;
        }

        if (host.SequenceEqual("*"))
        {
            return true;
        }

        for (var i = 0; i < host.Length; i++)
        {
            var ch = host[i];
            if (!char.IsAsciiLetterOrDigit(ch) && ch is not ('.' or '-' or '_'))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsHostPortScheme(string scheme)
    {
        return scheme is "http" or "https" or "udp" or "tcp" or "quic" or "ws" or "wss";
    }

    private static int? GetDefaultPortForScheme(string? scheme)
    {
        return scheme switch
        {
            "http" or "ws" => 80,
            "https" or "wss" => 443,
            _ => null
        };
    }

    private static bool IsWildcardHostString(string host)
    {
        if (string.IsNullOrEmpty(host) || host is "*" or "0.0.0.0" or "::")
        {
            return true;
        }

        if (IPAddress.TryParse(host, out var ip))
        {
            return ip.Equals(IPAddress.Any) || ip.Equals(IPAddress.IPv6Any);
        }

        return false;
    }

    private static string FormatHost(string host)
    {
        return host.Contains(':', StringComparison.Ordinal)
            ? $"[{host}]"
            : host;
    }

    private static string NormalizeSuffix(ReadOnlySpan<char> suffix)
    {
        if (suffix.IsEmpty)
        {
            return string.Empty;
        }

        var queryIndex = suffix.IndexOf('?');
        if (queryIndex < 0)
        {
            var trimmedPath = suffix.TrimEnd('/');
            return trimmedPath.IsEmpty ? string.Empty : trimmedPath.ToString();
        }

        var pathPart = suffix[..queryIndex].TrimEnd('/');
        var queryPart = suffix[queryIndex..];
        return pathPart.IsEmpty
            ? queryPart.ToString()
            : $"{pathPart.ToString()}{queryPart.ToString()}";
    }

    private static string NormalizePathInput(string? path)
    {
        if (string.IsNullOrWhiteSpace(path))
        {
            return string.Empty;
        }

        var trimmed = path.Trim().TrimEnd('/');
        if (trimmed.Length == 0)
        {
            return string.Empty;
        }

        return trimmed.StartsWith('/') ? trimmed : $"/{trimmed}";
    }
}