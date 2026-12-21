namespace Ama.Enterprise.P2p.Models.Core;

using System;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

/// <summary>
/// Internal parser and formatter providing allocation-conscious URI scheme, authority,
/// bracketed IPv6, port, path, and wildcard host primitives shared across control-plane
/// handshake addresses and DNS discovery targets.
/// </summary>
internal static class HandshakeAddressParser
{
    internal static string ParseHandshakeAddress(string value, string paramName = "value")
    {
        if (!TryParseHandshakeAddress(value, out var normalized, out var errorMessage, out var isPortRangeError))
        {
            if (isPortRangeError)
            {
                throw new ArgumentOutOfRangeException(paramName, errorMessage);
            }

            throw new ArgumentException(errorMessage, paramName);
        }

        return normalized;
    }

    internal static bool TryParseHandshakeAddress(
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
        if (ContainsWhitespaceOrControl(trimmed))
        {
            errorMessage = $"Handshake address '{rawValue}' cannot contain whitespace or control characters.";
            return false;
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

                if (!TryParseAuthority(
                    authoritySpan,
                    requirePort: false,
                    out var host,
                    out var explicitPort,
                    out isPortRangeError))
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

        if (!TryParseAuthority(
            trimmed,
            requirePort: true,
            out var bareHost,
            out var barePort,
            out isPortRangeError))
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

    internal static bool TryExtractHostAndPort(
        string normalizedAddress,
        int defaultPort,
        out string host,
        out int port)
    {
        if (string.IsNullOrEmpty(normalizedAddress))
        {
            host = string.Empty;
            port = 0;
            return false;
        }

        var schemeIndex = normalizedAddress.IndexOf("://", StringComparison.Ordinal);
        ReadOnlySpan<char> scheme = ReadOnlySpan<char>.Empty;
        ReadOnlySpan<char> authority;

        if (schemeIndex > 0)
        {
            scheme = normalizedAddress.AsSpan(0, schemeIndex);
            if (!IsHostPortScheme(scheme))
            {
                host = string.Empty;
                port = 0;
                return false;
            }

            var remainder = normalizedAddress.AsSpan(schemeIndex + 3);
            var suffixIndex = remainder.IndexOfAny('/', '?');
            authority = suffixIndex >= 0 ? remainder[..suffixIndex] : remainder;
        }
        else
        {
            authority = normalizedAddress.AsSpan();
        }

        if (!TryParseAuthority(
            authority,
            requirePort: scheme.IsEmpty,
            out var parsedHost,
            out var explicitPort,
            out _))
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

    internal static bool TryExtractPath(string normalizedAddress, out string path)
    {
        if (string.IsNullOrEmpty(normalizedAddress))
        {
            path = string.Empty;
            return false;
        }

        var schemeIndex = normalizedAddress.IndexOf("://", StringComparison.Ordinal);
        if (schemeIndex < 0)
        {
            path = string.Empty;
            return true;
        }

        var scheme = normalizedAddress.AsSpan(0, schemeIndex);
        if (!IsHostPortScheme(scheme))
        {
            path = string.Empty;
            return true;
        }

        var remainder = normalizedAddress.AsSpan(schemeIndex + 3);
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

    internal static bool HasWildcardHost(string normalizedAddress)
    {
        if (string.IsNullOrEmpty(normalizedAddress))
        {
            return false;
        }

        var schemeIndex = normalizedAddress.IndexOf("://", StringComparison.Ordinal);
        ReadOnlySpan<char> authority;
        if (schemeIndex > 0)
        {
            var scheme = normalizedAddress.AsSpan(0, schemeIndex);
            if (!IsHostPortScheme(scheme))
            {
                return false;
            }

            var remainder = normalizedAddress.AsSpan(schemeIndex + 3);
            var suffixIndex = remainder.IndexOfAny('/', '?');
            authority = suffixIndex >= 0 ? remainder[..suffixIndex] : remainder;
        }
        else
        {
            authority = normalizedAddress.AsSpan();
        }

        if (!TryParseAuthority(authority, requirePort: schemeIndex < 0, out var host, out _, out _))
        {
            return false;
        }

        return IsWildcardHost(host);
    }

    internal static bool TrySubstituteWildcardHost(
        string normalizedAddress,
        IPAddress fallbackHost,
        out string updatedAddress)
    {
        updatedAddress = normalizedAddress;
        if (string.IsNullOrEmpty(normalizedAddress))
        {
            return false;
        }

        var normalizedIp = fallbackHost.IsIPv4MappedToIPv6
            ? fallbackHost.MapToIPv4()
            : fallbackHost;

        if (normalizedIp.Equals(IPAddress.Any) || normalizedIp.Equals(IPAddress.IPv6Any))
        {
            return false;
        }

        var schemeIndex = normalizedAddress.IndexOf("://", StringComparison.Ordinal);
        string? scheme = null;
        ReadOnlySpan<char> authority;
        ReadOnlySpan<char> suffix = ReadOnlySpan<char>.Empty;

        if (schemeIndex > 0)
        {
            scheme = normalizedAddress[..schemeIndex];
            if (!IsHostPortScheme(scheme))
            {
                return false;
            }

            var remainder = normalizedAddress.AsSpan(schemeIndex + 3);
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
            authority = normalizedAddress.AsSpan();
        }

        if (!TryParseAuthority(authority, requirePort: scheme is null, out var host, out var explicitPort, out _))
        {
            return false;
        }

        if (!IsWildcardHost(host))
        {
            return false;
        }

        var formattedReplacementHost = FormatHost(normalizedIp.ToString().ToLowerInvariant());
        var portPart = explicitPort.HasValue ? $":{explicitPort.Value.ToString(CultureInfo.InvariantCulture)}" : string.Empty;
        updatedAddress = scheme is not null
            ? $"{scheme}://{formattedReplacementHost}{portPart}{suffix.ToString()}"
            : $"{formattedReplacementHost}{portPart}";

        return true;
    }

    internal static bool TryParseAuthority(
        ReadOnlySpan<char> authority,
        bool requirePort,
        out string host,
        out int? port,
        out bool isPortRangeError,
        int minPort = 1,
        bool normalizeHostToLower = true,
        bool allowWildcardHost = true)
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

            return TryParsePort(remainder[1..], minPort, out port, out isPortRangeError);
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

            if (!IsValidHostToken(authority, allowWildcardHost))
            {
                return false;
            }

            host = normalizeHostToLower
                ? authority.ToString().ToLowerInvariant()
                : authority.ToString();
            return true;
        }

        var hostSpan = authority[..firstColon];
        var portSpan = authority[(firstColon + 1)..];
        if (!IsValidHostToken(hostSpan, allowWildcardHost) || portSpan.IsEmpty)
        {
            return false;
        }

        if (!TryParsePort(portSpan, minPort, out port, out isPortRangeError))
        {
            return false;
        }

        host = normalizeHostToLower
            ? hostSpan.ToString().ToLowerInvariant()
            : hostSpan.ToString();
        return true;
    }

    internal static bool TryParseUnbracketedIpv6Literal(ReadOnlySpan<char> value, out string normalizedIpv6)
    {
        normalizedIpv6 = string.Empty;
        if (value.IsEmpty || value[0] == '[')
        {
            return false;
        }

        var firstColon = value.IndexOf(':');
        if (firstColon < 0 || firstColon == value.LastIndexOf(':'))
        {
            return false;
        }

        if (!IPAddress.TryParse(value, out var parsedIp) || parsedIp.AddressFamily != AddressFamily.InterNetworkV6)
        {
            return false;
        }

        normalizedIpv6 = parsedIp.ToString().ToLowerInvariant();
        return true;
    }

    internal static bool TryParsePort(
        ReadOnlySpan<char> portSpan,
        int minPort,
        out int? port,
        out bool isPortRangeError)
    {
        port = null;
        isPortRangeError = false;

        if (!int.TryParse(portSpan, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
        {
            return false;
        }

        if (parsed < minPort || parsed > 65535)
        {
            isPortRangeError = true;
            return false;
        }

        port = parsed;
        return true;
    }

    internal static bool ContainsWhitespaceOrControl(ReadOnlySpan<char> value)
    {
        for (var i = 0; i < value.Length; i++)
        {
            var ch = value[i];
            if (char.IsWhiteSpace(ch) || char.IsControl(ch))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool IsValidScheme(ReadOnlySpan<char> scheme)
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

    internal static bool IsValidHostToken(ReadOnlySpan<char> host, bool allowWildcardHost = true)
    {
        if (host.IsEmpty)
        {
            return false;
        }

        if (allowWildcardHost && host.SequenceEqual("*"))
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

    internal static bool IsHostPortScheme(ReadOnlySpan<char> scheme)
    {
        return scheme.Equals("http", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("https", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("udp", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("tcp", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("quic", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("ws", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("wss", StringComparison.OrdinalIgnoreCase);
    }

    internal static int? GetDefaultPortForScheme(ReadOnlySpan<char> scheme)
    {
        if (scheme.Equals("http", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("ws", StringComparison.OrdinalIgnoreCase))
        {
            return 80;
        }

        if (scheme.Equals("https", StringComparison.OrdinalIgnoreCase)
            || scheme.Equals("wss", StringComparison.OrdinalIgnoreCase))
        {
            return 443;
        }

        return null;
    }

    internal static bool IsWildcardHost(string host)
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

    internal static string FormatHost(string host)
    {
        return host.Contains(':', StringComparison.Ordinal)
            ? $"[{host}]"
            : host;
    }

    internal static string NormalizeSuffix(ReadOnlySpan<char> suffix)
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

    internal static string NormalizePathInput(string? path)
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