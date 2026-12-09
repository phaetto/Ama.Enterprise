namespace Ama.Enterprise.P2p.AspNetCore.Models;

using System;
using System.Globalization;
using System.Net;

/// <summary>
/// Represents an HTTP or HTTPS peer discovery target endpoint (host, port, scheme, and optional path prefix).
/// </summary>
public readonly record struct AspNetCoreDiscoveryTarget : IEquatable<AspNetCoreDiscoveryTarget>
{
    /// <summary>
    /// The default HTTP port used when a target does not specify a port or HTTPS scheme.
    /// </summary>
    public const int DefaultHttpPort = 80;

    /// <summary>
    /// The default HTTPS port used when a target uses HTTPS without an explicit port.
    /// </summary>
    public const int DefaultHttpsPort = 443;

    /// <summary>
    /// The default discovery route path prefix used when neither the target nor options specify one.
    /// </summary>
    public const string DefaultPathPrefix = "/ama-enterprise/p2p-discovery";

    /// <summary>
    /// Gets the normalized hostname or IP address of the remote discovery target.
    /// </summary>
    public string Host { get; }

    /// <summary>
    /// Gets the target port for HTTP or HTTPS discovery requests.
    /// </summary>
    public int Port { get; }

    /// <summary>
    /// Gets a value indicating whether to connect to this target using HTTPS.
    /// </summary>
    public bool UseHttps { get; }

    /// <summary>
    /// Gets the optional discovery route path prefix override for this target.
    /// When <see langword="null"/>, <see cref="AspNetCoreDiscoveryOptions.PathPrefix"/> is used.
    /// </summary>
    public string? PathPrefix { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="AspNetCoreDiscoveryTarget"/> struct with explicit target parameters.
    /// </summary>
    /// <param name="hostOrUrl">The target hostname, IP address, or URL.</param>
    /// <param name="port">The target port to connect to.</param>
    /// <param name="useHttps">Whether to connect to the target using HTTPS.</param>
    /// <param name="pathPrefix">Optional path prefix override for the discovery endpoint.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="hostOrUrl"/> is null, whitespace, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="port"/> is outside the valid port range.</exception>
    public AspNetCoreDiscoveryTarget(string hostOrUrl, int port, bool useHttps = false, string? pathPrefix = null)
    {
        ParseCore(
            hostOrUrl,
            explicitPort: port,
            defaultPort: port,
            explicitUseHttps: useHttps,
            defaultUseHttps: useHttps,
            explicitPathPrefix: pathPrefix,
            defaultPathPrefix: null,
            out var resolvedHost,
            out var resolvedPort,
            out var resolvedUseHttps,
            out var resolvedPathPrefix);

        Host = resolvedHost;
        Port = resolvedPort;
        UseHttps = resolvedUseHttps;
        PathPrefix = resolvedPathPrefix;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="AspNetCoreDiscoveryTarget"/> struct by parsing a URL,
    /// <c>host:port</c> string, IP address, or bare hostname.
    /// </summary>
    /// <param name="urlOrHostPort">The URL (e.g. <c>https://a.azure.io</c>), <c>host:port</c>, IP address, or hostname.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="urlOrHostPort"/> is null, whitespace, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when a parsed port is outside the valid port range.</exception>
    public AspNetCoreDiscoveryTarget(string urlOrHostPort)
    {
        ParseCore(
            urlOrHostPort,
            explicitPort: null,
            defaultPort: DefaultHttpPort,
            explicitUseHttps: null,
            defaultUseHttps: false,
            explicitPathPrefix: null,
            defaultPathPrefix: null,
            out var resolvedHost,
            out var resolvedPort,
            out var resolvedUseHttps,
            out var resolvedPathPrefix);

        Host = resolvedHost;
        Port = resolvedPort;
        UseHttps = resolvedUseHttps;
        PathPrefix = resolvedPathPrefix;
    }

    private AspNetCoreDiscoveryTarget(string host, int port, bool useHttps, string? pathPrefix, bool skipParsing)
    {
        Host = host;
        Port = port;
        UseHttps = useHttps;
        PathPrefix = pathPrefix;
    }

    /// <summary>
    /// Parses a URL, <c>host:port</c> string, IP address, or bare hostname into an <see cref="AspNetCoreDiscoveryTarget"/>.
    /// </summary>
    /// <param name="urlOrHostPort">The URL, <c>host:port</c>, IP address, or hostname to parse.</param>
    /// <param name="defaultPort">The fallback port used when no scheme or port is present in <paramref name="urlOrHostPort"/>.</param>
    /// <param name="defaultUseHttps">The fallback HTTPS flag used when no scheme is present in <paramref name="urlOrHostPort"/>.</param>
    /// <param name="defaultPathPrefix">Optional fallback path prefix used when no path is present in <paramref name="urlOrHostPort"/>.</param>
    /// <returns>A normalized <see cref="AspNetCoreDiscoveryTarget"/> instance.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="urlOrHostPort"/> is null, whitespace, or malformed.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the resolved port is outside the valid port range.</exception>
    public static AspNetCoreDiscoveryTarget Parse(
        string urlOrHostPort,
        int defaultPort = DefaultHttpPort,
        bool defaultUseHttps = false,
        string? defaultPathPrefix = null)
    {
        ParseCore(
            urlOrHostPort,
            explicitPort: null,
            defaultPort: defaultPort,
            explicitUseHttps: null,
            defaultUseHttps: defaultUseHttps,
            explicitPathPrefix: null,
            defaultPathPrefix: defaultPathPrefix,
            out var resolvedHost,
            out var resolvedPort,
            out var resolvedUseHttps,
            out var resolvedPathPrefix);

        return new AspNetCoreDiscoveryTarget(resolvedHost, resolvedPort, resolvedUseHttps, resolvedPathPrefix, skipParsing: true);
    }

    /// <summary>
    /// Builds the full HTTP or HTTPS discovery URI for the given mesh identifier.
    /// </summary>
    /// <param name="meshId">The target mesh identifier.</param>
    /// <param name="fallbackPathPrefix">The fallback path prefix used when <see cref="PathPrefix"/> is not set.</param>
    /// <returns>The resolved discovery <see cref="Uri"/>.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="meshId"/> is null or whitespace.</exception>
    /// <exception cref="InvalidOperationException">Thrown when the target has an invalid host or port.</exception>
    public Uri BuildUri(string meshId, string? fallbackPathPrefix = null)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        if (string.IsNullOrWhiteSpace(Host))
        {
            throw new InvalidOperationException("Discovery target host cannot be null or whitespace.");
        }

        if (Port is < 1 or > 65535)
        {
            throw new InvalidOperationException("Discovery target port must be between 1 and 65535.");
        }

        var scheme = UseHttps ? Uri.UriSchemeHttps : Uri.UriSchemeHttp;
        var basePath = PathPrefix ?? NormalizePathPrefix(fallbackPathPrefix) ?? DefaultPathPrefix;

        var uriBuilder = new UriBuilder
        {
            Scheme = scheme,
            Host = Host,
            Port = Port,
            Path = $"{basePath}/{meshId}"
        };

        return uriBuilder.Uri;
    }

    /// <inheritdoc />
    public bool Equals(AspNetCoreDiscoveryTarget other)
    {
        return string.Equals(Host, other.Host, StringComparison.OrdinalIgnoreCase)
            && Port == other.Port
            && UseHttps == other.UseHttps
            && string.Equals(PathPrefix, other.PathPrefix, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Host, StringComparer.OrdinalIgnoreCase);
        hash.Add(Port);
        hash.Add(UseHttps);
        hash.Add(PathPrefix, StringComparer.Ordinal);
        return hash.ToHashCode();
    }

    /// <inheritdoc />
    public override string ToString()
    {
        var scheme = UseHttps ? Uri.UriSchemeHttps : Uri.UriSchemeHttp;
        var host = Host ?? string.Empty;
        var formattedHost = host.Contains(':', StringComparison.Ordinal)
            ? $"[{host}]"
            : host;
        var path = PathPrefix ?? string.Empty;

        return $"{scheme}://{formattedHost}:{Port}{path}";
    }

    private static void ParseCore(
        string urlOrHostPort,
        int? explicitPort,
        int defaultPort,
        bool? explicitUseHttps,
        bool defaultUseHttps,
        string? explicitPathPrefix,
        string? defaultPathPrefix,
        out string host,
        out int port,
        out bool useHttps,
        out string? pathPrefix)
    {
        if (string.IsNullOrWhiteSpace(urlOrHostPort))
        {
            throw new ArgumentException("Host or URL cannot be null or whitespace.", nameof(urlOrHostPort));
        }

        var trimmed = urlOrHostPort.Trim();
        string? parsedPath = null;

        if (trimmed.Contains("://", StringComparison.Ordinal))
        {
            if (!Uri.TryCreate(trimmed, UriKind.Absolute, out var uri) || string.IsNullOrWhiteSpace(uri.DnsSafeHost))
            {
                throw new ArgumentException($"Invalid ASP.NET Core discovery URL: '{urlOrHostPort}'.", nameof(urlOrHostPort));
            }

            if (!string.Equals(uri.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
                && !string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase))
            {
                throw new ArgumentException(
                    $"Unsupported scheme '{uri.Scheme}' in ASP.NET Core discovery URL '{urlOrHostPort}'. Only 'http' and 'https' are supported.",
                    nameof(urlOrHostPort));
            }

            host = uri.DnsSafeHost;
            useHttps = explicitUseHttps ?? string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase);
            port = explicitPort ?? uri.Port;
            parsedPath = NormalizePathPrefix(uri.AbsolutePath);
        }
        else if (!trimmed.StartsWith('[') && IPAddress.TryParse(trimmed, out _))
        {
            host = trimmed;
            useHttps = explicitUseHttps ?? defaultUseHttps;
            port = explicitPort ?? defaultPort;
        }
        else
        {
            var slashIndex = trimmed.IndexOf('/');
            var authority = slashIndex >= 0 ? trimmed[..slashIndex] : trimmed;
            parsedPath = slashIndex >= 0 ? NormalizePathPrefix(trimmed[slashIndex..]) : null;

            if (string.IsNullOrWhiteSpace(authority))
            {
                throw new ArgumentException($"Invalid ASP.NET Core discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
            }

            useHttps = explicitUseHttps ?? defaultUseHttps;

            if (authority.StartsWith('['))
            {
                var closingBracket = authority.IndexOf(']');
                if (closingBracket <= 1)
                {
                    throw new ArgumentException($"Invalid bracketed host in ASP.NET Core discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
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
                    throw new ArgumentException($"Invalid port in ASP.NET Core discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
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
                        throw new ArgumentException($"Invalid host in ASP.NET Core discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                    }

                    if (!int.TryParse(portSegment, NumberStyles.None, CultureInfo.InvariantCulture, out var parsedPort))
                    {
                        throw new ArgumentException($"Invalid port in ASP.NET Core discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                    }

                    port = explicitPort ?? parsedPort;
                }
                else
                {
                    throw new ArgumentException($"Invalid ASP.NET Core discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
                }
            }
        }

        if (string.IsNullOrWhiteSpace(host))
        {
            throw new ArgumentException($"Invalid host in ASP.NET Core discovery target: '{urlOrHostPort}'.", nameof(urlOrHostPort));
        }

        if (port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(
                nameof(port),
                port,
                "Port must be between 1 and 65535.");
        }

        pathPrefix = NormalizePathPrefix(explicitPathPrefix) ?? parsedPath ?? NormalizePathPrefix(defaultPathPrefix);
    }

    private static string? NormalizePathPrefix(string? pathPrefix)
    {
        if (string.IsNullOrWhiteSpace(pathPrefix))
        {
            return null;
        }

        var trimmed = pathPrefix.Trim().TrimEnd('/');
        if (trimmed.Length == 0)
        {
            return null;
        }

        return trimmed.StartsWith('/') ? trimmed : "/" + trimmed;
    }
}