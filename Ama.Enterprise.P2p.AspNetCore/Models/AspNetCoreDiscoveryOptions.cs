namespace Ama.Enterprise.P2p.AspNetCore.Models;

using System;
using System.Collections.Generic;
using System.Linq;

/// <summary>
/// Configuration options for ASP.NET Core HTTP peer discovery.
/// </summary>
public sealed record AspNetCoreDiscoveryOptions : IEquatable<AspNetCoreDiscoveryOptions>
{
    private IList<AspNetCoreDiscoveryTarget> targets = new List<AspNetCoreDiscoveryTarget>();

    /// <summary>
    /// Initializes a new instance of the <see cref="AspNetCoreDiscoveryOptions"/> class.
    /// </summary>
    public AspNetCoreDiscoveryOptions()
    {
    }

    private AspNetCoreDiscoveryOptions(AspNetCoreDiscoveryOptions original)
    {
        ArgumentNullException.ThrowIfNull(original);

        TargetHost = original.TargetHost;
        TargetPort = original.TargetPort;
        TargetUseHttps = original.TargetUseHttps;
        targets = new List<AspNetCoreDiscoveryTarget>(original.targets);
        DiscoveryInterval = original.DiscoveryInterval;
        DiscoveryTimeout = original.DiscoveryTimeout;
        HostingMode = original.HostingMode;
        StandaloneListenHost = original.StandaloneListenHost;
        StandaloneListenPort = original.StandaloneListenPort;
        PathPrefix = original.PathPrefix;
        UseHttpsStandalone = original.UseHttpsStandalone;
        CertificateFilePath = original.CertificateFilePath;
        CertificatePassword = original.CertificatePassword;
        CertificateThumbprint = original.CertificateThumbprint;
        IgnoreOutboundSslErrors = original.IgnoreOutboundSslErrors;
    }

    /// <summary>
    /// Gets or sets a single target HTTP host, IP address, or URL to connect to for discovering peers.
    /// Can be combined with <see cref="Targets"/> when polling multiple peer endpoints.
    /// </summary>
    public string TargetHost { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the target port to connect to for discovering peers when using <see cref="TargetHost"/>
    /// or as the fallback port when adding targets without an explicit port or URL scheme.
    /// </summary>
    public int TargetPort { get; set; } = AspNetCoreDiscoveryTarget.DefaultHttpPort;

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="TargetHost"/> (and targets added without a URL scheme)
    /// should be polled using HTTPS.
    /// </summary>
    public bool TargetUseHttps { get; set; } = false;

    /// <summary>
    /// Gets or sets the collection of HTTP or HTTPS peer endpoints to poll for discovery.
    /// </summary>
    public IList<AspNetCoreDiscoveryTarget> Targets
    {
        get => targets;
        set => targets = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>
    /// Gets or sets the interval at which HTTP discovery requests are dispatched.
    /// </summary>
    public TimeSpan DiscoveryInterval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Gets or sets the maximum duration to wait for an HTTP discovery request to respond.
    /// </summary>
    public TimeSpan DiscoveryTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the hosting mode that determines whether discovery runs in the host pipeline or in a standalone server.
    /// </summary>
    public AspNetCoreHostingMode HostingMode { get; set; } = AspNetCoreHostingMode.Integrated;

    /// <summary>
    /// Gets or sets the host address to bind to when <see cref="HostingMode"/> is <see cref="AspNetCoreHostingMode.Standalone"/>.
    /// Defaults to <c>"+"</c> (any IP address).
    /// </summary>
    public string StandaloneListenHost { get; set; } = "+";

    /// <summary>
    /// Gets or sets the local port to listen on when <see cref="HostingMode"/> is <see cref="AspNetCoreHostingMode.Standalone"/>.
    /// </summary>
    public int StandaloneListenPort { get; set; } = 8081;

    /// <summary>
    /// Gets or sets the URL path prefix used for inbound and outbound HTTP discovery endpoints.
    /// </summary>
    public string PathPrefix { get; set; } = AspNetCoreDiscoveryTarget.DefaultPathPrefix;

    /// <summary>
    /// Gets or sets a value indicating whether the Standalone hosting mode should bind using HTTPS.
    /// </summary>
    public bool UseHttpsStandalone { get; set; } = false;

    /// <summary>
    /// Gets or sets the file path to the X.509 certificate used for Standalone HTTPS bindings.
    /// </summary>
    public string? CertificateFilePath { get; set; }

    /// <summary>
    /// Gets or sets the password for the certificate file if it is encrypted.
    /// </summary>
    public string? CertificatePassword { get; set; }

    /// <summary>
    /// Gets or sets the certificate thumbprint to load from the local Certificate Store for HTTPS bindings.
    /// </summary>
    public string? CertificateThumbprint { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether outbound HTTP requests should ignore SSL validation errors (e.g., self-signed certificates).
    /// </summary>
    public bool IgnoreOutboundSslErrors { get; set; } = false;

    /// <summary>
    /// Adds a pre-constructed <see cref="AspNetCoreDiscoveryTarget"/> to <see cref="Targets"/>.
    /// </summary>
    /// <param name="target">The discovery target to add.</param>
    /// <returns>The current <see cref="AspNetCoreDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="target"/> has an empty host.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="target"/> has an out-of-range port.</exception>
    public AspNetCoreDiscoveryOptions AddTarget(AspNetCoreDiscoveryTarget target)
    {
        if (string.IsNullOrWhiteSpace(target.Host))
        {
            throw new ArgumentException("Target host cannot be null or whitespace.", nameof(target));
        }

        if (target.Port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(target), target.Port, "Target port must be between 1 and 65535.");
        }

        targets.Add(target);
        return this;
    }

    /// <summary>
    /// Adds a target host or URL with an explicit port and optional HTTPS and path prefix overrides to <see cref="Targets"/>.
    /// </summary>
    /// <param name="hostOrUrl">The target hostname, IP address, or URL.</param>
    /// <param name="port">The target port to connect to.</param>
    /// <param name="useHttps">Optional HTTPS override. When <see langword="null"/>, inferred from a URL scheme or <see cref="TargetUseHttps"/>.</param>
    /// <param name="pathPrefix">Optional discovery path prefix override.</param>
    /// <returns>The current <see cref="AspNetCoreDiscoveryOptions"/> instance for fluent chaining.</returns>
    public AspNetCoreDiscoveryOptions AddTarget(string hostOrUrl, int port, bool? useHttps = null, string? pathPrefix = null)
    {
        var parsed = AspNetCoreDiscoveryTarget.Parse(hostOrUrl, defaultPort: port, defaultUseHttps: TargetUseHttps);
        var resolvedUseHttps = useHttps ?? parsed.UseHttps;
        var resolvedPathPrefix = pathPrefix ?? parsed.PathPrefix;

        targets.Add(new AspNetCoreDiscoveryTarget(parsed.Host, port, resolvedUseHttps, resolvedPathPrefix));
        return this;
    }

    /// <summary>
    /// Parses and adds a URL (e.g. <c>https://a.azure.io</c>), <c>host:port</c> string, IP address, or bare hostname to <see cref="Targets"/>.
    /// Uses <see cref="TargetPort"/> and <see cref="TargetUseHttps"/> as fallbacks when no scheme or port is present.
    /// </summary>
    /// <param name="urlOrHostPort">The target URL, <c>host:port</c>, IP address, or hostname to add.</param>
    /// <returns>The current <see cref="AspNetCoreDiscoveryOptions"/> instance for fluent chaining.</returns>
    public AspNetCoreDiscoveryOptions AddTarget(string urlOrHostPort)
    {
        targets.Add(AspNetCoreDiscoveryTarget.Parse(urlOrHostPort, defaultPort: TargetPort, defaultUseHttps: TargetUseHttps));
        return this;
    }

    /// <summary>
    /// Adds multiple <see cref="AspNetCoreDiscoveryTarget"/> entries to <see cref="Targets"/>.
    /// </summary>
    /// <param name="discoveryTargets">The targets to add.</param>
    /// <returns>The current <see cref="AspNetCoreDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="discoveryTargets"/> is null.</exception>
    public AspNetCoreDiscoveryOptions AddTargets(IEnumerable<AspNetCoreDiscoveryTarget> discoveryTargets)
    {
        ArgumentNullException.ThrowIfNull(discoveryTargets);

        foreach (var target in discoveryTargets)
        {
            AddTarget(target);
        }

        return this;
    }

    /// <summary>
    /// Parses and adds multiple URL, <c>host:port</c>, IP address, or hostname entries to <see cref="Targets"/>.
    /// </summary>
    /// <param name="urlsOrHostPorts">The target strings to parse and add.</param>
    /// <returns>The current <see cref="AspNetCoreDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="urlsOrHostPorts"/> is null.</exception>
    public AspNetCoreDiscoveryOptions AddTargets(IEnumerable<string> urlsOrHostPorts)
    {
        ArgumentNullException.ThrowIfNull(urlsOrHostPorts);

        foreach (var entry in urlsOrHostPorts)
        {
            AddTarget(entry);
        }

        return this;
    }

    /// <inheritdoc />
    public bool Equals(AspNetCoreDiscoveryOptions? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return string.Equals(TargetHost, other.TargetHost, StringComparison.OrdinalIgnoreCase)
            && TargetPort == other.TargetPort
            && TargetUseHttps == other.TargetUseHttps
            && targets.SequenceEqual(other.targets)
            && DiscoveryInterval == other.DiscoveryInterval
            && DiscoveryTimeout == other.DiscoveryTimeout
            && HostingMode == other.HostingMode
            && string.Equals(StandaloneListenHost, other.StandaloneListenHost, StringComparison.OrdinalIgnoreCase)
            && StandaloneListenPort == other.StandaloneListenPort
            && string.Equals(PathPrefix, other.PathPrefix, StringComparison.Ordinal)
            && UseHttpsStandalone == other.UseHttpsStandalone
            && string.Equals(CertificateFilePath, other.CertificateFilePath, StringComparison.Ordinal)
            && string.Equals(CertificatePassword, other.CertificatePassword, StringComparison.Ordinal)
            && string.Equals(CertificateThumbprint, other.CertificateThumbprint, StringComparison.Ordinal)
            && IgnoreOutboundSslErrors == other.IgnoreOutboundSslErrors;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(TargetHost, StringComparer.OrdinalIgnoreCase);
        hash.Add(TargetPort);
        hash.Add(TargetUseHttps);
        foreach (var target in targets)
        {
            hash.Add(target);
        }

        hash.Add(DiscoveryInterval);
        hash.Add(DiscoveryTimeout);
        hash.Add(HostingMode);
        hash.Add(StandaloneListenHost, StringComparer.OrdinalIgnoreCase);
        hash.Add(StandaloneListenPort);
        hash.Add(PathPrefix, StringComparer.Ordinal);
        hash.Add(UseHttpsStandalone);
        hash.Add(CertificateFilePath, StringComparer.Ordinal);
        hash.Add(CertificatePassword, StringComparer.Ordinal);
        hash.Add(CertificateThumbprint, StringComparer.Ordinal);
        hash.Add(IgnoreOutboundSslErrors);
        return hash.ToHashCode();
    }
}