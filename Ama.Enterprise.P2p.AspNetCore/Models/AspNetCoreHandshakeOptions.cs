namespace Ama.Enterprise.P2p.AspNetCore.Models;

using System;

/// <summary>
/// Configuration options for the ASP.NET Core HTTP peer handshaker.
/// </summary>
public sealed record AspNetCoreHandshakeOptions
{
    /// <summary>
    /// Gets or sets the hosting mode that determines whether handshake endpoints run in the host pipeline or in a standalone server.
    /// </summary>
    public AspNetCoreHostingMode HostingMode { get; set; } = AspNetCoreHostingMode.Standalone;

    /// <summary>
    /// Gets or sets an optional full public URL advertised by this node for incoming handshakes
    /// (for example, <c>"https://node-a.example.com"</c> or <c>"https://node-a.example.com:8443/custom-handshake"</c>).
    /// When set, this takes precedence over <see cref="AdvertisedHost"/> and <see cref="AdvertisedHandshakePort"/>.
    /// </summary>
    public string? AdvertisedAddress { get; set; }

    /// <summary>
    /// Gets or sets an optional hostname or IP address advertised to remote peers for incoming handshakes.
    /// When <see langword="null"/> or whitespace (and <see cref="AdvertisedAddress"/> is not set),
    /// <c>0.0.0.0</c> is advertised so LAN/multicast peers can substitute the observed packet source IP.
    /// </summary>
    public string? AdvertisedHost { get; set; }

    /// <summary>
    /// Gets or sets the port advertised to remote peers for incoming peer handshakes.
    /// </summary>
    public int AdvertisedHandshakePort { get; set; } = 8081;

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
    /// Gets or sets the base URL path prefix used for inbound and outbound handshake requests.
    /// Defaults to <c>"/ama-enterprise/p2p-handshake"</c>.
    /// </summary>
    public string PathPrefix { get; set; } = "/ama-enterprise/p2p-handshake";

    /// <summary>
    /// Gets or sets the maximum duration to wait for an outbound handshake request to complete.
    /// </summary>
    public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets a value indicating whether outbound handshake requests should use HTTPS.
    /// </summary>
    public bool UseHttps { get; set; } = false;

    /// <summary>
    /// Gets or sets a value indicating whether the standalone Kestrel server should bind using HTTPS.
    /// </summary>
    public bool UseHttpsStandalone { get; set; } = false;

    /// <summary>
    /// Gets or sets the file path to the X.509 certificate used for standalone HTTPS bindings.
    /// </summary>
    public string? CertificateFilePath { get; set; }

    /// <summary>
    /// Gets or sets the password for the certificate file if it is encrypted.
    /// </summary>
    public string? CertificatePassword { get; set; }

    /// <summary>
    /// Gets or sets the certificate thumbprint to load from the local certificate store for standalone HTTPS bindings.
    /// </summary>
    public string? CertificateThumbprint { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether outbound HTTP requests should ignore SSL certificate validation errors (for example, self-signed certificates).
    /// </summary>
    public bool IgnoreOutboundSslErrors { get; set; } = false;
}