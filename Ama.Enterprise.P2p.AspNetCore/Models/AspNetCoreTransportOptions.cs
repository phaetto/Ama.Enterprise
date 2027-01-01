namespace Ama.Enterprise.P2p.AspNetCore.Models;

/// <summary>
/// Configuration options for the ASP.NET Core HTTP P2P transport and listener.
/// </summary>
public sealed record AspNetCoreTransportOptions
{
    /// <summary>
    /// Gets or sets the hosting mode that determines whether inbound traffic uses the host pipeline or a standalone server.
    /// </summary>
    public AspNetCoreHostingMode HostingMode { get; set; } = AspNetCoreHostingMode.Integrated;

    /// <summary>
    /// Gets or sets the base URL path prefix where P2P mesh transport endpoints are mapped.
    /// Defaults to <c>"/ama-enterprise/p2p-mesh"</c>.
    /// </summary>
    public string PathPrefix { get; set; } = "/ama-enterprise/p2p-mesh";

    /// <summary>
    /// Gets or sets the publicly routable hostname or IP address advertised to remote peers.
    /// </summary>
    public string AdvertisedHost { get; set; } = "localhost";

    /// <summary>
    /// Gets or sets the publicly routable port advertised to remote peers.
    /// Specify <c>0</c> in standalone mode to advertise the bound <see cref="Services.AspNetCoreTransportListener.LocalPort"/>.
    /// </summary>
    public int AdvertisedPort { get; set; } = 80;

    /// <summary>
    /// Gets or sets a value indicating whether outbound transport requests should use HTTPS.
    /// </summary>
    public bool UseHttps { get; set; } = false;

    /// <summary>
    /// Gets or sets the local host address to bind to when <see cref="HostingMode"/> is <see cref="AspNetCoreHostingMode.Standalone"/>.
    /// Defaults to <c>"+"</c> (any IP address).
    /// </summary>
    public string StandaloneListenHost { get; set; } = "+";

    /// <summary>
    /// Gets or sets the local port to listen on when <see cref="HostingMode"/> is <see cref="AspNetCoreHostingMode.Standalone"/>.
    /// Specify <c>0</c> to bind an OS-assigned ephemeral port.
    /// </summary>
    public int StandaloneListenPort { get; set; } = 8080;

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

    /// <summary>
    /// Gets or sets the timeout applied to outbound HTTP transport POST requests before evicting an unreachable peer.
    /// Defaults to 5 seconds.
    /// </summary>
    public TimeSpan SendTimeout { get; set; } = System.TimeSpan.FromSeconds(5);
}