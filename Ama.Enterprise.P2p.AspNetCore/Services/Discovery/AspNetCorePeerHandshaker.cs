namespace Ama.Enterprise.P2p.AspNetCore.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.Licensing.Services;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// <see cref="IPeerHandshaker"/> implementation that exchanges peer identity and authentication payloads over HTTP or HTTPS.
/// </summary>
public sealed class AspNetCorePeerHandshaker : IPeerHandshaker, IDisposable
{
    private const string DefaultPathPrefix = "/ama-enterprise/p2p-handshake";

    private readonly string meshId;
    private readonly IOptionsMonitor<AspNetCoreHandshakeOptions> optionsMonitor;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly PeerEndpoint localEndpoint;
    private readonly IHttpClientFactory httpClientFactory;
    private readonly ICrdtSerializer serializer;
    private readonly ILogger<AspNetCorePeerHandshaker> logger;
    private readonly IPeerAuthenticator authenticator;
    private readonly IPeerRegistry peerRegistry;
    private readonly IFailureDetector failureDetector;
    private readonly ICertificateLoader? certificateLoader;

    private readonly Meter meter;
    private readonly Counter<long> handshakesSentCounter;
    private readonly Counter<long> handshakesReceivedCounter;

    private IHost? webHost;
    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="AspNetCorePeerHandshaker"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this handshaker belongs to.</param>
    /// <param name="optionsMonitor">The options monitor providing <see cref="AspNetCoreHandshakeOptions"/>.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing <see cref="P2pNodeOptions"/>.</param>
    /// <param name="localEndpoint">The advertised endpoint of the local node.</param>
    /// <param name="httpClientFactory">The factory used to create HTTP clients for outbound handshake requests.</param>
    /// <param name="serializer">The serializer used to encode and decode handshake payloads.</param>
    /// <param name="logger">The logger used to record handshake activity and errors.</param>
    /// <param name="authenticator">The authenticator used to verify remote peers and generate local handshake data.</param>
    /// <param name="peerRegistry">The peer registry updated with authenticated inbound peers.</param>
    /// <param name="failureDetector">The failure detector notified when an inbound peer authenticates.</param>
    /// <param name="meterFactory">An optional meter factory used to create OpenTelemetry metrics.</param>
    /// <param name="certificateLoader">An optional certificate loader used to configure HTTPS in standalone mode.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="meshId"/> is null or whitespace.</exception>
    /// <exception cref="ArgumentNullException">Thrown when any required dependency is <see langword="null"/>.</exception>
    public AspNetCorePeerHandshaker(
        string meshId,
        IOptionsMonitor<AspNetCoreHandshakeOptions> optionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        IHttpClientFactory httpClientFactory,
        ICrdtSerializer serializer,
        ILogger<AspNetCorePeerHandshaker> logger,
        IPeerAuthenticator authenticator,
        IPeerRegistry peerRegistry,
        IFailureDetector failureDetector,
        IMeterFactory? meterFactory = null,
        ICertificateLoader? certificateLoader = null)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(localEndpoint);
        ArgumentNullException.ThrowIfNull(httpClientFactory);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(authenticator);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(failureDetector);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.optionsMonitor = optionsMonitor;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.localEndpoint = localEndpoint;
        this.httpClientFactory = httpClientFactory;
        this.serializer = serializer;
        this.logger = logger;
        this.authenticator = authenticator;
        this.peerRegistry = peerRegistry;
        this.failureDetector = failureDetector;
        this.certificateLoader = certificateLoader;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.AspNetCorePeerHandshaker") ?? new Meter("Ama.Enterprise.P2p.AspNetCorePeerHandshaker");
        this.handshakesSentCounter = this.meter.CreateCounter<long>(
            "p2p.discovery.aspnetcore.handshakes_sent",
            "handshakes",
            "Total handshakes sent via ASP.NET Core");
        this.handshakesReceivedCounter = this.meter.CreateCounter<long>(
            "p2p.discovery.aspnetcore.handshakes_received",
            "handshakes",
            "Total handshakes received via ASP.NET Core");
    }

    /// <inheritdoc />
    public HandshakeAddress LocalHandshakeAddress
    {
        get
        {
            var options = optionsMonitor.Get(meshId);
            if (!string.IsNullOrWhiteSpace(options.AdvertisedAddress))
            {
                var configured = HandshakeAddress.Parse(options.AdvertisedAddress);
                var resolvedUri = BuildTargetUri(configured, options);
                return resolvedUri is not null
                    ? HandshakeAddress.Parse(resolvedUri.AbsoluteUri)
                    : configured;
            }

            if (options.AdvertisedHandshakePort is < 1 or > 65535)
            {
                return default;
            }

            var useHttps = options.UseHttps ||
                (options.HostingMode == AspNetCoreHostingMode.Standalone && options.UseHttpsStandalone);
            var scheme = useHttps ? "https" : "http";
            var host = string.IsNullOrWhiteSpace(options.AdvertisedHost)
                ? "0.0.0.0"
                : options.AdvertisedHost.Trim();
            var path = $"{NormalizeBasePath(options.PathPrefix)}/{meshId}";

            return HandshakeAddress.FromHostPort(host, options.AdvertisedHandshakePort, scheme, path);
        }
    }

    /// <inheritdoc />
    public async Task StartListeningAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
        var options = optionsMonitor.Get(meshId);

        if (options.HostingMode == AspNetCoreHostingMode.Standalone)
        {
            var builder = new HostBuilder()
                .ConfigureWebHost(webBuilder =>
                {
                    webBuilder.UseKestrel(serverOptions =>
                    {
                        X509Certificate2? cert = null;
                        if (options.UseHttpsStandalone)
                        {
                            cert = LoadCertificate(options.CertificateFilePath, options.CertificatePassword, options.CertificateThumbprint);
                        }

                        Action<Microsoft.AspNetCore.Server.Kestrel.Core.ListenOptions> configureListen = listenOptions =>
                        {
                            if (options.UseHttpsStandalone && cert is not null)
                            {
                                listenOptions.UseHttps(cert);
                            }
                        };

                        if (string.IsNullOrWhiteSpace(options.StandaloneListenHost) || options.StandaloneListenHost == "+" || options.StandaloneListenHost == "0.0.0.0")
                        {
                            serverOptions.ListenAnyIP(options.StandaloneListenPort, configureListen);
                        }
                        else if (options.StandaloneListenHost.Equals("localhost", StringComparison.OrdinalIgnoreCase))
                        {
                            serverOptions.ListenLocalhost(options.StandaloneListenPort, configureListen);
                        }
                        else if (IPAddress.TryParse(options.StandaloneListenHost, out var ipAddress))
                        {
                            serverOptions.Listen(ipAddress, options.StandaloneListenPort, configureListen);
                        }
                        else
                        {
                            logger.LogWarning("[{MeshId}] Invalid Kestrel ListenHost '{Host}', falling back to Any IP.", meshId, options.StandaloneListenHost);
                            serverOptions.ListenAnyIP(options.StandaloneListenPort, configureListen);
                        }
                    });

                    webBuilder.Configure(app =>
                    {
                        var path = $"{NormalizeBasePath(options.PathPrefix)}/{meshId}";

                        app.Run(async context =>
                        {
                            if (context.Request.Path == path && context.Request.Method == HttpMethods.Post)
                            {
                                await HandleHandshakeRequestAsync(context).ConfigureAwait(false);
                            }
                            else
                            {
                                context.Response.StatusCode = StatusCodes.Status404NotFound;
                            }
                        });
                    });
                });

            webHost = builder.Build();
            await webHost.StartAsync(cancellationToken).ConfigureAwait(false);
            logger.LogInformation(
                "[{MeshId}] ASP.NET Core Standalone Peer Handshaker started listening on {Host}:{Port} (advertised as {Address}).",
                meshId,
                options.StandaloneListenHost,
                options.StandaloneListenPort,
                LocalHandshakeAddress);
        }
        else
        {
            logger.LogInformation(
                "[{MeshId}] ASP.NET Core Integrated Peer Handshaker bound. Relying on host application pipeline invoking MapP2pMeshHandshakes().",
                meshId);
        }
    }

    /// <inheritdoc />
    public async Task StopListeningAsync(CancellationToken cancellationToken)
    {
        if (webHost is not null)
        {
            await webHost.StopAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task<PeerHandshakePayload?> HandshakeAsync(
        PeerHandshakePayload localPayload,
        HandshakeAddress targetAddress,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        if (targetAddress.IsEmpty)
        {
            throw new ArgumentException("Target handshake address cannot be empty.", nameof(targetAddress));
        }

        var options = optionsMonitor.Get(meshId);
        var uri = BuildTargetUri(targetAddress, options);
        if (uri is null)
        {
            logger.LogTrace(
                "[{MeshId}] Ignoring unsupported or malformed ASP.NET Core handshake address {TargetAddress}.",
                meshId,
                targetAddress);
            return null;
        }

        using var client = httpClientFactory.CreateClient($"{meshId}_P2pAspNetCoreHandshaker");
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(options.HandshakeTimeout);

        try
        {
            var requestBytes = serializer.SerializeToBytes(localPayload);
            using var content = new ByteArrayContent(requestBytes);
            content.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");

            using var response = await client.PostAsync(uri, content, timeoutCts.Token).ConfigureAwait(false);
            if (response.IsSuccessStatusCode && response.StatusCode != HttpStatusCode.NoContent)
            {
                var responseBytes = await response.Content.ReadAsByteArrayAsync(timeoutCts.Token).ConfigureAwait(false);
                var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
                handshakesSentCounter.Add(1, tags);
                return serializer.DeserializeFromBytes<PeerHandshakePayload>(responseBytes);
            }

            logger.LogTrace("[{MeshId}] ASP.NET Core handshake returned status {StatusCode} routing {Target}.", meshId, response.StatusCode, uri);
            return null;
        }
        catch (OperationCanceledException)
        {
            logger.LogTrace("[{MeshId}] ASP.NET Core handshake disconnected by timeout for {Target}.", meshId, uri);
            return null;
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] ASP.NET Core handshake aborted for {Target}.", meshId, uri);
            return null;
        }
    }

    /// <summary>
    /// Handles an inbound HTTP peer handshake request, authenticates the calling peer, registers it on success,
    /// and writes the local peer's handshake payload in the response.
    /// </summary>
    /// <param name="context">The <see cref="HttpContext"/> representing the inbound handshake request.</param>
    /// <returns>A task that completes when the handshake response has been written.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="context"/> is <see langword="null"/>.</exception>
    public async Task HandleHandshakeRequestAsync(HttpContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        try
        {
            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
            handshakesReceivedCounter.Add(1, tags);

            using var ms = new MemoryStream();
            await context.Request.Body.CopyToAsync(ms, context.RequestAborted).ConfigureAwait(false);

            var payloadSpan = ms.TryGetBuffer(out var segment)
                ? segment.AsSpan()
                : ms.ToArray().AsSpan();
            var remotePayload = serializer.DeserializeFromBytes<PeerHandshakePayload>(payloadSpan);

            if (remotePayload.Node.Id.Value == nodeOptions.LocalPeerId ||
                remotePayload.Node.Id.Value == Guid.Empty ||
                remotePayload.Node.Endpoint is null)
            {
                context.Response.StatusCode = StatusCodes.Status204NoContent;
                return;
            }

            bool isAuthenticated;
            try
            {
                var remoteHandshakeData = remotePayload.HandshakeData ?? Array.Empty<byte>();
                isAuthenticated = await authenticator
                    .AuthenticateAsync(remotePayload.Node, remoteHandshakeData, context.RequestAborted)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception authEx)
            {
                logger.LogWarning(authEx, "[{MeshId}] Inbound ASP.NET Core handshake authentication failed for {PeerId}.", meshId, remotePayload.Node.Id.Value);
                isAuthenticated = false;
            }

            if (!isAuthenticated)
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                return;
            }

            await failureDetector.RecordHeartbeatAsync(remotePayload.Node.Id, context.RequestAborted).ConfigureAwait(false);
            await peerRegistry.AddOrUpdatePeerAsync(meshId, remotePayload.Node, PeerStatus.Active, context.RequestAborted).ConfigureAwait(false);

            var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), localEndpoint);
            var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(context.RequestAborted).ConfigureAwait(false);
            var responsePayloadStruct = new PeerHandshakePayload
            {
                Node = localNode,
                HandshakeData = localHandshakeData.IsEmpty ? Array.Empty<byte>() : localHandshakeData.ToArray()
            };

            var responseBytes = serializer.SerializeToBytes(responsePayloadStruct);

            context.Response.StatusCode = StatusCodes.Status200OK;
            context.Response.ContentType = "application/octet-stream";
            context.Response.ContentLength = responseBytes.Length;
            await context.Response.Body.WriteAsync(responseBytes, context.RequestAborted).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
        {
            logger.LogTrace("[{MeshId}] Inbound ASP.NET Core handshake request was aborted by the caller.", meshId);
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Failed to process inbound ASP.NET Core handshake request.", meshId);
            if (!context.Response.HasStarted)
            {
                context.Response.StatusCode = StatusCodes.Status500InternalServerError;
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (isDisposed)
        {
            return;
        }

        meter.Dispose();
        webHost?.Dispose();
        isDisposed = true;
    }

    private Uri? BuildTargetUri(HandshakeAddress targetAddress, AspNetCoreHandshakeOptions options)
    {
        string scheme;
        if (targetAddress.HasScheme)
        {
            if (string.Equals(targetAddress.Scheme, "http", StringComparison.OrdinalIgnoreCase))
            {
                scheme = "http";
            }
            else if (string.Equals(targetAddress.Scheme, "https", StringComparison.OrdinalIgnoreCase))
            {
                scheme = "https";
            }
            else
            {
                return null;
            }
        }
        else
        {
            scheme = options.UseHttps ? "https" : "http";
        }

        if (!targetAddress.TryGetHostAndPort(out var host, out var port))
        {
            return null;
        }

        var formattedHost = host.Contains(':', StringComparison.Ordinal)
            ? $"[{host}]"
            : host;

        var isDefaultPort = (scheme == "http" && port == 80) || (scheme == "https" && port == 443);
        var portSegment = isDefaultPort
            ? string.Empty
            : $":{port.ToString(CultureInfo.InvariantCulture)}";

        string targetPath;
        if (targetAddress.HasScheme && targetAddress.TryGetPath(out var explicitPath) && !string.IsNullOrEmpty(explicitPath))
        {
            var trimmedPath = explicitPath.TrimEnd('/');
            var meshSuffix = $"/{meshId}";
            targetPath = trimmedPath.EndsWith(meshSuffix, StringComparison.Ordinal)
                ? trimmedPath
                : $"{trimmedPath}{meshSuffix}";
        }
        else
        {
            targetPath = $"{NormalizeBasePath(options.PathPrefix)}/{meshId}";
        }

        return Uri.TryCreate($"{scheme}://{formattedHost}{portSegment}{targetPath}", UriKind.Absolute, out var uri)
            ? uri
            : null;
    }

    private static string NormalizeBasePath(string? pathPrefix)
    {
        if (string.IsNullOrWhiteSpace(pathPrefix))
        {
            return DefaultPathPrefix;
        }

        var trimmed = pathPrefix.Trim().TrimEnd('/');
        if (trimmed.Length == 0)
        {
            return DefaultPathPrefix;
        }

        return trimmed.StartsWith('/') ? trimmed : $"/{trimmed}";
    }

    private X509Certificate2? LoadCertificate(string? path, string? password, string? thumbprint)
    {
        if (certificateLoader is null)
        {
            logger.LogWarning("[{MeshId}] ICertificateLoader is not registered. Cannot configure HTTPS.", meshId);
            return null;
        }

        if (!string.IsNullOrWhiteSpace(thumbprint))
        {
            var cert = certificateLoader.LoadFromStore(thumbprint);
            if (cert is not null)
            {
                return cert;
            }
        }

        if (!string.IsNullOrWhiteSpace(path))
        {
            var cert = certificateLoader.LoadFromFile(path, password);
            if (cert is not null)
            {
                return cert;
            }
        }

        logger.LogWarning("[{MeshId}] Failed to resolve valid X509 certificate configurations for HTTPS binding.", meshId);
        return null;
    }
}