namespace Ama.Enterprise.P2p.AspNetCore.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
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
/// <see cref="IPeerDiscovery"/> implementation that discovers peers by polling configured HTTP or HTTPS endpoints and handling inbound discovery requests.
/// </summary>
public sealed class AspNetCorePeerDiscovery : IPeerDiscovery, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<AspNetCoreDiscoveryOptions> optionsMonitor;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly PeerEndpoint localEndpoint;
    private readonly IHttpClientFactory httpClientFactory;
    private readonly ICrdtSerializer serializer;
    private readonly IPeerAuthenticator authenticator;
    private readonly IFailureDetector failureDetector;
    private readonly ILogger<AspNetCorePeerDiscovery> logger;
    private readonly ICertificateLoader? certificateLoader;
    private readonly IPeerRegistry? peerRegistry;

    private readonly Meter meter;
    private readonly Counter<long> discoveryRequestsSentCounter;
    private readonly Counter<long> discoveryRequestsReceivedCounter;
    private readonly Counter<long> peersFoundCounter;

    private IHost? webHost;
    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="AspNetCorePeerDiscovery"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this discovery service belongs to.</param>
    /// <param name="optionsMonitor">The options monitor providing <see cref="AspNetCoreDiscoveryOptions"/>.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing <see cref="P2pNodeOptions"/>.</param>
    /// <param name="localEndpoint">The advertised endpoint of the local node.</param>
    /// <param name="httpClientFactory">The factory used to create HTTP clients for outbound discovery requests.</param>
    /// <param name="serializer">The serializer used to encode and decode discovery payloads.</param>
    /// <param name="authenticator">The authenticator used to verify remote peers and generate local handshake data.</param>
    /// <param name="failureDetector">The failure detector notified when a peer responds or checks in.</param>
    /// <param name="logger">The logger used to record discovery events and errors.</param>
    /// <param name="meterFactory">An optional meter factory used to create OpenTelemetry metrics.</param>
    /// <param name="certificateLoader">An optional certificate loader used to configure HTTPS in standalone mode.</param>
    /// <param name="peerRegistry">An optional peer registry used to register authenticated inbound callers.</param>
    /// <exception cref="ArgumentNullException">Thrown when any required dependency is <see langword="null"/>.</exception>
    public AspNetCorePeerDiscovery(
        string meshId,
        IOptionsMonitor<AspNetCoreDiscoveryOptions> optionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        IHttpClientFactory httpClientFactory,
        ICrdtSerializer serializer,
        IPeerAuthenticator authenticator,
        IFailureDetector failureDetector,
        ILogger<AspNetCorePeerDiscovery> logger,
        IMeterFactory? meterFactory = null,
        ICertificateLoader? certificateLoader = null,
        IPeerRegistry? peerRegistry = null)
    {
        ArgumentNullException.ThrowIfNull(meshId);
        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(localEndpoint);
        ArgumentNullException.ThrowIfNull(httpClientFactory);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(authenticator);
        ArgumentNullException.ThrowIfNull(failureDetector);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.optionsMonitor = optionsMonitor;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.localEndpoint = localEndpoint;
        this.httpClientFactory = httpClientFactory;
        this.serializer = serializer;
        this.authenticator = authenticator;
        this.failureDetector = failureDetector;
        this.logger = logger;
        this.certificateLoader = certificateLoader;
        this.peerRegistry = peerRegistry;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.AspNetCorePeerDiscovery") ?? new Meter("Ama.Enterprise.P2p.AspNetCorePeerDiscovery");
        this.discoveryRequestsSentCounter = this.meter.CreateCounter<long>("p2p.discovery.aspnetcore.requests_sent", "requests", "Total ASP.NET Core discovery requests sent");
        this.discoveryRequestsReceivedCounter = this.meter.CreateCounter<long>("p2p.discovery.aspnetcore.requests_received", "requests", "Total ASP.NET Core discovery requests received");
        this.peersFoundCounter = this.meter.CreateCounter<long>("p2p.discovery.aspnetcore.peers_found", "peers", "Total peers successfully found via ASP.NET Core polling");
    }

    /// <inheritdoc />
    public TimeSpan DiscoveryInterval => optionsMonitor.Get(meshId).DiscoveryInterval;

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
                            if (options.UseHttpsStandalone && cert != null) listenOptions.UseHttps(cert);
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
                        var basePath = string.IsNullOrWhiteSpace(options.PathPrefix) ? "/ama-enterprise/p2p-discovery" : options.PathPrefix.TrimEnd('/');
                        if (!basePath.StartsWith("/", StringComparison.Ordinal)) basePath = "/" + basePath;
                        var path = $"{basePath}/{meshId}";

                        app.Run(async context =>
                        {
                            if (context.Request.Path == path && context.Request.Method == HttpMethods.Post)
                            {
                                await HandleDiscoveryRequestAsync(context).ConfigureAwait(false);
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
            logger.LogInformation("[{MeshId}] ASP.NET Core Standalone Discovery started listening on {Host}:{Port}", meshId, options.StandaloneListenHost, options.StandaloneListenPort);
        }
        else
        {
            logger.LogInformation("[{MeshId}] ASP.NET Core Integrated Discovery bound. Relying on host application pipeline invoking MapP2pMeshDiscovery().", meshId);
        }

        var effectiveTargets = GetEffectiveTargets(options);
        if (effectiveTargets.Count > 0)
        {
            logger.LogInformation(
                "[{MeshId}] ASP.NET Core Peer Discovery configured with {TargetCount} target(s): {Targets}.",
                meshId,
                effectiveTargets.Count,
                string.Join(", ", effectiveTargets));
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
    public async Task<IEnumerable<PeerNode>> DiscoverPeersAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var options = optionsMonitor.Get(meshId);
        var effectiveTargets = GetEffectiveTargets(options);

        if (effectiveTargets.Count == 0)
        {
            logger.LogTrace("[{MeshId}] ASP.NET Core discovery has no targets configured. Skipping active polling.", meshId);
            return Array.Empty<PeerNode>();
        }

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), localEndpoint);
        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };

        byte[] requestBytes;
        try
        {
            using var authTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            authTimeoutCts.CancelAfter(options.DiscoveryTimeout);

            var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(authTimeoutCts.Token).ConfigureAwait(false);
            var localPayload = new PeerHandshakePayload
            {
                Node = localNode,
                HandshakeData = localHandshakeData.ToArray()
            };

            requestBytes = serializer.SerializeToBytes(localPayload);
        }
        catch (OperationCanceledException)
        {
            logger.LogTrace("[{MeshId}] ASP.NET Core discovery local handshake payload creation timed out or was canceled.", meshId);
            return Array.Empty<PeerNode>();
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] ASP.NET Core discovery failed to build local handshake payload.", meshId);
            return Array.Empty<PeerNode>();
        }

        var discoveredPeers = new HashSet<PeerNode>();
        var pollTasks = new List<Task>(effectiveTargets.Count);

        foreach (var target in effectiveTargets)
        {
            pollTasks.Add(PollTargetAsync(target, options, nodeOptions, requestBytes, tags, discoveredPeers, cancellationToken));
        }

        await Task.WhenAll(pollTasks).ConfigureAwait(false);

        if (discoveredPeers.Count > 0)
        {
            peersFoundCounter.Add(discoveredPeers.Count, tags);
        }

        return discoveredPeers;
    }

    /// <summary>
    /// Handles an inbound HTTP discovery request, authenticates the calling peer, registers it when a peer registry is configured, and writes the local peer payload to the response.
    /// </summary>
    /// <param name="context">The <see cref="HttpContext"/> representing the inbound discovery request.</param>
    /// <returns>A task that completes when the HTTP response has been written.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="context"/> is <see langword="null"/>.</exception>
    public async Task HandleDiscoveryRequestAsync(HttpContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        try
        {
            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
            discoveryRequestsReceivedCounter.Add(1, tags);

            using var ms = new MemoryStream();
            await context.Request.Body.CopyToAsync(ms, context.RequestAborted).ConfigureAwait(false);
            var remotePayload = serializer.DeserializeFromBytes<PeerHandshakePayload>(ms.ToArray());

            if (remotePayload.Node.Id.Value != nodeOptions.LocalPeerId && remotePayload.Node.Id.Value != Guid.Empty)
            {
                var isAuthenticated = await authenticator.AuthenticateAsync(remotePayload.Node, remotePayload.HandshakeData, context.RequestAborted).ConfigureAwait(false);
                if (isAuthenticated)
                {
                    await failureDetector.RecordHeartbeatAsync(remotePayload.Node.Id, context.RequestAborted).ConfigureAwait(false);
                    if (peerRegistry is not null)
                    {
                        await peerRegistry.AddOrUpdatePeerAsync(meshId, remotePayload.Node, PeerStatus.Active, context.RequestAborted).ConfigureAwait(false);
                    }
                }

                var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), localEndpoint);
                var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(context.RequestAborted).ConfigureAwait(false);
                var responsePayload = new PeerHandshakePayload
                {
                    Node = localNode,
                    HandshakeData = localHandshakeData.ToArray()
                };

                var responseBytes = serializer.SerializeToBytes(responsePayload);

                context.Response.StatusCode = StatusCodes.Status200OK;
                context.Response.ContentType = "application/octet-stream";
                context.Response.ContentLength = responseBytes.Length;
                await context.Response.Body.WriteAsync(responseBytes, context.RequestAborted).ConfigureAwait(false);
            }
            else
            {
                context.Response.StatusCode = StatusCodes.Status204NoContent;
            }
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Failed to process inbound ASP.NET Core discovery request.", meshId);
            context.Response.StatusCode = StatusCodes.Status500InternalServerError;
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

    private HashSet<AspNetCoreDiscoveryTarget> GetEffectiveTargets(AspNetCoreDiscoveryOptions options)
    {
        var effectiveTargets = new HashSet<AspNetCoreDiscoveryTarget>();

        if (options.Targets is not null)
        {
            foreach (var target in options.Targets)
            {
                if (string.IsNullOrWhiteSpace(target.Host))
                {
                    continue;
                }

                if (target.Port is < 1 or > 65535)
                {
                    logger.LogWarning(
                        "[{MeshId}] Skipping ASP.NET Core discovery target '{Host}' because port {Port} is out of range.",
                        meshId,
                        target.Host,
                        target.Port);
                    continue;
                }

                effectiveTargets.Add(target);
            }
        }

        if (!string.IsNullOrWhiteSpace(options.TargetHost))
        {
            try
            {
                var legacyTarget = AspNetCoreDiscoveryTarget.Parse(
                    options.TargetHost,
                    defaultPort: options.TargetPort,
                    defaultUseHttps: options.TargetUseHttps);
                effectiveTargets.Add(legacyTarget);
            }
            catch (Exception ex) when (ex is ArgumentException or ArgumentOutOfRangeException)
            {
                logger.LogWarning(
                    ex,
                    "[{MeshId}] Skipping invalid TargetHost '{TargetHost}' (port {TargetPort}).",
                    meshId,
                    options.TargetHost,
                    options.TargetPort);
            }
        }

        return effectiveTargets;
    }

    private async Task PollTargetAsync(
        AspNetCoreDiscoveryTarget target,
        AspNetCoreDiscoveryOptions options,
        P2pNodeOptions nodeOptions,
        byte[] requestBytes,
        KeyValuePair<string, object?>[] tags,
        HashSet<PeerNode> discoveredPeers,
        CancellationToken cancellationToken)
    {
        var uri = target.BuildUri(meshId, options.PathPrefix);
        using var client = httpClientFactory.CreateClient($"{meshId}_P2pAspNetCoreDiscovery");

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(options.DiscoveryTimeout);

        try
        {
            using var content = new ByteArrayContent(requestBytes);
            content.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");

            using var response = await client.PostAsync(uri, content, timeoutCts.Token).ConfigureAwait(false);
            discoveryRequestsSentCounter.Add(1, tags);

            if (response.IsSuccessStatusCode && response.StatusCode != HttpStatusCode.NoContent)
            {
                var responseBytes = await response.Content.ReadAsByteArrayAsync(timeoutCts.Token).ConfigureAwait(false);
                var remotePayload = serializer.DeserializeFromBytes<PeerHandshakePayload>(responseBytes);

                if (remotePayload.Node.Id.Value != nodeOptions.LocalPeerId && remotePayload.Node.Id.Value != Guid.Empty)
                {
                    var isAuthenticated = await authenticator.AuthenticateAsync(remotePayload.Node, remotePayload.HandshakeData, timeoutCts.Token).ConfigureAwait(false);
                    if (isAuthenticated)
                    {
                        await failureDetector.RecordHeartbeatAsync(remotePayload.Node.Id, timeoutCts.Token).ConfigureAwait(false);
                        lock (discoveredPeers)
                        {
                            discoveredPeers.Add(remotePayload.Node);
                        }
                    }
                }
            }
            else
            {
                logger.LogTrace("[{MeshId}] ASP.NET Core discovery request to {Url} returned status {StatusCode}.", meshId, uri, response.StatusCode);
            }
        }
        catch (OperationCanceledException)
        {
            logger.LogTrace("[{MeshId}] ASP.NET Core discovery request to {Url} timed out.", meshId, uri);
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] ASP.NET Core discovery request to {Url} failed during execution.", meshId, uri);
        }
    }

    private X509Certificate2? LoadCertificate(string? path, string? password, string? thumbprint)
    {
        if (certificateLoader == null)
        {
            logger.LogWarning("[{MeshId}] ICertificateLoader is not registered. Cannot configure HTTPS.", meshId);
            return null;
        }

        if (!string.IsNullOrWhiteSpace(thumbprint))
        {
            var cert = certificateLoader.LoadFromStore(thumbprint);
            if (cert != null) return cert;
        }

        if (!string.IsNullOrWhiteSpace(path))
        {
            var cert = certificateLoader.LoadFromFile(path, password);
            if (cert != null) return cert;
        }

        logger.LogWarning("[{MeshId}] Failed to resolve valid X509 certificate configurations for HTTPS binding.", meshId);
        return null;
    }
}