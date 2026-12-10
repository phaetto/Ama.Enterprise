namespace Ama.Enterprise.P2p.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// <see cref="IPeerHandshaker"/> implementation that exchanges peer identity and authentication payloads over unicast UDP.
/// </summary>
public sealed class UdpPeerHandshaker : IPeerHandshaker, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<UdpHandshakeOptions> optionsMonitor;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly PeerEndpoint localEndpoint;
    private readonly ICrdtSerializer serializer;
    private readonly ILogger<UdpPeerHandshaker> logger;
    private readonly IPeerAuthenticator authenticator;
    private readonly IPeerRegistry peerRegistry;
    private readonly IFailureDetector failureDetector;

    private UdpClient? listener;
    private int boundPort;
    private CancellationTokenSource? backgroundTaskCancellationSource;
    private Task? listenTask;
    private bool isDisposed;

    private readonly Meter meter;
    private readonly Counter<long> requestsSentCounter;
    private readonly Counter<long> requestsReceivedCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="UdpPeerHandshaker"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this handshaker belongs to.</param>
    /// <param name="optionsMonitor">The options monitor providing <see cref="UdpHandshakeOptions"/>.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing <see cref="P2pNodeOptions"/>.</param>
    /// <param name="localEndpoint">The local data-plane endpoint advertised during handshakes.</param>
    /// <param name="serializer">The serializer used to encode and decode handshake payloads.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="authenticator">The peer authenticator used to generate and validate credentials.</param>
    /// <param name="peerRegistry">The peer registry updated with authenticated inbound peers.</param>
    /// <param name="failureDetector">The failure detector notified when an inbound peer authenticates.</param>
    /// <param name="meterFactory">Optional meter factory for OpenTelemetry metrics.</param>
    public UdpPeerHandshaker(
        string meshId,
        IOptionsMonitor<UdpHandshakeOptions> optionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        ICrdtSerializer serializer,
        ILogger<UdpPeerHandshaker> logger,
        IPeerAuthenticator authenticator,
        IPeerRegistry peerRegistry,
        IFailureDetector failureDetector,
        IMeterFactory? meterFactory = null)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(localEndpoint);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(authenticator);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(failureDetector);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.optionsMonitor = optionsMonitor;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.localEndpoint = localEndpoint;
        this.serializer = serializer;
        this.logger = logger;
        this.authenticator = authenticator;
        this.peerRegistry = peerRegistry;
        this.failureDetector = failureDetector;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.UdpPeerHandshaker") ?? new Meter("Ama.Enterprise.P2p.UdpPeerHandshaker");
        this.requestsSentCounter = this.meter.CreateCounter<long>("p2p.handshaker.udp.requests_sent", "requests", "Total UDP handshake requests sent");
        this.requestsReceivedCounter = this.meter.CreateCounter<long>("p2p.handshaker.udp.requests_received", "requests", "Total UDP handshake requests received");
    }

    /// <inheritdoc />
    public HandshakeAddress LocalHandshakeAddress
    {
        get
        {
            var options = optionsMonitor.Get(meshId);
            var port = boundPort > 0 ? boundPort : options.ListenPort;
            if (port is < 1 or > 65535)
            {
                return default;
            }

            var host = string.IsNullOrWhiteSpace(options.AdvertisedHost)
                ? "0.0.0.0"
                : options.AdvertisedHost.Trim();

            return HandshakeAddress.FromHostPort(host, port, "udp");
        }
    }

    /// <inheritdoc />
    public Task StartListeningAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
        var options = optionsMonitor.Get(meshId);

        listener = new UdpClient(AddressFamily.InterNetworkV6);
        listener.Client.DualMode = true;
        listener.Client.ExclusiveAddressUse = true;
        listener.Client.Bind(new IPEndPoint(IPAddress.IPv6Any, options.ListenPort));
        boundPort = (listener.Client.LocalEndPoint as IPEndPoint)?.Port ?? options.ListenPort;

        backgroundTaskCancellationSource = new CancellationTokenSource();
        listenTask = ListenLoopAsync(backgroundTaskCancellationSource.Token);

        logger.LogInformation(
            "[{MeshId}] UDP Peer Handshaker started listening on port {Port} (advertised as {Address}).",
            meshId,
            boundPort,
            LocalHandshakeAddress);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopListeningAsync(CancellationToken cancellationToken)
    {
        if (backgroundTaskCancellationSource is null)
        {
            return;
        }

        await backgroundTaskCancellationSource.CancelAsync().ConfigureAwait(false);

        if (listenTask is not null)
        {
            try
            {
                await listenTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        listener?.Close();
        boundPort = 0;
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

        if (targetAddress.HasScheme && !string.Equals(targetAddress.Scheme, "udp", StringComparison.OrdinalIgnoreCase))
        {
            logger.LogTrace(
                "[{MeshId}] Ignoring unsupported handshake scheme '{Scheme}' for target {TargetAddress}.",
                meshId,
                targetAddress.Scheme,
                targetAddress);
            return null;
        }

        if (!targetAddress.TryGetHostAndPort(out var host, out var port))
        {
            logger.LogTrace(
                "[{MeshId}] Unable to extract UDP host and port from handshake address {TargetAddress}.",
                meshId,
                targetAddress);
            return null;
        }

        var options = optionsMonitor.Get(meshId);
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(options.HandshakeTimeout);

        try
        {
            var resolvedIp = await ResolveIpAddressAsync(host, timeoutCts.Token).ConfigureAwait(false);
            if (resolvedIp is null)
            {
                logger.LogTrace("[{MeshId}] Could not resolve UDP handshake host '{Host}'.", meshId, host);
                return null;
            }

            var endpoint = new IPEndPoint(resolvedIp, port);
            var addressFamily = endpoint.AddressFamily;

            using var client = new UdpClient(addressFamily);
            client.Client.Bind(new IPEndPoint(addressFamily == AddressFamily.InterNetworkV6 ? IPAddress.IPv6Any : IPAddress.Any, 0));

            var requestBytes = serializer.SerializeToBytes(localPayload);

            await client.SendAsync(requestBytes, requestBytes.Length, endpoint).ConfigureAwait(false);
            requestsSentCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", meshId));

            var result = await client.ReceiveAsync(timeoutCts.Token).ConfigureAwait(false);
            return serializer.DeserializeFromBytes<PeerHandshakePayload>(result.Buffer);
        }
        catch (OperationCanceledException)
        {
            logger.LogTrace("[{MeshId}] UDP handshake timed out for {Target}.", meshId, targetAddress);
            return null;
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] UDP handshake failed for {Target}.", meshId, targetAddress);
            return null;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (isDisposed)
        {
            return;
        }

        backgroundTaskCancellationSource?.Cancel();
        backgroundTaskCancellationSource?.Dispose();
        listener?.Dispose();
        meter.Dispose();
        isDisposed = true;
    }

    private async Task ListenLoopAsync(CancellationToken token)
    {
        if (listener is null)
        {
            return;
        }

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };

        try
        {
            while (!token.IsCancellationRequested)
            {
                var result = await listener.ReceiveAsync(token).ConfigureAwait(false);

                try
                {
                    requestsReceivedCounter.Add(1, tags);
                    var remotePayload = serializer.DeserializeFromBytes<PeerHandshakePayload>(result.Buffer);

                    if (remotePayload.Node.Id.Value == nodeOptions.LocalPeerId ||
                        remotePayload.Node.Id.Value == Guid.Empty ||
                        remotePayload.Node.Endpoint is null)
                    {
                        continue;
                    }

                    bool isAuthenticated;
                    try
                    {
                        var remoteHandshakeData = remotePayload.HandshakeData ?? Array.Empty<byte>();
                        isAuthenticated = await authenticator
                            .AuthenticateAsync(remotePayload.Node, remoteHandshakeData, token)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception authEx)
                    {
                        logger.LogWarning(authEx, "[{MeshId}] Inbound UDP handshake authentication failed for {PeerId}.", meshId, remotePayload.Node.Id.Value);
                        continue;
                    }

                    if (!isAuthenticated)
                    {
                        logger.LogDebug("[{MeshId}] Rejected unauthenticated inbound UDP handshake from {PeerId}.", meshId, remotePayload.Node.Id.Value);
                        continue;
                    }

                    await failureDetector.RecordHeartbeatAsync(remotePayload.Node.Id, token).ConfigureAwait(false);
                    await peerRegistry.AddOrUpdatePeerAsync(meshId, remotePayload.Node, PeerStatus.Active, token).ConfigureAwait(false);

                    var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), localEndpoint);
                    var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(token).ConfigureAwait(false);
                    var responsePayload = new PeerHandshakePayload
                    {
                        Node = localNode,
                        HandshakeData = localHandshakeData.IsEmpty ? Array.Empty<byte>() : localHandshakeData.ToArray()
                    };

                    var responseBytes = serializer.SerializeToBytes(responsePayload);
                    await listener.SendAsync(responseBytes, responseBytes.Length, result.RemoteEndPoint).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    logger.LogTrace(ex, "[{MeshId}] Failed to process inbound UDP handshake request.", meshId);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (SocketException ex)
        {
            logger.LogDebug(ex, "[{MeshId}] UDP handshaker listener socket exception.", meshId);
        }
    }

    private static async Task<IPAddress?> ResolveIpAddressAsync(string host, CancellationToken cancellationToken)
    {
        if (IPAddress.TryParse(host, out var literalIp))
        {
            return literalIp.IsIPv4MappedToIPv6 ? literalIp.MapToIPv4() : literalIp;
        }

        var addresses = await Dns.GetHostAddressesAsync(host, cancellationToken).ConfigureAwait(false);
        if (addresses.Length == 0)
        {
            return null;
        }

        foreach (var address in addresses)
        {
            if (address.AddressFamily == AddressFamily.InterNetwork)
            {
                return address;
            }
        }

        var first = addresses[0];
        return first.IsIPv4MappedToIPv6 ? first.MapToIPv4() : first;
    }
}