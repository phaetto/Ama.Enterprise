namespace Ama.Enterprise.P2p.Services.Discovery;

using System;
using System.Collections.Concurrent;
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
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IOptionsMonitor<UdpHandshakeOptions> optionsMonitor;
    private readonly IPeerHandshakeCoordinator handshakeCoordinator;
    private readonly ICrdtSerializer serializer;
    private readonly ILogger<UdpPeerHandshaker> logger;
    private readonly ConcurrentDictionary<long, Task> activeHandshakeTasks = new();

    private UdpClient? listener;
    private SemaphoreSlim? handshakeConcurrencyGate;
    private int boundPort;
    private CancellationTokenSource? backgroundTaskCancellationSource;
    private Task? listenTask;
    private long nextHandshakeTaskId;
    private bool isDisposed;

    private readonly Meter meter;
    private readonly Counter<long> requestsSentCounter;
    private readonly Counter<long> requestsReceivedCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="UdpPeerHandshaker"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this handshaker belongs to.</param>
    /// <param name="optionsMonitor">The options monitor providing <see cref="UdpHandshakeOptions"/>.</param>
    /// <param name="handshakeCoordinator">The coordinator handling inbound payload authentication and local payload creation.</param>
    /// <param name="serializer">The serializer used to encode and decode handshake payloads.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="meterFactory">Optional meter factory for OpenTelemetry metrics.</param>
    public UdpPeerHandshaker(
        string meshId,
        IOptionsMonitor<UdpHandshakeOptions> optionsMonitor,
        IPeerHandshakeCoordinator handshakeCoordinator,
        ICrdtSerializer serializer,
        ILogger<UdpPeerHandshaker> logger,
        IMeterFactory? meterFactory = null)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(handshakeCoordinator);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.meshTag = new KeyValuePair<string, object?>("mesh_id", this.meshId);
        this.optionsMonitor = optionsMonitor;
        this.handshakeCoordinator = handshakeCoordinator;
        this.serializer = serializer;
        this.logger = logger;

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
        var maxConcurrency = Math.Max(1, options.MaxConcurrentHandshakes);

        listener = new UdpClient(AddressFamily.InterNetworkV6);
        listener.Client.DualMode = true;
        listener.Client.ExclusiveAddressUse = true;
        listener.Client.Bind(new IPEndPoint(IPAddress.IPv6Any, options.ListenPort));
        boundPort = (listener.Client.LocalEndPoint as IPEndPoint)?.Port ?? options.ListenPort;

        handshakeConcurrencyGate = new SemaphoreSlim(maxConcurrency, maxConcurrency);
        backgroundTaskCancellationSource = new CancellationTokenSource();
        listenTask = ListenLoopAsync(listener, handshakeConcurrencyGate, backgroundTaskCancellationSource.Token);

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
        var cts = Interlocked.Exchange(ref backgroundTaskCancellationSource, null);
        if (cts is null)
        {
            return;
        }

        await cts.CancelAsync().ConfigureAwait(false);
        cts.Dispose();

        var udpListener = Interlocked.Exchange(ref listener, null);
        udpListener?.Close();
        boundPort = 0;

        var task = Interlocked.Exchange(ref listenTask, null);
        if (task is not null)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        if (!activeHandshakeTasks.IsEmpty)
        {
            try
            {
                await Task.WhenAll(activeHandshakeTasks.Values).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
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

            await client.SendAsync(requestBytes, endpoint, timeoutCts.Token).ConfigureAwait(false);
            requestsSentCounter.Add(1, meshTag);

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

        var cts = Interlocked.Exchange(ref backgroundTaskCancellationSource, null);
        if (cts is not null)
        {
            try
            {
                cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

            cts.Dispose();
        }

        Interlocked.Exchange(ref listenTask, null);

        var udpListener = Interlocked.Exchange(ref listener, null);
        udpListener?.Dispose();
        boundPort = 0;

        meter.Dispose();
        isDisposed = true;
    }

    private async Task ListenLoopAsync(UdpClient udpListener, SemaphoreSlim concurrencyGate, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            var permitAcquired = false;
            try
            {
                await concurrencyGate.WaitAsync(token).ConfigureAwait(false);
                permitAcquired = true;

                var result = await udpListener.ReceiveAsync(token).ConfigureAwait(false);

                var taskId = Interlocked.Increment(ref nextHandshakeTaskId);
                permitAcquired = false;
                var handshakeTask = Task.Run(
                    () => ProcessInboundHandshakeAsync(udpListener, result, concurrencyGate, taskId, token),
                    CancellationToken.None);

                activeHandshakeTasks[taskId] = handshakeTask;
                if (handshakeTask.IsCompleted)
                {
                    activeHandshakeTasks.TryRemove(taskId, out _);
                }
            }
            catch (OperationCanceledException)
            {
                if (permitAcquired)
                {
                    concurrencyGate.Release();
                }

                break;
            }
            catch (ObjectDisposedException)
            {
                if (permitAcquired)
                {
                    concurrencyGate.Release();
                }

                break;
            }
            catch (SocketException ex)
            {
                if (permitAcquired)
                {
                    concurrencyGate.Release();
                }

                if (token.IsCancellationRequested)
                {
                    break;
                }

                logger.LogDebug(ex, "[{MeshId}] UDP handshaker listener socket exception.", meshId);
            }
            catch (Exception ex)
            {
                if (permitAcquired)
                {
                    concurrencyGate.Release();
                }

                if (token.IsCancellationRequested)
                {
                    break;
                }

                logger.LogTrace(ex, "[{MeshId}] Unexpected error in UDP handshaker receive loop.", meshId);
            }
        }
    }

    private async Task ProcessInboundHandshakeAsync(
        UdpClient udpListener,
        UdpReceiveResult result,
        SemaphoreSlim concurrencyGate,
        long taskId,
        CancellationToken token)
    {
        try
        {
            if (token.IsCancellationRequested)
            {
                return;
            }

            requestsReceivedCounter.Add(1, meshTag);

            var remotePayload = serializer.DeserializeFromBytes<PeerHandshakePayload>(result.Buffer);
            var authenticatedPeer = await handshakeCoordinator
                .AuthenticateInboundHandshakeAsync(remotePayload, registerPeer: true, token)
                .ConfigureAwait(false);

            if (!authenticatedPeer.HasValue)
            {
                return;
            }

            var responsePayload = await handshakeCoordinator
                .CreateLocalPayloadAsync(token)
                .ConfigureAwait(false);

            var responseBytes = serializer.SerializeToBytes(responsePayload);
            await udpListener.SendAsync(responseBytes, result.RemoteEndPoint, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Failed to process inbound UDP handshake request.", meshId);
        }
        finally
        {
            activeHandshakeTasks.TryRemove(taskId, out _);
            concurrencyGate.Release();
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