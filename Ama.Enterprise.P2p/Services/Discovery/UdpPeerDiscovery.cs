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
/// <see cref="IPeerDiscovery"/> implementation that uses UDP multicast for Phase 1 peer discovery
/// and delegates Phase 2 handshaking and authentication to <see cref="IPeerHandshakeCoordinator"/>.
/// </summary>
public sealed class UdpPeerDiscovery : IPeerDiscovery, IDisposable
{
    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IOptionsMonitor<UdpDiscoveryOptions> discoveryOptionsMonitor;
    private readonly IPeerHandshakeCoordinator handshakeCoordinator;
    private readonly ILogger<UdpPeerDiscovery> logger;
    private readonly ICrdtSerializer serializer;
    private readonly ConcurrentDictionary<HandshakeAddress, byte> inFlightReverseHandshakes = new();
    private readonly ConcurrentDictionary<long, Task> activeReverseHandshakeTasks = new();

    private UdpClient? listener;
    private SemaphoreSlim? reverseHandshakeConcurrencyGate;
    private CancellationTokenSource? backgroundTaskCancellationSource;
    private Task? listenTask;
    private long nextReverseHandshakeTaskId;
    private bool isDisposed;

    private readonly Meter meter;
    private readonly Counter<long> multicastsSentCounter;
    private readonly Counter<long> multicastsReceivedCounter;
    private readonly Counter<long> peersFoundCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="UdpPeerDiscovery"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this discovery service belongs to.</param>
    /// <param name="discoveryOptionsMonitor">The monitor providing UDP discovery options.</param>
    /// <param name="handshakeCoordinator">The coordinator used to execute Phase 2 handshakes.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="serializer">The serializer used for multicast discovery messages.</param>
    /// <param name="meterFactory">Optional meter factory for OpenTelemetry metrics.</param>
    public UdpPeerDiscovery(
        string meshId,
        IOptionsMonitor<UdpDiscoveryOptions> discoveryOptionsMonitor,
        IPeerHandshakeCoordinator handshakeCoordinator,
        ILogger<UdpPeerDiscovery> logger,
        ICrdtSerializer serializer,
        IMeterFactory? meterFactory = null)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.meshTag = new KeyValuePair<string, object?>("mesh_id", this.meshId);
        this.discoveryOptionsMonitor = discoveryOptionsMonitor ?? throw new ArgumentNullException(nameof(discoveryOptionsMonitor));
        this.handshakeCoordinator = handshakeCoordinator ?? throw new ArgumentNullException(nameof(handshakeCoordinator));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.UdpPeerDiscovery") ?? new Meter("Ama.Enterprise.P2p.UdpPeerDiscovery");
        this.multicastsSentCounter = this.meter.CreateCounter<long>("p2p.discovery.udp.multicasts_sent", "multicasts", "Total UDP multicasts sent");
        this.multicastsReceivedCounter = this.meter.CreateCounter<long>("p2p.discovery.udp.multicasts_received", "multicasts", "Total UDP multicasts received");
        this.peersFoundCounter = this.meter.CreateCounter<long>("p2p.discovery.udp.peers_found", "peers", "Total peers successfully found via UDP");
    }

    /// <inheritdoc />
    public TimeSpan DiscoveryInterval => discoveryOptionsMonitor.Get(meshId).DiscoveryInterval;

    /// <inheritdoc />
    public Task StartListeningAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var options = discoveryOptionsMonitor.Get(meshId);
        var maxReverseConcurrency = Math.Max(1, options.MaxConcurrentReverseHandshakes);

        inFlightReverseHandshakes.Clear();
        reverseHandshakeConcurrencyGate = new SemaphoreSlim(maxReverseConcurrency, maxReverseConcurrency);
        backgroundTaskCancellationSource = new CancellationTokenSource();

        var multicastAddress = IPAddress.Parse(options.MulticastAddress);
        var addressFamily = multicastAddress.AddressFamily;

        var localIpEndpoint = new IPEndPoint(addressFamily == AddressFamily.InterNetworkV6 ? IPAddress.IPv6Any : IPAddress.Any, options.MulticastPort);
        listener = new UdpClient(addressFamily);

        listener.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        listener.Client.Bind(localIpEndpoint);
        listener.JoinMulticastGroup(multicastAddress);

        listenTask = ListenLoopAsync(listener, reverseHandshakeConcurrencyGate, backgroundTaskCancellationSource.Token);

        logger.LogInformation(
            "[{MeshId}] UDP Peer Discovery started passive listening on multicast group {Address}:{Port}.",
            meshId,
            options.MulticastAddress,
            options.MulticastPort);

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

        try
        {
            await cts.CancelAsync().ConfigureAwait(false);

            var udpListener = Interlocked.Exchange(ref listener, null);
            udpListener?.Close();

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

            if (!activeReverseHandshakeTasks.IsEmpty)
            {
                try
                {
                    await Task.WhenAll(activeReverseHandshakeTasks.Values).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
            }
        }
        finally
        {
            cts.Dispose();
        }
    }

    /// <inheritdoc />
    public async Task<IEnumerable<PeerNode>> DiscoverPeersAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var options = discoveryOptionsMonitor.Get(meshId);

        var targetAddress = IPAddress.Parse(options.MulticastAddress);
        var addressFamily = targetAddress.AddressFamily;

        using var client = new UdpClient(addressFamily);
        client.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        client.Client.Bind(new IPEndPoint(addressFamily == AddressFamily.InterNetworkV6 ? IPAddress.IPv6Any : IPAddress.Any, 0));

        var localHandshakeAddress = handshakeCoordinator.LocalHandshakeAddress;
        var discoveryPayload = new UdpDiscoveryMessage
        {
            MeshId = meshId,
            HandshakeAddress = localHandshakeAddress.Value
        };

        var requestBytes = serializer.SerializeToBytes(discoveryPayload);
        var targetEndpoint = new IPEndPoint(targetAddress, options.MulticastPort);

        await client.SendAsync(requestBytes, targetEndpoint, cancellationToken).ConfigureAwait(false);
        multicastsSentCounter.Add(1, meshTag);

        using var receiveTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        receiveTimeoutCts.CancelAfter(options.DiscoveryTimeout);

        var seenAddresses = new HashSet<HandshakeAddress>();

        try
        {
            while (!receiveTimeoutCts.Token.IsCancellationRequested)
            {
                var result = await client.ReceiveAsync(receiveTimeoutCts.Token).ConfigureAwait(false);

                try
                {
                    var pong = serializer.DeserializeFromBytes<UdpDiscoveryMessage>(result.Buffer);

                    if (!string.Equals(pong.MeshId, meshId, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    if (!HandshakeAddress.TryParse(pong.HandshakeAddress, out var advertisedAddress))
                    {
                        continue;
                    }

                    var resolvedAddress = advertisedAddress.WithFallbackHost(result.RemoteEndPoint.Address);
                    if (IsSelfAddress(advertisedAddress, resolvedAddress, localHandshakeAddress, result.RemoteEndPoint.Address))
                    {
                        continue;
                    }

                    seenAddresses.Add(resolvedAddress);
                }
                catch (Exception ex)
                {
                    logger.LogTrace(ex, "[{MeshId}] Error processing UDP multicast response.", meshId);
                }
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (seenAddresses.Count == 0)
        {
            return Array.Empty<PeerNode>();
        }

        var maxConcurrency = Math.Max(1, options.MaxConcurrentReverseHandshakes);
        var discoveredPeers = await handshakeCoordinator
            .HandshakeBatchAsync(
                seenAddresses,
                options.DiscoveryTimeout,
                registerPeer: false,
                maxConcurrency: maxConcurrency,
                cancellationToken: cancellationToken)
            .ConfigureAwait(false);

        peersFoundCounter.Add(discoveredPeers.Count, meshTag);
        return discoveredPeers;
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

        meter.Dispose();
        isDisposed = true;
    }

    private async Task ListenLoopAsync(UdpClient multicastListener, SemaphoreSlim concurrencyGate, CancellationToken token)
    {
        try
        {
            while (!token.IsCancellationRequested)
            {
                var result = await multicastListener.ReceiveAsync(token).ConfigureAwait(false);

                try
                {
                    var ping = serializer.DeserializeFromBytes<UdpDiscoveryMessage>(result.Buffer);

                    if (!string.Equals(ping.MeshId, meshId, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    multicastsReceivedCounter.Add(1, meshTag);

                    var localHandshakeAddress = handshakeCoordinator.LocalHandshakeAddress;
                    var pong = new UdpDiscoveryMessage
                    {
                        MeshId = meshId,
                        HandshakeAddress = localHandshakeAddress.Value
                    };

                    var responseBytes = serializer.SerializeToBytes(pong);
                    await multicastListener.SendAsync(responseBytes, result.RemoteEndPoint, token).ConfigureAwait(false);

                    if (!HandshakeAddress.TryParse(ping.HandshakeAddress, out var advertisedPingAddress))
                    {
                        continue;
                    }

                    var resolvedPingAddress = advertisedPingAddress.WithFallbackHost(result.RemoteEndPoint.Address);
                    if (IsSelfAddress(advertisedPingAddress, resolvedPingAddress, localHandshakeAddress, result.RemoteEndPoint.Address))
                    {
                        continue;
                    }

                    if (!inFlightReverseHandshakes.TryAdd(resolvedPingAddress, 0))
                    {
                        logger.LogTrace("[{MeshId}] Skipping duplicate in-flight reverse handshake for {TargetAddress}.", meshId, resolvedPingAddress);
                        continue;
                    }

                    if (!concurrencyGate.Wait(0))
                    {
                        inFlightReverseHandshakes.TryRemove(resolvedPingAddress, out _);
                        logger.LogDebug("[{MeshId}] Throttling reverse handshake for {TargetAddress} because max concurrency was reached.", meshId, resolvedPingAddress);
                        continue;
                    }

                    var taskId = Interlocked.Increment(ref nextReverseHandshakeTaskId);
                    var reverseTask = Task.Run(
                        () => ExecuteReverseHandshakeAsync(resolvedPingAddress, concurrencyGate, taskId, token),
                        CancellationToken.None);

                    activeReverseHandshakeTasks[taskId] = reverseTask;
                    if (reverseTask.IsCompleted)
                    {
                        activeReverseHandshakeTasks.TryRemove(taskId, out _);
                    }
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    logger.LogTrace(ex, "[{MeshId}] Ignored malformed UDP multicast ping.", meshId);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        catch (SocketException ex)
        {
            logger.LogDebug(ex, "[{MeshId}] UDP multicast listener socket exception.", meshId);
        }
    }

    private async Task ExecuteReverseHandshakeAsync(
        HandshakeAddress targetAddress,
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

            var options = discoveryOptionsMonitor.Get(meshId);
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeoutCts.CancelAfter(options.DiscoveryTimeout);

            await handshakeCoordinator
                .HandshakeAsync(targetAddress, registerPeer: true, timeoutCts.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Failed to process active reverse handshake for {TargetAddress}.", meshId, targetAddress);
        }
        finally
        {
            concurrencyGate.Release();
            inFlightReverseHandshakes.TryRemove(targetAddress, out _);
            activeReverseHandshakeTasks.TryRemove(taskId, out _);
        }
    }

    private static bool IsSelfAddress(
        HandshakeAddress advertisedAddress,
        HandshakeAddress resolvedAddress,
        HandshakeAddress localAddress,
        IPAddress observedRemoteIp)
    {
        if (localAddress.IsEmpty)
        {
            return false;
        }

        if (resolvedAddress.Equals(localAddress))
        {
            return true;
        }

        if (advertisedAddress.Equals(localAddress) && LocalNetworkAddressCache.IsLocalAddress(observedRemoteIp))
        {
            return true;
        }

        if (resolvedAddress.TryGetHostAndPort(out var resolvedHost, out _) &&
            IPAddress.TryParse(resolvedHost, out var resolvedIp) &&
            LocalNetworkAddressCache.IsLocalAddress(resolvedIp) &&
            localAddress.WithFallbackHost(resolvedIp).Equals(resolvedAddress))
        {
            return true;
        }

        return false;
    }
}