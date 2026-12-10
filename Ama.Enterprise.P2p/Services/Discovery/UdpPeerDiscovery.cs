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
    private readonly IOptionsMonitor<UdpDiscoveryOptions> discoveryOptionsMonitor;
    private readonly IPeerHandshakeCoordinator handshakeCoordinator;
    private readonly ILogger<UdpPeerDiscovery> logger;
    private readonly ICrdtSerializer serializer;

    private UdpClient? listener;
    private CancellationTokenSource? backgroundTaskCancellationSource;
    private Task? listenTask;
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
        backgroundTaskCancellationSource = new CancellationTokenSource();

        var multicastAddress = IPAddress.Parse(options.MulticastAddress);
        var addressFamily = multicastAddress.AddressFamily;

        var localIpEndpoint = new IPEndPoint(addressFamily == AddressFamily.InterNetworkV6 ? IPAddress.IPv6Any : IPAddress.Any, options.MulticastPort);
        listener = new UdpClient(addressFamily);

        listener.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        listener.Client.Bind(localIpEndpoint);
        listener.JoinMulticastGroup(multicastAddress);

        listenTask = ListenLoopAsync(backgroundTaskCancellationSource.Token);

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
    }

    /// <inheritdoc />
    public async Task<IEnumerable<PeerNode>> DiscoverPeersAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
        var options = discoveryOptionsMonitor.Get(meshId);
        var discoveredPeers = new ConcurrentBag<PeerNode>();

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

        await client.SendAsync(requestBytes, requestBytes.Length, targetEndpoint).ConfigureAwait(false);
        multicastsSentCounter.Add(1, tags);

        using var receiveTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        receiveTimeoutCts.CancelAfter(options.DiscoveryTimeout);

        var seenAddresses = new HashSet<HandshakeAddress>();
        var handshakeTasks = new List<Task>();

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

                    if (seenAddresses.Add(resolvedAddress))
                    {
                        handshakeTasks.Add(PerformHandshakeAsync(resolvedAddress, options.DiscoveryTimeout, discoveredPeers, cancellationToken));
                    }
                }
                catch (Exception ex)
                {
                    logger.LogTrace(ex, "[{MeshId}] Error processing UDP multicast response.", meshId);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }

        if (handshakeTasks.Count > 0)
        {
            try
            {
                await Task.WhenAll(handshakeTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        peersFoundCounter.Add(discoveredPeers.Count, tags);
        return discoveredPeers;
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

        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };

        try
        {
            while (!token.IsCancellationRequested)
            {
                var result = await listener.ReceiveAsync(token).ConfigureAwait(false);

                try
                {
                    var ping = serializer.DeserializeFromBytes<UdpDiscoveryMessage>(result.Buffer);

                    if (!string.Equals(ping.MeshId, meshId, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    multicastsReceivedCounter.Add(1, tags);

                    var localHandshakeAddress = handshakeCoordinator.LocalHandshakeAddress;
                    var pong = new UdpDiscoveryMessage
                    {
                        MeshId = meshId,
                        HandshakeAddress = localHandshakeAddress.Value
                    };

                    var responseBytes = serializer.SerializeToBytes(pong);
                    await listener.SendAsync(responseBytes, responseBytes.Length, result.RemoteEndPoint).ConfigureAwait(false);

                    if (!HandshakeAddress.TryParse(ping.HandshakeAddress, out var advertisedPingAddress))
                    {
                        continue;
                    }

                    var resolvedPingAddress = advertisedPingAddress.WithFallbackHost(result.RemoteEndPoint.Address);
                    if (IsSelfAddress(advertisedPingAddress, resolvedPingAddress, localHandshakeAddress, result.RemoteEndPoint.Address))
                    {
                        continue;
                    }

                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            var options = discoveryOptionsMonitor.Get(meshId);
                            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(token);
                            timeoutCts.CancelAfter(options.DiscoveryTimeout);

                            await handshakeCoordinator
                                .HandshakeAsync(resolvedPingAddress, registerPeer: true, timeoutCts.Token)
                                .ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                        }
                        catch (Exception ex)
                        {
                            logger.LogTrace(ex, "[{MeshId}] Failed to process active reverse handshake for {TargetAddress}.", meshId, resolvedPingAddress);
                        }
                    }, token);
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
        catch (SocketException ex)
        {
            logger.LogDebug(ex, "[{MeshId}] UDP multicast listener socket exception.", meshId);
        }
    }

    private async Task PerformHandshakeAsync(
        HandshakeAddress targetAddress,
        TimeSpan timeout,
        ConcurrentBag<PeerNode> discoveredPeers,
        CancellationToken cancellationToken)
    {
        try
        {
            using var handshakeTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            handshakeTimeoutCts.CancelAfter(timeout);

            var discoveredPeer = await handshakeCoordinator
                .HandshakeAsync(targetAddress, registerPeer: false, handshakeTimeoutCts.Token)
                .ConfigureAwait(false);

            if (discoveredPeer.HasValue)
            {
                discoveredPeers.Add(discoveredPeer.Value);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] UDP discovery handshake failed for {TargetAddress}.", meshId, targetAddress);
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

        if (advertisedAddress.Equals(localAddress))
        {
            var normalizedIp = observedRemoteIp.IsIPv4MappedToIPv6
                ? observedRemoteIp.MapToIPv4()
                : observedRemoteIp;

            return IPAddress.IsLoopback(normalizedIp) ||
                   normalizedIp.Equals(IPAddress.Any) ||
                   normalizedIp.Equals(IPAddress.IPv6Any);
        }

        return false;
    }
}