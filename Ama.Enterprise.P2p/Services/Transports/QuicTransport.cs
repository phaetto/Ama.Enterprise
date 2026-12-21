namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.IO;
using System.Net;
using System.Net.Quic;
using System.Net.Security;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Implements isolated outbound transport using multiplexed QUIC streams with departed-peer eviction and non-blocking async disposal.
/// </summary>
public sealed class QuicTransport : ITransport, IPeerTopologyObserver, IAsyncDisposable, IDisposable
{
    private static readonly TimeSpan DefaultSendTimeout = TimeSpan.FromSeconds(5);

    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IOptionsMonitor<QuicTransportOptions> optionsMonitor;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<QuicTransport> logger;

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    private readonly Lock endpointMapLock = new();
    private readonly Dictionary<QuicPeerEndpoint, EndpointLock> endpointLocks = new();
    private readonly ConcurrentDictionary<QuicPeerEndpoint, QuicConnection> activeConnections = new();
    private readonly ConcurrentDictionary<PeerId, QuicPeerEndpoint> peerEndpoints = new();
    private int disposedState;

    public QuicTransport(
        string meshId,
        IOptionsMonitor<QuicTransportOptions> optionsMonitor,
        IMeshWireEncoder wireEncoder,
        ILogger<QuicTransport> logger,
        IMeterFactory? meterFactory = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(wireEncoder);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.meshTag = new KeyValuePair<string, object?>("mesh_id", this.meshId);
        this.optionsMonitor = optionsMonitor;
        this.wireEncoder = wireEncoder;
        this.logger = logger;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.QuicTransport") ?? new Meter("Ama.Enterprise.P2p.QuicTransport");
        this.messagesSentCounter = this.meter.CreateCounter<long>(
            "p2p.transport.quic.messages_sent",
            "messages",
            "Total messages sent via QUIC transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.quic.payload_bytes",
            "bytes",
            "Size of outbound QUIC payload in bytes");
    }

    /// <summary>
    /// Gets the number of currently pooled outbound QUIC connections.
    /// </summary>
    public int ActiveConnectionCount => activeConnections.Count;

    /// <summary>
    /// Gets the number of currently tracked per-endpoint synchronization locks.
    /// </summary>
    public int ActiveEndpointLockCount
    {
        get
        {
            lock (endpointMapLock)
            {
                return endpointLocks.Count;
            }
        }
    }

    /// <inheritdoc />
    public bool CanHandle(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return endpoint is QuicPeerEndpoint;
    }

    /// <inheritdoc />
    public async Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(message);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedState) != 0, this);

        if (!string.Equals(message.MeshId, meshId, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Message MeshId '{message.MeshId}' does not match Transport MeshId '{meshId}'.");
        }

        if (endpoint is not QuicPeerEndpoint quicEndpoint)
        {
            logger.LogWarning("[{MeshId}] Cannot send QUIC message. Target endpoint is not a QuicPeerEndpoint: {Type}", meshId, endpoint.GetType().Name);
            return;
        }

        if (string.IsNullOrWhiteSpace(quicEndpoint.Host))
        {
            throw new ArgumentException("Endpoint host cannot be null or empty.", nameof(endpoint));
        }

        if (quicEndpoint.Port is <= 0 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(endpoint), "Endpoint port must be between 1 and 65535.");
        }

        if (!QuicConnection.IsSupported)
        {
            logger.LogError("[{MeshId}] QUIC is not supported on this platform natively. Operations aborted.", meshId);
            throw new PlatformNotSupportedException("System.Net.Quic is not supported on this operating system.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        var options = optionsMonitor.Get(meshId);
        var effectiveTimeout = options.SendTimeout > TimeSpan.Zero ? options.SendTimeout : DefaultSendTimeout;

        using var frameWriter = new PooledByteBufferWriter();
        frameWriter.GetSpan(sizeof(int));
        frameWriter.Advance(sizeof(int));
        wireEncoder.EncodeToBuffer(message, frameWriter);
        var payloadLength = frameWriter.WrittenCount - sizeof(int);
        frameWriter.WriteInt32LittleEndianAt(0, payloadLength);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(effectiveTimeout);

        var maxAttempts = activeConnections.ContainsKey(quicEndpoint) ? 2 : 1;
        for (int attempt = 1; attempt <= maxAttempts; attempt++)
        {
            QuicConnectionLease lease;
            try
            {
                lease = await GetOrConnectAsync(quicEndpoint, options, effectiveTimeout, cts.Token, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
            {
                logger.LogWarning(
                    ex,
                    "[{MeshId}] QUIC connect to {Host}:{Port} timed out after {TimeoutMs}ms.",
                    meshId,
                    quicEndpoint.Host,
                    quicEndpoint.Port,
                    effectiveTimeout.TotalMilliseconds);

                throw new TimeoutException(
                    $"[{meshId}] QUIC connect to {quicEndpoint.Host}:{quicEndpoint.Port} timed out after {effectiveTimeout.TotalMilliseconds:F0}ms.",
                    ex);
            }

            try
            {
                // QUIC opens an independent unidirectional stream per payload without holding the connection lock,
                // preserving native stream multiplexing and preventing head-of-line blocking.
                await using var stream = await lease.Connection.OpenOutboundStreamAsync(QuicStreamType.Unidirectional, cts.Token).ConfigureAwait(false);

                await stream.WriteAsync(frameWriter.WrittenMemory, cts.Token).ConfigureAwait(false);
                stream.CompleteWrites();
                break;
            }
            catch (Exception ex) when (ex is QuicException or SocketException or IOException or ObjectDisposedException &&
                                       lease.Reused &&
                                       attempt < maxAttempts &&
                                       !cts.Token.IsCancellationRequested)
            {
                await RemoveAndDisposeConnectionAsync(quicEndpoint, lease.Connection).ConfigureAwait(false);
                logger.LogDebug(
                    ex,
                    "[{MeshId}] Stale cached QUIC connection to {Host}:{Port} failed. Retrying once with a fresh connection.",
                    meshId,
                    quicEndpoint.Host,
                    quicEndpoint.Port);
            }
            catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
            {
                logger.LogWarning(
                    ex,
                    "[{MeshId}] QUIC transport send to {Host}:{Port} timed out after {TimeoutMs}ms.",
                    meshId,
                    quicEndpoint.Host,
                    quicEndpoint.Port,
                    effectiveTimeout.TotalMilliseconds);

                throw new TimeoutException(
                    $"[{meshId}] QUIC transport send to {quicEndpoint.Host}:{quicEndpoint.Port} timed out after {effectiveTimeout.TotalMilliseconds:F0}ms.",
                    ex);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex) when (ex is QuicException or SocketException or IOException or TimeoutException or ObjectDisposedException)
            {
                await RemoveAndDisposeConnectionAsync(quicEndpoint, lease.Connection).ConfigureAwait(false);
                logger.LogWarning(ex, "[{MeshId}] QUIC transport failure when communicating with {Host}:{Port}.", meshId, quicEndpoint.Host, quicEndpoint.Port);
                throw;
            }
        }

        messagesSentCounter.Add(1, meshTag);
        payloadBytesHistogram.Record(payloadLength, meshTag);

        logger.LogTrace("[{MeshId}] Successfully dispatched {Bytes} bytes via multiplexed QUIC to {Host}:{Port}", meshId, payloadLength, quicEndpoint.Host, quicEndpoint.Port);
    }

    /// <summary>
    /// Asynchronously evicts and disposes any cached QUIC connection and per-endpoint lock associated with the specified departed endpoint.
    /// </summary>
    /// <param name="endpoint">The departed peer endpoint to evict.</param>
    /// <returns><see langword="true"/> if an active connection or lock entry was found and evicted; otherwise, <see langword="false"/>.</returns>
    public async ValueTask<bool> EvictEndpointAsync(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (!TryDetachEndpointResources(endpoint, out var connectionToDispose, out var lockToDispose))
        {
            return false;
        }

        if (connectionToDispose is not null)
        {
            await SafeDisposeConnectionAsync(connectionToDispose).ConfigureAwait(false);
        }

        lockToDispose?.Semaphore.Dispose();
        return true;
    }

    /// <summary>
    /// Initiates non-blocking eviction of any cached QUIC connection and per-endpoint lock associated with the specified departed endpoint.
    /// </summary>
    /// <param name="endpoint">The departed peer endpoint to evict.</param>
    /// <returns><see langword="true"/> if an active connection or lock entry was found and evicted; otherwise, <see langword="false"/>.</returns>
    public bool EvictEndpoint(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (!TryDetachEndpointResources(endpoint, out var connectionToDispose, out var lockToDispose))
        {
            return false;
        }

        if (connectionToDispose is not null)
        {
            _ = SafeDisposeConnectionAsync(connectionToDispose);
        }

        lockToDispose?.Semaphore.Dispose();
        return true;
    }

    /// <inheritdoc />
    public async Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (!string.Equals(meshId, this.meshId, StringComparison.Ordinal) || node.Id.Value == Guid.Empty)
        {
            return;
        }

        QuicPeerEndpoint? previousEndpoint = null;
        if (node.Endpoint is QuicPeerEndpoint quicEndpoint)
        {
            if (peerEndpoints.TryGetValue(node.Id, out var existingEndpoint) && existingEndpoint != quicEndpoint)
            {
                previousEndpoint = existingEndpoint;
            }

            peerEndpoints[node.Id] = quicEndpoint;
        }
        else if (peerEndpoints.TryRemove(node.Id, out var removedEndpoint))
        {
            previousEndpoint = removedEndpoint;
        }

        if (previousEndpoint is not null && !IsEndpointReferencedByAnyPeer(previousEndpoint))
        {
            await EvictEndpointAsync(previousEndpoint).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (!string.Equals(meshId, this.meshId, StringComparison.Ordinal) || peerId.Value == Guid.Empty)
        {
            return;
        }

        if (peerEndpoints.TryRemove(peerId, out var departedEndpoint) && !IsEndpointReferencedByAnyPeer(departedEndpoint))
        {
            await EvictEndpointAsync(departedEndpoint).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (newStatus == PeerStatus.Dead)
        {
            return OnPeerDepartedAsync(meshId, peerId, cancellationToken);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (!TryBeginDispose(out var connectionsToDispose, out var locksToDispose))
        {
            return;
        }

        if (connectionsToDispose is not null)
        {
            foreach (var connection in connectionsToDispose)
            {
                await SafeDisposeConnectionAsync(connection).ConfigureAwait(false);
            }
        }

        if (locksToDispose is not null)
        {
            foreach (var entry in locksToDispose)
            {
                entry.Semaphore.Dispose();
            }
        }

        peerEndpoints.Clear();
        meter.Dispose();
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (!TryBeginDispose(out var connectionsToDispose, out var locksToDispose))
        {
            return;
        }

        if (connectionsToDispose is not null)
        {
            foreach (var connection in connectionsToDispose)
            {
                _ = SafeDisposeConnectionAsync(connection);
            }
        }

        if (locksToDispose is not null)
        {
            foreach (var entry in locksToDispose)
            {
                entry.Semaphore.Dispose();
            }
        }

        peerEndpoints.Clear();
        meter.Dispose();
    }

    private async Task<QuicConnectionLease> GetOrConnectAsync(
        QuicPeerEndpoint quicEndpoint,
        QuicTransportOptions options,
        TimeSpan effectiveTimeout,
        CancellationToken effectiveToken,
        CancellationToken callerToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedState) != 0, this);

        if (activeConnections.TryGetValue(quicEndpoint, out var existing))
        {
            return new QuicConnectionLease(existing, true);
        }

        var endpointLock = AcquireEndpointLock(quicEndpoint);
        var lockAcquired = false;

        try
        {
            try
            {
                await endpointLock.Semaphore.WaitAsync(effectiveToken).ConfigureAwait(false);
                lockAcquired = true;
            }
            catch (OperationCanceledException ex) when (!callerToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"[{meshId}] Timed out after {effectiveTimeout.TotalMilliseconds:F0}ms waiting to connect via QUIC to {quicEndpoint.Host}:{quicEndpoint.Port}.",
                    ex);
            }

            if (activeConnections.TryGetValue(quicEndpoint, out existing))
            {
                return new QuicConnectionLease(existing, true);
            }

            var clientOptions = new QuicClientConnectionOptions
            {
                RemoteEndPoint = new DnsEndPoint(quicEndpoint.Host, quicEndpoint.Port),
                DefaultStreamErrorCode = 0x01,
                DefaultCloseErrorCode = 0x02,
                MaxInboundUnidirectionalStreams = 100,
                MaxInboundBidirectionalStreams = 10,
                ClientAuthenticationOptions = new SslClientAuthenticationOptions
                {
                    ApplicationProtocols = new List<SslApplicationProtocol> { new(options.AlpnProtocol) },
                    RemoteCertificateValidationCallback = options.RemoteCertificateValidationCallback
                }
            };

            var connection = await QuicConnection.ConnectAsync(clientOptions, effectiveToken).ConfigureAwait(false);
            activeConnections[quicEndpoint] = connection;
            return new QuicConnectionLease(connection, false);
        }
        finally
        {
            await ReleaseEndpointLockAsync(quicEndpoint, endpointLock, lockAcquired).ConfigureAwait(false);
        }
    }

    private EndpointLock AcquireEndpointLock(QuicPeerEndpoint endpoint)
    {
        lock (endpointMapLock)
        {
            ObjectDisposedException.ThrowIf(disposedState != 0, this);

            if (!endpointLocks.TryGetValue(endpoint, out var entry))
            {
                entry = new EndpointLock();
                endpointLocks[endpoint] = entry;
            }

            entry.Evicted = false;
            entry.ActiveUsers++;
            return entry;
        }
    }

    private async ValueTask ReleaseEndpointLockAsync(QuicPeerEndpoint endpoint, EndpointLock entry, bool lockAcquired)
    {
        if (lockAcquired)
        {
            entry.Semaphore.Release();
        }

        var shouldDispose = false;
        lock (endpointMapLock)
        {
            entry.ActiveUsers--;
            if (entry.ActiveUsers == 0 && (entry.Evicted || disposedState != 0))
            {
                if (endpointLocks.TryGetValue(endpoint, out var current) && ReferenceEquals(current, entry))
                {
                    endpointLocks.Remove(endpoint);
                }

                shouldDispose = true;
            }
        }

        if (shouldDispose)
        {
            if (activeConnections.TryRemove(endpoint, out var lingeringConnection))
            {
                await SafeDisposeConnectionAsync(lingeringConnection).ConfigureAwait(false);
            }

            entry.Semaphore.Dispose();
        }
    }

    private bool TryDetachEndpointResources(
        PeerEndpoint endpoint,
        out QuicConnection? connectionToDispose,
        out EndpointLock? lockToDispose)
    {
        connectionToDispose = null;
        lockToDispose = null;

        if (endpoint is not QuicPeerEndpoint quicEndpoint)
        {
            return false;
        }

        var evicted = false;

        if (activeConnections.TryRemove(quicEndpoint, out connectionToDispose))
        {
            evicted = true;
        }

        lock (endpointMapLock)
        {
            if (endpointLocks.TryGetValue(quicEndpoint, out var entry))
            {
                evicted = true;
                entry.Evicted = true;
                if (entry.ActiveUsers == 0)
                {
                    endpointLocks.Remove(quicEndpoint);
                    lockToDispose = entry;
                }
            }
        }

        return evicted;
    }

    private bool TryBeginDispose(
        out List<QuicConnection>? connectionsToDispose,
        out List<EndpointLock>? locksToDispose)
    {
        connectionsToDispose = null;
        locksToDispose = null;

        if (Interlocked.Exchange(ref disposedState, 1) != 0)
        {
            return false;
        }

        foreach (var kvp in activeConnections)
        {
            if (activeConnections.TryRemove(kvp.Key, out var connection))
            {
                connectionsToDispose ??= new List<QuicConnection>();
                connectionsToDispose.Add(connection);
            }
        }

        lock (endpointMapLock)
        {
            foreach (var entry in endpointLocks.Values)
            {
                entry.Evicted = true;
                if (entry.ActiveUsers == 0)
                {
                    locksToDispose ??= new List<EndpointLock>();
                    locksToDispose.Add(entry);
                }
            }

            endpointLocks.Clear();
        }

        return true;
    }

    private async Task RemoveAndDisposeConnectionAsync(QuicPeerEndpoint quicEndpoint, QuicConnection brokenConnection)
    {
        if (activeConnections.TryRemove(KeyValuePair.Create(quicEndpoint, brokenConnection)))
        {
            await SafeDisposeConnectionAsync(brokenConnection).ConfigureAwait(false);
        }
    }

    private bool IsEndpointReferencedByAnyPeer(QuicPeerEndpoint target)
    {
        foreach (var mapped in peerEndpoints.Values)
        {
            if (mapped == target)
            {
                return true;
            }
        }

        return false;
    }

    private static async Task SafeDisposeConnectionAsync(QuicConnection connection)
    {
        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private sealed class EndpointLock
    {
        public SemaphoreSlim Semaphore { get; } = new(1, 1);
        public int ActiveUsers;
        public bool Evicted;
    }

    private readonly record struct QuicConnectionLease(QuicConnection Connection, bool Reused);
}