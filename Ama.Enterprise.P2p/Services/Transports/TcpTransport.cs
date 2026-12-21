namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.IO;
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
/// Implements isolated outbound transport using pooled TCP streams with departed-peer connection and lock eviction.
/// </summary>
public sealed class TcpTransport : ITransport, IPeerTopologyObserver, IDisposable
{
    private static readonly TimeSpan DefaultSendTimeout = TimeSpan.FromSeconds(5);

    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<TcpTransport> logger;
    private readonly IOptionsMonitor<TcpTransportOptions>? optionsMonitor;

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    private readonly Lock endpointMapLock = new();
    private readonly Dictionary<TcpPeerEndpoint, EndpointLock> endpointLocks = new();
    private readonly ConcurrentDictionary<TcpPeerEndpoint, ConnectionState> activeConnections = new();
    private readonly ConcurrentDictionary<PeerId, TcpPeerEndpoint> peerEndpoints = new();
    private int disposedState;

    public TcpTransport(
        string meshId,
        IMeshWireEncoder wireEncoder,
        ILogger<TcpTransport> logger,
        IMeterFactory? meterFactory = null,
        IOptionsMonitor<TcpTransportOptions>? optionsMonitor = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(wireEncoder);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.meshTag = new KeyValuePair<string, object?>("mesh_id", this.meshId);
        this.wireEncoder = wireEncoder;
        this.logger = logger;
        this.optionsMonitor = optionsMonitor;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.TcpTransport") ?? new Meter("Ama.Enterprise.P2p.TcpTransport");
        this.messagesSentCounter = this.meter.CreateCounter<long>(
            "p2p.transport.tcp.messages_sent",
            "messages",
            "Total messages sent via TCP transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.tcp.payload_bytes",
            "bytes",
            "Size of outbound TCP payload in bytes");
    }

    /// <summary>
    /// Gets the number of currently pooled outbound TCP connections.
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
        return endpoint is TcpPeerEndpoint;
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

        if (endpoint is not TcpPeerEndpoint tcpEndpoint)
        {
            logger.LogWarning("[{MeshId}] Cannot send TCP message. Target endpoint is not a TcpPeerEndpoint: {Type}", meshId, endpoint.GetType().Name);
            return;
        }

        if (string.IsNullOrWhiteSpace(tcpEndpoint.Host))
        {
            throw new ArgumentException("Endpoint host cannot be null or empty.", nameof(endpoint));
        }

        if (tcpEndpoint.Port is <= 0 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(endpoint), "Endpoint port must be between 1 and 65535.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        var configuredTimeout = optionsMonitor?.Get(meshId).SendTimeout ?? DefaultSendTimeout;
        var effectiveTimeout = configuredTimeout > TimeSpan.Zero ? configuredTimeout : DefaultSendTimeout;

        using var frameWriter = new PooledByteBufferWriter();
        frameWriter.GetSpan(sizeof(int));
        frameWriter.Advance(sizeof(int));
        wireEncoder.EncodeToBuffer(message, frameWriter);
        var payloadLength = frameWriter.WrittenCount - sizeof(int);
        frameWriter.WriteInt32LittleEndianAt(0, payloadLength);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(effectiveTimeout);

        var endpointLock = AcquireEndpointLock(tcpEndpoint);
        var lockAcquired = false;

        try
        {
            try
            {
                await endpointLock.Semaphore.WaitAsync(cts.Token).ConfigureAwait(false);
                lockAcquired = true;
            }
            catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"[{meshId}] Timed out after {effectiveTimeout.TotalMilliseconds:F0}ms waiting to send via TCP to {tcpEndpoint.Host}:{tcpEndpoint.Port}.",
                    ex);
            }

            var maxAttempts = activeConnections.ContainsKey(tcpEndpoint) ? 2 : 1;
            for (int attempt = 1; attempt <= maxAttempts; attempt++)
            {
                var reusedConnection = activeConnections.TryGetValue(tcpEndpoint, out var connection);
                try
                {
                    if (!reusedConnection || connection is null)
                    {
                        var client = new TcpClient
                        {
                            NoDelay = true
                        };
                        client.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);

                        try
                        {
                            await client.ConnectAsync(tcpEndpoint.Host, tcpEndpoint.Port, cts.Token).ConfigureAwait(false);
                        }
                        catch
                        {
                            client.Dispose();
                            throw;
                        }

                        connection = new ConnectionState(client);
                        activeConnections[tcpEndpoint] = connection;
                    }

                    await connection.Stream.WriteAsync(frameWriter.WrittenMemory, cts.Token).ConfigureAwait(false);
                    break;
                }
                catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException &&
                                           reusedConnection &&
                                           attempt < maxAttempts &&
                                           !cts.Token.IsCancellationRequested)
                {
                    if (activeConnections.TryRemove(tcpEndpoint, out var staleConnection))
                    {
                        staleConnection.Dispose();
                    }

                    logger.LogDebug(
                        ex,
                        "[{MeshId}] Stale cached TCP connection to {Host}:{Port} failed. Retrying once with a fresh connection.",
                        meshId,
                        tcpEndpoint.Host,
                        tcpEndpoint.Port);
                }
                catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
                {
                    if (activeConnections.TryRemove(tcpEndpoint, out var timedOutConnection))
                    {
                        timedOutConnection.Dispose();
                    }

                    logger.LogWarning(
                        ex,
                        "[{MeshId}] TCP transport send to {Host}:{Port} timed out after {TimeoutMs}ms.",
                        meshId,
                        tcpEndpoint.Host,
                        tcpEndpoint.Port,
                        effectiveTimeout.TotalMilliseconds);

                    throw new TimeoutException(
                        $"[{meshId}] TCP transport send to {tcpEndpoint.Host}:{tcpEndpoint.Port} timed out after {effectiveTimeout.TotalMilliseconds:F0}ms.",
                        ex);
                }
                catch (OperationCanceledException)
                {
                    if (activeConnections.TryRemove(tcpEndpoint, out var canceledConnection))
                    {
                        canceledConnection.Dispose();
                    }

                    throw;
                }
                catch (Exception ex) when (ex is SocketException or IOException or TimeoutException or ObjectDisposedException)
                {
                    if (activeConnections.TryRemove(tcpEndpoint, out var brokenConnection))
                    {
                        brokenConnection.Dispose();
                    }

                    logger.LogWarning(ex, "[{MeshId}] TCP transport failure when communicating with {Host}:{Port}.", meshId, tcpEndpoint.Host, tcpEndpoint.Port);
                    throw;
                }
            }

            messagesSentCounter.Add(1, meshTag);
            payloadBytesHistogram.Record(payloadLength, meshTag);

            logger.LogTrace("[{MeshId}] Successfully dispatched {Bytes} bytes via TCP to {Host}:{Port}", meshId, payloadLength, tcpEndpoint.Host, tcpEndpoint.Port);
        }
        finally
        {
            ReleaseEndpointLock(tcpEndpoint, endpointLock, lockAcquired);
        }
    }

    /// <summary>
    /// Evicts any cached connection and per-endpoint lock associated with the specified departed endpoint.
    /// </summary>
    /// <param name="endpoint">The departed peer endpoint to evict.</param>
    /// <returns><see langword="true"/> if an active connection or lock entry was found and evicted; otherwise, <see langword="false"/>.</returns>
    public bool EvictEndpoint(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (endpoint is not TcpPeerEndpoint tcpEndpoint)
        {
            return false;
        }

        var evicted = false;

        if (activeConnections.TryRemove(tcpEndpoint, out var connection))
        {
            connection.Dispose();
            evicted = true;
        }

        EndpointLock? lockToDispose = null;
        lock (endpointMapLock)
        {
            if (endpointLocks.TryGetValue(tcpEndpoint, out var entry))
            {
                evicted = true;
                entry.Evicted = true;
                if (entry.ActiveUsers == 0)
                {
                    endpointLocks.Remove(tcpEndpoint);
                    lockToDispose = entry;
                }
            }
        }

        lockToDispose?.Semaphore.Dispose();
        return evicted;
    }

    /// <inheritdoc />
    public Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (!string.Equals(meshId, this.meshId, StringComparison.Ordinal) || node.Id.Value == Guid.Empty)
        {
            return Task.CompletedTask;
        }

        TcpPeerEndpoint? previousEndpoint = null;
        if (node.Endpoint is TcpPeerEndpoint tcpEndpoint)
        {
            if (peerEndpoints.TryGetValue(node.Id, out var existingEndpoint) && existingEndpoint != tcpEndpoint)
            {
                previousEndpoint = existingEndpoint;
            }

            peerEndpoints[node.Id] = tcpEndpoint;
        }
        else if (peerEndpoints.TryRemove(node.Id, out var removedEndpoint))
        {
            previousEndpoint = removedEndpoint;
        }

        if (previousEndpoint is not null && !IsEndpointReferencedByAnyPeer(previousEndpoint))
        {
            EvictEndpoint(previousEndpoint);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (!string.Equals(meshId, this.meshId, StringComparison.Ordinal) || peerId.Value == Guid.Empty)
        {
            return Task.CompletedTask;
        }

        if (peerEndpoints.TryRemove(peerId, out var departedEndpoint) && !IsEndpointReferencedByAnyPeer(departedEndpoint))
        {
            EvictEndpoint(departedEndpoint);
        }

        return Task.CompletedTask;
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
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposedState, 1) != 0)
        {
            return;
        }

        foreach (var kvp in activeConnections)
        {
            if (activeConnections.TryRemove(kvp.Key, out var connection))
            {
                connection.Dispose();
            }
        }

        List<EndpointLock>? locksToDispose = null;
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

    private EndpointLock AcquireEndpointLock(TcpPeerEndpoint endpoint)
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

    private void ReleaseEndpointLock(TcpPeerEndpoint endpoint, EndpointLock entry, bool lockAcquired)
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
                lingeringConnection.Dispose();
            }

            entry.Semaphore.Dispose();
        }
    }

    private bool IsEndpointReferencedByAnyPeer(TcpPeerEndpoint target)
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

    private sealed class EndpointLock
    {
        public SemaphoreSlim Semaphore { get; } = new(1, 1);
        public int ActiveUsers;
        public bool Evicted;
    }

    private sealed class ConnectionState : IDisposable
    {
        public TcpClient Client { get; }
        public NetworkStream Stream { get; }

        public ConnectionState(TcpClient client)
        {
            Client = client;
            Stream = client.GetStream();
        }

        public void Dispose()
        {
            try { Stream.Dispose(); } catch { }
            try { Client.Dispose(); } catch { }
        }
    }
}