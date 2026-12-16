namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Buffers.Binary;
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
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Implements isolated outbound transport using robust natively multiplexed QUIC streams mapped against bounded architectures.
/// </summary>
public sealed class QuicTransport : ITransport, IDisposable
{
    private static readonly TimeSpan DefaultSendTimeout = TimeSpan.FromSeconds(5);

    private readonly string meshId;
    private readonly IOptionsMonitor<QuicTransportOptions> optionsMonitor;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<QuicTransport> logger;

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    private readonly ConcurrentDictionary<QuicPeerEndpoint, SemaphoreSlim> endpointLocks = new();
    private readonly ConcurrentDictionary<QuicPeerEndpoint, QuicConnection> activeConnections = new();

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

        this.meshId = meshId;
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

        var payload = wireEncoder.Encode(message);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(effectiveTimeout);

        byte[] lengthBuffer = System.Buffers.ArrayPool<byte>.Shared.Rent(4);
        try
        {
            BinaryPrimitives.WriteInt32LittleEndian(lengthBuffer.AsSpan(0, 4), payload.Length);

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

                    await stream.WriteAsync(lengthBuffer.AsMemory(0, 4), cts.Token).ConfigureAwait(false);
                    await stream.WriteAsync(payload, cts.Token).ConfigureAwait(false);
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

            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
            messagesSentCounter.Add(1, tags);
            payloadBytesHistogram.Record(payload.Length, tags);

            logger.LogTrace("[{MeshId}] Successfully dispatched {Bytes} bytes via multiplexed QUIC to {Host}:{Port}", meshId, payload.Length, quicEndpoint.Host, quicEndpoint.Port);
        }
        finally
        {
            System.Buffers.ArrayPool<byte>.Shared.Return(lengthBuffer);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        foreach (var connection in activeConnections.Values)
        {
            try { connection.DisposeAsync().AsTask().GetAwaiter().GetResult(); } catch { }
        }
        activeConnections.Clear();

        foreach (var lockObj in endpointLocks.Values)
        {
            lockObj.Dispose();
        }
        endpointLocks.Clear();

        meter.Dispose();
    }

    private async Task<QuicConnectionLease> GetOrConnectAsync(
        QuicPeerEndpoint quicEndpoint,
        QuicTransportOptions options,
        TimeSpan effectiveTimeout,
        CancellationToken effectiveToken,
        CancellationToken callerToken)
    {
        if (activeConnections.TryGetValue(quicEndpoint, out var existing))
        {
            return new QuicConnectionLease(existing, true);
        }

        var endpointLock = endpointLocks.GetOrAdd(quicEndpoint, _ => new SemaphoreSlim(1, 1));
        try
        {
            await endpointLock.WaitAsync(effectiveToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (!callerToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"[{meshId}] Timed out after {effectiveTimeout.TotalMilliseconds:F0}ms waiting to connect via QUIC to {quicEndpoint.Host}:{quicEndpoint.Port}.",
                ex);
        }

        try
        {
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
                    ApplicationProtocols = new List<SslApplicationProtocol> { new SslApplicationProtocol(options.AlpnProtocol) },
                    RemoteCertificateValidationCallback = options.RemoteCertificateValidationCallback
                }
            };

            var connection = await QuicConnection.ConnectAsync(clientOptions, effectiveToken).ConfigureAwait(false);
            activeConnections[quicEndpoint] = connection;
            return new QuicConnectionLease(connection, false);
        }
        finally
        {
            endpointLock.Release();
        }
    }

    private async Task RemoveAndDisposeConnectionAsync(QuicPeerEndpoint quicEndpoint, QuicConnection brokenConnection)
    {
        if (activeConnections.TryRemove(KeyValuePair.Create(quicEndpoint, brokenConnection)))
        {
            try
            {
                await brokenConnection.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }
        }
    }

    private readonly record struct QuicConnectionLease(QuicConnection Connection, bool Reused);
}