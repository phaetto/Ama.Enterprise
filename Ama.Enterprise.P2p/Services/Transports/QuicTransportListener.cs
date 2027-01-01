namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Buffers;
using System.Buffers.Binary;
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
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Listens for inbound multiplexed QUIC TLS 1.3 connections and decodes framed mesh messages.
/// </summary>
public sealed class QuicTransportListener : ITransportListener, IAsyncDisposable, IDisposable
{
    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IOptionsMonitor<QuicTransportOptions> optionsMonitor;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<QuicTransportListener> logger;

    private QuicListener? quicListener;
    private CancellationTokenSource? listenerCts;
    private Task? listeningTask;
    private int disposedState;
    private int localPort;

    private readonly Meter meter;
    private readonly Counter<long> messagesReceivedCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    /// <summary>
    /// Initializes a new instance of the <see cref="QuicTransportListener"/> class.
    /// </summary>
    public QuicTransportListener(
        string meshId,
        IOptionsMonitor<QuicTransportOptions> optionsMonitor,
        IMeshWireEncoder wireEncoder,
        ILogger<QuicTransportListener> logger,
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

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.QuicTransportListener") ?? new Meter("Ama.Enterprise.P2p.QuicTransportListener");
        this.messagesReceivedCounter = this.meter.CreateCounter<long>(
            "p2p.transport.quic.messages_received", 
            "messages", 
            "Total messages received via QUIC transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.quic.inbound_payload_bytes", 
            "bytes", 
            "Size of inbound QUIC payload in bytes");
    }

    /// <inheritdoc />
    public int LocalPort => Volatile.Read(ref localPort);

    /// <inheritdoc />
    public async Task StartListeningAsync(Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(onMessageReceived);

        var options = optionsMonitor.Get(meshId);

        if (!QuicListener.IsSupported)
        {
            logger.LogError("[{MeshId}] QUIC is not supported on this platform. Listener startup aborted.", meshId);
            throw new PlatformNotSupportedException("System.Net.Quic is not supported on this operating system.");
        }

        if (options.ServerCertificate is null)
        {
            logger.LogError("[{MeshId}] QUIC listener requires a TLS 1.3 ServerCertificate.", meshId);
            throw new InvalidOperationException("A valid ServerCertificate must be supplied via QuicTransportOptions.");
        }

        listenerCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        try
        {
            IPEndPoint endPoint;
            if (string.Equals(options.ListenHost, "+", StringComparison.OrdinalIgnoreCase))
            {
                endPoint = new IPEndPoint(IPAddress.Any, options.ListenPort);
            }
            else
            {
                var address = await ListenHostResolver.ResolveListenAddressAsync(options.ListenHost, listenerCts.Token).ConfigureAwait(false);
                endPoint = new IPEndPoint(address, options.ListenPort);
            }

            var listenerOptions = new QuicListenerOptions
            {
                ListenEndPoint = endPoint,
                ApplicationProtocols = new List<SslApplicationProtocol> { new SslApplicationProtocol(options.AlpnProtocol) },
                ConnectionOptionsCallback = (_, _, _) => ValueTask.FromResult(new QuicServerConnectionOptions
                {
                    DefaultStreamErrorCode = 0x01,
                    DefaultCloseErrorCode = 0x02,
                    MaxInboundUnidirectionalStreams = 100,
                    MaxInboundBidirectionalStreams = 10,
                    ServerAuthenticationOptions = new SslServerAuthenticationOptions
                    {
                        ApplicationProtocols = new List<SslApplicationProtocol> { new SslApplicationProtocol(options.AlpnProtocol) },
                        ServerCertificate = options.ServerCertificate
                    }
                })
            };

            quicListener = await QuicListener.ListenAsync(listenerOptions, listenerCts.Token).ConfigureAwait(false);
            Volatile.Write(ref localPort, quicListener.LocalEndPoint.Port);
            logger.LogInformation("[{MeshId}] Listening for QUIC TLS 1.3 P2P traffic on {EndPoint}", meshId, quicListener.LocalEndPoint);
        }
        catch (Exception ex) when (ex is QuicException or SocketException)
        {
            Volatile.Write(ref localPort, 0);
            listenerCts.Dispose();
            listenerCts = null;
            logger.LogError(ex, "[{MeshId}] Failed to bind QUIC listener on {Host}:{Port}.", meshId, options.ListenHost, options.ListenPort);
            throw;
        }

        listeningTask = Task.Run(() => ListenLoopAsync(onMessageReceived, listenerCts.Token), listenerCts.Token);
    }

    /// <inheritdoc />
    public async Task StopListeningAsync(CancellationToken cancellationToken)
    {
        var cts = Interlocked.Exchange(ref listenerCts, null);
        if (cts is not null)
        {
            await cts.CancelAsync().ConfigureAwait(false);
            cts.Dispose();
        }

        var task = Interlocked.Exchange(ref listeningTask, null);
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

        var listener = Interlocked.Exchange(ref quicListener, null);
        Volatile.Write(ref localPort, 0);
        if (listener is not null)
        {
            await SafeDisposeListenerAsync(listener).ConfigureAwait(false);
        }

        logger.LogInformation("[{MeshId}] QUIC transport listener stopped safely.", meshId);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref disposedState, 1) != 0)
        {
            return;
        }

        var cts = Interlocked.Exchange(ref listenerCts, null);
        if (cts is not null)
        {
            await cts.CancelAsync().ConfigureAwait(false);
            cts.Dispose();
        }

        var task = Interlocked.Exchange(ref listeningTask, null);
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

        var listener = Interlocked.Exchange(ref quicListener, null);
        Volatile.Write(ref localPort, 0);
        if (listener is not null)
        {
            await SafeDisposeListenerAsync(listener).ConfigureAwait(false);
        }

        meter.Dispose();
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposedState, 1) != 0)
        {
            return;
        }

        var cts = Interlocked.Exchange(ref listenerCts, null);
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

        Interlocked.Exchange(ref listeningTask, null);

        var listener = Interlocked.Exchange(ref quicListener, null);
        Volatile.Write(ref localPort, 0);
        if (listener is not null)
        {
            _ = SafeDisposeListenerAsync(listener);
        }

        meter.Dispose();
    }

    private async Task ListenLoopAsync(Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        if (quicListener is null) return;

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var connection = await quicListener.AcceptConnectionAsync(cancellationToken).ConfigureAwait(false);
                _ = Task.Run(() => ProcessConnectionAsync(connection, onMessageReceived, cancellationToken), cancellationToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (QuicException ex)
            {
                if (cancellationToken.IsCancellationRequested) break;
                logger.LogError(ex, "[{MeshId}] QUIC listener error while accepting inbound connection.", meshId);
            }
            catch (Exception ex)
            {
                if (cancellationToken.IsCancellationRequested) break;
                logger.LogError(ex, "[{MeshId}] Unexpected error in QUIC listener accept loop.", meshId);
            }
        }
    }

    private async Task ProcessConnectionAsync(QuicConnection connection, Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        try
        {
            await using (connection)
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var stream = await connection.AcceptInboundStreamAsync(cancellationToken).ConfigureAwait(false);
                    _ = Task.Run(() => ProcessStreamAsync(stream, onMessageReceived, cancellationToken), cancellationToken);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (QuicException) { /* Connection closed or reset remotely */ }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Error processing inbound QUIC connection.", meshId);
        }
    }

    private async Task ProcessStreamAsync(QuicStream stream, Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        try
        {
            await using (stream)
            {
                byte[] lengthBytes = ArrayPool<byte>.Shared.Rent(4);
                int payloadLength;

                try
                {
                    await stream.ReadExactlyAsync(lengthBytes.AsMemory(0, 4), cancellationToken).ConfigureAwait(false);
                    payloadLength = BinaryPrimitives.ReadInt32LittleEndian(lengthBytes.AsSpan(0, 4));
                }
                catch (EndOfStreamException)
                {
                    return;
                }
                catch (IOException ex) when (ex.InnerException is QuicException)
                {
                    return;
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(lengthBytes);
                }

                var options = optionsMonitor.Get(meshId);

                if (payloadLength <= 0 || payloadLength > options.MaxMessageSize)
                {
                    logger.LogWarning("[{MeshId}] Rejecting inbound QUIC frame with invalid length: {Length} bytes.", meshId, payloadLength);
                    return;
                }

                byte[] rentedBuffer = ArrayPool<byte>.Shared.Rent(payloadLength);
                try
                {
                    await stream.ReadExactlyAsync(rentedBuffer.AsMemory(0, payloadLength), cancellationToken).ConfigureAwait(false);

                    messagesReceivedCounter.Add(1, meshTag);
                    payloadBytesHistogram.Record(payloadLength, meshTag);

                    if (InboundPayloadValidator.TryDecodeAndValidate(
                        wireEncoder,
                        rentedBuffer.AsSpan(0, payloadLength),
                        meshId,
                        out var message,
                        logger,
                        "QUIC"))
                    {
                        await onMessageReceived(message).ConfigureAwait(false);
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(rentedBuffer);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Error reading inbound QUIC stream.", meshId);
        }
    }

    private static async Task SafeDisposeListenerAsync(QuicListener listener)
    {
        try
        {
            await listener.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
        }
    }
}