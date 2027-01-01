namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.IO;
using System.Net;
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
/// Listens for inbound TCP connections and decodes length-prefixed mesh messages.
/// </summary>
public sealed class TcpTransportListener : ITransportListener, IDisposable
{
    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IOptionsMonitor<TcpTransportOptions> optionsMonitor;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<TcpTransportListener> logger;

    private TcpListener? tcpListener;
    private CancellationTokenSource? listenerCts;
    private Task? listeningTask;
    private int localPort;

    private readonly Meter meter;
    private readonly Counter<long> messagesReceivedCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    /// <summary>
    /// Initializes a new instance of the <see cref="TcpTransportListener"/> class.
    /// </summary>
    public TcpTransportListener(
        string meshId,
        IOptionsMonitor<TcpTransportOptions> optionsMonitor,
        IMeshWireEncoder wireEncoder,
        ILogger<TcpTransportListener> logger,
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

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.TcpTransportListener") ?? new Meter("Ama.Enterprise.P2p.TcpTransportListener");
        this.messagesReceivedCounter = this.meter.CreateCounter<long>(
            "p2p.transport.tcp.messages_received", 
            "messages", 
            "Total messages received via TCP transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.tcp.inbound_payload_bytes", 
            "bytes", 
            "Size of inbound TCP payload in bytes");
    }

    /// <inheritdoc />
    public int LocalPort => Volatile.Read(ref localPort);

    /// <inheritdoc />
    public async Task StartListeningAsync(Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(onMessageReceived);

        var options = optionsMonitor.Get(meshId);

        listenerCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        try
        {
            if (string.Equals(options.ListenHost, "+", StringComparison.OrdinalIgnoreCase))
            {
                tcpListener = TcpListener.Create(options.ListenPort);
            }
            else
            {
                var address = await ListenHostResolver.ResolveListenAddressAsync(options.ListenHost, listenerCts.Token).ConfigureAwait(false);
                tcpListener = new TcpListener(address, options.ListenPort);
            }

            tcpListener.Start();
            var boundPort = ((IPEndPoint)tcpListener.LocalEndpoint).Port;
            Volatile.Write(ref localPort, boundPort);
            logger.LogInformation("[{MeshId}] Listening for TCP P2P traffic on {Host}:{Port}", meshId, options.ListenHost, boundPort);
        }
        catch (SocketException ex)
        {
            Volatile.Write(ref localPort, 0);
            tcpListener?.Stop();
            tcpListener = null;
            listenerCts.Dispose();
            listenerCts = null;
            logger.LogError(ex, "[{MeshId}] Failed to bind TCP listener on {Host}:{Port}.", meshId, options.ListenHost, options.ListenPort);
            throw;
        }

        listeningTask = Task.Run(() => ListenLoopAsync(onMessageReceived, listenerCts.Token), listenerCts.Token);
    }

    /// <inheritdoc />
    public async Task StopListeningAsync(CancellationToken cancellationToken)
    {
        if (listenerCts is not null)
        {
            await listenerCts.CancelAsync().ConfigureAwait(false);
        }

        tcpListener?.Stop();
        Volatile.Write(ref localPort, 0);

        if (listeningTask is not null)
        {
            try
            {
                await listeningTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
        }

        logger.LogInformation("[{MeshId}] TCP transport listener stopped safely.", meshId);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (listenerCts is not null)
        {
            listenerCts.Cancel();
            listenerCts.Dispose();
        }

        tcpListener?.Stop();
        Volatile.Write(ref localPort, 0);
        meter.Dispose();
    }

    private async Task ListenLoopAsync(Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        if (tcpListener is null) return;

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var client = await tcpListener.AcceptTcpClientAsync(cancellationToken).ConfigureAwait(false);
                _ = Task.Run(() => ProcessClientAsync(client, onMessageReceived, cancellationToken), cancellationToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (SocketException ex)
            {
                if (cancellationToken.IsCancellationRequested) break;
                logger.LogError(ex, "[{MeshId}] Socket error while accepting inbound TCP connection.", meshId);
            }
            catch (Exception ex)
            {
                if (cancellationToken.IsCancellationRequested) break;
                logger.LogError(ex, "[{MeshId}] Unexpected error in TCP listener accept loop.", meshId);
            }
        }
    }

    private async Task ProcessClientAsync(TcpClient client, Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        try
        {
            using (client)
            {
                client.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
                await using var stream = client.GetStream();

                byte[] lengthBytes = ArrayPool<byte>.Shared.Rent(4);
                try
                {
                    while (!cancellationToken.IsCancellationRequested)
                    {
                        try
                        {
                            await stream.ReadExactlyAsync(lengthBytes.AsMemory(0, 4), cancellationToken).ConfigureAwait(false);
                        }
                        catch (EndOfStreamException)
                        {
                            logger.LogDebug("[{MeshId}] Remote peer closed TCP connection.", meshId);
                            break;
                        }
                        catch (IOException ex) when (ex.InnerException is SocketException)
                        {
                            logger.LogDebug("[{MeshId}] Remote peer TCP connection dropped.", meshId);
                            break;
                        }

                        int payloadLength = BinaryPrimitives.ReadInt32LittleEndian(lengthBytes.AsSpan(0, 4));
                        var options = optionsMonitor.Get(meshId);

                        if (payloadLength <= 0 || payloadLength > options.MaxMessageSize)
                        {
                            logger.LogWarning("[{MeshId}] Rejecting inbound TCP frame with invalid length: {Length} bytes. Closing connection.", meshId, payloadLength);
                            break;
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
                                "TCP"))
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
                finally
                {
                    ArrayPool<byte>.Shared.Return(lengthBytes);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Error reading inbound TCP stream.", meshId);
        }
    }
}