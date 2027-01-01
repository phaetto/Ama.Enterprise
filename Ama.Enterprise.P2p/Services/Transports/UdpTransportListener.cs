namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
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
/// Implements an inbound UDP network listener with bounded concurrent datagram decoding and validation.
/// </summary>
public sealed class UdpTransportListener : ITransportListener, IDisposable
{
    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IOptionsMonitor<UdpTransportOptions> optionsMonitor;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<UdpTransportListener> logger;
    private readonly ConcurrentDictionary<long, Task> activeDatagramTasks = new();

    private UdpClient? udpClient;
    private SemaphoreSlim? datagramConcurrencyGate;
    private CancellationTokenSource? listenerCts;
    private Task? listeningTask;
    private long nextDatagramTaskId;
    private int disposedState;
    private int localPort;

    private readonly Meter meter;
    private readonly Counter<long> messagesReceivedCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    /// <summary>
    /// Initializes a new instance of the <see cref="UdpTransportListener"/> class.
    /// </summary>
    public UdpTransportListener(
        string meshId,
        IOptionsMonitor<UdpTransportOptions> optionsMonitor,
        IMeshWireEncoder wireEncoder,
        ILogger<UdpTransportListener> logger,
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

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.UdpTransportListener") ?? new Meter("Ama.Enterprise.P2p.UdpTransportListener");
        this.messagesReceivedCounter = this.meter.CreateCounter<long>(
            "p2p.transport.udp.messages_received",
            "messages",
            "Total messages received via UDP transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.udp.inbound_payload_bytes",
            "bytes",
            "Size of inbound UDP payload in bytes");
    }

    /// <inheritdoc />
    public int LocalPort => Volatile.Read(ref localPort);

    /// <inheritdoc />
    public async Task StartListeningAsync(Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedState) != 0, this);
        ArgumentNullException.ThrowIfNull(onMessageReceived);

        var options = optionsMonitor.Get(meshId);
        var maxConcurrency = Math.Max(1, options.MaxConcurrentDatagrams);

        datagramConcurrencyGate = new SemaphoreSlim(maxConcurrency, maxConcurrency);
        listenerCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        try
        {
            if (string.Equals(options.ListenHost, "+", StringComparison.OrdinalIgnoreCase))
            {
                udpClient = new UdpClient(AddressFamily.InterNetworkV6);
                udpClient.Client.DualMode = true;
                udpClient.Client.Bind(new IPEndPoint(IPAddress.IPv6Any, options.ListenPort));
            }
            else
            {
                var address = await ListenHostResolver.ResolveListenAddressAsync(options.ListenHost, listenerCts.Token).ConfigureAwait(false);
                udpClient = new UdpClient(new IPEndPoint(address, options.ListenPort));
            }

            var boundPort = (udpClient.Client.LocalEndPoint as IPEndPoint)?.Port ?? options.ListenPort;
            Volatile.Write(ref localPort, boundPort);

            logger.LogInformation("[{MeshId}] Listening for UDP P2P traffic on {Host}:{Port}", meshId, options.ListenHost, boundPort);
        }
        catch (SocketException ex)
        {
            Volatile.Write(ref localPort, 0);
            udpClient?.Close();
            udpClient = null;
            listenerCts.Dispose();
            listenerCts = null;
            datagramConcurrencyGate = null;
            logger.LogError(ex, "[{MeshId}] Failed to bind UDP listener on {Host}:{Port}.", meshId, options.ListenHost, options.ListenPort);
            throw;
        }

        var client = udpClient;
        var gate = datagramConcurrencyGate;
        var token = listenerCts.Token;
        listeningTask = Task.Run(() => ListenLoopAsync(client, gate, onMessageReceived, token), CancellationToken.None);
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

        var client = Interlocked.Exchange(ref udpClient, null);
        client?.Close();
        Volatile.Write(ref localPort, 0);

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

        if (!activeDatagramTasks.IsEmpty)
        {
            try
            {
                await Task.WhenAll(activeDatagramTasks.Values).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        logger.LogInformation("[{MeshId}] UDP transport listener stopped safely.", meshId);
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

        var client = Interlocked.Exchange(ref udpClient, null);
        client?.Close();
        Volatile.Write(ref localPort, 0);

        meter.Dispose();
    }

    private async Task ListenLoopAsync(
        UdpClient client,
        SemaphoreSlim concurrencyGate,
        Func<IMeshMessage, Task> onMessageReceived,
        CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var permitAcquired = false;
            try
            {
                await concurrencyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                permitAcquired = true;

                var result = await client.ReceiveAsync(cancellationToken).ConfigureAwait(false);
                var payload = result.Buffer;

                var taskId = Interlocked.Increment(ref nextDatagramTaskId);
                permitAcquired = false;
                var datagramTask = Task.Run(
                    () => ProcessDatagramAsync(payload, concurrencyGate, taskId, onMessageReceived, cancellationToken),
                    CancellationToken.None);

                activeDatagramTasks[taskId] = datagramTask;
                if (datagramTask.IsCompleted)
                {
                    activeDatagramTasks.TryRemove(taskId, out _);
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

                if (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                logger.LogError(ex, "[{MeshId}] Socket error encountered while receiving UDP datagram.", meshId);
            }
            catch (Exception ex)
            {
                if (permitAcquired)
                {
                    concurrencyGate.Release();
                }

                if (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                logger.LogError(ex, "[{MeshId}] Unexpected error in UDP listener receive loop.", meshId);
            }
        }
    }

    private async Task ProcessDatagramAsync(
        byte[] payload,
        SemaphoreSlim concurrencyGate,
        long taskId,
        Func<IMeshMessage, Task> onMessageReceived,
        CancellationToken cancellationToken)
    {
        try
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            messagesReceivedCounter.Add(1, meshTag);
            payloadBytesHistogram.Record(payload.Length, meshTag);

            if (InboundPayloadValidator.TryDecodeAndValidate(
                wireEncoder,
                payload,
                meshId,
                out var message,
                logger,
                "UDP"))
            {
                await onMessageReceived(message).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Error processing inbound UDP datagram.", meshId);
        }
        finally
        {
            activeDatagramTasks.TryRemove(taskId, out _);
            concurrencyGate.Release();
        }
    }
}