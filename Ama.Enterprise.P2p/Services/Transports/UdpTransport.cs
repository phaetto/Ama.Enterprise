namespace Ama.Enterprise.P2p.Services.Transports;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Net;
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
/// Implements outbound UDP datagram delivery reusing long-lived sockets per address family to prevent ephemeral port exhaustion.
/// </summary>
public sealed class UdpTransport : ITransport, IDisposable
{
    private const int SioUdpConnReset = -1744830452;
    private static readonly TimeSpan DefaultSendTimeout = TimeSpan.FromSeconds(5);

    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<UdpTransport> logger;
    private readonly IOptionsMonitor<UdpTransportOptions>? optionsMonitor;

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    private readonly Lock clientLock = new();
    private UdpClient? ipv4Client;
    private UdpClient? ipv6DualModeClient;
    private int disposedState;

    /// <summary>
    /// Initializes a new instance of the <see cref="UdpTransport"/> class.
    /// </summary>
    public UdpTransport(
        string meshId,
        IMeshWireEncoder wireEncoder,
        ILogger<UdpTransport> logger,
        IMeterFactory? meterFactory = null,
        IOptionsMonitor<UdpTransportOptions>? optionsMonitor = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(wireEncoder);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.meshTag = new KeyValuePair<string, object?>("mesh_id", this.meshId);
        this.wireEncoder = wireEncoder;
        this.logger = logger;
        this.optionsMonitor = optionsMonitor;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.UdpTransport") ?? new Meter("Ama.Enterprise.P2p.UdpTransport");
        this.messagesSentCounter = this.meter.CreateCounter<long>(
            "p2p.transport.udp.messages_sent",
            "messages",
            "Total messages sent via UDP transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.udp.payload_bytes",
            "bytes",
            "Size of outbound UDP datagram in bytes");
    }

    /// <inheritdoc />
    public bool CanHandle(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return endpoint is UdpPeerEndpoint;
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

        if (endpoint is not UdpPeerEndpoint udpEndpoint)
        {
            logger.LogWarning("[{MeshId}] Cannot send UDP message. Target endpoint is not a UdpPeerEndpoint: {Type}", meshId, endpoint.GetType().Name);
            return;
        }

        if (string.IsNullOrWhiteSpace(udpEndpoint.Host))
        {
            throw new ArgumentException("Endpoint host cannot be null or empty.", nameof(endpoint));
        }

        if (udpEndpoint.Port is <= 0 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(endpoint), "Endpoint port must be between 1 and 65535.");
        }

        using var payloadWriter = new PooledByteBufferWriter();
        wireEncoder.EncodeToBuffer(message, payloadWriter);
        var payload = payloadWriter.WrittenMemory;

        // 65507 bytes is the maximum theoretical payload size of a UDP datagram over IPv4.
        if (payload.Length > 65507)
        {
            throw new InvalidOperationException($"UDP payload size {payload.Length} exceeds the maximum datagram limit of 65507 bytes.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        var configuredTimeout = optionsMonitor?.Get(meshId).SendTimeout ?? DefaultSendTimeout;
        var effectiveTimeout = configuredTimeout > TimeSpan.Zero ? configuredTimeout : DefaultSendTimeout;

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(effectiveTimeout);

        try
        {
            if (IPAddress.TryParse(udpEndpoint.Host, out var parsedIp))
            {
                var client = GetOrCreateClient(parsedIp.AddressFamily);
                await client.SendAsync(payload, new IPEndPoint(parsedIp, udpEndpoint.Port), cts.Token).ConfigureAwait(false);
            }
            else
            {
                var family = Socket.OSSupportsIPv6 ? AddressFamily.InterNetworkV6 : AddressFamily.InterNetwork;
                var client = GetOrCreateClient(family);
                await client.SendAsync(payload, udpEndpoint.Host, udpEndpoint.Port, cts.Token).ConfigureAwait(false);
            }

            messagesSentCounter.Add(1, meshTag);
            payloadBytesHistogram.Record(payload.Length, meshTag);

            logger.LogTrace("[{MeshId}] Successfully sent {Bytes} bytes via UDP to {Host}:{Port}.", meshId, payload.Length, udpEndpoint.Host, udpEndpoint.Port);
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger.LogWarning(ex, "[{MeshId}] UDP datagram send to {Host}:{Port} timed out after {TimeoutMs}ms.", meshId, udpEndpoint.Host, udpEndpoint.Port, effectiveTimeout.TotalMilliseconds);
            throw new TimeoutException(
                $"[{meshId}] UDP datagram send to {udpEndpoint.Host}:{udpEndpoint.Port} timed out after {effectiveTimeout.TotalMilliseconds:F0}ms.",
                ex);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (SocketException ex)
        {
            logger.LogWarning(ex, "[{MeshId}] Socket exception while sending UDP datagram to {Host}:{Port}.", meshId, udpEndpoint.Host, udpEndpoint.Port);
            throw;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposedState, 1) != 0)
        {
            return;
        }

        UdpClient? clientV4;
        UdpClient? clientV6;

        lock (clientLock)
        {
            clientV4 = ipv4Client;
            clientV6 = ipv6DualModeClient;
            ipv4Client = null;
            ipv6DualModeClient = null;
        }

        clientV4?.Dispose();
        clientV6?.Dispose();
        meter.Dispose();
    }

    private UdpClient GetOrCreateClient(AddressFamily addressFamily)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedState) != 0, this);

        if (addressFamily == AddressFamily.InterNetworkV6)
        {
            var existingV6 = Volatile.Read(ref ipv6DualModeClient);
            if (existingV6 is not null)
            {
                return existingV6;
            }
        }
        else
        {
            var existingV4 = Volatile.Read(ref ipv4Client);
            if (existingV4 is not null)
            {
                return existingV4;
            }
        }

        lock (clientLock)
        {
            ObjectDisposedException.ThrowIf(disposedState != 0, this);

            if (addressFamily == AddressFamily.InterNetworkV6)
            {
                if (ipv6DualModeClient is null)
                {
                    var created = CreateConfiguredUdpClient(AddressFamily.InterNetworkV6);
                    Volatile.Write(ref ipv6DualModeClient, created);
                }

                return ipv6DualModeClient;
            }

            if (ipv4Client is null)
            {
                var created = CreateConfiguredUdpClient(AddressFamily.InterNetwork);
                Volatile.Write(ref ipv4Client, created);
            }

            return ipv4Client;
        }
    }

    private static UdpClient CreateConfiguredUdpClient(AddressFamily addressFamily)
    {
        var client = new UdpClient(addressFamily);
        if (addressFamily == AddressFamily.InterNetworkV6)
        {
            client.Client.DualMode = true;
        }

        if (OperatingSystem.IsWindows())
        {
            try
            {
                // Prevent ICMP Port Unreachable responses from a dead peer from resetting the shared UDP socket on Windows.
                client.Client.IOControl((IOControlCode)SioUdpConnReset, [0, 0, 0, 0], null);
            }
            catch (SocketException)
            {
            }
            catch (PlatformNotSupportedException)
            {
            }
        }

        return client;
    }
}