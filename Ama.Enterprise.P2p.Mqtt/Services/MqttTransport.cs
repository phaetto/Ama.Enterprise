namespace Ama.Enterprise.P2p.Mqtt.Services;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Mqtt.Models;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Outbound transport mechanism routing P2P messages over isolated MQTT channels.
/// </summary>
public sealed class MqttTransport : ITransport, IDisposable
{
    private static readonly TimeSpan DefaultSendTimeout = TimeSpan.FromSeconds(5);

    private readonly string meshId;
    private readonly IMqttClientManager clientManager;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<MqttTransport> logger;
    private readonly IPeerRegistry? peerRegistry;
    private readonly IOptionsMonitor<MqttTransportOptions>? optionsMonitor;

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="MqttTransport"/> class.
    /// </summary>
    public MqttTransport(
        string meshId,
        IMqttClientManager clientManager,
        IMeshWireEncoder wireEncoder,
        ILogger<MqttTransport> logger,
        IMeterFactory? meterFactory = null,
        IPeerRegistry? peerRegistry = null,
        IOptionsMonitor<MqttTransportOptions>? optionsMonitor = null)
    {
        ArgumentNullException.ThrowIfNull(meshId);
        ArgumentNullException.ThrowIfNull(clientManager);
        ArgumentNullException.ThrowIfNull(wireEncoder);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.clientManager = clientManager;
        this.wireEncoder = wireEncoder;
        this.logger = logger;
        this.peerRegistry = peerRegistry;
        this.optionsMonitor = optionsMonitor;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.MqttTransport") ?? new Meter("Ama.Enterprise.P2p.MqttTransport");
        this.messagesSentCounter = this.meter.CreateCounter<long>(
            "p2p.transport.mqtt.messages_sent", 
            "messages", 
            "Total messages sent via MQTT transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.mqtt.outbound_payload_bytes", 
            "bytes", 
            "Size of outbound MQTT payload in bytes");
    }

    /// <inheritdoc />
    public bool CanHandle(PeerEndpoint endpoint)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
        ArgumentNullException.ThrowIfNull(endpoint);
        return endpoint is MqttPeerEndpoint;
    }

    /// <inheritdoc />
    public async Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(message);

        if (endpoint is not MqttPeerEndpoint mqttEndpoint)
        {
            logger.LogWarning("[{MeshId}] Cannot send MQTT message. Target endpoint is not an MqttPeerEndpoint.", meshId);
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();

        var configuredTimeout = optionsMonitor?.Get(meshId).SendTimeout ?? DefaultSendTimeout;
        var effectiveTimeout = configuredTimeout > TimeSpan.Zero ? configuredTimeout : DefaultSendTimeout;

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(effectiveTimeout);

        var payload = wireEncoder.Encode(message);

        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
        messagesSentCounter.Add(1, tags);
        payloadBytesHistogram.Record(payload.Length, tags);

        try
        {
            await clientManager.PublishAsync(mqttEndpoint.ClientId, payload, cts.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "[{MeshId}] MQTT transport failure when publishing to client {ClientId}. Evicting peer from registry.", meshId, mqttEndpoint.ClientId);
            await RemoveDeadPeerAsync(endpoint).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (isDisposed) return;
        meter.Dispose();
        isDisposed = true;
    }

    private async Task RemoveDeadPeerAsync(PeerEndpoint endpoint)
    {
        if (peerRegistry is null)
        {
            return;
        }

        var allPeers = await peerRegistry.GetAllPeersAsync(meshId, CancellationToken.None).ConfigureAwait(false);
        foreach (var peer in allPeers)
        {
            if (peer.Id.Value != Guid.Empty && Equals(peer.Endpoint, endpoint))
            {
                logger.LogInformation("[{MeshId}] Automatically removing unreachable MQTT peer {PeerId}.", meshId, peer.Id);
                await peerRegistry.RemovePeerAsync(meshId, peer.Id, CancellationToken.None).ConfigureAwait(false);
            }
        }
    }
}