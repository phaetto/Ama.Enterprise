namespace Ama.Enterprise.P2p.WebRTC.Services;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.WebRTC.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Implements outbound generic transport dynamically mapping polymorphic messages across isolated WebRTC Data Channels.
/// </summary>
public sealed class WebRtcTransport : ITransport, IDisposable
{
    private static readonly TimeSpan DefaultSendTimeout = TimeSpan.FromSeconds(5);

    private readonly string meshId;
    private readonly IWebRtcConnectionManager connectionManager;
    private readonly IMeshWireEncoder wireEncoder;
    private readonly ILogger<WebRtcTransport> logger;
    private readonly IPeerRegistry? peerRegistry;
    private readonly IOptionsMonitor<WebRtcOptions>? optionsMonitor;
    
    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> outboundPayloadBytesHistogram;

    public WebRtcTransport(
        string meshId,
        IWebRtcConnectionManager connectionManager,
        IMeshWireEncoder wireEncoder,
        ILogger<WebRtcTransport> logger,
        IMeterFactory? meterFactory = null,
        IPeerRegistry? peerRegistry = null,
        IOptionsMonitor<WebRtcOptions>? optionsMonitor = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(connectionManager);
        ArgumentNullException.ThrowIfNull(wireEncoder);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.connectionManager = connectionManager;
        this.wireEncoder = wireEncoder;
        this.logger = logger;
        this.peerRegistry = peerRegistry;
        this.optionsMonitor = optionsMonitor;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.WebRtcTransport") ?? new Meter("Ama.Enterprise.P2p.WebRtcTransport");
        this.messagesSentCounter = this.meter.CreateCounter<long>(
            "p2p.transport.webrtc.messages_sent", 
            "messages", 
            "Total messages sent via WebRTC transport");
        this.outboundPayloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.webrtc.outbound_payload_bytes", 
            "bytes", 
            "Size of outbound WebRTC payload in bytes");
    }

    /// <inheritdoc />
    public bool CanHandle(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return endpoint is WebRtcPeerEndpoint;
    }

    /// <inheritdoc />
    public async Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(message);

        if (endpoint is not WebRtcPeerEndpoint webrtcEndpoint)
        {
            logger.LogWarning("[{MeshId}] Cannot send WebRTC message. Target endpoint is not WebRtcPeerEndpoint.", meshId);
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
        outboundPayloadBytesHistogram.Record(payload.Length, tags);
        
        try
        {
            await connectionManager.SendMessageAsync(webrtcEndpoint.ConnectionId, payload, cts.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "[{MeshId}] WebRTC transport failure when sending over connection {ConnectionId}. Evicting peer from registry.", meshId, webrtcEndpoint.ConnectionId);
            await RemoveDeadPeerAsync(endpoint).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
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
                logger.LogInformation("[{MeshId}] Automatically removing unreachable WebRTC peer {PeerId}.", meshId, peer.Id);
                await peerRegistry.RemovePeerAsync(meshId, peer.Id, CancellationToken.None).ConfigureAwait(false);
            }
        }
    }
}