namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Implementation of <see cref="IDirectMessageSender"/> providing targeted point-to-point delivery with active-peer preference and failure-detector-backed health reporting.
/// </summary>
public sealed class DirectMessageSender : IDirectMessageSender, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly IEnumerable<P2pMeshMetadata> meshes;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly ILogger<DirectMessageSender> logger;

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    public DirectMessageSender(
        IServiceProvider serviceProvider,
        IEnumerable<P2pMeshMetadata> meshes,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<DirectMessageSender> logger)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.meshes = meshes ?? throw new ArgumentNullException(nameof(meshes));
        this.nodeOptionsMonitor = nodeOptionsMonitor ?? throw new ArgumentNullException(nameof(nodeOptionsMonitor));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        var meterFactory = serviceProvider.GetService<IMeterFactory>();
        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.DirectMessageSender") ?? new Meter("Ama.Enterprise.P2p.DirectMessageSender");
        this.messagesSentCounter = this.meter.CreateCounter<long>("p2p.direct_sender.messages_sent", "messages", "Total targeted direct messages sent");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>("p2p.direct_sender.payload_bytes", "bytes", "Size of outbound direct payload in bytes");
    }

    /// <inheritdoc />
    public async Task SendDirectAsync(PeerId targetPeerId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        if (targetPeerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Target peer ID cannot be empty.", nameof(targetPeerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var registry = serviceProvider.GetRequiredService<IPeerRegistry>();
        string? suspectFallbackMeshId = null;
        PeerNode suspectFallbackPeer = default;

        foreach (var mesh in meshes)
        {
            var meshId = mesh.MeshId;
            var activePeers = await registry.GetPeersByStatusAsync(meshId, PeerStatus.Active, CancellationToken.None).ConfigureAwait(false);
            var activeTarget = activePeers.FirstOrDefault(p => p.Id.Equals(targetPeerId));

            if (activeTarget.Id.Value != Guid.Empty && activeTarget.Endpoint is not null)
            {
                await SendToPeerInternalAsync(registry, meshId, activeTarget, payload, cancellationToken).ConfigureAwait(false);
                return;
            }

            if (suspectFallbackMeshId is null)
            {
                var suspectPeers = await registry.GetPeersByStatusAsync(meshId, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                var suspectTarget = suspectPeers.FirstOrDefault(p => p.Id.Equals(targetPeerId));
                if (suspectTarget.Id.Value != Guid.Empty && suspectTarget.Endpoint is not null)
                {
                    suspectFallbackMeshId = meshId;
                    suspectFallbackPeer = suspectTarget;
                }
            }
        }

        if (suspectFallbackMeshId is not null)
        {
            await SendToPeerInternalAsync(registry, suspectFallbackMeshId, suspectFallbackPeer, payload, cancellationToken).ConfigureAwait(false);
            return;
        }

        logger.LogWarning("Cannot send targeted direct message. Active peer {PeerId} not found in any active mesh topology.", targetPeerId.Value);
    }

    /// <inheritdoc />
    public async Task SendDirectAsync(string meshId, PeerId targetPeerId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        if (targetPeerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Target peer ID cannot be empty.", nameof(targetPeerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var registry = serviceProvider.GetRequiredService<IPeerRegistry>();
        var activePeers = await registry.GetPeersByStatusAsync(meshId, PeerStatus.Active, CancellationToken.None).ConfigureAwait(false);
        var targetPeer = activePeers.FirstOrDefault(p => p.Id.Equals(targetPeerId));

        if (targetPeer.Id.Value == Guid.Empty)
        {
            var suspectPeers = await registry.GetPeersByStatusAsync(meshId, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
            targetPeer = suspectPeers.FirstOrDefault(p => p.Id.Equals(targetPeerId));
        }

        if (targetPeer.Id.Value != Guid.Empty && targetPeer.Endpoint is not null)
        {
            await SendToPeerInternalAsync(registry, meshId, targetPeer, payload, cancellationToken).ConfigureAwait(false);
            return;
        }

        logger.LogWarning("Cannot send targeted direct message. Active peer {PeerId} not found in the explicit mesh topology {MeshId}.", targetPeerId.Value, meshId);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
    }

    private async Task SendToPeerInternalAsync(
        IPeerRegistry registry,
        string meshId,
        PeerNode peer,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var router = serviceProvider.GetRequiredKeyedService<ITransportRouter>(meshId);

        // Wrap as a single-hop packet. A TTL of 1 guarantees it is not relayed beyond the direct recipient.
        var message = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(nodeOptions.LocalPeerId),
            1,
            GossipMessageType.Broadcast,
            null,
            payload);

        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
        messagesSentCounter.Add(1, tags);
        payloadBytesHistogram.Record(payload.Length, tags);

        logger.LogTrace("[{MeshId}] Sending direct point-to-point message {MessageId} to {TargetPeerId}", meshId, message.MessageId, peer.Id.Value);

        try
        {
            await router.SendAsync(peer.Endpoint, message, cancellationToken).ConfigureAwait(false);

            var failureDetector = serviceProvider.GetKeyedService<IFailureDetector>(meshId);
            if (failureDetector is not null)
            {
                await failureDetector.RecordSendSuccessAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (TimeoutException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "[{MeshId}] Direct point-to-point delivery to peer {TargetPeerId} failed. Reporting send failure to failure detector.",
                meshId,
                peer.Id.Value);

            await ReportSendFailureAsync(registry, meshId, peer).ConfigureAwait(false);
            throw;
        }
    }

    private async Task ReportSendFailureAsync(IPeerRegistry registry, string meshId, PeerNode peer)
    {
        try
        {
            var failureDetector = serviceProvider.GetKeyedService<IFailureDetector>(meshId);
            if (failureDetector is null)
            {
                if (registry is InMemoryPeerRegistry inMemoryRegistry)
                {
                    await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, peer.Id, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await registry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }

                return;
            }

            var status = await failureDetector.RecordSendFailureAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
            if (status == PeerStatus.Dead)
            {
                if (failureDetector is TimeBasedFailureDetector timeBasedDetector)
                {
                    timeBasedDetector.ForgetPeer(peer.Id);
                }

                logger.LogInformation("[{MeshId}] Peer {TargetPeerId} confirmed Dead by failure detector. Removing from registry.", meshId, peer.Id.Value);
                await registry.RemovePeerAsync(meshId, peer.Id, CancellationToken.None).ConfigureAwait(false);
            }
            else if (status == PeerStatus.Suspect)
            {
                if (registry is InMemoryPeerRegistry inMemoryRegistry)
                {
                    await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, peer.Id, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await registry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
            }
        }
        catch (Exception reportEx)
        {
            logger.LogDebug(reportEx, "[{MeshId}] Failed to report direct send error for peer {TargetPeerId}.", meshId, peer.Id.Value);
        }
    }
}