namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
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
    private readonly string[] meshIds;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly ILogger<DirectMessageSender> logger;

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Histogram<long> payloadBytesHistogram;
    private readonly ConcurrentDictionary<string, DirectMeshDispatchContext> meshContexts = new(StringComparer.Ordinal);
    private IPeerRegistry? cachedPeerRegistry;

    public DirectMessageSender(
        IServiceProvider serviceProvider,
        IEnumerable<P2pMeshMetadata> meshes,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<DirectMessageSender> logger)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        ArgumentNullException.ThrowIfNull(meshes);
        this.nodeOptionsMonitor = nodeOptionsMonitor ?? throw new ArgumentNullException(nameof(nodeOptionsMonitor));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        var materializedMeshIds = new List<string>();
        foreach (var mesh in meshes)
        {
            if (!string.IsNullOrWhiteSpace(mesh.MeshId))
            {
                materializedMeshIds.Add(CrdtStringPool.Shared.GetOrAdd(mesh.MeshId));
            }
        }

        this.meshIds = materializedMeshIds.ToArray();

        var meterFactory = serviceProvider.GetService<IMeterFactory>();
        meter = meterFactory?.Create("Ama.Enterprise.P2p.DirectMessageSender") ?? new Meter("Ama.Enterprise.P2p.DirectMessageSender");
        messagesSentCounter = meter.CreateCounter<long>("p2p.direct_sender.messages_sent", "messages", "Total targeted direct messages sent");
        payloadBytesHistogram = meter.CreateHistogram<long>("p2p.direct_sender.payload_bytes", "bytes", "Size of outbound direct payload in bytes");
    }

    /// <inheritdoc />
    public async Task SendDirectAsync(PeerId targetPeerId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        if (targetPeerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Target peer ID cannot be empty.", nameof(targetPeerId));
        }

        if (payload.IsEmpty)
        {
            throw new ArgumentException("Payload cannot be empty.", nameof(payload));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var registry = GetPeerRegistry();
        string? suspectFallbackMeshId = null;
        PeerNode suspectFallbackPeer = default;

        for (int i = 0; i < meshIds.Length; i++)
        {
            var meshId = meshIds[i];
            var entry = await registry.TryGetPeerAsync(meshId, targetPeerId, CancellationToken.None).ConfigureAwait(false);
            if (entry is not { Node: var candidate } || candidate.Id.Value == Guid.Empty || candidate.Endpoint is null)
            {
                continue;
            }

            if (entry.Value.Status == PeerStatus.Active)
            {
                await SendToPeerInternalAsync(meshId, candidate, payload, cancellationToken).ConfigureAwait(false);
                return;
            }

            if (suspectFallbackMeshId is null && entry.Value.Status == PeerStatus.Suspect)
            {
                suspectFallbackMeshId = meshId;
                suspectFallbackPeer = candidate;
            }
        }

        if (suspectFallbackMeshId is not null)
        {
            await SendToPeerInternalAsync(suspectFallbackMeshId, suspectFallbackPeer, payload, cancellationToken).ConfigureAwait(false);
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

        if (payload.IsEmpty)
        {
            throw new ArgumentException("Payload cannot be empty.", nameof(payload));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var registry = GetPeerRegistry();
        var entry = await registry.TryGetPeerAsync(meshId, targetPeerId, CancellationToken.None).ConfigureAwait(false);

        if (entry is { Status: PeerStatus.Active or PeerStatus.Suspect, Node: var targetPeer } &&
            targetPeer.Id.Value != Guid.Empty &&
            targetPeer.Endpoint is not null)
        {
            await SendToPeerInternalAsync(meshId, targetPeer, payload, cancellationToken).ConfigureAwait(false);
            return;
        }

        logger.LogWarning("Cannot send targeted direct message. Active peer {PeerId} not found in the explicit mesh topology {MeshId}.", targetPeerId.Value, meshId);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
    }

    private IPeerRegistry GetPeerRegistry()
    {
        var existing = Volatile.Read(ref cachedPeerRegistry);
        if (existing is not null)
        {
            return existing;
        }

        var resolved = serviceProvider.GetRequiredService<IPeerRegistry>();
        return Interlocked.CompareExchange(ref cachedPeerRegistry, resolved, null) ?? resolved;
    }

    private DirectMeshDispatchContext GetMeshDispatchContext(string meshId)
    {
        if (meshContexts.TryGetValue(meshId, out var existing))
        {
            return existing;
        }

        var pooledMeshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        return meshContexts.GetOrAdd(
            pooledMeshId,
            static (key, sp) => new DirectMeshDispatchContext(
                sp.GetRequiredKeyedService<ITransportRouter>(key),
                sp.GetRequiredKeyedService<IPeerHealthReporter>(key),
                new KeyValuePair<string, object?>("mesh_id", key)),
            serviceProvider);
    }

    private async Task SendToPeerInternalAsync(
        string meshId,
        PeerNode peer,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var dispatchContext = GetMeshDispatchContext(meshId);
        var pooledMeshId = (string)dispatchContext.MeshTag.Value!;
        var nodeOptions = nodeOptionsMonitor.Get(pooledMeshId);

        // Wrap as a single-hop packet. A TTL of 1 guarantees it is not relayed beyond the direct recipient.
        var message = new GossipMessage(
            pooledMeshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(nodeOptions.LocalPeerId),
            1,
            GossipMessageType.Broadcast,
            null,
            payload);

        messagesSentCounter.Add(1, dispatchContext.MeshTag);
        payloadBytesHistogram.Record(payload.Length, dispatchContext.MeshTag);

        logger.LogTrace("[{MeshId}] Sending direct point-to-point message {MessageId} to {TargetPeerId}", pooledMeshId, message.MessageId, peer.Id.Value);

        try
        {
            await dispatchContext.Router.SendAsync(peer.Endpoint, message, cancellationToken).ConfigureAwait(false);
            await dispatchContext.HealthReporter.ReportSendSuccessAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "[{MeshId}] Direct point-to-point delivery to peer {TargetPeerId} failed. Reporting send failure to failure detector.",
                pooledMeshId,
                peer.Id.Value);

            await dispatchContext.HealthReporter.ReportSendFailureAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    private readonly record struct DirectMeshDispatchContext(
        ITransportRouter Router,
        IPeerHealthReporter HealthReporter,
        KeyValuePair<string, object?> MeshTag) : IEquatable<DirectMeshDispatchContext>;
}