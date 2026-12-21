namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Keyed per-mesh broadcaster that dispatches best-effort <see cref="GossipMessageType.Goodbye"/> frames during graceful shutdown.
/// </summary>
public sealed class GracefulGoodbyeBroadcaster : IGracefulGoodbyeBroadcaster
{
    private static readonly TimeSpan DefaultGoodbyeTimeout = TimeSpan.FromMilliseconds(500);

    private readonly string meshId;
    private readonly IPeerRegistry peerRegistry;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly ILogger<GracefulGoodbyeBroadcaster> logger;
    private readonly ITransportRouter? router;

    /// <summary>
    /// Initializes a new instance of the <see cref="GracefulGoodbyeBroadcaster"/> class.
    /// </summary>
    /// <param name="meshId">The target mesh identifier.</param>
    /// <param name="peerRegistry">The shared peer registry.</param>
    /// <param name="nodeOptionsMonitor">The monitor providing per-mesh node configuration.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="router">An optional outbound transport router for the mesh.</param>
    public GracefulGoodbyeBroadcaster(
        string meshId,
        IPeerRegistry peerRegistry,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<GracefulGoodbyeBroadcaster> logger,
        ITransportRouter? router = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.peerRegistry = peerRegistry;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.logger = logger;
        this.router = router;
    }

    /// <inheritdoc />
    public async Task BroadcastGoodbyeAsync(CancellationToken cancellationToken = default)
    {
        if (router is null || cancellationToken.IsCancellationRequested)
        {
            return;
        }

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        if (!nodeOptions.EnableGracefulGoodbye)
        {
            return;
        }

        try
        {
            var peers = await peerRegistry.GetAllPeersAsync(meshId, CancellationToken.None).ConfigureAwait(false);
            var timeout = nodeOptions.GoodbyeTimeout > TimeSpan.Zero
                ? nodeOptions.GoodbyeTimeout
                : DefaultGoodbyeTimeout;

            using var goodbyeCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            goodbyeCts.CancelAfter(timeout);

            List<Task>? sendTasks = null;

            foreach (var peer in peers)
            {
                if (peer.Endpoint is null || peer.Id.Value == Guid.Empty || peer.Id.Value == nodeOptions.LocalPeerId)
                {
                    continue;
                }

                var goodbyeMessage = new GossipMessage(
                    meshId,
                    Constants.ProtocolVersion,
                    Guid.NewGuid(),
                    new PeerId(nodeOptions.LocalPeerId),
                    1,
                    GossipMessageType.Goodbye,
                    null,
                    ReadOnlyMemory<byte>.Empty);

                sendTasks ??= new List<Task>();
                sendTasks.Add(SendGoodbyeIsolatedAsync(router, peer, goodbyeMessage, timeout, goodbyeCts.Token));
            }

            if (sendTasks is not null)
            {
                await Task.WhenAll(sendTasks).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "[{MeshId}] Best-effort graceful goodbye broadcast encountered an error during shutdown.", meshId);
        }
    }

    private async Task SendGoodbyeIsolatedAsync(
        ITransportRouter activeRouter,
        PeerNode targetPeer,
        GossipMessage goodbyeMessage,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        try
        {
            await activeRouter.SendAsync(targetPeer.Endpoint, goodbyeMessage, cancellationToken).WaitAsync(timeout, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Best-effort goodbye to peer {PeerId} did not complete.", meshId, targetPeer.Id.Value);
        }
    }
}