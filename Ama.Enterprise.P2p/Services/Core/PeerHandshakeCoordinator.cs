namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="IPeerHandshakeCoordinator"/> that centralizes Phase 2 handshake execution,
/// identity validation, peer authentication, heartbeat tracking, and optional registry updates.
/// </summary>
public sealed class PeerHandshakeCoordinator : IPeerHandshakeCoordinator
{
    private readonly string meshId;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly PeerEndpoint localEndpoint;
    private readonly IPeerHandshaker handshaker;
    private readonly IPeerAuthenticator authenticator;
    private readonly IFailureDetector failureDetector;
    private readonly IPeerRegistry peerRegistry;
    private readonly ILogger<PeerHandshakeCoordinator> logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerHandshakeCoordinator"/> class.
    /// </summary>
    /// <param name="meshId">The mesh identifier this coordinator belongs to.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing the local node identity.</param>
    /// <param name="localEndpoint">The local data-plane endpoint advertised during handshakes.</param>
    /// <param name="handshaker">The underlying control-plane handshaker.</param>
    /// <param name="authenticator">The peer authenticator used to generate and validate credentials.</param>
    /// <param name="failureDetector">The failure detector used to record peer heartbeats.</param>
    /// <param name="peerRegistry">The peer registry used when <c>registerPeer</c> is enabled.</param>
    /// <param name="logger">The logger instance.</param>
    public PeerHandshakeCoordinator(
        string meshId,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        IPeerHandshaker handshaker,
        IPeerAuthenticator authenticator,
        IFailureDetector failureDetector,
        IPeerRegistry peerRegistry,
        ILogger<PeerHandshakeCoordinator> logger)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.nodeOptionsMonitor = nodeOptionsMonitor ?? throw new ArgumentNullException(nameof(nodeOptionsMonitor));
        this.localEndpoint = localEndpoint ?? throw new ArgumentNullException(nameof(localEndpoint));
        this.handshaker = handshaker ?? throw new ArgumentNullException(nameof(handshaker));
        this.authenticator = authenticator ?? throw new ArgumentNullException(nameof(authenticator));
        this.failureDetector = failureDetector ?? throw new ArgumentNullException(nameof(failureDetector));
        this.peerRegistry = peerRegistry ?? throw new ArgumentNullException(nameof(peerRegistry));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <inheritdoc />
    public HandshakeAddress LocalHandshakeAddress => handshaker.LocalHandshakeAddress;

    /// <inheritdoc />
    public async Task<PeerNode?> HandshakeAsync(
        HandshakeAddress targetAddress,
        bool registerPeer = false,
        CancellationToken cancellationToken = default)
    {
        if (targetAddress.IsEmpty)
        {
            throw new ArgumentException("Target handshake address cannot be empty.", nameof(targetAddress));
        }

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), localEndpoint);

        var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(cancellationToken).ConfigureAwait(false);
        var localPayload = new PeerHandshakePayload
        {
            Node = localNode,
            HandshakeData = localHandshakeData.IsEmpty ? Array.Empty<byte>() : localHandshakeData.ToArray()
        };

        var remotePayload = await handshaker.HandshakeAsync(localPayload, targetAddress, cancellationToken).ConfigureAwait(false);
        if (!remotePayload.HasValue)
        {
            return null;
        }

        var remoteNode = remotePayload.Value.Node;
        if (remoteNode.Id.Value == Guid.Empty || remoteNode.Id.Value == nodeOptions.LocalPeerId)
        {
            logger.LogDebug(
                "[{MeshId}] Ignoring handshake response from self or empty peer ID at {TargetAddress}.",
                meshId,
                targetAddress);
            return null;
        }

        if (remoteNode.Endpoint is null)
        {
            logger.LogDebug(
                "[{MeshId}] Ignoring handshake response with null endpoint from peer {PeerId} at {TargetAddress}.",
                meshId,
                remoteNode.Id.Value,
                targetAddress);
            return null;
        }

        var remoteHandshakeData = remotePayload.Value.HandshakeData ?? Array.Empty<byte>();
        var isAuthenticated = await authenticator
            .AuthenticateAsync(remoteNode, remoteHandshakeData, cancellationToken)
            .ConfigureAwait(false);

        if (!isAuthenticated)
        {
            logger.LogDebug(
                "[{MeshId}] Handshaked peer {PeerId} at {TargetAddress} failed authentication.",
                meshId,
                remoteNode.Id.Value,
                targetAddress);
            return null;
        }

        await failureDetector.RecordHeartbeatAsync(remoteNode.Id, cancellationToken).ConfigureAwait(false);

        if (registerPeer)
        {
            await peerRegistry.AddOrUpdatePeerAsync(meshId, remoteNode, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
        }

        return remoteNode;
    }
}