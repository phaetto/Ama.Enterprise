namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Coordinates Phase 2 peer onboarding: builds local handshake payloads, authenticates inbound and outbound
/// handshakes, records failure-detector heartbeats, updates <see cref="IPeerRegistry"/>, and executes isolated
/// concurrent batch handshakes.
/// </summary>
/// <example>
/// <code>
/// // Outbound batch handshake from a discovery provider:
/// var targets = new[]
/// {
///     HandshakeAddress.Parse("udp://10.0.0.5:9001"),
///     HandshakeAddress.Parse("udp://10.0.0.6:9001")
/// };
/// var discoveredPeers = await handshakeCoordinator.HandshakeBatchAsync(
///     targets,
///     TimeSpan.FromSeconds(3),
///     registerPeer: false,
///     cancellationToken: cancellationToken);
///
/// // Inbound handshake verification inside an IPeerHandshaker listener:
/// var authenticatedPeer = await handshakeCoordinator.AuthenticateInboundHandshakeAsync(
///     remotePayload,
///     registerPeer: true,
///     cancellationToken);
/// if (authenticatedPeer.HasValue)
/// {
///     var responsePayload = await handshakeCoordinator.CreateLocalPayloadAsync(cancellationToken);
/// }
/// </code>
/// </example>
public interface IPeerHandshakeCoordinator
{
    /// <summary>
    /// Gets the control-plane address advertised by the underlying <see cref="IPeerHandshaker"/>.
    /// </summary>
    HandshakeAddress LocalHandshakeAddress { get; }

    /// <summary>
    /// Builds the local <see cref="PeerHandshakePayload"/> containing this node's current identity,
    /// data-plane endpoint, and authentication credentials.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>The constructed local <see cref="PeerHandshakePayload"/>.</returns>
    Task<PeerHandshakePayload> CreateLocalPayloadAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Validates and authenticates an inbound <see cref="PeerHandshakePayload"/> received from a remote peer,
    /// records a failure-detector heartbeat, and optionally registers the peer in <see cref="IPeerRegistry"/>.
    /// </summary>
    /// <param name="remotePayload">The handshake payload received from the remote peer.</param>
    /// <param name="registerPeer">
    /// When <see langword="true"/>, registers the authenticated peer as <see cref="PeerStatus.Active"/> in <see cref="IPeerRegistry"/>.
    /// </param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>
    /// The verified remote <see cref="PeerNode"/> if the payload is valid and authenticated; otherwise, <see langword="null"/>.
    /// </returns>
    Task<PeerNode?> AuthenticateInboundHandshakeAsync(
        PeerHandshakePayload remotePayload,
        bool registerPeer = true,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes an authenticated Phase 2 handshake against <paramref name="targetAddress"/>.
    /// </summary>
    /// <param name="targetAddress">The remote peer's control-plane handshake address.</param>
    /// <param name="registerPeer">
    /// When <see langword="true"/>, registers the authenticated peer as <see cref="PeerStatus.Active"/> in <see cref="IPeerRegistry"/>.
    /// Set to <see langword="true"/> for passive/reverse discovery callbacks and <see langword="false"/> when returning peers to the central discovery loop.
    /// </param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>
    /// The verified remote <see cref="PeerNode"/> if the handshake and authentication succeeded; otherwise, <see langword="null"/>.
    /// </returns>
    Task<PeerNode?> HandshakeAsync(
        HandshakeAddress targetAddress,
        bool registerPeer = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes authenticated Phase 2 handshakes concurrently against a batch of <paramref name="targetAddresses"/>,
    /// isolating per-target timeouts and failures while skipping empty addresses and <see cref="LocalHandshakeAddress"/>.
    /// </summary>
    /// <param name="targetAddresses">The collection of remote control-plane handshake addresses to probe.</param>
    /// <param name="perTargetTimeout">The maximum duration allowed for each individual target handshake.</param>
    /// <param name="registerPeer">
    /// When <see langword="true"/>, registers each authenticated peer as <see cref="PeerStatus.Active"/> in <see cref="IPeerRegistry"/>.
    /// </param>
    /// <param name="maxConcurrency">
    /// Optional maximum number of concurrent handshakes. When <see langword="null"/> or less than or equal to zero, all unique targets are probed concurrently.
    /// </param>
    /// <param name="cancellationToken">A token to monitor for outer cancellation requests.</param>
    /// <returns>A deduplicated read-only collection of verified <see cref="PeerNode"/> instances discovered across the batch.</returns>
    Task<IReadOnlyCollection<PeerNode>> HandshakeBatchAsync(
        IEnumerable<HandshakeAddress> targetAddresses,
        TimeSpan perTargetTimeout,
        bool registerPeer = false,
        int? maxConcurrency = null,
        CancellationToken cancellationToken = default);
}