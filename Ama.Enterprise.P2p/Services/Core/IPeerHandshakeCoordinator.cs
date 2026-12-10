namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Coordinates the full Phase 2 peer onboarding flow: builds the local handshake payload,
/// invokes <see cref="IPeerHandshaker"/>, validates the remote identity, authenticates credentials,
/// records a failure-detector heartbeat, and optionally registers the peer in <see cref="IPeerRegistry"/>.
/// </summary>
/// <example>
/// <code>
/// var target = HandshakeAddress.Parse("udp://10.0.0.5:9001");
/// var discoveredPeer = await handshakeCoordinator.HandshakeAsync(target, registerPeer: false, cancellationToken);
/// if (discoveredPeer.HasValue)
/// {
///     // Peer has been authenticated and recorded as healthy.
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
}