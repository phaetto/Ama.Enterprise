namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Orchestrates Phase 2 peer handshakes and manages the local inbound handshake listener.
/// Decouples Phase 1 discovery mechanisms from transport-specific handshake protocols by using opaque <see cref="HandshakeAddress"/> locators.
/// </summary>
/// <example>
/// <code>
/// var targetAddress = HandshakeAddress.Parse("https://peer-a.internal:8443/p2p");
/// var remotePayload = await handshaker.HandshakeAsync(localPayload, targetAddress, cancellationToken);
/// if (remotePayload.HasValue)
/// {
///     var remotePeer = remotePayload.Value.Node;
/// }
/// </code>
/// </example>
public interface IPeerHandshaker
{
    /// <summary>
    /// Gets the control-plane address that remote peers can use to initiate a handshake with this node.
    /// </summary>
    HandshakeAddress LocalHandshakeAddress { get; }

    /// <summary>
    /// Starts the inbound passive listener that accepts incoming Phase 2 handshake requests from remote peers.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that completes when the listener has started.</returns>
    Task StartListeningAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Stops the inbound passive handshake listener gracefully.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that completes when the listener has stopped.</returns>
    Task StopListeningAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Initiates an active outbound Phase 2 handshake against the specified control-plane target address.
    /// </summary>
    /// <param name="localPayload">The local peer identity and authentication payload to present to the remote peer.</param>
    /// <param name="targetAddress">The control-plane address of the remote peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>
    /// The remote peer's handshake payload if the handshake succeeded, or <see langword="null"/> if the address scheme is unsupported or the remote peer did not respond.
    /// </returns>
    Task<PeerHandshakePayload?> HandshakeAsync(
        PeerHandshakePayload localPayload,
        HandshakeAddress targetAddress,
        CancellationToken cancellationToken);
}