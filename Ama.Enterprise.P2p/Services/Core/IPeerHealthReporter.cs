namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Coordinates peer health transitions for a specific mesh between <see cref="IFailureDetector"/> and <see cref="IPeerRegistry"/>.
/// </summary>
/// <example>
/// <code>
/// try
/// {
///     await router.SendAsync(peer.Endpoint, message, cancellationToken);
///     await healthReporter.ReportSendSuccessAsync(peer.Id, CancellationToken.None);
/// }
/// catch (Exception)
/// {
///     await healthReporter.ReportSendFailureAsync(peer.Id, CancellationToken.None);
///     throw;
/// }
/// </code>
/// </example>
public interface IPeerHealthReporter
{
    /// <summary>
    /// Records an inbound heartbeat or packet from a peer and transitions the peer from <see cref="PeerStatus.Suspect"/>
    /// back to <see cref="PeerStatus.Active"/> if it is currently registered as suspect.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    Task RecordInboundHeartbeatAsync(PeerId peerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Records a successful outbound send to a peer, clearing transient pre-suspect send-failure streaks.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    Task ReportSendSuccessAsync(PeerId peerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Records a failed outbound send attempt to a peer and reconciles the resulting health state with the peer registry,
    /// marking suspect peers or forgetting and evicting confirmed dead peers.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task whose result is the evaluated <see cref="PeerStatus"/>.</returns>
    Task<PeerStatus> ReportSendFailureAsync(PeerId peerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Evaluates the current health status of a peer and reconciles <see cref="PeerStatus.Active"/>,
    /// <see cref="PeerStatus.Suspect"/>, or <see cref="PeerStatus.Dead"/> state with the peer registry.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task whose result is the evaluated <see cref="PeerStatus"/>.</returns>
    Task<PeerStatus> EvaluatePeerHealthAsync(PeerId peerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Clears any tracked heartbeat or outbound send-failure history for a departed or dead peer.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer to forget.</param>
    void ForgetPeer(PeerId peerId);
}