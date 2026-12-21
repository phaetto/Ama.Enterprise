namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Analyzes peer health and decides when a peer should be marked as active, suspect, or dead.
/// </summary>
/// <example>
/// <code>
/// await failureDetector.RecordHeartbeatAsync(peerId, cancellationToken);
/// var status = await failureDetector.EvaluatePeerHealthAsync(peerId, cancellationToken);
/// if (status == PeerStatus.Dead)
/// {
///     await peerRegistry.RemovePeerAsync(meshId, peerId, cancellationToken);
/// }
/// </code>
/// </example>
public interface IFailureDetector
{
    /// <summary>
    /// Records a successful inbound interaction or heartbeat from a peer, resetting its failure suspicion.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous record operation.</returns>
    Task RecordHeartbeatAsync(PeerId peerId, CancellationToken cancellationToken);

    /// <summary>
    /// Evaluates the current health status of a specific peer based on recent history.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains the calculated peer status.</returns>
    Task<PeerStatus> EvaluatePeerHealthAsync(PeerId peerId, CancellationToken cancellationToken);

    /// <summary>
    /// Records a failed outbound send attempt to a peer and returns the resulting health status.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task whose result is the updated <see cref="PeerStatus"/> for the peer.</returns>
    Task<PeerStatus> RecordSendFailureAsync(PeerId peerId, CancellationToken cancellationToken)
    {
        return EvaluatePeerHealthAsync(peerId, cancellationToken);
    }

    /// <summary>
    /// Records a successful outbound send attempt to a peer, clearing transient pre-suspect send failure counts.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous record operation.</returns>
    Task RecordSendSuccessAsync(PeerId peerId, CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    /// <summary>
    /// Removes any tracked heartbeat or outbound send-failure history for a departed or dead peer.
    /// </summary>
    /// <param name="peerId">The unique identifier of the peer to forget.</param>
    void ForgetPeer(PeerId peerId)
    {
        if (peerId.Value == System.Guid.Empty)
        {
            throw new System.ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }
    }
}