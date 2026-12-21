namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Receives notifications when peers join, leave, or change health status within a P2P mesh.
/// </summary>
/// <example>
/// <code>
/// public sealed class TopologyAuditObserver : IPeerTopologyObserver
/// {
///     public Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
///     {
///         Console.WriteLine($"[{meshId}] Peer joined: {node.Id.Value}");
///         return Task.CompletedTask;
///     }
///
///     public Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
///     {
///         Console.WriteLine($"[{meshId}] Peer departed: {peerId.Value}");
///         return Task.CompletedTask;
///     }
///
///     public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
///     {
///         Console.WriteLine($"[{meshId}] Peer {peerId.Value} is now {newStatus}");
///         return Task.CompletedTask;
///     }
/// }
/// </code>
/// </example>
public interface IPeerTopologyObserver
{
    /// <summary>
    /// Called when a peer is discovered, authenticated, and added to a mesh registry.
    /// </summary>
    /// <param name="meshId">The identifier of the P2P mesh.</param>
    /// <param name="node">The peer that joined.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous callback.</returns>
    Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken);

    /// <summary>
    /// Called when a peer disconnects or is declared dead and removed from a mesh registry.
    /// </summary>
    /// <param name="meshId">The identifier of the P2P mesh.</param>
    /// <param name="peerId">The identifier of the departed peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous callback.</returns>
    Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken);

    /// <summary>
    /// Called when a peer transitions to a new health status (such as <see cref="PeerStatus.Active"/> or <see cref="PeerStatus.Suspect"/>).
    /// </summary>
    /// <param name="meshId">The identifier of the P2P mesh.</param>
    /// <param name="peerId">The identifier of the peer.</param>
    /// <param name="newStatus">The updated peer status.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous callback.</returns>
    Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken);
}