namespace Ama.Enterprise.P2p.Services.Core;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Manages the local node's routing table and awareness of other peers.
/// </summary>
/// <example>
/// <code>
/// var version = peerRegistry.TopologyVersion;
/// var activePeers = await peerRegistry.GetPeersByStatusAsync("mesh-1", PeerStatus.Active, cancellationToken);
/// </code>
/// </example>
public interface IPeerRegistry
{
    /// <summary>
    /// Gets a monotonically increasing version stamp incremented whenever a peer joins, departs, or changes status.
    /// Consumers can compare this value lock-free to cache derived topology structures (such as consistent hash rings)
    /// and invalidate them only when peer membership or health changes.
    /// A return value of <c>0</c> indicates that epoch tracking is not implemented by the custom registry, disabling epoch caching.
    /// </summary>
    long TopologyVersion => 0;

    /// <summary>
    /// Adds a new peer or updates the status and endpoint of an existing peer within a specific mesh.
    /// </summary>
    /// <param name="meshId">The explicit mesh context identifier.</param>
    /// <param name="node">The peer node details.</param>
    /// <param name="status">The current status of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous update operation.</returns>
    Task AddOrUpdatePeerAsync(string meshId, PeerNode node, PeerStatus status, CancellationToken cancellationToken);

    /// <summary>
    /// Removes a peer from a specific mesh registry entirely.
    /// </summary>
    /// <param name="meshId">The explicit mesh context identifier.</param>
    /// <param name="peerId">The unique identifier of the peer to remove.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous removal operation.</returns>
    Task RemovePeerAsync(string meshId, PeerId peerId, CancellationToken cancellationToken);

    /// <summary>
    /// Retrieves all peers currently tracked by the specific mesh registry regardless of status.
    /// </summary>
    /// <param name="meshId">The explicit mesh context identifier.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains an enumerable of peer nodes.</returns>
    Task<IEnumerable<PeerNode>> GetAllPeersAsync(string meshId, CancellationToken cancellationToken);

    /// <summary>
    /// Retrieves a subset of peers with the specified status from a specific mesh registry.
    /// </summary>
    /// <param name="meshId">The explicit mesh context identifier.</param>
    /// <param name="status">The status to filter by.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains an enumerable of peer nodes matching the status.</returns>
    Task<IEnumerable<PeerNode>> GetPeersByStatusAsync(string meshId, PeerStatus status, CancellationToken cancellationToken);
}