namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Manages the local node's routing table and awareness of other peers across configured meshes.
/// </summary>
/// <example>
/// <code>
/// var version = peerRegistry.TopologyVersion;
/// var entry = await peerRegistry.TryGetPeerAsync("mesh-1", peerId, cancellationToken);
/// if (entry is { Status: PeerStatus.Active, Node: var peerNode })
/// {
///     var byEndpoint = await peerRegistry.TryGetPeerByEndpointAsync("mesh-1", peerNode.Endpoint, cancellationToken);
/// }
/// await peerRegistry.TryUpdatePeerStatusAsync("mesh-1", peerId, PeerStatus.Suspect, cancellationToken);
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

    /// <summary>
    /// Attempts to retrieve a single registered peer and its current status by identifier within a specific mesh.
    /// </summary>
    /// <param name="meshId">The explicit mesh context identifier.</param>
    /// <param name="peerId">The unique identifier of the peer to look up.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>
    /// A value task whose result contains the matching <see cref="PeerRegistryEntry"/> when found;
    /// otherwise, <see langword="null"/>.
    /// </returns>
    async ValueTask<PeerRegistryEntry?> TryGetPeerAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var activePeers = await GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
        if (activePeers is not null)
        {
            foreach (var peer in activePeers)
            {
                if (peer.Id.Equals(peerId))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Active);
                }
            }
        }

        var suspectPeers = await GetPeersByStatusAsync(meshId, PeerStatus.Suspect, cancellationToken).ConfigureAwait(false);
        if (suspectPeers is not null)
        {
            foreach (var peer in suspectPeers)
            {
                if (peer.Id.Equals(peerId))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Suspect);
                }
            }
        }

        var deadPeers = await GetPeersByStatusAsync(meshId, PeerStatus.Dead, cancellationToken).ConfigureAwait(false);
        if (deadPeers is not null)
        {
            foreach (var peer in deadPeers)
            {
                if (peer.Id.Equals(peerId))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Dead);
                }
            }
        }

        var allPeers = await GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
        if (allPeers is not null)
        {
            foreach (var peer in allPeers)
            {
                if (peer.Id.Equals(peerId))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Active);
                }
            }
        }

        return null;
    }

    /// <summary>
    /// Attempts to retrieve a single registered peer and its current status by its data-plane endpoint within a specific mesh.
    /// </summary>
    /// <param name="meshId">The explicit mesh context identifier.</param>
    /// <param name="endpoint">The network endpoint to look up.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>
    /// A value task whose result contains the matching <see cref="PeerRegistryEntry"/> when found;
    /// otherwise, <see langword="null"/>.
    /// </returns>
    async ValueTask<PeerRegistryEntry?> TryGetPeerByEndpointAsync(string meshId, PeerEndpoint endpoint, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(endpoint);
        cancellationToken.ThrowIfCancellationRequested();

        var activePeers = await GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
        if (activePeers is not null)
        {
            foreach (var peer in activePeers)
            {
                if (peer.Endpoint is not null && peer.Endpoint.Equals(endpoint))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Active);
                }
            }
        }

        var suspectPeers = await GetPeersByStatusAsync(meshId, PeerStatus.Suspect, cancellationToken).ConfigureAwait(false);
        if (suspectPeers is not null)
        {
            foreach (var peer in suspectPeers)
            {
                if (peer.Endpoint is not null && peer.Endpoint.Equals(endpoint))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Suspect);
                }
            }
        }

        var deadPeers = await GetPeersByStatusAsync(meshId, PeerStatus.Dead, cancellationToken).ConfigureAwait(false);
        if (deadPeers is not null)
        {
            foreach (var peer in deadPeers)
            {
                if (peer.Endpoint is not null && peer.Endpoint.Equals(endpoint))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Dead);
                }
            }
        }

        var allPeers = await GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
        if (allPeers is not null)
        {
            foreach (var peer in allPeers)
            {
                if (peer.Endpoint is not null && peer.Endpoint.Equals(endpoint))
                {
                    return new PeerRegistryEntry(peer, PeerStatus.Active);
                }
            }
        }

        return null;
    }

    /// <summary>
    /// Atomically updates the status of an already-registered peer without resurrecting peers that have already been removed or marked dead.
    /// </summary>
    /// <param name="meshId">The explicit mesh context identifier.</param>
    /// <param name="peerId">The unique identifier of the peer to update.</param>
    /// <param name="newStatus">The new status to apply.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>
    /// A value task whose result is <see langword="true"/> if the peer was registered in a non-dead state and its status changed;
    /// otherwise, <see langword="false"/>.
    /// </returns>
    async ValueTask<bool> TryUpdatePeerStatusAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var deadPeers = await GetPeersByStatusAsync(meshId, PeerStatus.Dead, cancellationToken).ConfigureAwait(false);
        foreach (var deadPeer in deadPeers)
        {
            if (deadPeer.Id.Equals(peerId))
            {
                return false;
            }
        }

        var matchingPeers = await GetPeersByStatusAsync(meshId, newStatus, cancellationToken).ConfigureAwait(false);
        foreach (var matchingPeer in matchingPeers)
        {
            if (matchingPeer.Id.Equals(peerId))
            {
                return false;
            }
        }

        var allPeers = await GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
        foreach (var peer in allPeers)
        {
            if (peer.Id.Equals(peerId))
            {
                await AddOrUpdatePeerAsync(meshId, peer, newStatus, cancellationToken).ConfigureAwait(false);
                return true;
            }
        }

        return false;
    }
}