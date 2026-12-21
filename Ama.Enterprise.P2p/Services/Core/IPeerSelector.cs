namespace Ama.Enterprise.P2p.Services.Core;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Selects a subset of active peers from a mesh for message forwarding or gossip fanout.
/// </summary>
/// <example>
/// <code>
/// public sealed class GossipFanoutDispatcher(IPeerSelector peerSelector, ITransportRouter router)
/// {
///     public async Task SendToFanoutAsync(IMeshMessage message, int fanout, CancellationToken cancellationToken)
///     {
///         IEnumerable&lt;PeerNode&gt; targets = await peerSelector.GetPeersAsync(fanout, cancellationToken);
///         foreach (PeerNode peer in targets)
///         {
///             await router.SendAsync(peer.Endpoint, message, cancellationToken);
///         }
///     }
/// }
/// </code>
/// </example>
public interface IPeerSelector
{
    /// <summary>
    /// Selects up to the specified number of active peers from the routing table.
    /// </summary>
    /// <param name="count">The maximum number of peers to select.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task containing the selected peers.</returns>
    Task<IEnumerable<PeerNode>> GetPeersAsync(int count, CancellationToken cancellationToken);
}