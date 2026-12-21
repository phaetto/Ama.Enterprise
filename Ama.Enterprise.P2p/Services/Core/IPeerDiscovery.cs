namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Discovers remote peers on a P2P mesh through passive listeners and periodic active probes.
/// </summary>
/// <example>
/// <code>
/// public sealed class SeedListPeerDiscovery(IPeerHandshakeCoordinator coordinator, IReadOnlyList&lt;HandshakeAddress&gt; seeds) : IPeerDiscovery
/// {
///     public TimeSpan DiscoveryInterval =&gt; TimeSpan.FromSeconds(10);
///
///     public Task StartListeningAsync(CancellationToken cancellationToken) =&gt; Task.CompletedTask;
///
///     public Task StopListeningAsync(CancellationToken cancellationToken) =&gt; Task.CompletedTask;
///
///     public async Task&lt;IEnumerable&lt;PeerNode&gt;&gt; DiscoverPeersAsync(CancellationToken cancellationToken)
///     {
///         return await coordinator.HandshakeBatchAsync(seeds, TimeSpan.FromSeconds(5), cancellationToken);
///     }
/// }
/// </code>
/// </example>
public interface IPeerDiscovery
{
    /// <summary>
    /// Gets the preferred base interval between active discovery probes.
    /// </summary>
    TimeSpan DiscoveryInterval { get; }

    /// <summary>
    /// Starts any passive inbound discovery listener (such as a multicast or broker subscription).
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous start operation.</returns>
    Task StartListeningAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Stops any passive inbound discovery listener gracefully.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous stop operation.</returns>
    Task StopListeningAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Runs a single active discovery pass to locate and handshake with available peers.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task containing the peers discovered during this pass.</returns>
    Task<IEnumerable<PeerNode>> DiscoverPeersAsync(CancellationToken cancellationToken);
}