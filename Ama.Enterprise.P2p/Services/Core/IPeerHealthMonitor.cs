namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Monitors peer health for a P2P mesh by running periodic liveness checks and sending lightweight heartbeats to idle peers.
/// </summary>
/// <example>
/// <code>
/// var healthMonitor = serviceProvider.GetRequiredKeyedService&lt;IPeerHealthMonitor&gt;("cluster-mesh");
/// await healthMonitor.StartAsync(cancellationToken);
///
/// // Clear cached health and heartbeat timestamps when a peer leaves cleanly:
/// healthMonitor.ForgetPeer(departedPeerId);
///
/// await healthMonitor.StopAsync(cancellationToken);
/// </code>
/// </example>
public interface IPeerHealthMonitor : IPeerTopologyObserver, IDisposable
{
    /// <summary>
    /// Starts the background health evaluation and idle-peer heartbeat loops for the mesh.
    /// </summary>
    /// <param name="cancellationToken">A token used to cancel startup or terminate the background loops.</param>
    /// <returns>A task that completes once the background monitoring loops have been scheduled.</returns>
    Task StartAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Stops the background health evaluation and idle-peer heartbeat loops and waits for in-flight ticks to finish.
    /// </summary>
    /// <param name="cancellationToken">A token used to observe shutdown cancellation.</param>
    /// <returns>A task that completes once the background monitoring loops have stopped.</returns>
    Task StopAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Clears tracked health state and last-sent heartbeat timestamps for a specific peer.
    /// </summary>
    /// <param name="peerId">The non-empty identifier of the peer to forget.</param>
    void ForgetPeer(PeerId peerId);
}