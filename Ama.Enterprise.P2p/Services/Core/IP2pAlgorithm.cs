namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Manages message distribution and protocol lifecycle for a P2P mesh (such as rumor-mongering gossip or push-pull gossip).
/// </summary>
/// <example>
/// <code>
/// public sealed class ClusterBroadcaster([FromKeyedServices("cluster-mesh")] IP2pAlgorithm algorithm)
/// {
///     public Task PublishUpdateAsync(ReadOnlyMemory&lt;byte&gt; updatePayload, CancellationToken cancellationToken)
///     {
///         return algorithm.BroadcastAsync(updatePayload, cancellationToken);
///     }
/// }
/// </code>
/// </example>
public interface IP2pAlgorithm
{
    /// <summary>
    /// Starts background protocol loops for the configured mesh.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous start operation.</returns>
    Task StartAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Stops background protocol loops gracefully.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous stop operation.</returns>
    Task StopAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Queues an application payload for distribution to peers on the mesh.
    /// </summary>
    /// <param name="payload">The serialized payload bytes to broadcast.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous broadcast operation.</returns>
    Task BroadcastAsync(ReadOnlyMemory<byte> payload, CancellationToken cancellationToken);

    /// <summary>
    /// Processes an incoming protocol message received from a transport listener.
    /// </summary>
    /// <param name="message">The incoming mesh message envelope.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous processing operation.</returns>
    Task ProcessMessageAsync(IMeshMessage message, CancellationToken cancellationToken);
}