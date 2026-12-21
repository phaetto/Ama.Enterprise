namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Manages inbound transport listeners, bounded message queue consumption, control-frame interception, and protocol dispatch for a P2P mesh.
/// </summary>
/// <example>
/// <code>
/// var pipeline = serviceProvider.GetRequiredKeyedService&lt;IInboundMessagePipeline&gt;("cluster-mesh");
/// await pipeline.StartAsync(cancellationToken);
///
/// // Process a decoded mesh message directly through control-frame and protocol routing:
/// await pipeline.ProcessMessageAsync(incomingMessage, cancellationToken);
///
/// await pipeline.StopAsync(cancellationToken);
/// </code>
/// </example>
public interface IInboundMessagePipeline : IDisposable
{
    /// <summary>
    /// Starts the background inbound queue consumer and binds all transport listeners configured for the mesh.
    /// </summary>
    /// <param name="cancellationToken">A token used to cancel listener startup or terminate the inbound queue consumer.</param>
    /// <returns>A task that completes once the queue consumer and transport listeners have started.</returns>
    Task StartAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Cancels and drains the background inbound queue consumer and unblocks any saturated listener writes without closing transport listeners yet.
    /// </summary>
    /// <param name="cancellationToken">A token used to observe shutdown cancellation.</param>
    /// <returns>A task that completes once the queue consumer has stopped.</returns>
    Task StopProcessingAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Stops the background inbound queue consumer and closes all transport listeners configured for the mesh.
    /// </summary>
    /// <param name="cancellationToken">A token used to observe shutdown cancellation.</param>
    /// <returns>A task that completes once queue processing and all transport listeners have stopped.</returns>
    Task StopAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Processes a single validated inbound mesh message, handling self-echo drops, goodbye/heartbeat control frames, and protocol or payload dispatch.
    /// </summary>
    /// <param name="message">The inbound mesh message to process.</param>
    /// <param name="cancellationToken">A token used to cancel asynchronous processing.</param>
    /// <returns>A task that completes when message handling finishes.</returns>
    Task ProcessMessageAsync(IMeshMessage message, CancellationToken cancellationToken);
}