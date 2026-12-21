namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Dispatches validated inbound P2P application payloads to all registered <see cref="IApplicationPayloadHandler"/> instances.
/// </summary>
/// <example>
/// <code>
/// public sealed class InboundBridge(IApplicationPayloadDispatcher dispatcher)
/// {
///     public Task ForwardAsync(string meshId, PeerId senderId, ReadOnlyMemory&lt;byte&gt; payload, CancellationToken cancellationToken)
///     {
///         return dispatcher.DispatchAsync(meshId, senderId, payload, cancellationToken);
///     }
/// }
/// </code>
/// </example>
public interface IApplicationPayloadDispatcher
{
    /// <summary>
    /// Routes an unwrapped application payload to all registered domain handlers for the specified mesh.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh where the payload arrived.</param>
    /// <param name="senderId">The peer identifier of the node that sent the payload.</param>
    /// <param name="payload">The raw application payload bytes.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous dispatch operation.</returns>
    Task DispatchAsync(string meshId, PeerId senderId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken);
}