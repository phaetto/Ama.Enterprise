namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Processes application payloads received from peers on a P2P mesh.
/// </summary>
/// <example>
/// <code>
/// public sealed class SyncPayloadHandler : IApplicationPayloadHandler
/// {
///     public Task HandlePayloadAsync(string meshId, PeerId senderId, ReadOnlyMemory&lt;byte&gt; payload, CancellationToken cancellationToken)
///     {
///         Console.WriteLine($"Received {payload.Length} bytes from {senderId.Value} on mesh {meshId}.");
///         return Task.CompletedTask;
///     }
/// }
/// </code>
/// </example>
public interface IApplicationPayloadHandler
{
    /// <summary>
    /// Handles an incoming application payload unwrapped from a mesh transport message.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh where the payload was received.</param>
    /// <param name="senderId">The peer identifier of the node that sent the payload.</param>
    /// <param name="payload">The raw application payload bytes.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous handling operation.</returns>
    Task HandlePayloadAsync(string meshId, PeerId senderId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken);
}