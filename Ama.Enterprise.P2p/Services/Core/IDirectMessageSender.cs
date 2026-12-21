namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Sends point-to-point application payloads directly to a target peer without broadcasting them through epidemic gossip.
/// </summary>
/// <example>
/// <code>
/// public sealed class StateSyncClient(IDirectMessageSender directSender)
/// {
///     public Task SendSyncRequestAsync(PeerId peerId, ReadOnlyMemory&lt;byte&gt; requestBytes, CancellationToken cancellationToken)
///     {
///         return directSender.SendDirectAsync("cluster-mesh", peerId, requestBytes, cancellationToken);
///     }
/// }
/// </code>
/// </example>
public interface IDirectMessageSender
{
    /// <summary>
    /// Sends a binary payload directly to the specified peer across the first mesh where the peer is active.
    /// </summary>
    /// <param name="targetPeerId">The identifier of the destination peer.</param>
    /// <param name="payload">The binary payload to send.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous send operation.</returns>
    Task SendDirectAsync(PeerId targetPeerId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken);

    /// <summary>
    /// Sends a binary payload directly to the specified peer on a specific mesh.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh used to route the message.</param>
    /// <param name="targetPeerId">The identifier of the destination peer.</param>
    /// <param name="payload">The binary payload to send.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous send operation.</returns>
    Task SendDirectAsync(string meshId, PeerId targetPeerId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken);
}