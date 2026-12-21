namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Provides local handshake credentials and validates remote peer credentials before admitting peers to a P2P mesh.
/// </summary>
/// <example>
/// <code>
/// public sealed class PreSharedKeyAuthenticator(byte[] sharedSecret) : IPeerAuthenticator
/// {
///     public Task&lt;ReadOnlyMemory&lt;byte&gt;&gt; GetLocalHandshakeDataAsync(CancellationToken cancellationToken)
///     {
///         return Task.FromResult&lt;ReadOnlyMemory&lt;byte&gt;&gt;(sharedSecret);
///     }
///
///     public Task&lt;bool&gt; AuthenticateAsync(PeerNode node, ReadOnlyMemory&lt;byte&gt; handshakeData, CancellationToken cancellationToken)
///     {
///         bool isValid = handshakeData.Span.SequenceEqual(sharedSecret);
///         return Task.FromResult(isValid);
///     }
/// }
/// </code>
/// </example>
public interface IPeerAuthenticator
{
    /// <summary>
    /// Gets the local authentication bytes to include in outbound and response handshakes.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task containing the local credential bytes.</returns>
    Task<ReadOnlyMemory<byte>> GetLocalHandshakeDataAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Validates the credentials supplied by a remote peer during a handshake.
    /// </summary>
    /// <param name="node">The peer attempting to authenticate.</param>
    /// <param name="handshakeData">The credential bytes supplied by the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that returns <c>true</c> if the peer is authorized; otherwise, <c>false</c>.</returns>
    Task<bool> AuthenticateAsync(PeerNode node, ReadOnlyMemory<byte> handshakeData, CancellationToken cancellationToken);
}