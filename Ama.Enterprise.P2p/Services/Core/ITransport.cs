namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Sends outbound mesh messages over a specific network transport protocol (such as TCP, UDP, QUIC, HTTP, MQTT, or WebRTC).
/// </summary>
/// <example>
/// <code>
/// public sealed class InMemoryLoopbackTransport : ITransport
/// {
///     public bool CanHandle(PeerEndpoint endpoint) =&gt; endpoint is TcpPeerEndpoint;
///
///     public Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken)
///     {
///         // Deliver message to an in-memory test queue
///         return Task.CompletedTask;
///     }
/// }
/// </code>
/// </example>
public interface ITransport
{
    /// <summary>
    /// Checks whether this transport can send messages to the specified peer endpoint.
    /// </summary>
    /// <param name="endpoint">The destination peer endpoint to check.</param>
    /// <returns><c>true</c> if this transport supports the endpoint type; otherwise, <c>false</c>.</returns>
    bool CanHandle(PeerEndpoint endpoint);

    /// <summary>
    /// Sends a mesh message to the specified destination peer endpoint.
    /// </summary>
    /// <param name="endpoint">The destination peer endpoint.</param>
    /// <param name="message">The mesh message envelope to transmit.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous send operation.</returns>
    Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken);
}