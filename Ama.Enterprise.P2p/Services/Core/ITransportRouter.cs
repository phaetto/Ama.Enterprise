namespace Ama.Enterprise.P2p.Services.Core;

/// <summary>
/// Routes outbound mesh messages to the registered <see cref="ITransport"/> capable of handling the target <see cref="Ama.Enterprise.P2p.Models.Core.PeerEndpoint"/>.
/// </summary>
/// <example>
/// <code>
/// public sealed class HeartbeatSender(ITransportRouter transportRouter)
/// {
///     public async Task TrySendAsync(PeerEndpoint endpoint, IMeshMessage heartbeat, CancellationToken cancellationToken)
///     {
///         if (transportRouter.CanHandle(endpoint))
///         {
///             await transportRouter.SendAsync(endpoint, heartbeat, cancellationToken);
///         }
///     }
/// }
/// </code>
/// </example>
public interface ITransportRouter : ITransport
{
}