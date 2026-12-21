namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Broadcasts best-effort graceful goodbye control frames to peers in a P2P mesh during node shutdown so remote peers can evict this node immediately.
/// </summary>
/// <example>
/// <code>
/// var goodbyeBroadcaster = serviceProvider.GetRequiredKeyedService&lt;IGracefulGoodbyeBroadcaster&gt;("cluster-mesh");
/// await goodbyeBroadcaster.BroadcastGoodbyeAsync(cancellationToken);
/// </code>
/// </example>
public interface IGracefulGoodbyeBroadcaster
{
    /// <summary>
    /// Broadcasts a lightweight goodbye message to all registered remote peers in the mesh within the configured goodbye timeout.
    /// </summary>
    /// <param name="cancellationToken">A token used to abort the broadcast if host shutdown forces cancellation.</param>
    /// <returns>A task that completes when all best-effort goodbye transmissions finish or time out.</returns>
    Task BroadcastGoodbyeAsync(CancellationToken cancellationToken = default);
}