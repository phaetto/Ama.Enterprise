namespace Ama.Enterprise.P2p.Services.Core;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Stores and retrieves authenticated <see cref="SessionContext"/> records for connected peers across P2P meshes.
/// </summary>
/// <example>
/// <code>
/// public sealed class PeerRoleInspector(IPeerSessionRegistry sessionRegistry)
/// {
///     public async Task&lt;bool&gt; HasRoleAsync(string meshId, PeerId peerId, string expectedRole, CancellationToken cancellationToken)
///     {
///         SessionContext? session = await sessionRegistry.GetSessionAsync(meshId, peerId, cancellationToken);
///         return session.HasValue &amp;&amp;
///                session.Value.Claims.TryGetValue("role", out string? role) &amp;&amp;
///                role == expectedRole;
///     }
/// }
/// </code>
/// </example>
public interface IPeerSessionRegistry
{
    /// <summary>
    /// Stores or updates the authenticated session context for a peer on the specified mesh.
    /// </summary>
    /// <param name="meshId">The identifier of the P2P mesh.</param>
    /// <param name="peerId">The identifier of the authenticated peer.</param>
    /// <param name="session">The validated session context.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous update operation.</returns>
    Task AddOrUpdateSessionAsync(string meshId, PeerId peerId, SessionContext session, CancellationToken cancellationToken);

    /// <summary>
    /// Gets the active session context for a peer on the specified mesh, if one exists and has not expired.
    /// </summary>
    /// <param name="meshId">The identifier of the P2P mesh.</param>
    /// <param name="peerId">The identifier of the peer.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task containing the session context, or <c>null</c> if no active session is found.</returns>
    Task<SessionContext?> GetSessionAsync(string meshId, PeerId peerId, CancellationToken cancellationToken);

    /// <summary>
    /// Removes any stored session context for a peer on the specified mesh.
    /// </summary>
    /// <param name="meshId">The identifier of the P2P mesh.</param>
    /// <param name="peerId">The identifier of the peer to evict.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous removal operation.</returns>
    Task RemoveSessionAsync(string meshId, PeerId peerId, CancellationToken cancellationToken);
}