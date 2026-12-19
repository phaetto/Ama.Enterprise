namespace Ama.Enterprise.CRDT.Distributed.Services.Scopes;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Resolves bound P2P mesh identifiers, logical and wire scope identifiers, and scope-level peer replication authorization
/// for the current distributed CRDT scope.
/// </summary>
/// <example>
/// <code>
/// var boundMeshes = scopeMeshResolver.GetBoundMeshIds();
/// var wireScopeId = scopeMeshResolver.GetWireScopeId();
/// var logicalScopeId = scopeMeshResolver.GetLogicalScopeId();
/// var allowed = await scopeMeshResolver.CanReplicateScopeToPeerAsync(logicalScopeId, peerId, null, "CrdtPatch", cancellationToken);
/// </code>
/// </example>
public interface IScopeMeshResolver
{
    /// <summary>
    /// Gets the set of P2P mesh identifiers bound to the current replica scope.
    /// </summary>
    /// <param name="localReplicaId">Optional explicit replica identifier override.</param>
    /// <param name="fallbackToAllMeshes">When <see langword="true"/>, falls back to all registered host P2P meshes if no explicit replica-to-mesh bindings exist.</param>
    /// <returns>A set of bound mesh identifiers.</returns>
    IReadOnlySet<string> GetBoundMeshIds(string? localReplicaId = null, bool fallbackToAllMeshes = true);

    /// <summary>
    /// Gets the logical scope identifier used for authorization checks, falling back to the local replica identifier.
    /// </summary>
    /// <param name="fallbackReplicaId">Optional fallback replica identifier if the scope context has not been populated.</param>
    /// <returns>The logical scope identifier.</returns>
    string GetLogicalScopeId(string? fallbackReplicaId = null);

    /// <summary>
    /// Gets the wire <c>ScopeId</c> to stamp onto outbound P2P message wrappers, or <see langword="null"/> for the default host replica scope.
    /// </summary>
    /// <returns>The explicit scope identifier, or <see langword="null"/> when running on the default host scope.</returns>
    string? GetWireScopeId();

    /// <summary>
    /// Evaluates whether outbound replication for the specified scope is permitted to the target peer.
    /// </summary>
    /// <param name="scopeId">The logical scope identifier.</param>
    /// <param name="peerNetworkId">The remote peer's network identifier string.</param>
    /// <param name="meshId">Optional mesh identifier.</param>
    /// <param name="messageType">The wire message type being evaluated.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns><see langword="true"/> if replication to the peer is allowed; otherwise, <see langword="false"/>.</returns>
    ValueTask<bool> CanReplicateScopeToPeerAsync(
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Evaluates whether inbound state, patches, or requests for the specified scope can be accepted from the remote peer.
    /// </summary>
    /// <param name="scopeId">The logical scope identifier.</param>
    /// <param name="peerNetworkId">The remote peer's network identifier string.</param>
    /// <param name="meshId">Optional mesh identifier.</param>
    /// <param name="messageType">The wire message type being evaluated.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns><see langword="true"/> if accepting from the peer is allowed; otherwise, <see langword="false"/>.</returns>
    ValueTask<bool> CanAcceptScopeFromPeerAsync(
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Evaluates whether the local node may communicate (either replicate to or accept from) with the specified peer for the scope.
    /// </summary>
    /// <param name="scopeId">The logical scope identifier.</param>
    /// <param name="peerNetworkId">The remote peer's network identifier string.</param>
    /// <param name="meshId">Optional mesh identifier.</param>
    /// <param name="messageType">The wire message type being evaluated.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns><see langword="true"/> if bidirectional or unidirectional scope communication is allowed; otherwise, <see langword="false"/>.</returns>
    ValueTask<bool> CanCommunicateScopeWithPeerAsync(
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default);
}