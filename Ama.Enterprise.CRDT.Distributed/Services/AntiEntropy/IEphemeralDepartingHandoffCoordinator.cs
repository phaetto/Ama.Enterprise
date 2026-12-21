namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Services;

/// <summary>
/// Coordinates graceful shutdown shard handoff for replicas backed by pure in-memory storage,
/// waiting for surviving peers to pull single-copy shards and executing a single-target snapshot
/// fallback push if the pull grace window expires before all shards are replicated.
/// </summary>
/// <example>
/// <code>
/// await handoffCoordinator.CoordinateEphemeralHandoffAsync(
///     orchestrator,
///     antiEntropyCoordinator,
///     departingActiveState,
///     availableHandoffState,
///     activeAuthorizedPeerIds,
///     TimeSpan.FromMilliseconds(500),
///     cancellationToken);
/// </code>
/// </example>
public interface IEphemeralDepartingHandoffCoordinator
{
    /// <summary>
    /// Verifies whether the departing replica uses ephemeral in-memory storage, monitors surviving peers
    /// during <paramref name="pullGraceWindow"/> for receiver-driven shard pulls, and pushes any remaining
    /// single-copy shards to one authorized surviving target replica if needed.
    /// </summary>
    /// <param name="orchestrator">The local CRDT document orchestrator.</param>
    /// <param name="snapshotDispatcher">The anti-entropy coordinator used to dispatch fallback document snapshots.</param>
    /// <param name="departingActiveState">The departing replica's active shard version vector snapshot.</param>
    /// <param name="availableHandoffState">The optional retained version vectors for locally demoted shards.</param>
    /// <param name="activeAuthorizedPeerIds">The set of active authorized P2P peer GUIDs in bound meshes.</param>
    /// <param name="pullGraceWindow">The maximum time to wait for surviving peers to pull single-copy shards.</param>
    /// <param name="cancellationToken">A token used to cancel the handoff operation.</param>
    /// <returns>A task that completes once all single-copy ephemeral shards are pulled or handed off.</returns>
    Task CoordinateEphemeralHandoffAsync(
        ICrdtDocumentOrchestrator orchestrator,
        ICrdtAntiEntropyCoordinator snapshotDispatcher,
        ShardVersionVectorMap departingActiveState,
        ShardVersionVectorMap? availableHandoffState,
        IReadOnlySet<Guid> activeAuthorizedPeerIds,
        TimeSpan pullGraceWindow,
        CancellationToken cancellationToken = default);
}