namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;

/// <summary>
/// Coordinates receiver-driven, paged CRDT shard snapshot pulls with two-stage registry-first bootstrap,
/// single-source shard leases, load-balanced peer selection, and automatic failover.
/// </summary>
/// <example>
/// <code>
/// var pullCoordinator = scope.ServiceProvider.GetRequiredService&lt;ICrdtSnapshotPullCoordinator&gt;();
/// pullCoordinator.TriggerBackgroundPullEvaluation(scope.Orchestrator);
/// await pullCoordinator.WaitForPendingPullsAsync(cancellationToken);
/// </code>
/// </example>
public interface ICrdtSnapshotPullCoordinator
{
    /// <summary>
    /// Gets a value indicating whether Stage 1 (<c>system-document-registry</c>) snapshot bootstrap pull is currently active.
    /// </summary>
    bool IsRegistryBootstrapInProgress { get; }

    /// <summary>
    /// Gets the number of shard snapshot pull leases currently active or queued on this scope.
    /// </summary>
    int ActivePullLeaseCount { get; }

    /// <summary>
    /// Gets the estimated number of remaining documents or shards across all active snapshot pull leases.
    /// </summary>
    int EstimatedRemainingPullItems { get; }

    /// <summary>
    /// Checks whether the specified shard currently holds an active, non-expired snapshot pull lease.
    /// </summary>
    /// <param name="shardId">The shard identifier to inspect.</param>
    /// <returns><see langword="true"/> if an active pull lease exists for the shard; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (!pullCoordinator.HasActivePullLease("shard-1"))
    /// {
    ///     // Eligible for standard DVV sync
    /// }
    /// </code>
    /// </example>
    bool HasActivePullLease(string shardId);

    /// <summary>
    /// Notifies the coordinator that a topology announcement was received from a remote replica,
    /// triggering two-stage pull bootstrap for any cold or empty local shards behind the remote replica.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="peerReplicaId">The remote replica identifier.</param>
    /// <param name="announcedState">The remote replica's active shard version vectors.</param>
    /// <param name="availableHandoffState">Optional retained demoted shard version vectors advertised by the remote replica.</param>
    /// <param name="isDepartingNode">Indicates whether the remote replica is gracefully shutting down.</param>
    void NotifyTopologyAnnouncementReceived(
        ICrdtDocumentOrchestrator orchestrator,
        string peerReplicaId,
        ShardVersionVectorMap? announcedState,
        ShardVersionVectorMap? availableHandoffState = null,
        bool isDepartingNode = false);

    /// <summary>
    /// Records an explicit snapshot-required advisory from a remote replica (such as after journal truncation or causal gap detection)
    /// and schedules single-source paged snapshot pulls for all affected local shards.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="peerReplicaId">The remote replica identifier that sent the advisory.</param>
    /// <param name="advisoryState">The remote replica's authoritative shard version vectors requiring snapshot pull.</param>
    /// <param name="availableHandoffState">Optional retained demoted shard version vectors requiring snapshot pull.</param>
    /// <param name="isDepartingNode">Indicates whether the remote replica is gracefully shutting down.</param>
    void RecordAdvisoryAndTriggerPull(
        ICrdtDocumentOrchestrator orchestrator,
        string peerReplicaId,
        ShardVersionVectorMap? advisoryState,
        ShardVersionVectorMap? availableHandoffState = null,
        bool isDepartingNode = false);

    /// <summary>
    /// Notifies the coordinator that one or more shards were promoted or assigned to local ring ownership,
    /// immediately scheduling single-source snapshot pulls for any promoted shards whose local DVV is empty or behind tracked peers.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="shardIds">The locally promoted or newly owned shard identifiers.</param>
    /// <example>
    /// <code>
    /// pullCoordinator.NotifyLocalShardsPromoted(orchestrator, new[] { "shard-1", "shard-2" });
    /// </code>
    /// </example>
    void NotifyLocalShardsPromoted(
        ICrdtDocumentOrchestrator orchestrator,
        IEnumerable<string> shardIds);

    /// <summary>
    /// Notifies the coordinator that peer connectivity or cluster topology changed, cancelling any in-flight pull attempt
    /// targeting a departed or disconnected peer so the shard lease fails over immediately.
    /// </summary>
    /// <example>
    /// <code>
    /// pullCoordinator.NotifyPeerTopologyChanged();
    /// </code>
    /// </example>
    void NotifyPeerTopologyChanged();

    /// <summary>
    /// Schedules an asynchronous background evaluation of Stage 1 (<c>system-document-registry</c>) and Stage 2 (locally owned shards)
    /// snapshot pulls without blocking the caller.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    void TriggerBackgroundPullEvaluation(ICrdtDocumentOrchestrator orchestrator);

    /// <summary>
    /// Pulls a specific shard synchronously on behalf of the caller (acquiring a single-source shard lease if available)
    /// across all pages and fails over across eligible peers if needed.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="shardId">The shard identifier to pull.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns><see langword="true"/> if the shard was pulled or is already converged; otherwise, <see langword="false"/>.</returns>
    Task<bool> PullShardAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string shardId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits for all currently scheduled and in-flight background snapshot pull operations on this scope to complete.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when no background pull workers remain active.</returns>
    Task WaitForPendingPullsAsync(CancellationToken cancellationToken = default);
}