namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Unified scoped service responsible for evaluating topology-aware, shard-ring-aware Global Minimum Version Vector (GMVV)
/// bounds and coordinating safe or threshold-driven journal trims across both background maintenance and reactive WAL journaling.
/// </summary>
/// <example>
/// <code>
/// var trimService = scope.ServiceProvider.GetRequiredService&lt;ICrdtJournalTrimService&gt;();
/// var result = await trimService.TrimForMaintenanceAsync(localShardStates, registryShardId, cancellationToken);
/// </code>
/// </example>
public interface ICrdtJournalTrimService
{
    /// <summary>
    /// Filters tracked connected and temporarily offline remote replicas against the scope's <see cref="Sharding.IScopeTopologyProvider"/>
    /// to determine which peers are eligible to participate in Global Minimum Version Vector (GMVV) journal trimming.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A read-only list of tracked remote peers eligible for GMVV calculation.</returns>
    /// <example>
    /// <code>
    /// var eligiblePeers = await trimService.GetEligibleGmvvPeersAsync(cancellationToken);
    /// </code>
    /// </example>
    Task<IReadOnlyList<TrackedClusterPeerStateDto>> GetEligibleGmvvPeersAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Calculates the safe Global Minimum Version Vector (GMVV) for a single shard across the local replica and all eligible
    /// remote peers responsible for that shard, preserving unseen operations for offline peers within the eviction TTL window.
    /// </summary>
    /// <param name="shardId">The identifier of the shard being evaluated.</param>
    /// <param name="localShardDvv">The local replica's current version vector for the shard.</param>
    /// <param name="registryShardId">The optional system registry shard identifier, which is always replicated across all eligible peers.</param>
    /// <param name="eligiblePeers">The pre-filtered list of eligible peers returned by <see cref="GetEligibleGmvvPeersAsync"/>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A <see cref="ShardGmvvEvaluationDto"/> indicating whether eligible peers participated and the computed GMVV.</returns>
    /// <example>
    /// <code>
    /// var evaluation = await trimService.CalculateShardGmvvAsync("shard-1", localDvv, registryShardId, eligiblePeers, cancellationToken);
    /// if (evaluation.HasEligiblePeers &amp;&amp; evaluation.GlobalMinimumVersionVector.Count &gt; 0)
    /// {
    ///     await storage.TrimAsync("shard-1", evaluation.GlobalMinimumVersionVector, cancellationToken);
    /// }
    /// </code>
    /// </example>
    Task<ShardGmvvEvaluationDto> CalculateShardGmvvAsync(
        string shardId,
        DottedVersionVector localShardDvv,
        string? registryShardId,
        IReadOnlyList<TrackedClusterPeerStateDto> eligiblePeers,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes a coordinated maintenance trim pass across all tracked shards, using <see cref="CrdtTrimCoordinator"/>
    /// to trim aggressively up to local bounds when configured journal thresholds are exceeded and otherwise trimming safely to each shard's GMVV.
    /// </summary>
    /// <param name="localShardStates">The snapshot of local shard version vectors to evaluate.</param>
    /// <param name="registryShardId">The optional system registry shard identifier.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A <see cref="CrdtJournalTrimResultDto"/> reporting how many shards were trimmed.</returns>
    /// <example>
    /// <code>
    /// var trimResult = await trimService.TrimForMaintenanceAsync(localShardStates, orchestrator.Registry?.ShardId, cancellationToken);
    /// </code>
    /// </example>
    Task<CrdtJournalTrimResultDto> TrimForMaintenanceAsync(
        ShardVersionVectorMap localShardStates,
        string? registryShardId,
        CancellationToken cancellationToken = default);
}