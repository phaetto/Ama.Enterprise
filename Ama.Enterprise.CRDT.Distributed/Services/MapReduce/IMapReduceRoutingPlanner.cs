namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Discovers candidate CRDT documents for a Map/Reduce job and partitions them into local and remote execution batches
/// according to the requested <see cref="CrdtMapReduceRoutingMode"/>.
/// </summary>
/// <example>
/// <code>
/// var plan = await routingPlanner.BuildRoutingPlanAsync&lt;FleetState&gt;(
///     orchestrator,
///     "fleet-doc",
///     new CrdtMapReduceScopeDto(RoutingMode: CrdtMapReduceRoutingMode.MinimalShardCover),
///     cancellationToken);
/// </code>
/// </example>
public interface IMapReduceRoutingPlanner
{
    /// <summary>
    /// Discovers non-deleted target documents and builds the local and remote batch execution plan.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="documentTypeAlias">The resolved document type alias.</param>
    /// <param name="scope">The target shards, document filters, and routing mode.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>The computed <see cref="MapReduceRoutingPlanDto{TState}"/>.</returns>
    Task<MapReduceRoutingPlanDto<TState>> BuildRoutingPlanAsync<TState>(
        ICrdtDocumentOrchestrator orchestrator,
        string documentTypeAlias,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken = default)
        where TState : class, new();

    /// <summary>
    /// Ensures candidate replicas are populated for the given document and shard, then selects an active connected remote fallback replica.
    /// </summary>
    /// <param name="documentId">The document identifier requiring failover.</param>
    /// <param name="shardId">The document's shard identifier.</param>
    /// <param name="documentCandidateReplicas">The mutable dictionary of candidate replicas per document.</param>
    /// <param name="excludedReplicas">The set of replica identifiers already attempted or excluded.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>The selected remote replica identifier, or <see langword="null"/> if no connected candidate is available.</returns>
    ValueTask<string?> TryResolveFallbackReplicaAsync(
        string documentId,
        string shardId,
        IDictionary<string, IReadOnlyList<string>> documentCandidateReplicas,
        ISet<string> excludedReplicas,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Selects an active connected remote fallback replica for a document using pre-computed candidate replicas or active cluster peers.
    /// </summary>
    /// <param name="documentId">The document identifier requiring failover.</param>
    /// <param name="documentCandidateReplicas">Optional dictionary of pre-computed candidate replicas per document.</param>
    /// <param name="excludedReplicas">The set of replica identifiers already attempted or excluded.</param>
    /// <param name="fallbackReplica">When this method returns <see langword="true"/>, contains the selected remote replica identifier.</param>
    /// <returns><see langword="true"/> if an active connected fallback replica was found; otherwise, <see langword="false"/>.</returns>
    bool TrySelectFallbackReplica(
        string documentId,
        IDictionary<string, IReadOnlyList<string>>? documentCandidateReplicas,
        ISet<string> excludedReplicas,
        out string? fallbackReplica);
}