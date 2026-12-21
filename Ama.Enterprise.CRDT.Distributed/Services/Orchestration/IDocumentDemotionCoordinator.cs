namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Coordinates asynchronous in-flight document demotions across worker stripes, including handoff version vector recording,
/// ring-flap ownership reclamation, and external wait barriers.
/// </summary>
/// <example>
/// <code>
/// int scheduled = demotionCoordinator.ScheduleDemotionsOnDocumentStripes(
///     registry,
///     demotedDocuments,
///     demotedCatalogKeysByShard,
///     activeDocuments);
///
/// await demotionCoordinator.WaitForPendingDemotionsAsync(cancellationToken);
/// </code>
/// </example>
public interface IDocumentDemotionCoordinator
{
    /// <summary>
    /// Pre-records shard handoff metadata and schedules demoted documents to drain, checkpoint, and dispose on their own worker stripes.
    /// </summary>
    /// <param name="registry">The system registry document.</param>
    /// <param name="demotedDocuments">The list of documents removed from active ownership for demotion.</param>
    /// <param name="demotedCatalogKeysByShard">Optional map of shard identifiers to their known catalog composite keys.</param>
    /// <param name="activeDocuments">The active local documents dictionary, used to restore ownership if a ring flap occurs before disposal.</param>
    /// <returns>The number of document demotions scheduled.</returns>
    /// <example>
    /// <code>
    /// int count = demotionCoordinator.ScheduleDemotionsOnDocumentStripes(
    ///     orchestrator.Registry,
    ///     demotedDocs,
    ///     catalogKeysByShard,
    ///     activeDocuments);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    int ScheduleDemotionsOnDocumentStripes(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        IReadOnlyList<DemotedDocumentEntryDto> demotedDocuments,
        IDictionary<string, ISet<string>>? demotedCatalogKeysByShard,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments);

    /// <summary>
    /// Atomically attempts to reclaim an in-flight demoting document back into active ownership when a ring flap returns
    /// its shard to the local node before the document's stripe finalizes disposal.
    /// </summary>
    /// <param name="compositeKey">The composite registry key (<c>typeAlias:documentId</c>) to reclaim.</param>
    /// <param name="document">When this method returns <see langword="true"/>, contains the reclaimed live document instance.</param>
    /// <returns><see langword="true"/> if an in-flight demoting document was reclaimed; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (demotionCoordinator.TryReclaimInFlightDemotedDocument("fleet:doc-1", out var liveDoc))
    /// {
    ///     activeDocuments.TryAdd("fleet:doc-1", liveDoc!);
    /// }
    /// </code>
    /// </example>
    [StripeExecutionContext]
    bool TryReclaimInFlightDemotedDocument(string compositeKey, out IDistributedCrdtDocument? document);

    /// <summary>
    /// Attempts to read a document that is currently awaiting or executing demotion on its stripe without reclaiming ownership.
    /// </summary>
    /// <param name="compositeKey">The composite registry key (<c>typeAlias:documentId</c>) or raw document key.</param>
    /// <param name="document">When this method returns <see langword="true"/>, contains the in-flight demoting document.</param>
    /// <returns><see langword="true"/> if the document is currently in-flight for demotion; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (demotionCoordinator.TryGetInFlightDemotingDocument("fleet:doc-1", out var demotingDoc))
    /// {
    ///     var shardId = demotingDoc!.ShardId;
    /// }
    /// </code>
    /// </example>
    bool TryGetInFlightDemotingDocument(string compositeKey, out IDistributedCrdtDocument? document);

    /// <summary>
    /// Checks whether the specified shard currently has one or more in-flight document demotions draining on worker stripes.
    /// </summary>
    /// <param name="shardId">The shard identifier to inspect.</param>
    /// <returns><see langword="true"/> if at least one document on the shard is still demoting; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// bool busy = demotionCoordinator.HasInFlightDemotionsForShard("shard-1");
    /// </code>
    /// </example>
    bool HasInFlightDemotionsForShard(string shardId);

    /// <summary>
    /// Adds all shard identifiers that currently have active in-flight document demotions into <paramref name="targetShards"/>.
    /// </summary>
    /// <param name="targetShards">The destination set that receives shard identifiers with in-flight demotions.</param>
    /// <example>
    /// <code>
    /// var activeShards = new HashSet&lt;string&gt;(StringComparer.Ordinal);
    /// demotionCoordinator.AddInFlightDemotingShards(activeShards);
    /// </code>
    /// </example>
    void AddInFlightDemotingShards(ISet<string> targetShards);

    /// <summary>
    /// Waits from outside any active command stripe worker until all scheduled document demotions have finished draining,
    /// persisting local checkpoints, recording handoff metadata, and disposing.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes once all currently scheduled demotions have finalized.</returns>
    /// <example>
    /// <code>
    /// await demotionCoordinator.WaitForPendingDemotionsAsync(cancellationToken);
    /// </code>
    /// </example>
    [ForbidFromStripeContext]
    Task WaitForPendingDemotionsAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits from outside any active command stripe worker if the specified document currently has an in-flight demotion
    /// draining and checkpointing on its stripe, ensuring storage reads observe the latest persisted checkpoint.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes once any matching in-flight demotion has finished checkpointing.</returns>
    /// <example>
    /// <code>
    /// await demotionCoordinator.WaitForDocumentDemotionIfPendingAsync("doc-1", "fleet", cancellationToken);
    /// </code>
    /// </example>
    [ForbidFromStripeContext]
    Task WaitForDocumentDemotionIfPendingAsync(string documentId, string? typeAlias = null, CancellationToken cancellationToken = default);
}