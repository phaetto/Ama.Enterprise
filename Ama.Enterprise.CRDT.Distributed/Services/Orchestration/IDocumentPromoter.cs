namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Centralizes local CRDT document promotion, in-flight demotion reclamation, causal handoff version vector restoration,
/// and snapshot pull promotion notifications across the document orchestrator and topology reconciler.
/// </summary>
/// <example>
/// <code>
/// var outcome = await documentPromoter.PromoteLocalDocumentOnStripeAsync(
///     "fleet-1",
///     "fleet",
///     orchestrator,
///     cancellationToken);
///
/// if (outcome.WasNewlyPromoted)
/// {
///     // Notify topology observers that a new local document entered active memory.
/// }
/// </code>
/// </example>
public interface IDocumentPromoter
{
    /// <summary>
    /// Promotes or reclaims a known local system registry entry into the target active documents dictionary while running on a command stripe.
    /// </summary>
    /// <param name="entry">The non-deleted system registry entry to promote.</param>
    /// <param name="compositeKey">The canonical composite key (<c>typeAlias:documentId</c>).</param>
    /// <param name="factory">The resolved document factory for the entry's type alias.</param>
    /// <param name="activeDocuments">The active local documents dictionary receiving the promoted document.</param>
    /// <param name="orchestrator">The optional owning orchestrator used when <paramref name="notifySnapshotPull"/> is <see langword="true"/>.</param>
    /// <param name="notifySnapshotPull">When <see langword="true"/>, immediately notifies the snapshot pull coordinator of the promoted shard.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The promotion outcome detailing the active document and whether it was newly promoted.</returns>
    /// <example>
    /// <code>
    /// var result = await promoter.PromoteKnownLocalEntryAsync(
    ///     entry,
    ///     "fleet:fleet-1",
    ///     factory,
    ///     catalog.ActiveDocuments,
    ///     orchestrator,
    ///     notifySnapshotPull: false,
    ///     cancellationToken);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    Task<DocumentPromotionResultDto> PromoteKnownLocalEntryAsync(
        CrdtRegistryEntry entry,
        string compositeKey,
        IDocumentFactory factory,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ICrdtDocumentOrchestrator? orchestrator = null,
        bool notifySnapshotPull = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Evaluates registry tombstones, shard locality, in-flight demotion reclamation, storage hydration, and handoff DVV restoration
    /// for a single document on the orchestrator command stripe.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The document type alias.</param>
    /// <param name="orchestrator">The owning document orchestrator.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The promotion outcome detailing the active document and whether it was newly promoted.</returns>
    /// <example>
    /// <code>
    /// var result = await promoter.PromoteLocalDocumentOnStripeAsync(
    ///     "fleet-1",
    ///     "fleet",
    ///     orchestrator,
    ///     cancellationToken);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    Task<DocumentPromotionResultDto> PromoteLocalDocumentOnStripeAsync(
        string documentId,
        string typeAlias,
        ICrdtDocumentOrchestrator orchestrator,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Ensures a locally owned document is registered in active memory for fire-and-forget writes or creations without blocking across command stripes.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The document type alias.</param>
    /// <param name="isBrandNewCreation">When <see langword="true"/> and no prior registry entry exists, skips storage hydration and pull notifications.</param>
    /// <param name="scheduleInitOnTargetStripe">When <see langword="true"/>, schedules storage initialization onto the document's own stripe via fire-and-forget.</param>
    /// <param name="orchestrator">The owning document orchestrator.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The promotion outcome detailing the active document and whether it was newly promoted.</returns>
    /// <example>
    /// <code>
    /// var result = await promoter.EnsureLocalDocumentForFireAndForgetAsync(
    ///     "fleet-1",
    ///     "fleet",
    ///     isBrandNewCreation: true,
    ///     scheduleInitOnTargetStripe: false,
    ///     orchestrator,
    ///     cancellationToken);
    /// </code>
    /// </example>
    ValueTask<DocumentPromotionResultDto> EnsureLocalDocumentForFireAndForgetAsync(
        string documentId,
        string typeAlias,
        bool isBrandNewCreation,
        bool scheduleInitOnTargetStripe,
        ICrdtDocumentOrchestrator orchestrator,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Notifies the snapshot pull coordinator that one or more shards have been promoted to local ownership.
    /// </summary>
    /// <param name="orchestrator">The owning document orchestrator.</param>
    /// <param name="shardIds">The promoted local shard identifiers.</param>
    /// <param name="respectShardingOption">When <see langword="true"/>, suppresses notification if sharding is disabled on options.</param>
    /// <example>
    /// <code>
    /// promoter.NotifyShardsPromoted(orchestrator, promotedShardIds, respectShardingOption: true);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    void NotifyShardsPromoted(
        ICrdtDocumentOrchestrator? orchestrator,
        IEnumerable<string> shardIds,
        bool respectShardingOption = false);
}