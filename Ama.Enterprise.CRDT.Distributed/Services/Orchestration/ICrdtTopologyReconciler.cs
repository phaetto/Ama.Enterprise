namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Reconciles active local CRDT documents by separating registry catalog mutations (creations and tombstones)
/// from epoch-guarded consistent-hash ring ownership rebalancing (promotions and demotions).
/// </summary>
/// <example>
/// <code>
/// if (reconciler.IsRingRebalanceRequired(registry))
/// {
///     var outcome = await reconciler.RebalanceShardRingAsync(
///         registry,
///         pendingDeltaKeys,
///         activeDocuments,
///         shardIdCache,
///         forceRebalance: false,
///         cancellationToken);
/// }
/// </code>
/// </example>
public interface ICrdtTopologyReconciler
{
    /// <summary>
    /// Captures the current peer registry, cluster state tracker, and system registry mutation versions.
    /// </summary>
    /// <param name="registry">The system registry document instance, if initialized.</param>
    /// <returns>The current <see cref="RingTopologyEpochDto"/> snapshot.</returns>
    /// <example>
    /// <code>
    /// var epoch = reconciler.CaptureCurrentEpoch(orchestrator.Registry);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    RingTopologyEpochDto CaptureCurrentEpoch(IDistributedCrdtDocument<CrdtRegistryState>? registry);

    /// <summary>
    /// Determines whether the consistent-hash ring topology epoch has advanced since the last shard ring rebalance.
    /// </summary>
    /// <param name="registry">The system registry document instance, if initialized.</param>
    /// <returns><see langword="true"/> if shard ownership rebalancing is needed; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// bool needsRebalance = reconciler.IsRingRebalanceRequired(orchestrator.Registry);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    bool IsRingRebalanceRequired(IDistributedCrdtDocument<CrdtRegistryState>? registry);

    /// <summary>
    /// Determines whether the system registry catalog has mutated since the last full catalog diff scan.
    /// </summary>
    /// <param name="registry">The system registry document instance, if initialized.</param>
    /// <returns><see langword="true"/> if a catalog diff scan is needed; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// bool needsCatalogDiff = reconciler.IsCatalogDiffRequired(orchestrator.Registry);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    bool IsCatalogDiffRequired(IDistributedCrdtDocument<CrdtRegistryState>? registry);

    /// <summary>
    /// Drains queued delta registry keys in O(k) time, promoting newly created local documents and deleting tombstoned documents
    /// without scanning unrelated registry entries or demoting active shards.
    /// </summary>
    /// <param name="registry">The system registry document.</param>
    /// <param name="pendingDeltaKeys">The queue of modified registry entry keys.</param>
    /// <param name="activeDocuments">The active local documents dictionary.</param>
    /// <param name="shardIdCache">The document-to-shard identifier cache.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A summary of promotions and deletions performed.</returns>
    /// <example>
    /// <code>
    /// var outcome = await reconciler.ReconcileRegistryDeltaAsync(
    ///     orchestrator.Registry,
    ///     pendingKeys,
    ///     activeDocs,
    ///     shardCache,
    ///     cancellationToken);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    Task<CrdtTopologyReconcileOutcomeDto> ReconcileRegistryDeltaAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reconciles the full system registry catalog after initial storage hydration or registry snapshot merges,
    /// promoting missing local documents and deleting tombstoned documents without triggering ring demotions or outbound snapshot pushes.
    /// </summary>
    /// <param name="registry">The system registry document.</param>
    /// <param name="pendingDeltaKeys">The queue of modified registry entry keys to clear once reconciled.</param>
    /// <param name="activeDocuments">The active local documents dictionary.</param>
    /// <param name="shardIdCache">The document-to-shard identifier cache.</param>
    /// <param name="forceScan">When <see langword="true"/>, bypasses the registry version stamp check.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A summary of promotions and deletions performed.</returns>
    /// <example>
    /// <code>
    /// var outcome = await reconciler.ReconcileRegistryCatalogDiffAsync(
    ///     orchestrator.Registry,
    ///     pendingKeys,
    ///     activeDocs,
    ///     shardCache,
    ///     forceScan: false,
    ///     cancellationToken);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    Task<CrdtTopologyReconcileOutcomeDto> ReconcileRegistryCatalogDiffAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        bool forceScan = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Evaluates consistent-hash ring shard ownership when the peer or cluster topology epoch advances,
    /// promoting newly owned shards, checkpointing and recording handoff metadata for demoted shards without unsolicited snapshot pushes,
    /// and pruning stale shard version vectors.
    /// If the ring epoch has not changed and <paramref name="forceRebalance"/> is <see langword="false"/>, degrades to catalog-only reconciliation or an O(1) no-op.
    /// </summary>
    /// <param name="registry">The system registry document.</param>
    /// <param name="pendingDeltaKeys">The queue of modified registry entry keys.</param>
    /// <param name="activeDocuments">The active local documents dictionary.</param>
    /// <param name="shardIdCache">The document-to-shard identifier cache.</param>
    /// <param name="forceRebalance">When <see langword="true"/>, forces full shard locality evaluation even if the ring epoch has not changed.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A summary of promotions, demotions, and deletions performed.</returns>
    /// <example>
    /// <code>
    /// var outcome = await reconciler.RebalanceShardRingAsync(
    ///     orchestrator.Registry,
    ///     pendingKeys,
    ///     activeDocs,
    ///     shardCache,
    ///     forceRebalance: false,
    ///     cancellationToken);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    Task<CrdtTopologyReconcileOutcomeDto> RebalanceShardRingAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        bool forceRebalance = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Advances the reconciled catalog version stamp when all incremental delta mutations up to <paramref name="observedRegistryVersion"/>
    /// have been processed and no full-document snapshot or storage hydration is pending.
    /// </summary>
    /// <param name="registry">The system registry document instance, if initialized.</param>
    /// <param name="pendingDeltaKeys">The queue of modified registry entry keys, which must be empty to synchronize.</param>
    /// <param name="observedRegistryVersion">The observed registry state version prior to verifying idle delta queues.</param>
    /// <example>
    /// <code>
    /// reconciler.TryMarkCatalogSynchronized(orchestrator.Registry, pendingKeys, registryVersion);
    /// </code>
    /// </example>
    [StripeExecutionContext]
    void TryMarkCatalogSynchronized(
        IDistributedCrdtDocument<CrdtRegistryState>? registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        long observedRegistryVersion);

    /// <summary>
    /// Atomically attempts to reclaim an in-flight demoting document instance back into active ownership when a shard ring flap
    /// returns the shard to local ownership before the document's stripe has finalized disposal.
    /// </summary>
    /// <param name="compositeKey">The composite registry key (<c>typeAlias:documentId</c>) to reclaim.</param>
    /// <param name="document">When this method returns <see langword="true"/>, contains the live reclaimed document instance.</param>
    /// <returns><see langword="true"/> if an in-flight demoting document was reclaimed; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (reconciler.TryReclaimInFlightDemotedDocument("task:doc-1", out var liveDoc))
    /// {
    ///     activeDocuments.TryAdd("task:doc-1", liveDoc!);
    /// }
    /// </code>
    /// </example>
    [StripeExecutionContext]
    bool TryReclaimInFlightDemotedDocument(string compositeKey, out IDistributedCrdtDocument? document);

    /// <summary>
    /// Waits from outside any active command stripe worker until all scheduled document demotions have finished draining,
    /// persisting local checkpoints, recording handoff metadata, and disposing.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes once all currently scheduled demotions have finalized.</returns>
    /// <example>
    /// <code>
    /// await reconciler.WaitForPendingDemotionsAsync(cancellationToken);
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
    /// await reconciler.WaitForDocumentDemotionIfPendingAsync("doc-1", "fleet", cancellationToken);
    /// </code>
    /// </example>
    [ForbidFromStripeContext]
    Task WaitForDocumentDemotionIfPendingAsync(string documentId, string? typeAlias = null, CancellationToken cancellationToken = default);
}