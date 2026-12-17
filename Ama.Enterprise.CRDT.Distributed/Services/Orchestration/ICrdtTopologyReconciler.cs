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
    void TryMarkCatalogSynchronized(
        IDistributedCrdtDocument<CrdtRegistryState>? registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        long observedRegistryVersion);
}