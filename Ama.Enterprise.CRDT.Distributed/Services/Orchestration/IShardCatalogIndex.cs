namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Maintains an O(1) secondary in-memory index mapping shard identifiers to their active and catalog composite document keys.
/// This avoids full O(N) registry scans during single-shard snapshot pulls, targeted Map/Reduce queries, and departing handoffs.
/// </summary>
/// <example>
/// <code>
/// await shardCatalogIndex.EnsureSynchronizedAsync(orchestrator, cancellationToken);
/// IReadOnlyCollection&lt;string&gt; shardKeys = shardCatalogIndex.GetDocumentKeysForShard("shard-01");
/// foreach (var compositeKey in shardKeys)
/// {
///     // Process only documents belonging to shard-01
/// }
/// </code>
/// </example>
public interface IShardCatalogIndex
{
    /// <summary>
    /// Gets the total number of distinct composite document keys currently tracked in the index.
    /// </summary>
    /// <example>
    /// <code>
    /// int totalIndexedDocs = shardCatalogIndex.IndexedDocumentCount;
    /// </code>
    /// </example>
    int IndexedDocumentCount { get; }

    /// <summary>
    /// Gets the total number of non-empty shards currently tracked in the index.
    /// </summary>
    /// <example>
    /// <code>
    /// int totalShards = shardCatalogIndex.IndexedShardCount;
    /// </code>
    /// </example>
    int IndexedShardCount { get; }

    /// <summary>
    /// Associates a composite document key (<c>"{typeAlias}:{documentId}"</c>) with its resolved shard identifier in O(1) time.
    /// </summary>
    /// <param name="shardId">The resolved shard identifier.</param>
    /// <param name="compositeKey">The composite document key.</param>
    /// <example>
    /// <code>
    /// shardCatalogIndex.IndexDocument("shard-01", "fleet:device-100");
    /// </code>
    /// </example>
    void IndexDocument(string shardId, string compositeKey);

    /// <summary>
    /// Removes a composite or raw document key from its associated shard bucket in O(1) time when a document is tombstoned or deleted.
    /// </summary>
    /// <param name="compositeOrRawKey">The composite or raw document key to remove.</param>
    /// <returns><see langword="true"/> if the key was present and removed; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// shardCatalogIndex.RemoveDocument("fleet:device-100");
    /// </code>
    /// </example>
    bool RemoveDocument(string compositeOrRawKey);

    /// <summary>
    /// Determines in O(1) time whether the specified shard currently contains at least one indexed document key.
    /// </summary>
    /// <param name="shardId">The shard identifier to check.</param>
    /// <returns><see langword="true"/> if at least one document is indexed under <paramref name="shardId"/>; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (shardCatalogIndex.HasDocumentsForShard("shard-01"))
    /// {
    ///     // Shard has active or catalog documents
    /// }
    /// </code>
    /// </example>
    bool HasDocumentsForShard(string shardId);

    /// <summary>
    /// Attempts to look up the indexed shard identifier for a composite document key in O(1) lock-free time.
    /// </summary>
    /// <param name="compositeKey">The composite document key.</param>
    /// <param name="shardId">When this method returns <see langword="true"/>, contains the indexed shard identifier.</param>
    /// <returns><see langword="true"/> if the key is currently indexed; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (shardCatalogIndex.TryGetShardId("fleet:device-100", out var shardId))
    /// {
    ///     // Found shardId without computing hashes
    /// }
    /// </code>
    /// </example>
    bool TryGetShardId(string compositeKey, out string? shardId);

    /// <summary>
    /// Returns a snapshot collection of composite document keys belonging to the specified shard in O(K) time,
    /// where K is the number of documents in that shard.
    /// </summary>
    /// <param name="shardId">The target shard identifier.</param>
    /// <returns>The composite document keys mapped to <paramref name="shardId"/>, or an empty collection if none exist.</returns>
    /// <example>
    /// <code>
    /// var docKeys = shardCatalogIndex.GetDocumentKeysForShard("shard-01");
    /// </code>
    /// </example>
    IReadOnlyCollection<string> GetDocumentKeysForShard(string shardId);

    /// <summary>
    /// Returns a snapshot collection of all distinct non-empty shard identifiers currently tracked in the catalog index.
    /// </summary>
    /// <returns>A collection of shard identifiers.</returns>
    /// <example>
    /// <code>
    /// var shardIds = shardCatalogIndex.GetIndexedShardIds();
    /// </code>
    /// </example>
    IReadOnlyCollection<string> GetIndexedShardIds();

    /// <summary>
    /// Removes any indexed composite keys that are not present in <paramref name="validCompositeKeys"/>.
    /// When the indexed count already equals <paramref name="validCompositeKeys"/> count after indexing all valid keys, completes as an O(1) no-op.
    /// </summary>
    /// <param name="validCompositeKeys">The complete set of currently valid composite keys.</param>
    /// <example>
    /// <code>
    /// shardCatalogIndex.PruneExcept(validKeys);
    /// </code>
    /// </example>
    void PruneExcept(IReadOnlySet<string> validCompositeKeys);

    /// <summary>
    /// Records the system registry state version stamps for which this catalog index has been completely reconciled.
    /// </summary>
    /// <param name="registryMutationVersion">The reconciled registry mutation state version.</param>
    /// <param name="nonDeltaStateVersion">The reconciled non-delta registry state version.</param>
    /// <param name="registryEntryCount">The total entry count in the registry dictionary at the reconciled version.</param>
    /// <example>
    /// <code>
    /// shardCatalogIndex.MarkSynchronized(stateVersion, nonDeltaVersion, entryCount);
    /// </code>
    /// </example>
    void MarkSynchronized(long registryMutationVersion, long nonDeltaStateVersion, int registryEntryCount);

    /// <summary>
    /// Advances the synchronized registry mutation version stamp in O(1) time after incremental delta mutations have been applied
    /// and no non-delta snapshot or hydration changes occurred.
    /// </summary>
    /// <param name="registry">The system registry document instance.</param>
    /// <param name="pendingDeltaKeys">The queue of pending delta keys, which must be empty.</param>
    /// <param name="observedRegistryVersion">The observed registry mutation version.</param>
    /// <example>
    /// <code>
    /// shardCatalogIndex.TryMarkSynchronized(orchestrator.Registry, pendingKeys, observedVersion);
    /// </code>
    /// </example>
    void TryMarkSynchronized(
        IDistributedCrdtDocument<CrdtRegistryState>? registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        long observedRegistryVersion);

    /// <summary>
    /// Determines in O(1) time whether the index is already synchronized with the current mutation version of <paramref name="registry"/>.
    /// </summary>
    /// <param name="registry">The system registry document instance.</param>
    /// <returns><see langword="true"/> if synchronized; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// bool isUpToDate = shardCatalogIndex.IsSynchronized(orchestrator.Registry);
    /// </code>
    /// </example>
    bool IsSynchronized(IDistributedCrdtDocument<CrdtRegistryState>? registry);

    /// <summary>
    /// Ensures the shard catalog index reflects the latest state of <paramref name="orchestrator"/>.
    /// Completes as an O(1) version check when already synchronized via incremental delta or catalog reconciliation.
    /// </summary>
    /// <param name="orchestrator">The scoped document orchestrator.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A value task representing the synchronization check or catch-up pass.</returns>
    /// <example>
    /// <code>
    /// await shardCatalogIndex.EnsureSynchronizedAsync(orchestrator, cancellationToken);
    /// </code>
    /// </example>
    ValueTask EnsureSynchronizedAsync(ICrdtDocumentOrchestrator orchestrator, CancellationToken cancellationToken = default);

    /// <summary>
    /// Clears all indexed shard buckets, reverse mappings, and version stamps.
    /// </summary>
    /// <example>
    /// <code>
    /// shardCatalogIndex.Clear();
    /// </code>
    /// </example>
    void Clear();
}