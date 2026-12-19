namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Default thread-safe scoped implementation of <see cref="IShardCatalogIndex"/> providing lock-free fast-path lookups
/// and short-lived structural locks for <c>ShardId -&gt; CompositeKeys</c> indexing.
/// </summary>
public sealed class ShardCatalogIndex : IShardCatalogIndex
{
    private readonly ICrdtStringPool stringPool;
    private readonly Lock syncRoot = new();
    private readonly ConcurrentDictionary<string, HashSet<string>> bucketsByShard = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> shardByCompositeKey = new(StringComparer.Ordinal);

    private long synchronizedRegistryVersion = -1;
    private long synchronizedNonDeltaVersion = -1;
    private int synchronizedRegistryEntryCount = -1;

    /// <summary>
    /// Initializes a new instance of the <see cref="ShardCatalogIndex"/> class.
    /// </summary>
    /// <param name="stringPool">Optional string pool for deduplicating shard and composite key strings.</param>
    public ShardCatalogIndex(ICrdtStringPool? stringPool = null)
    {
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
    }

    /// <inheritdoc />
    public int IndexedDocumentCount => shardByCompositeKey.Count;

    /// <inheritdoc />
    public int IndexedShardCount => bucketsByShard.Count;

    /// <inheritdoc />
    public void IndexDocument(string shardId, string compositeKey)
    {
        if (string.IsNullOrWhiteSpace(shardId) ||
            string.IsNullOrWhiteSpace(compositeKey) ||
            string.Equals(compositeKey, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
        {
            return;
        }

        if (shardByCompositeKey.TryGetValue(compositeKey, out var existingShardId) &&
            string.Equals(existingShardId, shardId, StringComparison.Ordinal))
        {
            return;
        }

        shardId = stringPool.GetOrAdd(shardId);
        compositeKey = stringPool.GetOrAdd(compositeKey);

        lock (syncRoot)
        {
            if (shardByCompositeKey.TryGetValue(compositeKey, out var previousShardId))
            {
                if (string.Equals(previousShardId, shardId, StringComparison.Ordinal))
                {
                    return;
                }

                if (bucketsByShard.TryGetValue(previousShardId, out var oldBucket))
                {
                    oldBucket.Remove(compositeKey);
                    if (oldBucket.Count == 0)
                    {
                        bucketsByShard.TryRemove(previousShardId, out _);
                    }
                }
            }

            if (!bucketsByShard.TryGetValue(shardId, out var targetBucket))
            {
                targetBucket = new HashSet<string>(StringComparer.Ordinal);
                bucketsByShard[shardId] = targetBucket;
            }

            targetBucket.Add(compositeKey);
            shardByCompositeKey[compositeKey] = shardId;
        }
    }

    /// <inheritdoc />
    public bool RemoveDocument(string compositeOrRawKey)
    {
        if (string.IsNullOrWhiteSpace(compositeOrRawKey))
        {
            return false;
        }

        if (!shardByCompositeKey.ContainsKey(compositeOrRawKey))
        {
            return false;
        }

        lock (syncRoot)
        {
            return RemoveDocumentLocked(compositeOrRawKey);
        }
    }

    /// <inheritdoc />
    public bool HasDocumentsForShard(string shardId)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            return false;
        }

        return bucketsByShard.TryGetValue(shardId, out var bucket) && bucket.Count > 0;
    }

    /// <inheritdoc />
    public bool TryGetShardId(string compositeKey, out string? shardId)
    {
        if (string.IsNullOrWhiteSpace(compositeKey))
        {
            shardId = null;
            return false;
        }

        return shardByCompositeKey.TryGetValue(compositeKey, out shardId);
    }

    /// <inheritdoc />
    public IReadOnlyCollection<string> GetDocumentKeysForShard(string shardId)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            return Array.Empty<string>();
        }

        if (!bucketsByShard.TryGetValue(shardId, out var bucket))
        {
            return Array.Empty<string>();
        }

        lock (syncRoot)
        {
            if (!bucketsByShard.TryGetValue(shardId, out var currentBucket) || currentBucket.Count == 0)
            {
                return Array.Empty<string>();
            }

            var snapshot = new string[currentBucket.Count];
            currentBucket.CopyTo(snapshot);
            return snapshot;
        }
    }

    /// <inheritdoc />
    public IReadOnlyCollection<string> GetIndexedShardIds()
    {
        if (bucketsByShard.IsEmpty)
        {
            return Array.Empty<string>();
        }

        var result = new List<string>(bucketsByShard.Count);
        foreach (var kvp in bucketsByShard)
        {
            if (kvp.Value.Count > 0)
            {
                result.Add(kvp.Key);
            }
        }

        return result;
    }

    /// <inheritdoc />
    public void PruneExcept(IReadOnlySet<string> validCompositeKeys)
    {
        ArgumentNullException.ThrowIfNull(validCompositeKeys);

        if (shardByCompositeKey.Count <= validCompositeKeys.Count)
        {
            return;
        }

        List<string>? staleKeys = null;
        foreach (var key in shardByCompositeKey.Keys)
        {
            if (!validCompositeKeys.Contains(key))
            {
                staleKeys ??= new List<string>();
                staleKeys.Add(key);
            }
        }

        if (staleKeys is not { Count: > 0 })
        {
            return;
        }

        lock (syncRoot)
        {
            for (int i = 0; i < staleKeys.Count; i++)
            {
                if (!validCompositeKeys.Contains(staleKeys[i]))
                {
                    RemoveDocumentLocked(staleKeys[i]);
                }
            }
        }
    }

    /// <inheritdoc />
    public void MarkSynchronized(long registryMutationVersion, long nonDeltaStateVersion, int registryEntryCount)
    {
        if (registryMutationVersion < 0 || registryEntryCount < 0)
        {
            return;
        }

        Volatile.Write(ref synchronizedNonDeltaVersion, nonDeltaStateVersion);
        Volatile.Write(ref synchronizedRegistryEntryCount, registryEntryCount);
        Volatile.Write(ref synchronizedRegistryVersion, registryMutationVersion);
    }

    /// <inheritdoc />
    public void TryMarkSynchronized(
        IDistributedCrdtDocument<CrdtRegistryState>? registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        long observedRegistryVersion)
    {
        ArgumentNullException.ThrowIfNull(pendingDeltaKeys);

        if (observedRegistryVersion < 0 ||
            registry is not DistributedCrdtDocument<CrdtRegistryState> concreteRegistry ||
            !pendingDeltaKeys.IsEmpty)
        {
            return;
        }

        var nonDeltaVersion = concreteRegistry.NonDeltaStateVersion;
        if (nonDeltaVersion != Volatile.Read(ref synchronizedNonDeltaVersion))
        {
            return;
        }

        if (concreteRegistry.StateVersion != observedRegistryVersion)
        {
            return;
        }

        var currentCount = concreteRegistry.ReadData().Documents.Count;
        if (!pendingDeltaKeys.IsEmpty ||
            concreteRegistry.NonDeltaStateVersion != nonDeltaVersion ||
            concreteRegistry.StateVersion != observedRegistryVersion)
        {
            return;
        }

        Volatile.Write(ref synchronizedRegistryEntryCount, currentCount);
        Volatile.Write(ref synchronizedRegistryVersion, observedRegistryVersion);
    }

    /// <inheritdoc />
    public bool IsSynchronized(IDistributedCrdtDocument<CrdtRegistryState>? registry)
    {
        if (registry is not DistributedCrdtDocument<CrdtRegistryState> concreteRegistry)
        {
            return false;
        }

        var stateVersion = concreteRegistry.StateVersion;
        var nonDeltaVersion = concreteRegistry.NonDeltaStateVersion;
        if (stateVersion != Volatile.Read(ref synchronizedRegistryVersion) ||
            nonDeltaVersion != Volatile.Read(ref synchronizedNonDeltaVersion))
        {
            return false;
        }

        var currentCount = concreteRegistry.ReadData().Documents.Count;
        return currentCount == Volatile.Read(ref synchronizedRegistryEntryCount);
    }

    /// <inheritdoc />
    public ValueTask EnsureSynchronizedAsync(ICrdtDocumentOrchestrator orchestrator, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        if (orchestrator.InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            return ValueTask.CompletedTask;
        }

        var registry = orchestrator.Registry;
        if (registry != null && IsSynchronized(registry))
        {
            return ValueTask.CompletedTask;
        }

        return SynchronizeSlowAsync(orchestrator, cancellationToken);
    }

    /// <inheritdoc />
    public void Clear()
    {
        lock (syncRoot)
        {
            bucketsByShard.Clear();
            shardByCompositeKey.Clear();
            Volatile.Write(ref synchronizedRegistryVersion, -1);
            Volatile.Write(ref synchronizedNonDeltaVersion, -1);
            Volatile.Write(ref synchronizedRegistryEntryCount, -1);
        }
    }

    private async ValueTask SynchronizeSlowAsync(ICrdtDocumentOrchestrator orchestrator, CancellationToken cancellationToken)
    {
        var registry = orchestrator.Registry;
        var concreteRegistry = registry as DistributedCrdtDocument<CrdtRegistryState>;
        var preStateVersion = concreteRegistry?.StateVersion ?? -1L;
        var preNonDeltaVersion = concreteRegistry?.NonDeltaStateVersion ?? -1L;

        var registryMap = registry?.ReadData()?.Documents;
        var registryCount = registryMap?.Count ?? 0;
        var validKeys = new HashSet<string>(Math.Max(16, registryCount), StringComparer.Ordinal);
        var entriesToIndex = new List<IndexedEntryDto>(Math.Max(16, registryCount));

        if (registryMap is { Count: > 0 })
        {
            foreach (var kvp in registryMap)
            {
                var entry = kvp.Value;
                if (entry == null)
                {
                    continue;
                }

                var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                if (entry.IsDeleted)
                {
                    continue;
                }

                string? resolvedShardId;
                if (shardByCompositeKey.TryGetValue(compositeKey, out var cachedShardId) && !string.IsNullOrWhiteSpace(cachedShardId))
                {
                    resolvedShardId = cachedShardId;
                }
                else
                {
                    var shardIdTask = orchestrator.TryGetShardIdAsync(entry.DocumentId, entry.TypeAlias, cancellationToken);
                    resolvedShardId = shardIdTask.IsCompletedSuccessfully
                        ? shardIdTask.Result
                        : await shardIdTask.ConfigureAwait(false);
                }

                if (!string.IsNullOrWhiteSpace(resolvedShardId))
                {
                    var pooledShard = stringPool.GetOrAdd(resolvedShardId);
                    if (validKeys.Add(compositeKey))
                    {
                        entriesToIndex.Add(new IndexedEntryDto(pooledShard, compositeKey));
                    }
                }
            }
        }

        foreach (var activeDoc in orchestrator.EnumerateActiveDocuments(includeRegistry: false))
        {
            if (string.Equals(activeDoc.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            {
                continue;
            }

            var compositeKey = CrdtRegistryEntry.GetRegistryKey(activeDoc.TypeAlias, activeDoc.DocumentId);
            if (registryMap != null &&
                ((registryMap.TryGetValue(compositeKey, out var regEntry) && regEntry is { IsDeleted: true }) ||
                 (registryMap.TryGetValue(activeDoc.DocumentId, out regEntry) &&
                  regEntry is { IsDeleted: true } &&
                  (string.IsNullOrWhiteSpace(activeDoc.TypeAlias) || string.Equals(regEntry.TypeAlias, activeDoc.TypeAlias, StringComparison.Ordinal)))))
            {
                continue;
            }

            if (validKeys.Add(compositeKey))
            {
                entriesToIndex.Add(new IndexedEntryDto(stringPool.GetOrAdd(activeDoc.ShardId), compositeKey));
            }
        }

        for (int i = 0; i < entriesToIndex.Count; i++)
        {
            var item = entriesToIndex[i];
            IndexDocument(item.ShardId, item.CompositeKey);
        }

        PruneExcept(validKeys);

        if (concreteRegistry != null &&
            preStateVersion >= 0 &&
            concreteRegistry.StateVersion == preStateVersion &&
            concreteRegistry.NonDeltaStateVersion == preNonDeltaVersion)
        {
            MarkSynchronized(preStateVersion, preNonDeltaVersion, registryCount);
        }
    }

    private bool RemoveDocumentLocked(string compositeOrRawKey)
    {
        if (!shardByCompositeKey.TryRemove(compositeOrRawKey, out var shardId))
        {
            return false;
        }

        if (bucketsByShard.TryGetValue(shardId, out var bucket))
        {
            bucket.Remove(compositeOrRawKey);
            if (bucket.Count == 0)
            {
                bucketsByShard.TryRemove(shardId, out _);
            }
        }

        return true;
    }

    private readonly record struct IndexedEntryDto(string ShardId, string CompositeKey);
}