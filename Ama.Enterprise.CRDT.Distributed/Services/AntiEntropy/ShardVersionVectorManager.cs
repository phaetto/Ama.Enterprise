namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Extensions;

/// <summary>
/// Default implementation of <see cref="IShardVersionVectorManager"/> that synchronizes and isolates all mutations to <see cref="ReplicaContext.ShardVersionVectors"/>
/// using dedicated private <see cref="Lock"/> instances.
/// </summary>
public sealed class ShardVersionVectorManager : IShardVersionVectorManager
{
    private readonly ReplicaContext replicaContext;
    private readonly IVersionVectorSyncService syncService;
    private readonly ICrdtStringPool stringPool;
    private readonly Lock syncRoot = new();
    private readonly Lock pendingSnapshotsLock = new();
    private readonly Dictionary<string, PendingShardSnapshotBatch> pendingShardBatches = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> lastShardSnapshotMergeTicks = new(StringComparer.Ordinal);
    private long lastSnapshotMergeTicks;

    public ShardVersionVectorManager(
        ReplicaContext replicaContext,
        IVersionVectorSyncService syncService,
        ICrdtStringPool? stringPool = null)
    {
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.syncService = syncService ?? throw new ArgumentNullException(nameof(syncService));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
    }

    /// <inheritdoc />
    public Lock SyncRoot => syncRoot;

    /// <inheritdoc />
    public IReadOnlyList<string> GetShardIds()
    {
        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            var list = new List<string>(sourceMap.Count);
            foreach (var key in sourceMap.Keys)
            {
                list.Add(stringPool.GetOrAdd(key));
            }

            return list;
        }
    }

    /// <inheritdoc />
    public ShardVersionVectorMap GetShardSnapshot(string shardId)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        shardId = stringPool.GetOrAdd(shardId);
        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            var map = new ShardVersionVectorMap();
            if (sourceMap.TryGetValue(shardId, out var dvv))
            {
                map[shardId] = dvv.Clone(stringPool);
            }

            return map;
        }
    }

    /// <inheritdoc />
    public ShardVersionVectorMap GetShardsSnapshot(IEnumerable<string> shardIds)
    {
        ArgumentNullException.ThrowIfNull(shardIds);

        var allowedShards = shardIds as ISet<string> ?? new HashSet<string>(shardIds, StringComparer.Ordinal);
        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            var map = new ShardVersionVectorMap();
            foreach (var shardKvp in sourceMap)
            {
                if (!allowedShards.Contains(shardKvp.Key))
                {
                    continue;
                }

                map[stringPool.GetOrAdd(shardKvp.Key)] = shardKvp.Value.Clone(stringPool);
            }

            return map;
        }
    }

    /// <inheritdoc />
    public ShardVersionVectorMap GetFullSnapshot()
    {
        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            var map = new ShardVersionVectorMap();
            foreach (var shardKvp in sourceMap)
            {
                map[stringPool.GetOrAdd(shardKvp.Key)] = shardKvp.Value.Clone(stringPool);
            }

            return map;
        }
    }

    /// <inheritdoc />
    public ValueTask<ShardVersionVectorMap> GetShardsSnapshotAsync(IEnumerable<string> shardIds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(shardIds);
        cancellationToken.ThrowIfCancellationRequested();

        return new ValueTask<ShardVersionVectorMap>(GetShardsSnapshot(shardIds));
    }

    /// <inheritdoc />
    public ValueTask<ShardVersionVectorMap> GetFullSnapshotAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        return new ValueTask<ShardVersionVectorMap>(GetFullSnapshot());
    }

    /// <inheritdoc />
    public void EnsureShardRegistered(string shardId)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        shardId = stringPool.GetOrAdd(shardId);

        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            if (!sourceMap.ContainsKey(shardId))
            {
                sourceMap[shardId] = new DottedVersionVector();
            }
        }
    }

    /// <inheritdoc />
    public IReadOnlySet<string> EnsureShardsRegisteredAndGetAll(IEnumerable<string> shardIds)
    {
        ArgumentNullException.ThrowIfNull(shardIds);

        var result = new HashSet<string>(StringComparer.Ordinal);
        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            foreach (var rawShardId in shardIds)
            {
                if (!string.IsNullOrWhiteSpace(rawShardId))
                {
                    var shardId = stringPool.GetOrAdd(rawShardId);
                    if (!sourceMap.ContainsKey(shardId))
                    {
                        sourceMap[shardId] = new DottedVersionVector();
                    }

                    result.Add(shardId);
                }
            }

            foreach (var key in sourceMap.Keys)
            {
                var pooledKey = stringPool.GetOrAdd(key);
                result.Add(pooledKey);
            }
        }

        return result;
    }

    /// <inheritdoc />
    public void MergeShardState(string shardId, ShardVersionVectorMap incomingState)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        ArgumentNullException.ThrowIfNull(incomingState);

        shardId = stringPool.GetOrAdd(shardId);
        if (!incomingState.TryGetValue(shardId, out var incomingDvv))
        {
            return;
        }

        MergeDvvIntoShard(shardId, incomingDvv);
    }

    /// <inheritdoc />
    public void RecordDocumentSnapshotMerge(string shardId, string documentId, ShardVersionVectorMap incomingState, IReadOnlyList<string> activeShardDocumentIds)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        ArgumentNullException.ThrowIfNull(incomingState);
        ArgumentNullException.ThrowIfNull(activeShardDocumentIds);

        shardId = stringPool.GetOrAdd(shardId);
        documentId = stringPool.GetOrAdd(documentId);

        if (!incomingState.TryGetValue(shardId, out var incomingDvv))
        {
            return;
        }

        var nowTicks = Environment.TickCount64;
        Volatile.Write(ref lastSnapshotMergeTicks, nowTicks);
        lastShardSnapshotMergeTicks[shardId] = nowTicks;

        if (activeShardDocumentIds.Count <= 1)
        {
            lock (pendingSnapshotsLock)
            {
                pendingShardBatches.Remove(shardId);
            }

            MergeDvvIntoShard(shardId, incomingDvv);
            return;
        }

        DottedVersionVector clonedIncoming;
        lock (syncRoot)
        {
            clonedIncoming = incomingDvv.Clone(stringPool);
        }

        List<DottedVersionVector>? completedBatchDvvs = null;
        lock (pendingSnapshotsLock)
        {
            if (!pendingShardBatches.TryGetValue(shardId, out var batch))
            {
                batch = new PendingShardSnapshotBatch(activeShardDocumentIds.Count, nowTicks);
                pendingShardBatches[shardId] = batch;
            }
            else
            {
                batch.ExpectedCount = Math.Max(batch.ExpectedCount, activeShardDocumentIds.Count);
                batch.LastActivityTicks = nowTicks;
            }

            if (batch.DocumentVectors.TryGetValue(documentId, out var existing))
            {
                existing.Merge(clonedIncoming);
            }
            else
            {
                batch.DocumentVectors[documentId] = clonedIncoming;
            }

            var allActivePresent = true;
            for (int i = 0; i < activeShardDocumentIds.Count; i++)
            {
                if (!batch.DocumentVectors.ContainsKey(activeShardDocumentIds[i]))
                {
                    allActivePresent = false;
                    break;
                }
            }

            if (allActivePresent && batch.DocumentVectors.Count >= batch.ExpectedCount)
            {
                completedBatchDvvs = new List<DottedVersionVector>(batch.DocumentVectors.Count);
                foreach (var docDvv in batch.DocumentVectors.Values)
                {
                    completedBatchDvvs.Add(docDvv.Clone(stringPool));
                }

                pendingShardBatches.Remove(shardId);
            }
        }

        if (completedBatchDvvs != null && completedBatchDvvs.Count >= activeShardDocumentIds.Count)
        {
            var gmvv = CalculateSnapshotBatchMinimumVersions(completedBatchDvvs, stringPool);
            var mergedDots = IntersectSnapshotDots(completedBatchDvvs, gmvv.AsReadOnly(), stringPool);
            var safeFloorDvv = new DottedVersionVector(gmvv, mergedDots);
            MergeDvvIntoShard(shardId, safeFloorDvv);
        }
    }

    /// <inheritdoc />
    public void RecordShardPatchActivity(string shardId, int operationCount = 1)
    {
        if (string.IsNullOrWhiteSpace(shardId) || operationCount <= 0)
        {
            return;
        }

        shardId = stringPool.GetOrAdd(shardId);
        var nowTicks = Environment.TickCount64;
        Volatile.Write(ref lastSnapshotMergeTicks, nowTicks);
        lastShardSnapshotMergeTicks[shardId] = nowTicks;
    }

    /// <inheritdoc />
    public bool TryGetActiveSnapshotReceptionState(long activityWindowMilliseconds, out int remainingExpectedDocuments)
    {
        var windowMs = Math.Max(500L, activityWindowMilliseconds);
        var nowTicks = Environment.TickCount64;
        var lastGlobalTicks = Volatile.Read(ref lastSnapshotMergeTicks);
        var isActive = lastGlobalTicks > 0 && (nowTicks - lastGlobalTicks) < windowMs;
        var totalRemaining = 0;

        lock (pendingSnapshotsLock)
        {
            List<string>? staleShardIds = null;
            foreach (var kvp in pendingShardBatches)
            {
                var shardId = kvp.Key;
                var batch = kvp.Value;
                if ((nowTicks - batch.LastActivityTicks) >= windowMs)
                {
                    staleShardIds ??= new List<string>();
                    staleShardIds.Add(shardId);
                    continue;
                }

                isActive = true;
                var receivedCount = batch.DocumentVectors.Count;
                if (batch.ExpectedCount > receivedCount)
                {
                    totalRemaining += batch.ExpectedCount - receivedCount;
                }
                else
                {
                    totalRemaining += 1;
                }
            }

            if (staleShardIds != null)
            {
                for (int i = 0; i < staleShardIds.Count; i++)
                {
                    pendingShardBatches.Remove(staleShardIds[i]);
                }
            }
        }

        remainingExpectedDocuments = totalRemaining;
        return isActive;
    }

    /// <inheritdoc />
    public bool TryGetShardSnapshotReceptionState(string shardId, long activityWindowMilliseconds, out int remainingExpectedDocuments)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        shardId = stringPool.GetOrAdd(shardId);
        var windowMs = Math.Max(500L, activityWindowMilliseconds);
        var nowTicks = Environment.TickCount64;
        var isActive = lastShardSnapshotMergeTicks.TryGetValue(shardId, out var lastShardTicks) &&
                       lastShardTicks > 0 &&
                       (nowTicks - lastShardTicks) < windowMs;
        var remaining = 0;

        lock (pendingSnapshotsLock)
        {
            if (pendingShardBatches.TryGetValue(shardId, out var batch))
            {
                if ((nowTicks - batch.LastActivityTicks) >= windowMs)
                {
                    pendingShardBatches.Remove(shardId);
                }
                else
                {
                    isActive = true;
                    var receivedCount = batch.DocumentVectors.Count;
                    if (batch.ExpectedCount > receivedCount)
                    {
                        remaining = batch.ExpectedCount - receivedCount;
                    }
                    else
                    {
                        remaining = 1;
                    }
                }
            }
        }

        remainingExpectedDocuments = remaining;
        return isActive;
    }

    /// <inheritdoc />
    public void RestoreFullState(ShardVersionVectorMap savedMap)
    {
        ArgumentNullException.ThrowIfNull(savedMap);

        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            sourceMap.Clear();
            foreach (var kvp in savedMap)
            {
                var pooledKey = stringPool.GetOrAdd(kvp.Key);
                sourceMap[pooledKey] = kvp.Value.Clone(stringPool);
            }
        }
    }

    /// <inheritdoc />
    public void RemoveShard(string shardId)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        shardId = stringPool.GetOrAdd(shardId);
        lock (pendingSnapshotsLock)
        {
            pendingShardBatches.Remove(shardId);
        }

        lastShardSnapshotMergeTicks.TryRemove(shardId, out _);

        lock (syncRoot)
        {
            replicaContext.ShardVersionVectors.Remove(shardId);
        }
    }

    /// <inheritdoc />
    public void EvictReplicas(IReadOnlyList<string> replicaIds)
    {
        if (replicaIds == null || replicaIds.Count == 0)
        {
            return;
        }

        lock (pendingSnapshotsLock)
        {
            pendingShardBatches.Clear();
        }

        lastShardSnapshotMergeTicks.Clear();

        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            foreach (var kvp in sourceMap)
            {
                var dvv = kvp.Value;
                var cleanedDvv = syncService.RemoveEvictedReplicas(dvv, replicaIds);

                dvv.Versions.Clear();
                foreach (var versionKvp in cleanedDvv.Versions)
                {
                    dvv.Versions[stringPool.GetOrAdd(versionKvp.Key)] = versionKvp.Value;
                }

                dvv.Dots.Clear();
                if (cleanedDvv.Dots != null)
                {
                    foreach (var dotKvp in cleanedDvv.Dots)
                    {
                        dvv.Dots[stringPool.GetOrAdd(dotKvp.Key)] = new HashSet<long>(dotKvp.Value);
                    }
                }
            }
        }
    }

    /// <inheritdoc />
    public void Clear()
    {
        lock (pendingSnapshotsLock)
        {
            pendingShardBatches.Clear();
        }

        lastShardSnapshotMergeTicks.Clear();

        lock (syncRoot)
        {
            replicaContext.ShardVersionVectors.Clear();
        }
    }

    private void MergeDvvIntoShard(string shardId, DottedVersionVector incomingDvv)
    {
        shardId = stringPool.GetOrAdd(shardId);
        lock (syncRoot)
        {
            var sourceMap = replicaContext.ShardVersionVectors;
            var clonedIncoming = incomingDvv.Clone(stringPool);
            if (!sourceMap.TryGetValue(shardId, out var dvv))
            {
                dvv = new DottedVersionVector();
                sourceMap[shardId] = dvv;
            }

            var localReplicaId = replicaContext.ReplicaId;
            var hasLocalProgress = !string.IsNullOrEmpty(localReplicaId) &&
                ((dvv.Versions.TryGetValue(localReplicaId, out var localVer) && localVer > 0) ||
                 (dvv.Dots != null && dvv.Dots.TryGetValue(localReplicaId, out var localDots) && localDots.Count > 0));

            if (hasLocalProgress &&
                ((clonedIncoming.Versions != null && clonedIncoming.Versions.ContainsKey(localReplicaId!)) ||
                 (clonedIncoming.Dots != null && clonedIncoming.Dots.ContainsKey(localReplicaId!))))
            {
                clonedIncoming.Versions.Remove(localReplicaId!);
                clonedIncoming.Dots?.Remove(localReplicaId!);
                dvv.Merge(clonedIncoming);
            }
            else
            {
                dvv.Merge(clonedIncoming);
            }
        }
    }

    private static IDictionary<string, long> CalculateSnapshotBatchMinimumVersions(
        IReadOnlyList<DottedVersionVector> dvvList,
        ICrdtStringPool stringPool)
    {
        var result = new Dictionary<string, long>(StringComparer.Ordinal);
        if (dvvList.Count == 0)
        {
            return result;
        }

        var firstVersions = dvvList[0].Versions;
        if (firstVersions == null || firstVersions.Count == 0)
        {
            return result;
        }

        foreach (var kvp in firstVersions)
        {
            var replicaId = kvp.Key;
            var minVersion = kvp.Value;
            if (minVersion <= 0)
            {
                continue;
            }

            var presentInAll = true;
            for (int i = 1; i < dvvList.Count; i++)
            {
                var otherVersions = dvvList[i].Versions;
                if (otherVersions == null || !otherVersions.TryGetValue(replicaId, out var otherVersion) || otherVersion <= 0)
                {
                    presentInAll = false;
                    break;
                }

                if (otherVersion < minVersion)
                {
                    minVersion = otherVersion;
                }
            }

            if (presentInAll && minVersion > 0)
            {
                result[stringPool.GetOrAdd(replicaId)] = minVersion;
            }
        }

        return result;
    }

    private static IDictionary<string, ISet<long>> IntersectSnapshotDots(
        IReadOnlyList<DottedVersionVector> dvvList,
        IReadOnlyDictionary<string, long> gmvv,
        ICrdtStringPool stringPool)
    {
        var result = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
        if (dvvList.Count == 0)
        {
            return result;
        }

        var allReplicasWithDots = new HashSet<string>(StringComparer.Ordinal);
        for (int i = 0; i < dvvList.Count; i++)
        {
            var dots = dvvList[i].Dots;
            if (dots != null)
            {
                foreach (var replicaId in dots.Keys)
                {
                    allReplicasWithDots.Add(replicaId);
                }
            }
        }

        foreach (var replicaId in allReplicasWithDots)
        {
            var floorVersion = gmvv.TryGetValue(replicaId, out var fv) ? fv : 0L;
            HashSet<long>? commonDots = null;

            for (int i = 0; i < dvvList.Count; i++)
            {
                var dvv = dvvList[i];
                var dvvContiguous = dvv.Versions != null && dvv.Versions.TryGetValue(replicaId, out var cv) ? cv : 0L;
                ISet<long>? dvvReplicaDots = null;
                dvv.Dots?.TryGetValue(replicaId, out dvvReplicaDots);

                if (i == 0)
                {
                    commonDots = new HashSet<long>();
                    if (dvvReplicaDots != null)
                    {
                        foreach (var dot in dvvReplicaDots)
                        {
                            if (dot > floorVersion)
                            {
                                commonDots.Add(dot);
                            }
                        }
                    }

                    for (long c = floorVersion + 1; c <= dvvContiguous; c++)
                    {
                        commonDots.Add(c);
                    }
                }
                else if (commonDots != null && commonDots.Count > 0)
                {
                    commonDots.RemoveWhere(dot =>
                        dot <= floorVersion ||
                        (dot > dvvContiguous && (dvvReplicaDots == null || !dvvReplicaDots.Contains(dot))));
                }
            }

            if (commonDots != null && commonDots.Count > 0)
            {
                result[stringPool.GetOrAdd(replicaId)] = commonDots;
            }
        }

        return result;
    }

    private sealed class PendingShardSnapshotBatch(int expectedCount, long lastActivityTicks)
    {
        public Dictionary<string, DottedVersionVector> DocumentVectors { get; } = new(StringComparer.Ordinal);
        public int ExpectedCount { get; set; } = expectedCount;
        public long LastActivityTicks { get; set; } = lastActivityTicks;
    }
}