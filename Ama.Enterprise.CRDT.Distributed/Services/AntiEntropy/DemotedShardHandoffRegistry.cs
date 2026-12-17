namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Default bounded, thread-safe implementation of <see cref="IDemotedShardHandoffRegistry"/>.
/// </summary>
public sealed class DemotedShardHandoffRegistry : IDemotedShardHandoffRegistry
{
    private const int DefaultMaxRetainedShards = 1024;

    private readonly IVersionVectorSyncService syncService;
    private readonly ICrdtStringPool stringPool;
    private readonly int maxRetainedShards;
    private readonly ConcurrentDictionary<string, RetainedShardState> entries = new(StringComparer.Ordinal);

    public DemotedShardHandoffRegistry(
        IVersionVectorSyncService syncService,
        ICrdtStringPool? stringPool = null,
        int maxRetainedShards = DefaultMaxRetainedShards)
    {
        this.syncService = syncService ?? throw new ArgumentNullException(nameof(syncService));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.maxRetainedShards = maxRetainedShards > 0 ? maxRetainedShards : DefaultMaxRetainedShards;
    }

    /// <inheritdoc />
    public void RecordDemotedShard(string shardId, DottedVersionVector finalDvv, IReadOnlyList<string> documentKeys)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        ArgumentNullException.ThrowIfNull(finalDvv);
        ArgumentNullException.ThrowIfNull(documentKeys);

        shardId = stringPool.GetOrAdd(shardId);
        var clonedDvv = CloneDvv(finalDvv, stringPool);
        var nowTicks = Environment.TickCount64;

        entries.AddOrUpdate(
            shardId,
            id =>
            {
                var keySet = new HashSet<string>(StringComparer.Ordinal);
                for (int i = 0; i < documentKeys.Count; i++)
                {
                    if (!string.IsNullOrWhiteSpace(documentKeys[i]))
                    {
                        keySet.Add(stringPool.GetOrAdd(documentKeys[i]));
                    }
                }

                return new RetainedShardState(id, clonedDvv, keySet, nowTicks);
            },
            (_, existing) =>
            {
                lock (existing.SyncRoot)
                {
                    existing.FinalDvv.Merge(clonedDvv);
                    for (int i = 0; i < documentKeys.Count; i++)
                    {
                        if (!string.IsNullOrWhiteSpace(documentKeys[i]))
                        {
                            existing.DocumentKeys.Add(stringPool.GetOrAdd(documentKeys[i]));
                        }
                    }

                    existing.RecordedAtTicks = nowTicks;
                    return existing;
                }
            });

        EnforceCapacityBounds();
    }

    /// <inheritdoc />
    public bool TryGetHandoffShard(string shardId, out DemotedShardHandoffEntryDto entry)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            entry = default;
            return false;
        }

        if (entries.TryGetValue(shardId, out var state))
        {
            entry = state.ToSnapshot(stringPool);
            return true;
        }

        entry = default;
        return false;
    }

    /// <inheritdoc />
    public bool TryRemoveHandoffShard(string shardId, out DemotedShardHandoffEntryDto entry)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            entry = default;
            return false;
        }

        if (entries.TryRemove(shardId, out var state))
        {
            entry = state.ToSnapshot(stringPool);
            return true;
        }

        entry = default;
        return false;
    }

    /// <inheritdoc />
    public void RemoveDocumentKey(string shardId, string compositeDocumentKey)
    {
        if (string.IsNullOrWhiteSpace(shardId) || string.IsNullOrWhiteSpace(compositeDocumentKey))
        {
            return;
        }

        if (!entries.TryGetValue(shardId, out var state))
        {
            return;
        }

        var shouldRemoveShard = false;
        lock (state.SyncRoot)
        {
            state.DocumentKeys.Remove(compositeDocumentKey);
            shouldRemoveShard = state.DocumentKeys.Count == 0;
        }

        if (shouldRemoveShard)
        {
            entries.TryRemove(new KeyValuePair<string, RetainedShardState>(shardId, state));
        }
    }

    /// <inheritdoc />
    public ShardVersionVectorMap GetAvailableHandoffStateSnapshot()
    {
        var map = new ShardVersionVectorMap();
        foreach (var kvp in entries)
        {
            DottedVersionVector clonedDvv;
            bool hasDocs;
            lock (kvp.Value.SyncRoot)
            {
                hasDocs = kvp.Value.DocumentKeys.Count > 0;
                clonedDvv = CloneDvvUnlocked(kvp.Value.FinalDvv, stringPool);
            }

            if (hasDocs || !IsVersionVectorEmpty(clonedDvv))
            {
                map[stringPool.GetOrAdd(kvp.Key)] = clonedDvv;
            }
        }

        return map;
    }

    /// <inheritdoc />
    public IReadOnlyList<DemotedShardHandoffEntryDto> GetAllEntries()
    {
        var list = new List<DemotedShardHandoffEntryDto>(entries.Count);
        foreach (var kvp in entries)
        {
            list.Add(kvp.Value.ToSnapshot(stringPool));
        }

        return list;
    }

    /// <inheritdoc />
    public void EvictReplicas(IReadOnlyList<string> replicaIds)
    {
        if (replicaIds == null || replicaIds.Count == 0)
        {
            return;
        }

        foreach (var kvp in entries)
        {
            lock (kvp.Value.SyncRoot)
            {
                var cleaned = syncService.RemoveEvictedReplicas(kvp.Value.FinalDvv, replicaIds);
                kvp.Value.FinalDvv = CloneDvvUnlocked(cleaned, stringPool);
            }
        }
    }

    /// <inheritdoc />
    public void Clear()
    {
        entries.Clear();
    }

    private void EnforceCapacityBounds()
    {
        while (entries.Count > maxRetainedShards)
        {
            string? oldestKey = null;
            RetainedShardState? oldestState = null;
            long oldestTicks = long.MaxValue;

            foreach (var kvp in entries)
            {
                long ticks;
                lock (kvp.Value.SyncRoot)
                {
                    ticks = kvp.Value.RecordedAtTicks;
                }

                if (ticks < oldestTicks)
                {
                    oldestTicks = ticks;
                    oldestKey = kvp.Key;
                    oldestState = kvp.Value;
                }
            }

            if (oldestKey == null || oldestState == null)
            {
                break;
            }

            entries.TryRemove(new KeyValuePair<string, RetainedShardState>(oldestKey, oldestState));
        }
    }

    private static DottedVersionVector CloneDvv(DottedVersionVector dvv, ICrdtStringPool pool)
    {
        lock (dvv)
        {
            return CloneDvvUnlocked(dvv, pool);
        }
    }

    private static DottedVersionVector CloneDvvUnlocked(DottedVersionVector dvv, ICrdtStringPool pool)
    {
        var versionsCount = dvv.Versions?.Count ?? 0;
        var copiedVersions = new Dictionary<string, long>(versionsCount, StringComparer.Ordinal);
        if (versionsCount > 0)
        {
            foreach (var kvp in dvv.Versions!)
            {
                if (kvp.Value > 0)
                {
                    copiedVersions[pool.GetOrAdd(kvp.Key)] = kvp.Value;
                }
            }
        }

        var dotsCount = dvv.Dots?.Count ?? 0;
        var copiedDots = new Dictionary<string, ISet<long>>(dotsCount, StringComparer.Ordinal);
        if (dotsCount > 0)
        {
            foreach (var kvp in dvv.Dots!)
            {
                if (kvp.Value is { Count: > 0 })
                {
                    copiedDots[pool.GetOrAdd(kvp.Key)] = new HashSet<long>(kvp.Value);
                }
            }
        }

        return new DottedVersionVector(copiedVersions, copiedDots);
    }

    private static bool IsVersionVectorEmpty(DottedVersionVector dvv)
    {
        if (dvv.Versions != null)
        {
            foreach (var v in dvv.Versions.Values)
            {
                if (v > 0)
                {
                    return false;
                }
            }
        }

        if (dvv.Dots != null)
        {
            foreach (var dots in dvv.Dots.Values)
            {
                if (dots is { Count: > 0 })
                {
                    return false;
                }
            }
        }

        return true;
    }

    private sealed class RetainedShardState(
        string shardId,
        DottedVersionVector finalDvv,
        HashSet<string> documentKeys,
        long recordedAtTicks)
    {
        public object SyncRoot { get; } = new();
        public string ShardId { get; } = shardId;
        public DottedVersionVector FinalDvv { get; set; } = finalDvv;
        public HashSet<string> DocumentKeys { get; } = documentKeys;
        public long RecordedAtTicks { get; set; } = recordedAtTicks;

        public DemotedShardHandoffEntryDto ToSnapshot(ICrdtStringPool pool)
        {
            lock (SyncRoot)
            {
                var keysCopy = new List<string>(DocumentKeys.Count);
                foreach (var key in DocumentKeys)
                {
                    keysCopy.Add(key);
                }

                keysCopy.Sort(StringComparer.Ordinal);
                return new DemotedShardHandoffEntryDto(
                    ShardId,
                    CloneDvvUnlocked(FinalDvv, pool),
                    keysCopy,
                    RecordedAtTicks);
            }
        }
    }
}