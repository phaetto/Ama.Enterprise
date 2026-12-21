namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Thread-safe in-memory storage and operation journal for distributed CRDT documents.
/// Partitions journaled operations by shard and origin replica in clock-ordered ring buffers
/// so range queries, dot lookups, and GMVV trims avoid full-shard copies and linear scans.
/// </summary>
public sealed class MemoryCrdtStorage : IDistributedCrdtStorage, IDisposable
{
    private readonly Dictionary<string, ShardJournalState> shardedJournals = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ClusterStateSnapshotDto> clusterStates = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ShardVersionVectorMap> globalVersionVectors = new(StringComparer.Ordinal);
    private readonly Dictionary<string, byte[]> serializedDocuments = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HashSet<string>> storageKeysByDocumentId = new(StringComparer.Ordinal);
    private readonly Lock syncRoot = new();

    private readonly ICrdtSerializer serializer;
    private readonly Meter meter;
    private readonly Counter<long> appendedOperationsCounter;
    private readonly Counter<long> trimsExecutedCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="MemoryCrdtStorage"/> class.
    /// </summary>
    /// <param name="serializer">The CRDT serializer used to materialize stored document checkpoints.</param>
    /// <param name="meterFactory">An optional meter factory for recording in-memory storage metrics.</param>
    public MemoryCrdtStorage(ICrdtSerializer serializer, IMeterFactory? meterFactory = null)
    {
        ArgumentNullException.ThrowIfNull(serializer);

        this.serializer = serializer;
        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.MemoryCrdtStorage") ?? new Meter("Ama.Enterprise.CRDT.Distributed.MemoryCrdtStorage");
        this.appendedOperationsCounter = this.meter.CreateCounter<long>("crdt.storage.memory.operations_appended", "operations", "Total operations saved into ephemeral memory structures");
        this.trimsExecutedCounter = this.meter.CreateCounter<long>("crdt.storage.memory.trims_executed", "trims", "Total journal trim collections evaluated");
    }

    /// <inheritdoc />
    public void Append(IComparable documentId, IReadOnlyList<CrdtOperation> operationsList)
    {
        ArgumentNullException.ThrowIfNull(documentId);
        ArgumentNullException.ThrowIfNull(operationsList);

        if (operationsList.Count == 0)
        {
            return;
        }

        lock (syncRoot)
        {
            string? cachedShardId = null;
            ShardJournalState? cachedShardState = null;
            string? cachedReplicaId = null;
            ReplicaJournalPartition? cachedPartition = null;

            for (int i = 0; i < operationsList.Count; i++)
            {
                var op = operationsList[i];
                var shardId = op.ShardId ?? string.Empty;
                var replicaId = op.ReplicaId ?? string.Empty;

                if (cachedShardState is null || !string.Equals(cachedShardId, shardId, StringComparison.Ordinal))
                {
                    cachedShardId = shardId;
                    cachedShardState = GetOrCreateShardJournalLocked(shardId);
                    cachedReplicaId = null;
                    cachedPartition = null;
                }

                if (!cachedShardState.OperationIds.Add(op.Id))
                {
                    continue;
                }

                if (cachedPartition is null || !string.Equals(cachedReplicaId, replicaId, StringComparison.Ordinal))
                {
                    cachedReplicaId = replicaId;
                    cachedPartition = cachedShardState.GetOrCreatePartition(replicaId);
                }

                cachedPartition.Add(new JournaledOperation(documentId, op));
                cachedShardState.TotalCount++;
            }
        }

        appendedOperationsCounter.Add(operationsList.Count, new KeyValuePair<string, object?>("document_id", documentId.ToString()));
    }

    /// <inheritdoc />
    public Task AppendAsync(IComparable documentId, IReadOnlyList<CrdtOperation> operationsList, CancellationToken cancellationToken = default)
    {
        Append(documentId, operationsList);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task AppendBatchAsync(IReadOnlyList<JournaledOperation> operations, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(operations);
        if (operations.Count == 0)
        {
            return Task.CompletedTask;
        }

        lock (syncRoot)
        {
            string? cachedShardId = null;
            ShardJournalState? cachedShardState = null;
            string? cachedReplicaId = null;
            ReplicaJournalPartition? cachedPartition = null;

            for (int i = 0; i < operations.Count; i++)
            {
                var jOp = operations[i];
                var shardId = jOp.Operation.ShardId ?? string.Empty;
                var replicaId = jOp.Operation.ReplicaId ?? string.Empty;

                if (cachedShardState is null || !string.Equals(cachedShardId, shardId, StringComparison.Ordinal))
                {
                    cachedShardId = shardId;
                    cachedShardState = GetOrCreateShardJournalLocked(shardId);
                    cachedReplicaId = null;
                    cachedPartition = null;
                }

                if (!cachedShardState.OperationIds.Add(jOp.Operation.Id))
                {
                    continue;
                }

                if (cachedPartition is null || !string.Equals(cachedReplicaId, replicaId, StringComparison.Ordinal))
                {
                    cachedReplicaId = replicaId;
                    cachedPartition = cachedShardState.GetOrCreatePartition(replicaId);
                }

                cachedPartition.Add(jOp);
                cachedShardState.TotalCount++;
            }
        }

        appendedOperationsCounter.Add(operations.Count, new KeyValuePair<string, object?>("document_id", "batch"));
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<JournaledOperation> GetOperationsByRangeAsync(string shardId, string originReplicaId, long minShardClock, long maxShardClock, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(shardId)) throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        if (string.IsNullOrWhiteSpace(originReplicaId)) throw new ArgumentException("Origin Replica ID cannot be null or empty.", nameof(originReplicaId));

        if (maxShardClock <= minShardClock)
        {
            yield break;
        }

        JournaledOperation[] snapshot;
        lock (syncRoot)
        {
            if (shardedJournals.TryGetValue(shardId, out var shardState) &&
                shardState.Partitions.TryGetValue(originReplicaId, out var partition))
            {
                snapshot = partition.CopyRange(minShardClock, maxShardClock);
            }
            else
            {
                snapshot = [];
            }
        }

        for (int i = 0; i < snapshot.Length; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return snapshot[i];
        }

        await Task.CompletedTask;
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<JournaledOperation> GetOperationsByDotsAsync(string shardId, string originReplicaId, IEnumerable<long> shardClocks, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(shardId)) throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        if (string.IsNullOrWhiteSpace(originReplicaId)) throw new ArgumentException("Origin Replica ID cannot be null or empty.", nameof(originReplicaId));
        ArgumentNullException.ThrowIfNull(shardClocks);

        int uniqueClockCount = SortAndDeduplicateClocks(shardClocks, out var sortedClocks);
        if (uniqueClockCount == 0)
        {
            yield break;
        }

        List<JournaledOperation>? matched = null;
        lock (syncRoot)
        {
            if (shardedJournals.TryGetValue(shardId, out var shardState) &&
                shardState.Partitions.TryGetValue(originReplicaId, out var partition))
            {
                matched = partition.CopyByDots(sortedClocks.AsSpan(0, uniqueClockCount));
            }
        }

        if (matched is not null)
        {
            for (int i = 0; i < matched.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return matched[i];
            }
        }

        await Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<long> GetJournalCountAsync(string shardId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardId);

        lock (syncRoot)
        {
            return Task.FromResult(shardedJournals.TryGetValue(shardId, out var shardState) ? shardState.TotalCount : 0L);
        }
    }

    /// <inheritdoc />
    public Task TrimAsync(string shardId, IReadOnlyDictionary<string, long> globalMinimumVersionVector, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardId);
        ArgumentNullException.ThrowIfNull(globalMinimumVersionVector);

        if (globalMinimumVersionVector.Count == 0)
        {
            trimsExecutedCounter.Add(1);
            return Task.CompletedTask;
        }

        lock (syncRoot)
        {
            if (shardedJournals.TryGetValue(shardId, out var shardState))
            {
                if (globalMinimumVersionVector.Count <= shardState.Partitions.Count)
                {
                    foreach (var kvp in globalMinimumVersionVector)
                    {
                        if (shardState.Partitions.TryGetValue(kvp.Key, out var partition))
                        {
                            int trimmed = partition.TrimUpTo(kvp.Value, shardState.OperationIds);
                            shardState.TotalCount -= trimmed;
                            if (partition.Count == 0)
                            {
                                shardState.Partitions.Remove(kvp.Key);
                            }
                        }
                    }
                }
                else
                {
                    List<string>? emptyReplicas = null;
                    foreach (var kvp in shardState.Partitions)
                    {
                        if (globalMinimumVersionVector.TryGetValue(kvp.Key, out var maxClock))
                        {
                            int trimmed = kvp.Value.TrimUpTo(maxClock, shardState.OperationIds);
                            shardState.TotalCount -= trimmed;
                            if (kvp.Value.Count == 0)
                            {
                                emptyReplicas ??= [];
                                emptyReplicas.Add(kvp.Key);
                            }
                        }
                    }

                    if (emptyReplicas is not null)
                    {
                        for (int i = 0; i < emptyReplicas.Count; i++)
                        {
                            shardState.Partitions.Remove(emptyReplicas[i]);
                        }
                    }
                }

                if (shardState.TotalCount <= 0 || shardState.Partitions.Count == 0)
                {
                    shardedJournals.Remove(shardId);
                }
            }
        }

        trimsExecutedCounter.Add(1);

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        List<JournaledOperation> snapshot;
        lock (syncRoot)
        {
            long totalCount = 0;
            foreach (var shardState in shardedJournals.Values)
            {
                totalCount += shardState.TotalCount;
            }

            if (totalCount == 0)
            {
                yield break;
            }

            snapshot = new List<JournaledOperation>((int)Math.Min(totalCount, Array.MaxLength));
            foreach (var shardState in shardedJournals.Values)
            {
                foreach (var partition in shardState.Partitions.Values)
                {
                    partition.CopyAllTo(snapshot);
                }
            }
        }

        foreach (var op in snapshot.OrderBy(static x => x.Operation.ShardClock).ThenBy(static x => x.Operation.Clock))
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return op;
        }

        await Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        lock (syncRoot)
        {
            return Task.FromResult(globalVersionVectors.TryGetValue(replicaId, out var dvv) ? dvv : null);
        }
    }

    /// <inheritdoc />
    public Task SaveShardVersionVectorMapAsync(string replicaId, ShardVersionVectorMap shardVersionVectorMap, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);
        ArgumentNullException.ThrowIfNull(shardVersionVectorMap);

        lock (syncRoot)
        {
            globalVersionVectors[replicaId] = shardVersionVectorMap;
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        lock (syncRoot)
        {
            return Task.FromResult(clusterStates.TryGetValue(replicaId, out var state) ? state : null);
        }
    }

    /// <inheritdoc />
    public Task SaveClusterStateAsync(string replicaId, ClusterStateSnapshotDto state, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);
        ArgumentNullException.ThrowIfNull(state);

        lock (syncRoot)
        {
            clusterStates[replicaId] = state;
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Task.FromResult<CrdtDocument<TState>?>(null);
        }

        var key = $"{shardId}_{documentId}";
        byte[]? rawBytes = null;

        lock (syncRoot)
        {
            if (serializedDocuments.TryGetValue(key, out var bytes))
            {
                rawBytes = bytes;
            }
        }

        if (rawBytes is { Length: > 0 })
        {
            var deserializedDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(rawBytes);
            return Task.FromResult<CrdtDocument<TState>?>(deserializedDoc);
        }

        return Task.FromResult<CrdtDocument<TState>?>(null);
    }

    /// <inheritdoc />
    public Task<CrdtDocument<TState>?> LoadDocumentFromAnyShardAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Task.FromResult<CrdtDocument<TState>?>(null);
        }

        byte[]? rawBytes = null;

        lock (syncRoot)
        {
            TryGetStoredDocumentFromAnyShardLocked(documentId, out rawBytes);
        }

        if (rawBytes is { Length: > 0 })
        {
            var deserializedDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(rawBytes);
            return Task.FromResult<CrdtDocument<TState>?>(deserializedDoc);
        }

        return Task.FromResult<CrdtDocument<TState>?>(null);
    }

    /// <inheritdoc />
    public Task<byte[]?> LoadSerializedDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Task.FromResult<byte[]?>(null);
        }

        var key = $"{shardId}_{documentId}";
        lock (syncRoot)
        {
            if (serializedDocuments.TryGetValue(key, out var bytes))
            {
                var copy = new byte[bytes.Length];
                Buffer.BlockCopy(bytes, 0, copy, 0, bytes.Length);
                return Task.FromResult<byte[]?>(copy);
            }
        }

        return Task.FromResult<byte[]?>(null);
    }

    /// <inheritdoc />
    public Task<byte[]?> LoadSerializedDocumentFromAnyShardAsync(string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Task.FromResult<byte[]?>(null);
        }

        lock (syncRoot)
        {
            if (TryGetStoredDocumentFromAnyShardLocked(documentId, out var bytes) && bytes is not null)
            {
                var copy = new byte[bytes.Length];
                Buffer.BlockCopy(bytes, 0, copy, 0, bytes.Length);
                return Task.FromResult<byte[]?>(copy);
            }
        }

        return Task.FromResult<byte[]?>(null);
    }

    /// <inheritdoc />
    public Task<CrdtDocument<TState>?> LoadOrphanedDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        // In-memory storage is ephemeral and not shared across process boundaries.
        return Task.FromResult<CrdtDocument<TState>?>(null);
    }

    /// <inheritdoc />
    public Task SaveDocumentAsync<TState>(string shardId, string documentId, CrdtDocument<TState> document, CancellationToken cancellationToken = default) where TState : class, new()
    {
        var serializedDocument = serializer.SerializeToBytes(document);
        return SaveSerializedDocumentAsync<TState>(shardId, documentId, serializedDocument, cancellationToken);
    }

    /// <inheritdoc />
    public Task SaveSerializedDocumentAsync<TState>(string shardId, string documentId, byte[] serializedDocument, CancellationToken cancellationToken = default) where TState : class, new()
    {
        ArgumentNullException.ThrowIfNull(serializedDocument);

        var key = $"{shardId}_{documentId}";
        var copy = new byte[serializedDocument.Length];
        Buffer.BlockCopy(serializedDocument, 0, copy, 0, serializedDocument.Length);

        lock (syncRoot)
        {
            serializedDocuments[key] = copy;
            IndexDocumentStorageKeyLocked(documentId, key);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task SaveSerializedDocumentBatchAsync(IReadOnlyList<SerializedDocumentCheckpointDto> checkpoints, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoints);
        if (checkpoints.Count == 0)
        {
            return Task.CompletedTask;
        }

        lock (syncRoot)
        {
            for (int i = 0; i < checkpoints.Count; i++)
            {
                var item = checkpoints[i];
                var key = $"{item.ShardId}_{item.DocumentId}";
                var copy = new byte[item.SerializedDocument.Length];
                Buffer.BlockCopy(item.SerializedDocument, 0, copy, 0, item.SerializedDocument.Length);
                serializedDocuments[key] = copy;
                IndexDocumentStorageKeyLocked(item.DocumentId, key);
            }
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task DeleteDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Task.CompletedTask;
        }

        var key = $"{shardId}_{documentId}";
        var rawDocId = CompositeDocumentKey.ExtractRawDocumentId(documentId);
        lock (syncRoot)
        {
            if (!string.IsNullOrWhiteSpace(shardId))
            {
                if (shardedJournals.TryGetValue(shardId, out var shardState))
                {
                    RemoveDocumentOperationsFromShardLocked(shardState, documentId, rawDocId);
                    if (shardState.TotalCount <= 0 || shardState.Partitions.Count == 0)
                    {
                        shardedJournals.Remove(shardId);
                    }
                }
            }
            else
            {
                List<string>? emptyShards = null;
                foreach (var kvp in shardedJournals)
                {
                    RemoveDocumentOperationsFromShardLocked(kvp.Value, documentId, rawDocId);
                    if (kvp.Value.TotalCount <= 0 || kvp.Value.Partitions.Count == 0)
                    {
                        emptyShards ??= [];
                        emptyShards.Add(kvp.Key);
                    }
                }

                if (emptyShards is not null)
                {
                    for (int i = 0; i < emptyShards.Count; i++)
                    {
                        shardedJournals.Remove(emptyShards[i]);
                    }
                }
            }

            serializedDocuments.Remove(key);
            RemoveDocumentStorageKeyLocked(documentId, rawDocId, key);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
    }

    private ShardJournalState GetOrCreateShardJournalLocked(string shardId)
    {
        if (!shardedJournals.TryGetValue(shardId, out var shardState))
        {
            shardState = new ShardJournalState();
            shardedJournals[shardId] = shardState;
        }

        return shardState;
    }

    private static void RemoveDocumentOperationsFromShardLocked(ShardJournalState shardState, string documentId, string rawDocId)
    {
        List<string>? emptyReplicas = null;
        foreach (var kvp in shardState.Partitions)
        {
            int removed = kvp.Value.RemoveByDocumentId(documentId, rawDocId, shardState.OperationIds);
            shardState.TotalCount -= removed;
            if (kvp.Value.Count == 0)
            {
                emptyReplicas ??= [];
                emptyReplicas.Add(kvp.Key);
            }
        }

        if (emptyReplicas is not null)
        {
            for (int i = 0; i < emptyReplicas.Count; i++)
            {
                shardState.Partitions.Remove(emptyReplicas[i]);
            }
        }
    }

    private static int SortAndDeduplicateClocks(IEnumerable<long> shardClocks, out long[] sortedClocks)
    {
        if (shardClocks is ICollection<long> { Count: 0 })
        {
            sortedClocks = [];
            return 0;
        }

        if (shardClocks is long[] existingArray)
        {
            if (existingArray.Length == 0)
            {
                sortedClocks = [];
                return 0;
            }

            sortedClocks = (long[])existingArray.Clone();
        }
        else
        {
            sortedClocks = shardClocks.ToArray();
        }

        if (sortedClocks.Length <= 1)
        {
            return sortedClocks.Length;
        }

        Array.Sort(sortedClocks);
        int uniqueCount = 1;
        for (int i = 1; i < sortedClocks.Length; i++)
        {
            if (sortedClocks[i] != sortedClocks[uniqueCount - 1])
            {
                sortedClocks[uniqueCount++] = sortedClocks[i];
            }
        }

        return uniqueCount;
    }

    private void IndexDocumentStorageKeyLocked(string documentId, string storageKey)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return;
        }

        if (!storageKeysByDocumentId.TryGetValue(documentId, out var keySet))
        {
            keySet = new HashSet<string>(StringComparer.Ordinal);
            storageKeysByDocumentId[documentId] = keySet;
        }

        keySet.Add(storageKey);

        var rawDocId = CompositeDocumentKey.ExtractRawDocumentId(documentId);
        if (!string.Equals(rawDocId, documentId, StringComparison.Ordinal))
        {
            if (!storageKeysByDocumentId.TryGetValue(rawDocId, out var rawKeySet))
            {
                rawKeySet = new HashSet<string>(StringComparer.Ordinal);
                storageKeysByDocumentId[rawDocId] = rawKeySet;
            }

            rawKeySet.Add(storageKey);
        }
    }

    private void RemoveDocumentStorageKeyLocked(string documentId, string rawDocId, string storageKey)
    {
        if (storageKeysByDocumentId.TryGetValue(documentId, out var keySet))
        {
            keySet.Remove(storageKey);
            if (keySet.Count == 0)
            {
                storageKeysByDocumentId.Remove(documentId);
            }
        }

        if (!string.Equals(rawDocId, documentId, StringComparison.Ordinal) &&
            storageKeysByDocumentId.TryGetValue(rawDocId, out var rawKeySet))
        {
            rawKeySet.Remove(storageKey);
            if (rawKeySet.Count == 0)
            {
                storageKeysByDocumentId.Remove(rawDocId);
            }
        }
    }

    private bool TryGetStoredDocumentFromAnyShardLocked(string documentId, out byte[]? bytes)
    {
        if (storageKeysByDocumentId.TryGetValue(documentId, out var keySet))
        {
            foreach (var storageKey in keySet)
            {
                if (serializedDocuments.TryGetValue(storageKey, out bytes))
                {
                    return true;
                }
            }
        }

        bytes = null;
        return false;
    }

    private sealed class ShardJournalState
    {
        public Dictionary<string, ReplicaJournalPartition> Partitions { get; } = new(StringComparer.Ordinal);

        public HashSet<Guid> OperationIds { get; } = new();

        public long TotalCount { get; set; }

        public ReplicaJournalPartition GetOrCreatePartition(string originReplicaId)
        {
            if (!Partitions.TryGetValue(originReplicaId, out var partition))
            {
                partition = new ReplicaJournalPartition();
                Partitions[originReplicaId] = partition;
            }

            return partition;
        }
    }

    private sealed class ReplicaJournalPartition
    {
        private const int InitialCapacity = 16;
        private const int MaxRetainedSparseCapacity = 64;

        private JournaledOperation[] buffer = new JournaledOperation[InitialCapacity];
        private int head;
        private int count;

        public int Count => count;

        public long MinClock => buffer[head].Operation.ShardClock;

        public long MaxClock => buffer[(int)(((uint)head + (uint)(count - 1)) & (uint)(buffer.Length - 1))].Operation.ShardClock;

        public void Add(in JournaledOperation item)
        {
            if (count == buffer.Length)
            {
                CopyToNewBuffer(checked(buffer.Length << 1));
            }

            uint mask = (uint)(buffer.Length - 1);
            long incomingClock = item.Operation.ShardClock;
            if (count == 0 || incomingClock >= MaxClock)
            {
                buffer[(int)(((uint)head + (uint)count) & mask)] = item;
                count++;
                return;
            }

            int insertIndex = UpperBound(incomingClock);
            if (insertIndex <= (count >> 1))
            {
                head = (int)(((uint)head - 1u) & mask);
                uint h = (uint)head;
                for (int i = 0; i < insertIndex; i++)
                {
                    uint dst = (h + (uint)i) & mask;
                    uint src = (dst + 1u) & mask;
                    buffer[(int)dst] = buffer[(int)src];
                }
            }
            else
            {
                uint h = (uint)head;
                for (int i = count; i > insertIndex; i--)
                {
                    uint dst = (h + (uint)i) & mask;
                    uint src = (dst - 1u) & mask;
                    buffer[(int)dst] = buffer[(int)src];
                }
            }

            buffer[(int)(((uint)head + (uint)insertIndex) & mask)] = item;
            count++;
        }

        public JournaledOperation[] CopyRange(long minShardClockExclusive, long maxShardClockInclusive)
        {
            if (count == 0 ||
                maxShardClockInclusive <= minShardClockExclusive ||
                minShardClockExclusive >= MaxClock ||
                maxShardClockInclusive < MinClock)
            {
                return [];
            }

            int start = minShardClockExclusive < MinClock ? 0 : UpperBound(minShardClockExclusive);
            int end = maxShardClockInclusive >= MaxClock ? count : UpperBound(maxShardClockInclusive);
            int length = end - start;
            if (length <= 0)
            {
                return [];
            }

            var result = new JournaledOperation[length];
            uint mask = (uint)(buffer.Length - 1);
            int physicalStart = (int)(((uint)head + (uint)start) & mask);
            int firstSegment = Math.Min(length, buffer.Length - physicalStart);
            Array.Copy(buffer, physicalStart, result, 0, firstSegment);
            int secondSegment = length - firstSegment;
            if (secondSegment > 0)
            {
                Array.Copy(buffer, 0, result, firstSegment, secondSegment);
            }

            return result;
        }

        public List<JournaledOperation>? CopyByDots(ReadOnlySpan<long> sortedUniqueClocks)
        {
            if (count == 0 ||
                sortedUniqueClocks.IsEmpty ||
                sortedUniqueClocks[^1] < MinClock ||
                sortedUniqueClocks[0] > MaxClock)
            {
                return null;
            }

            List<JournaledOperation>? results = null;
            uint mask = (uint)(buffer.Length - 1);
            uint h = (uint)head;
            long maxClock = MaxClock;
            int searchFrom = 0;

            for (int c = 0; c < sortedUniqueClocks.Length && searchFrom < count; c++)
            {
                long targetClock = sortedUniqueClocks[c];
                if (targetClock > maxClock)
                {
                    break;
                }

                long currentFloorClock = buffer[(int)((h + (uint)searchFrom) & mask)].Operation.ShardClock;
                if (targetClock < currentFloorClock)
                {
                    continue;
                }

                int idx = targetClock == currentFloorClock ? searchFrom : LowerBound(targetClock, searchFrom);
                while (idx < count)
                {
                    var candidate = buffer[(int)((h + (uint)idx) & mask)];
                    if (candidate.Operation.ShardClock != targetClock)
                    {
                        break;
                    }

                    results ??= new List<JournaledOperation>(Math.Min(count, sortedUniqueClocks.Length));
                    results.Add(candidate);
                    idx++;
                }

                searchFrom = idx;
            }

            return results;
        }

        public int TrimUpTo(long maxClockInclusive, HashSet<Guid> shardOpIds)
        {
            if (count == 0 || maxClockInclusive < MinClock)
            {
                return 0;
            }

            int trimCount = maxClockInclusive >= MaxClock ? count : UpperBound(maxClockInclusive);
            if (trimCount <= 0)
            {
                return 0;
            }

            uint mask = (uint)(buffer.Length - 1);
            uint h = (uint)head;
            for (int i = 0; i < trimCount; i++)
            {
                int idx = (int)((h + (uint)i) & mask);
                shardOpIds.Remove(buffer[idx].Operation.Id);
                buffer[idx] = default;
            }

            count -= trimCount;
            if (count == 0)
            {
                head = 0;
                if (buffer.Length > MaxRetainedSparseCapacity)
                {
                    buffer = new JournaledOperation[InitialCapacity];
                }
            }
            else
            {
                head = (int)((h + (uint)trimCount) & mask);
                MaybeShrink();
            }

            return trimCount;
        }

        public int RemoveByDocumentId(string documentId, string rawDocId, HashSet<Guid> shardOpIds)
        {
            if (count == 0)
            {
                return 0;
            }

            uint mask = (uint)(buffer.Length - 1);
            uint h = (uint)head;
            int write = 0;
            int removed = 0;

            for (int read = 0; read < count; read++)
            {
                int readIdx = (int)((h + (uint)read) & mask);
                var op = buffer[readIdx];
                var opDocId = op.DocumentId?.ToString();
                bool match = string.Equals(opDocId, documentId, StringComparison.Ordinal) ||
                             string.Equals(opDocId, rawDocId, StringComparison.Ordinal);

                if (match)
                {
                    shardOpIds.Remove(op.Operation.Id);
                    removed++;
                }
                else
                {
                    if (write != read)
                    {
                        buffer[(int)((h + (uint)write) & mask)] = op;
                    }

                    write++;
                }
            }

            if (removed > 0)
            {
                for (int clear = write; clear < count; clear++)
                {
                    buffer[(int)((h + (uint)clear) & mask)] = default;
                }

                count = write;
                if (count == 0)
                {
                    head = 0;
                    if (buffer.Length > MaxRetainedSparseCapacity)
                    {
                        buffer = new JournaledOperation[InitialCapacity];
                    }
                }
                else
                {
                    MaybeShrink();
                }
            }

            return removed;
        }

        public void CopyAllTo(List<JournaledOperation> destination)
        {
            if (count == 0)
            {
                return;
            }

            uint mask = (uint)(buffer.Length - 1);
            uint h = (uint)head;
            for (int i = 0; i < count; i++)
            {
                destination.Add(buffer[(int)((h + (uint)i) & mask)]);
            }
        }

        private int UpperBound(long clock)
        {
            int lo = 0;
            int hi = count;
            uint mask = (uint)(buffer.Length - 1);
            uint h = (uint)head;
            while (lo < hi)
            {
                int mid = lo + ((hi - lo) >> 1);
                if (buffer[(int)((h + (uint)mid) & mask)].Operation.ShardClock <= clock)
                {
                    lo = mid + 1;
                }
                else
                {
                    hi = mid;
                }
            }

            return lo;
        }

        private int LowerBound(long clock, int startIndex)
        {
            int lo = startIndex;
            int hi = count;
            uint mask = (uint)(buffer.Length - 1);
            uint h = (uint)head;
            while (lo < hi)
            {
                int mid = lo + ((hi - lo) >> 1);
                if (buffer[(int)((h + (uint)mid) & mask)].Operation.ShardClock < clock)
                {
                    lo = mid + 1;
                }
                else
                {
                    hi = mid;
                }
            }

            return lo;
        }

        private void MaybeShrink()
        {
            if (buffer.Length <= MaxRetainedSparseCapacity || count > (buffer.Length >> 2))
            {
                return;
            }

            int targetCapacity = InitialCapacity;
            int minNeeded = Math.Max(InitialCapacity, count << 1);
            while (targetCapacity < minNeeded)
            {
                targetCapacity <<= 1;
            }

            if (targetCapacity < buffer.Length)
            {
                CopyToNewBuffer(targetCapacity);
            }
        }

        private void CopyToNewBuffer(int newCapacity)
        {
            var newBuffer = new JournaledOperation[newCapacity];
            if (count > 0)
            {
                int firstSegment = Math.Min(count, buffer.Length - head);
                Array.Copy(buffer, head, newBuffer, 0, firstSegment);
                int secondSegment = count - firstSegment;
                if (secondSegment > 0)
                {
                    Array.Copy(buffer, 0, newBuffer, firstSegment, secondSegment);
                }
            }

            buffer = newBuffer;
            head = 0;
        }
    }
}