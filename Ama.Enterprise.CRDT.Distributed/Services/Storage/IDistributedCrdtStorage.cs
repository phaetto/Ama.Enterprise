namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Journaling;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Defines unified persistence and operation journaling for distributed CRDT documents, shard version vectors, and cluster state.
/// </summary>
/// <example>
/// <code>
/// await storage.SaveDocumentAsync("shard-0", "orders:doc-1", document, cancellationToken);
/// await storage.SaveShardVersionVectorMapAsync(replicaId, shardVersionVectors, cancellationToken);
/// var count = await storage.GetJournalCountAsync("shard-0", cancellationToken);
/// </code>
/// </example>
public interface IDistributedCrdtStorage : IDistributedCrdtReadOnlyStorage, ICrdtOperationJournal
{
    /// <summary>
    /// Gets an optional read-only seed storage provider used to hydrate this node during startup
    /// when the primary local storage is empty.
    /// </summary>
    /// <example>
    /// <code>
    /// if (storage.SeedStorage is not null)
    /// {
    ///     var seedDvv = await storage.SeedStorage.LoadShardVersionVectorMapAsync(replicaId, cancellationToken);
    /// }
    /// </code>
    /// </example>
    IDistributedCrdtReadOnlyStorage? SeedStorage => null;

    /// <summary>
    /// Saves the replica's per-shard version vector map.
    /// </summary>
    /// <param name="replicaId">The local replica identifier.</param>
    /// <param name="shardVersionVectorMap">The shard version vector map to persist.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous save operation.</returns>
    Task SaveShardVersionVectorMapAsync(string replicaId, ShardVersionVectorMap shardVersionVectorMap, CancellationToken cancellationToken = default);

    /// <summary>
    /// Saves the tracked cluster peer state and tombstoned replica snapshot for the local replica.
    /// </summary>
    /// <param name="replicaId">The local replica identifier.</param>
    /// <param name="state">The cluster state snapshot to persist.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous save operation.</returns>
    Task SaveClusterStateAsync(string replicaId, ClusterStateSnapshotDto state, CancellationToken cancellationToken = default);

    /// <summary>
    /// Saves a CRDT document snapshot and its causal metadata.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="shardId">The shard identifier that owns the document.</param>
    /// <param name="documentId">The document identifier or composite registry key.</param>
    /// <param name="document">The CRDT document to persist.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous save operation.</returns>
    Task SaveDocumentAsync<TState>(string shardId, string documentId, CrdtDocument<TState> document, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Saves a pre-serialized CRDT document snapshot directly to storage.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="shardId">The shard identifier that owns the document.</param>
    /// <param name="documentId">The document identifier or composite registry key.</param>
    /// <param name="serializedDocument">The pre-serialized document payload bytes.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous save operation.</returns>
    Task SaveSerializedDocumentAsync<TState>(string shardId, string documentId, byte[] serializedDocument, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Saves a batch of pre-serialized CRDT document snapshots in a single operation or transaction when supported.
    /// </summary>
    /// <param name="checkpoints">The serialized document checkpoints to persist.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous batch save operation.</returns>
    /// <example>
    /// <code>
    /// await storage.SaveSerializedDocumentBatchAsync(checkpoints, cancellationToken);
    /// </code>
    /// </example>
    async Task SaveSerializedDocumentBatchAsync(IReadOnlyList<SerializedDocumentCheckpointDto> checkpoints, CancellationToken cancellationToken = default)
    {
        if (checkpoints == null || checkpoints.Count == 0)
        {
            return;
        }

        for (int i = 0; i < checkpoints.Count; i++)
        {
            var item = checkpoints[i];
            await SaveSerializedDocumentAsync<object>(item.ShardId, item.DocumentId, item.SerializedDocument, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Permanently deletes a stored document snapshot and its associated journal entries.
    /// </summary>
    /// <param name="shardId">The shard identifier that owns the document.</param>
    /// <param name="documentId">The document identifier to delete.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous delete operation.</returns>
    Task DeleteDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets the total number of journaled operations stored for a shard.
    /// </summary>
    /// <param name="shardId">The shard identifier.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The number of journaled operations stored for the shard.</returns>
    Task<long> GetJournalCountAsync(string shardId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Trims obsolete journaled operations for a shard up to the provided minimum version vector.
    /// </summary>
    /// <param name="shardId">The shard identifier.</param>
    /// <param name="globalMinimumVersionVector">The per-replica clock bounds safe to remove from the journal.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous trim operation.</returns>
    Task TrimAsync(string shardId, IReadOnlyDictionary<string, long> globalMinimumVersionVector, CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends a batch of journaled operations across one or more documents and shards.
    /// </summary>
    /// <param name="operations">The journaled operations to persist.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous batch append operation.</returns>
    Task AppendBatchAsync(IReadOnlyList<JournaledOperation> operations, CancellationToken cancellationToken = default);
}