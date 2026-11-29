namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Decorates a primary <see cref="IDistributedCrdtStorage"/> instance with a read-only <see cref="IDistributedCrdtReadOnlyStorage"/>
/// seed provider so that cold-booting nodes can hydrate their initial state from a local or remote seed database while
/// directing all writes and checkpoints strictly to the primary storage.
/// </summary>
public sealed class SeedFallbackDistributedCrdtStorageDecorator : IDistributedCrdtStorage, IAsyncDisposable, IDisposable
{
    private readonly IDistributedCrdtStorage primaryStorage;
    private readonly IDistributedCrdtReadOnlyStorage seedStorage;

    /// <summary>
    /// Initializes a new instance of the <see cref="SeedFallbackDistributedCrdtStorageDecorator"/> class.
    /// </summary>
    /// <param name="primaryStorage">The primary read/write storage provider for this replica.</param>
    /// <param name="seedStorage">The read-only seed storage provider used for initial hydration when the primary storage is empty.</param>
    public SeedFallbackDistributedCrdtStorageDecorator(
        IDistributedCrdtStorage primaryStorage,
        IDistributedCrdtReadOnlyStorage seedStorage)
    {
        this.primaryStorage = primaryStorage ?? throw new ArgumentNullException(nameof(primaryStorage));
        this.seedStorage = seedStorage ?? throw new ArgumentNullException(nameof(seedStorage));
    }

    /// <summary>
    /// Gets the underlying primary read/write storage wrapped by this decorator.
    /// </summary>
    public IDistributedCrdtStorage PrimaryStorage => this.primaryStorage;

    /// <inheritdoc />
    public IDistributedCrdtReadOnlyStorage? SeedStorage => this.seedStorage;

    /// <inheritdoc />
    public Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
        => this.primaryStorage.LoadShardVersionVectorMapAsync(replicaId, cancellationToken);

    /// <inheritdoc />
    public Task SaveShardVersionVectorMapAsync(string replicaId, ShardVersionVectorMap shardVersionVectorMap, CancellationToken cancellationToken = default)
        => this.primaryStorage.SaveShardVersionVectorMapAsync(replicaId, shardVersionVectorMap, cancellationToken);

    /// <inheritdoc />
    public Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
        => this.primaryStorage.LoadClusterStateAsync(replicaId, cancellationToken);

    /// <inheritdoc />
    public Task SaveClusterStateAsync(string replicaId, ClusterStateSnapshotDto state, CancellationToken cancellationToken = default)
        => this.primaryStorage.SaveClusterStateAsync(replicaId, state, cancellationToken);

    /// <inheritdoc />
    public Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
        => this.primaryStorage.LoadDocumentAsync<TState>(shardId, documentId, cancellationToken);

    /// <inheritdoc />
    public Task<CrdtDocument<TState>?> LoadDocumentFromAnyShardAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
        => this.primaryStorage.LoadDocumentFromAnyShardAsync<TState>(documentId, cancellationToken);

    /// <inheritdoc />
    public Task<byte[]?> LoadSerializedDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
        => this.primaryStorage.LoadSerializedDocumentAsync(shardId, documentId, cancellationToken);

    /// <inheritdoc />
    public Task<byte[]?> LoadSerializedDocumentFromAnyShardAsync(string documentId, CancellationToken cancellationToken = default)
        => this.primaryStorage.LoadSerializedDocumentFromAnyShardAsync(documentId, cancellationToken);

    /// <inheritdoc />
    public Task<CrdtDocument<TState>?> LoadOrphanedDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
        => this.primaryStorage.LoadOrphanedDocumentAsync<TState>(shardId, documentId, cancellationToken);

    /// <inheritdoc />
    public Task SaveDocumentAsync<TState>(string shardId, string documentId, CrdtDocument<TState> document, CancellationToken cancellationToken = default) where TState : class, new()
        => this.primaryStorage.SaveDocumentAsync(shardId, documentId, document, cancellationToken);

    /// <inheritdoc />
    public Task SaveSerializedDocumentAsync<TState>(string shardId, string documentId, byte[] serializedDocument, CancellationToken cancellationToken = default) where TState : class, new()
        => this.primaryStorage.SaveSerializedDocumentAsync<TState>(shardId, documentId, serializedDocument, cancellationToken);

    /// <inheritdoc />
    public Task SaveSerializedDocumentBatchAsync(IReadOnlyList<SerializedDocumentCheckpointDto> checkpoints, CancellationToken cancellationToken = default)
        => this.primaryStorage.SaveSerializedDocumentBatchAsync(checkpoints, cancellationToken);

    /// <inheritdoc />
    public Task DeleteDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
        => this.primaryStorage.DeleteDocumentAsync(shardId, documentId, cancellationToken);

    /// <inheritdoc />
    public void Append(IComparable documentId, IReadOnlyList<CrdtOperation> operations)
        => this.primaryStorage.Append(documentId, operations);

    /// <inheritdoc />
    public Task AppendAsync(IComparable documentId, IReadOnlyList<CrdtOperation> operations, CancellationToken cancellationToken = default)
        => this.primaryStorage.AppendAsync(documentId, operations, cancellationToken);

    /// <inheritdoc />
    public Task AppendBatchAsync(IReadOnlyList<JournaledOperation> operations, CancellationToken cancellationToken = default)
        => this.primaryStorage.AppendBatchAsync(operations, cancellationToken);

    /// <inheritdoc />
    public IAsyncEnumerable<JournaledOperation> GetOperationsByRangeAsync(string shardId, string originReplicaId, long minShardClock, long maxShardClock, CancellationToken cancellationToken = default)
        => this.primaryStorage.GetOperationsByRangeAsync(shardId, originReplicaId, minShardClock, maxShardClock, cancellationToken);

    /// <inheritdoc />
    public IAsyncEnumerable<JournaledOperation> GetOperationsByDotsAsync(string shardId, string originReplicaId, IEnumerable<long> shardClocks, CancellationToken cancellationToken = default)
        => this.primaryStorage.GetOperationsByDotsAsync(shardId, originReplicaId, shardClocks, cancellationToken);

    /// <inheritdoc />
    public IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync(CancellationToken cancellationToken = default)
        => this.primaryStorage.GetAllJournaledOperationsAsync(cancellationToken);

    /// <inheritdoc />
    public Task<long> GetJournalCountAsync(string shardId, CancellationToken cancellationToken = default)
        => this.primaryStorage.GetJournalCountAsync(shardId, cancellationToken);

    /// <inheritdoc />
    public Task TrimAsync(string shardId, IReadOnlyDictionary<string, long> globalMinimumVersionVector, CancellationToken cancellationToken = default)
        => this.primaryStorage.TrimAsync(shardId, globalMinimumVersionVector, cancellationToken);

    /// <inheritdoc />
    public void Dispose()
    {
        if (this.primaryStorage is IDisposable disposablePrimary)
        {
            disposablePrimary.Dispose();
        }

        if (!ReferenceEquals(this.primaryStorage, this.seedStorage) && this.seedStorage is IDisposable disposableSeed)
        {
            disposableSeed.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (this.primaryStorage is IAsyncDisposable asyncDisposablePrimary)
        {
            await asyncDisposablePrimary.DisposeAsync().ConfigureAwait(false);
        }
        else if (this.primaryStorage is IDisposable disposablePrimary)
        {
            disposablePrimary.Dispose();
        }

        if (!ReferenceEquals(this.primaryStorage, this.seedStorage))
        {
            if (this.seedStorage is IAsyncDisposable asyncDisposableSeed)
            {
                await asyncDisposableSeed.DisposeAsync().ConfigureAwait(false);
            }
            else if (this.seedStorage is IDisposable disposableSeed)
            {
                disposableSeed.Dispose();
            }
        }
    }
}