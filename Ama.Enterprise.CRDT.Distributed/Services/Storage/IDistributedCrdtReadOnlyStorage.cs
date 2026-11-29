namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Defines a read-only storage contract for distributed CRDT state, version vectors, cluster tracking, and operation journals.
/// Used by primary storage implementations and optional read-only seed databases to hydrate new nodes during startup.
/// </summary>
/// <example>
/// <code>
/// public sealed class ReadOnlySeedCrdtStorage : IDistributedCrdtReadOnlyStorage
/// {
///     public Task&lt;ShardVersionVectorMap?&gt; LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
///         =&gt; LoadFromSeedDatabaseAsync&lt;ShardVersionVectorMap&gt;(cancellationToken);
///
///     public Task&lt;ClusterStateSnapshotDto?&gt; LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
///         =&gt; LoadFromSeedDatabaseAsync&lt;ClusterStateSnapshotDto&gt;(cancellationToken);
///
///     public Task&lt;CrdtDocument&lt;TState&gt;?&gt; LoadDocumentAsync&lt;TState&gt;(string shardId, string documentId, CancellationToken cancellationToken = default)
///         where TState : class, new()
///         =&gt; LoadDocumentFromSeedDatabaseAsync&lt;TState&gt;(shardId, documentId, cancellationToken);
///
///     public IAsyncEnumerable&lt;JournaledOperation&gt; GetAllJournaledOperationsAsync(CancellationToken cancellationToken = default)
///         =&gt; ReadAllSeedJournalOperationsAsync(cancellationToken);
/// }
/// </code>
/// </example>
public interface IDistributedCrdtReadOnlyStorage
{
    /// <summary>
    /// Loads the globally tracked version vector representing the entire replica context state, partitioned by shards.
    /// </summary>
    /// <param name="replicaId">The active node replica ID.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The stored <see cref="ShardVersionVectorMap"/>, or <see langword="null"/> if it does not exist.</returns>
    /// <example>
    /// <code>
    /// ShardVersionVectorMap? dvvMap = await readOnlyStorage.LoadShardVersionVectorMapAsync("replica-1", cancellationToken);
    /// </code>
    /// </example>
    Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Loads the overarching cluster state topology matrix to prevent split-brain restart node amnesia.
    /// </summary>
    /// <param name="replicaId">The local node active replica identifier.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The stored <see cref="ClusterStateSnapshotDto"/>, or <see langword="null"/> if it does not exist.</returns>
    /// <example>
    /// <code>
    /// ClusterStateSnapshotDto? clusterState = await readOnlyStorage.LoadClusterStateAsync("replica-1", cancellationToken);
    /// </code>
    /// </example>
    Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Loads the stored CRDT document state including its Dotted Version Vectors and metadata.
    /// </summary>
    /// <typeparam name="TState">The application state bounded by the document.</typeparam>
    /// <param name="shardId">The shard identifier isolating document bounds.</param>
    /// <param name="documentId">The globally unique identifier for this document.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The stored document, or <see langword="null"/> if no previous state exists.</returns>
    /// <example>
    /// <code>
    /// CrdtDocument&lt;MyState&gt;? doc = await readOnlyStorage.LoadDocumentAsync&lt;MyState&gt;("shard-0", "doc-1", cancellationToken);
    /// </code>
    /// </example>
    Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Attempts to load a stored CRDT document state regardless of its persisted shard identifier.
    /// Used as a fallback when a product's <see cref="Ama.CRDT.Services.Providers.IShardIdProvider"/> implementation changes across deployments.
    /// </summary>
    /// <typeparam name="TState">The application state bounded by the document.</typeparam>
    /// <param name="documentId">The globally unique identifier for this document.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The stored document, or <see langword="null"/> if no previous state exists under any shard.</returns>
    /// <example>
    /// <code>
    /// CrdtDocument&lt;MyState&gt;? doc = await readOnlyStorage.LoadDocumentFromAnyShardAsync&lt;MyState&gt;("doc-1", cancellationToken);
    /// </code>
    /// </example>
    Task<CrdtDocument<TState>?> LoadDocumentFromAnyShardAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        return Task.FromResult<CrdtDocument<TState>?>(null);
    }

    /// <summary>
    /// Loads the raw serialized CRDT document snapshot bytes directly from storage without deserializing into a <see cref="CrdtDocument{TState}"/>.
    /// </summary>
    /// <param name="shardId">The shard identifier isolating document bounds.</param>
    /// <param name="documentId">The globally unique identifier for this document.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The stored serialized document bytes, or <see langword="null"/> if no previous state exists.</returns>
    /// <example>
    /// <code>
    /// byte[]? rawBytes = await readOnlyStorage.LoadSerializedDocumentAsync("shard-0", "doc-123", cancellationToken);
    /// </code>
    /// </example>
    Task<byte[]?> LoadSerializedDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
    {
        return Task.FromResult<byte[]?>(null);
    }

    /// <summary>
    /// Attempts to load the raw serialized CRDT document snapshot bytes regardless of its persisted shard identifier.
    /// </summary>
    /// <param name="documentId">The globally unique identifier for this document.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The stored serialized document bytes, or <see langword="null"/> if no previous state exists under any shard.</returns>
    /// <example>
    /// <code>
    /// byte[]? rawBytes = await readOnlyStorage.LoadSerializedDocumentFromAnyShardAsync("doc-123", cancellationToken);
    /// </code>
    /// </example>
    Task<byte[]?> LoadSerializedDocumentFromAnyShardAsync(string documentId, CancellationToken cancellationToken = default)
    {
        return Task.FromResult<byte[]?>(null);
    }

    /// <summary>
    /// Attempts to load an orphaned document state from previous replica identities.
    /// Used as a fallback during initialization to prevent state loss when dynamic node scaling occurs.
    /// </summary>
    /// <typeparam name="TState">The application state bounded by the document.</typeparam>
    /// <param name="shardId">The shard identifier isolating document bounds.</param>
    /// <param name="documentId">The globally unique identifier for this document.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The bootstrapped orphaned document, or <see langword="null"/> if no orphaned state exists.</returns>
    /// <example>
    /// <code>
    /// CrdtDocument&lt;MyState&gt;? orphaned = await readOnlyStorage.LoadOrphanedDocumentAsync&lt;MyState&gt;("shard-0", "doc-123", cancellationToken);
    /// </code>
    /// </example>
    Task<CrdtDocument<TState>?> LoadOrphanedDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        return Task.FromResult<CrdtDocument<TState>?>(null);
    }

    /// <summary>
    /// Retrieves all currently persisted operations from the journal.
    /// Used during initialization to replay uncheckpointed operations protecting against data loss.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An asynchronous stream of all journaled operations.</returns>
    /// <example>
    /// <code>
    /// await foreach (var op in readOnlyStorage.GetAllJournaledOperationsAsync(cancellationToken))
    /// {
    ///     // Replay operation
    /// }
    /// </code>
    /// </example>
    IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync(CancellationToken cancellationToken = default);
}