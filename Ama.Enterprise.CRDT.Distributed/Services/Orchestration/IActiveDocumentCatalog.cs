namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Manages the in-memory catalog of active local CRDT documents, the system registry reference,
/// document-to-shard identifier caching, and canonical system registry entry lookups for a CRDT scope.
/// </summary>
/// <example>
/// <code>
/// var localDoc = catalog.TryGetLocalDocument&lt;FleetState&gt;("fleet-1");
/// if (localDoc is not null)
/// {
///     var state = localDoc.ReadData();
/// }
/// </code>
/// </example>
public interface IActiveDocumentCatalog : IDisposable
{
    /// <summary>
    /// Gets the initialized system registry CRDT document for this scope, or <see langword="null"/> if not yet initialized.
    /// </summary>
    IDistributedCrdtDocument<CrdtRegistryState>? Registry { get; }

    /// <summary>
    /// Gets the thread-safe dictionary of currently active local CRDT documents keyed by composite key (<c>typeAlias:documentId</c>).
    /// </summary>
    ConcurrentDictionary<string, IDistributedCrdtDocument> ActiveDocuments { get; }

    /// <summary>
    /// Gets the thread-safe cache mapping composite document keys to resolved shard identifiers.
    /// </summary>
    ConcurrentDictionary<string, string> ShardIdCache { get; }

    /// <summary>
    /// Gets the secondary O(1) <c>ShardId -&gt; CompositeKeys</c> catalog index for this scope.
    /// </summary>
    IShardCatalogIndex ShardCatalogIndex { get; }

    /// <summary>
    /// Gets the total number of active local CRDT documents including the system registry document.
    /// </summary>
    int ActiveDocumentCount { get; }

    /// <summary>
    /// Assigns the system registry document for this scope, disposing any previous registry instance and caching its shard identifier.
    /// </summary>
    /// <param name="registryDocument">The initialized or newly constructed system registry document.</param>
    /// <example>
    /// <code>
    /// catalog.SetRegistry(registryDoc);
    /// </code>
    /// </example>
    void SetRegistry(IDistributedCrdtDocument<CrdtRegistryState> registryDocument);

    /// <summary>
    /// Materializes a snapshot list of all active local CRDT documents including the system registry document.
    /// </summary>
    /// <returns>A read-only list of active documents.</returns>
    /// <example>
    /// <code>
    /// var docs = catalog.GetActiveDocuments();
    /// </code>
    /// </example>
    IReadOnlyList<IDistributedCrdtDocument> GetActiveDocuments();

    /// <summary>
    /// Enumerates active local CRDT documents without allocating an intermediate list.
    /// </summary>
    /// <param name="includeRegistry">When <see langword="true"/>, yields the system registry document first.</param>
    /// <returns>An enumerable sequence of active local documents.</returns>
    /// <example>
    /// <code>
    /// foreach (var doc in catalog.EnumerateActiveDocuments(includeRegistry: false))
    /// {
    ///     await doc.FlushAsync(cancellationToken);
    /// }
    /// </code>
    /// </example>
    IEnumerable<IDistributedCrdtDocument> EnumerateActiveDocuments(bool includeRegistry = true);

    /// <summary>
    /// Determines in O(1) time whether the specified composite key is currently loaded in active local memory.
    /// </summary>
    /// <param name="compositeKey">The composite registry key (<c>typeAlias:documentId</c>).</param>
    /// <returns><see langword="true"/> if the key is active locally; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// bool isLoaded = catalog.HasActiveDocumentKey("fleet:fleet-1");
    /// </code>
    /// </example>
    bool HasActiveDocumentKey(string compositeKey);

    /// <summary>
    /// Attempts to retrieve a strongly-typed active local CRDT document by its document identifier.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="documentId">The document identifier.</param>
    /// <returns>The active typed document if loaded locally; otherwise, <see langword="null"/>.</returns>
    /// <example>
    /// <code>
    /// var doc = catalog.TryGetLocalDocument&lt;TaskListState&gt;("tasks-1");
    /// </code>
    /// </example>
    IDistributedCrdtDocument<TState>? TryGetLocalDocument<TState>(string documentId) where TState : class, new();

    /// <summary>
    /// Fast-path lookup for a locally loaded document using a pre-resolved type alias and pooled document identifier.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="resolvedTypeAlias">The optional pre-resolved primary type alias.</param>
    /// <returns>The active typed document if loaded locally; otherwise, <see langword="null"/>.</returns>
    /// <example>
    /// <code>
    /// var doc = catalog.TryGetLocalDocumentFast&lt;TaskListState&gt;("tasks-1", "task-list");
    /// </code>
    /// </example>
    IDistributedCrdtDocument<TState>? TryGetLocalDocumentFast<TState>(string documentId, string? resolvedTypeAlias) where TState : class, new();

    /// <summary>
    /// Attempts an O(1) lookup of an active or currently demoting in-memory document without promoting from storage.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <returns>The active or in-flight demoting document if present; otherwise, <see langword="null"/>.</returns>
    /// <example>
    /// <code>
    /// var doc = catalog.TryGetActiveOrDemotingDocument("fleet-1", "fleet");
    /// </code>
    /// </example>
    IDistributedCrdtDocument? TryGetActiveOrDemotingDocument(string documentId, string? typeAlias);

    /// <summary>
    /// Looks up a canonical entry in the system registry for the given document identifier and optional type alias.
    /// </summary>
    /// <param name="documentId">The document identifier or composite key.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <param name="entry">When this method returns <see langword="true"/>, contains the matching registry entry.</param>
    /// <returns><see langword="true"/> if a matching registry entry was found; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (catalog.TryFindRegistryEntry("fleet-1", "fleet", out var entry) &amp;&amp; !entry!.IsDeleted)
    /// {
    ///     // Entry exists and is active in the cluster catalog.
    /// }
    /// </code>
    /// </example>
    bool TryFindRegistryEntry(string documentId, string? typeAlias, out CrdtRegistryEntry? entry);

    /// <summary>
    /// Resolves the canonical registered type alias for a document candidate while checking for tombstones in the system registry.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="requestedTypeAlias">The caller-supplied type alias, or <see langword="null"/> to infer from the registry.</param>
    /// <param name="isTombstoned">Set to <see langword="true"/> when the matching registry entry is marked deleted.</param>
    /// <returns>The pooled canonical type alias if resolvable and not tombstoned; otherwise, <see langword="null"/>.</returns>
    /// <example>
    /// <code>
    /// var alias = catalog.ResolvePromotableTypeAlias("doc-1", null, out bool tombstoned);
    /// </code>
    /// </example>
    string? ResolvePromotableTypeAlias(string documentId, string? requestedTypeAlias, out bool isTombstoned);

    /// <summary>
    /// Determines whether a non-deleted document with the specified type and identifier exists in the system registry or active memory.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="documentId">The document identifier.</param>
    /// <returns><see langword="true"/> if the document exists and is not tombstoned; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// bool exists = catalog.DocumentExists&lt;FleetState&gt;("fleet-1");
    /// </code>
    /// </example>
    bool DocumentExists<TState>(string documentId) where TState : class, new();

    /// <summary>
    /// Determines whether a non-deleted document with the specified identifier and optional type alias exists in the system registry or active memory.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <returns><see langword="true"/> if the document exists and is not tombstoned; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// bool exists = catalog.DocumentExists("fleet-1", "fleet");
    /// </code>
    /// </example>
    bool DocumentExists(string documentId, string? typeAlias = null);

    /// <summary>
    /// Attempts to resolve and cache the shard identifier for a document by its identifier and optional type alias.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <returns>The resolved shard identifier, or <see langword="null"/> if unknown or tombstoned.</returns>
    /// <example>
    /// <code>
    /// var shardId = catalog.TryGetShardId("fleet-1", "fleet");
    /// </code>
    /// </example>
    string? TryGetShardId(string documentId, string? typeAlias = null);

    /// <summary>
    /// Resolves and caches the shard identifier for a strongly-typed document.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="documentId">The document identifier.</param>
    /// <returns>The non-null pooled shard identifier.</returns>
    /// <example>
    /// <code>
    /// string shardId = catalog.GetShardId&lt;FleetState&gt;("fleet-1");
    /// </code>
    /// </example>
    string GetShardId<TState>(string documentId) where TState : class, new();

    /// <summary>
    /// Gets the cached shard identifier for a composite key or computes and caches it using the supplied document factory.
    /// </summary>
    /// <param name="compositeKey">The composite registry key (<c>typeAlias:documentId</c>).</param>
    /// <param name="documentId">The raw document identifier.</param>
    /// <param name="factory">The document factory for computing the shard identifier on cache miss.</param>
    /// <returns>The pooled shard identifier.</returns>
    /// <example>
    /// <code>
    /// string shardId = catalog.GetOrAddCachedShardId("fleet:fleet-1", "fleet-1", factory);
    /// </code>
    /// </example>
    string GetOrAddCachedShardId(string compositeKey, string documentId, IDocumentFactory factory);

    /// <summary>
    /// Resolves the registered <see cref="IDocumentFactory"/> for the given document type alias.
    /// </summary>
    /// <param name="typeAlias">The document type alias.</param>
    /// <returns>The matching factory if registered; otherwise, <see langword="null"/>.</returns>
    /// <example>
    /// <code>
    /// var factory = catalog.ResolveDocumentFactory("fleet");
    /// </code>
    /// </example>
    IDocumentFactory? ResolveDocumentFactory(string typeAlias);

    /// <summary>
    /// Resolves the primary registered type alias for <typeparamref name="TState"/>.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <returns>The primary type alias if registered; otherwise, <see langword="null"/>.</returns>
    /// <example>
    /// <code>
    /// string? alias = catalog.GetTypeAlias&lt;FleetState&gt;();
    /// </code>
    /// </example>
    string? GetTypeAlias<TState>();

    /// <summary>
    /// Removes shard identifier cache entries and secondary shard catalog index entries for a deleted document.
    /// </summary>
    /// <param name="documentId">The raw document identifier.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <param name="registryKey">The optional raw map key from the system registry.</param>
    /// <example>
    /// <code>
    /// catalog.RemoveDocumentTracking("fleet-1", "fleet", "fleet:fleet-1");
    /// </code>
    /// </example>
    void RemoveDocumentTracking(string documentId, string? typeAlias, string? registryKey = null);

    /// <summary>
    /// Disposes the system registry and all active local documents, and clears all catalog caches and secondary indexes.
    /// </summary>
    /// <example>
    /// <code>
    /// catalog.ClearAndDisposeAll();
    /// </code>
    /// </example>
    void ClearAndDisposeAll();
}