namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Default scoped implementation of <see cref="IActiveDocumentCatalog"/> owning the active document map,
/// shard identifier cache, secondary shard catalog index integration, and canonical registry lookups.
/// </summary>
public sealed class ActiveDocumentCatalog : IActiveDocumentCatalog
{
    private readonly IServiceProvider serviceProvider;
    private readonly IDocumentFactoryRegistry documentFactoryRegistry;
    private readonly IShardCatalogIndex shardCatalogIndex;
    private readonly ICrdtStringPool stringPool;
    private readonly IDocumentDemotionCoordinator? demotionCoordinator;
    private readonly ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> shardIdCache = new(StringComparer.Ordinal);

    private IDistributedCrdtDocument<CrdtRegistryState>? registry;
    private IShardIdProvider? cachedShardIdProvider;
    private ConcurrentDictionary<string, IDocumentFactory?>? fallbackKeyedFactories;
    private int disposed;

    /// <inheritdoc />
    public IDistributedCrdtDocument<CrdtRegistryState>? Registry => Volatile.Read(ref registry);

    /// <inheritdoc />
    public ConcurrentDictionary<string, IDistributedCrdtDocument> ActiveDocuments => activeDocuments;

    /// <inheritdoc />
    public ConcurrentDictionary<string, string> ShardIdCache => shardIdCache;

    /// <inheritdoc />
    public IShardCatalogIndex ShardCatalogIndex => shardCatalogIndex;

    /// <inheritdoc />
    public int ActiveDocumentCount
    {
        get
        {
            _ = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
            return activeDocuments.Count + 1;
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="ActiveDocumentCatalog"/> class.
    /// </summary>
    public ActiveDocumentCatalog(
        IServiceProvider serviceProvider,
        IDocumentFactoryRegistry documentFactoryRegistry,
        IShardCatalogIndex shardCatalogIndex,
        ICrdtStringPool stringPool,
        IDocumentDemotionCoordinator? demotionCoordinator = null,
        IShardIdProvider? shardIdProvider = null)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        this.serviceProvider = SystemRegistryServiceProvider.ResolveOrWrap(serviceProvider);
        this.documentFactoryRegistry = documentFactoryRegistry ?? throw new ArgumentNullException(nameof(documentFactoryRegistry));
        this.shardCatalogIndex = shardCatalogIndex ?? throw new ArgumentNullException(nameof(shardCatalogIndex));
        this.stringPool = stringPool ?? throw new ArgumentNullException(nameof(stringPool));
        this.demotionCoordinator = demotionCoordinator ?? this.serviceProvider.GetService<IDocumentDemotionCoordinator>();

        if (shardIdProvider is not null)
        {
            this.cachedShardIdProvider = shardIdProvider as SystemRegistryShardIdProviderDecorator
                ?? this.serviceProvider.GetService<IShardIdProvider>()
                ?? new SystemRegistryShardIdProviderDecorator(shardIdProvider, this.serviceProvider.GetService<IDocumentIdProvider>());
        }
    }

    /// <inheritdoc />
    public void SetRegistry(IDistributedCrdtDocument<CrdtRegistryState> registryDocument)
    {
        ArgumentNullException.ThrowIfNull(registryDocument);

        var previous = Interlocked.Exchange(ref registry, registryDocument);
        if (previous is not null && !ReferenceEquals(previous, registryDocument) && previous is IDisposable existingDisposable)
        {
            try
            {
                existingDisposable.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        shardIdCache.TryAdd(registryDocument.DocumentId, registryDocument.ShardId);
    }

    /// <inheritdoc />
    public IReadOnlyList<IDistributedCrdtDocument> GetActiveDocuments()
    {
        var currentRegistry = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var docs = new List<IDistributedCrdtDocument>(activeDocuments.Count + 1) { currentRegistry };
        docs.AddRange(activeDocuments.Values);
        return docs;
    }

    /// <inheritdoc />
    public IEnumerable<IDistributedCrdtDocument> EnumerateActiveDocuments(bool includeRegistry = true)
    {
        var currentRegistry = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        if (!includeRegistry)
        {
            return activeDocuments.Values;
        }

        return EnumerateWithRegistry(currentRegistry, activeDocuments.Values);
    }

    /// <inheritdoc />
    public bool HasActiveDocumentKey(string compositeKey) =>
        !string.IsNullOrWhiteSpace(compositeKey) && activeDocuments.ContainsKey(compositeKey);

    /// <inheritdoc />
    public IDistributedCrdtDocument<TState>? TryGetLocalDocument<TState>(string documentId) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return null;
        }

        documentId = stringPool.GetOrAdd(documentId);
        var typeAlias = GetTypeAlias<TState>();
        var fastMatch = TryGetLocalDocumentFast<TState>(documentId, typeAlias);
        if (fastMatch is not null || !string.IsNullOrWhiteSpace(typeAlias))
        {
            return fastMatch;
        }

        foreach (var activeDoc in activeDocuments.Values)
        {
            if (string.Equals(activeDoc.DocumentId, documentId, StringComparison.Ordinal) &&
                activeDoc is IDistributedCrdtDocument<TState> matchedTypedDoc)
            {
                return matchedTypedDoc;
            }
        }

        return null;
    }

    /// <inheritdoc />
    public IDistributedCrdtDocument<TState>? TryGetLocalDocumentFast<TState>(string documentId, string? resolvedTypeAlias) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return null;
        }

        var currentRegistry = Registry;
        if (currentRegistry != null &&
            string.Equals(currentRegistry.DocumentId, documentId, StringComparison.Ordinal) &&
            currentRegistry is IDistributedCrdtDocument<TState> registryTyped)
        {
            return registryTyped;
        }

        if (!string.IsNullOrEmpty(resolvedTypeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(resolvedTypeAlias, documentId);
            if (activeDocuments.TryGetValue(compositeKey, out var docByComposite) &&
                docByComposite is IDistributedCrdtDocument<TState> typedByComposite)
            {
                return typedByComposite;
            }
        }

        if (documentFactoryRegistry.TryGetAllAliases(typeof(TState), out var allAliases) && allAliases.Count > 1)
        {
            for (int i = 0; i < allAliases.Count; i++)
            {
                var candidateAlias = allAliases[i];
                if (string.Equals(candidateAlias, resolvedTypeAlias, StringComparison.Ordinal))
                {
                    continue;
                }

                var candidateKey = CrdtRegistryEntry.GetRegistryKey(candidateAlias, documentId);
                if (activeDocuments.TryGetValue(candidateKey, out var candidateDoc) &&
                    candidateDoc is IDistributedCrdtDocument<TState> typedCandidate)
                {
                    return typedCandidate;
                }
            }
        }

        if (activeDocuments.TryGetValue(documentId, out var doc) && doc is IDistributedCrdtDocument<TState> typedDoc)
        {
            return typedDoc;
        }

        return null;
    }

    /// <inheritdoc />
    public IDistributedCrdtDocument? TryGetActiveOrDemotingDocument(string documentId, string? typeAlias)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return null;
        }

        var currentRegistry = Registry;
        if (currentRegistry != null && string.Equals(currentRegistry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return currentRegistry;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (activeDocuments.TryGetValue(compositeKey, out var activeByComposite))
            {
                return activeByComposite;
            }

            if (demotionCoordinator is not null &&
                demotionCoordinator.TryGetInFlightDemotingDocument(compositeKey, out var demotingByComposite))
            {
                return demotingByComposite;
            }

            if (activeDocuments.TryGetValue(documentId, out var activeByDocId) &&
                string.Equals(activeByDocId.TypeAlias, typeAlias, StringComparison.Ordinal))
            {
                return activeByDocId;
            }

            return null;
        }

        if (activeDocuments.TryGetValue(documentId, out var directDoc))
        {
            return directDoc;
        }

        if (demotionCoordinator is not null &&
            demotionCoordinator.TryGetInFlightDemotingDocument(documentId, out var directDemotingDoc))
        {
            return directDemotingDoc;
        }

        if (TryFindRegistryEntry(documentId, null, out var entry) && entry != null && !entry.IsDeleted)
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
            if (activeDocuments.TryGetValue(compositeKey, out var resolvedActive))
            {
                return resolvedActive;
            }

            if (demotionCoordinator is not null &&
                demotionCoordinator.TryGetInFlightDemotingDocument(compositeKey, out var resolvedDemoting))
            {
                return resolvedDemoting;
            }
        }

        return null;
    }

    /// <inheritdoc />
    public bool TryFindRegistryEntry(string documentId, string? typeAlias, out CrdtRegistryEntry? entry)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            entry = null;
            return false;
        }

        var currentRegistry = Registry;
        if (currentRegistry is null)
        {
            entry = null;
            return false;
        }

        var registryMap = currentRegistry.ReadData().Documents;
        return CrdtRegistryEntry.TryFindEntry(registryMap, documentId, typeAlias, out entry);
    }

    /// <inheritdoc />
    public string? ResolvePromotableTypeAlias(string documentId, string? requestedTypeAlias, out bool isTombstoned)
    {
        isTombstoned = false;
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return null;
        }

        var resolvedAlias = requestedTypeAlias;
        var currentRegistry = Registry;
        if (currentRegistry != null)
        {
            var registryDocuments = currentRegistry.ReadData().Documents;
            if (string.IsNullOrWhiteSpace(resolvedAlias))
            {
                if (CrdtRegistryEntry.TryFindEntry(registryDocuments, documentId, null, out var entry) && entry != null)
                {
                    if (entry.IsDeleted)
                    {
                        isTombstoned = true;
                        return null;
                    }

                    resolvedAlias = entry.TypeAlias;
                }
            }
            else
            {
                var compositeLookupKey = CrdtRegistryEntry.GetRegistryKey(resolvedAlias, documentId);
                if ((registryDocuments.TryGetValue(compositeLookupKey, out var entry) ||
                     (registryDocuments.TryGetValue(documentId, out entry) &&
                      string.Equals(entry?.TypeAlias, resolvedAlias, StringComparison.Ordinal))) &&
                    entry is { IsDeleted: true })
                {
                    isTombstoned = true;
                    return null;
                }

                if (entry == null &&
                    CrdtRegistryEntry.TryFindEntry(registryDocuments, documentId, null, out var fallbackEntry) &&
                    fallbackEntry is { IsDeleted: false })
                {
                    var requestedFactory = ResolveDocumentFactory(resolvedAlias);
                    var actualFactory = ResolveDocumentFactory(fallbackEntry.TypeAlias);
                    if (requestedFactory != null && actualFactory != null && requestedFactory.StateType == actualFactory.StateType)
                    {
                        resolvedAlias = fallbackEntry.TypeAlias;
                    }
                }
            }
        }

        return string.IsNullOrWhiteSpace(resolvedAlias) ? null : stringPool.GetOrAdd(resolvedAlias);
    }

    /// <inheritdoc />
    public bool DocumentExists<TState>(string documentId) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return false;
        }

        var currentRegistry = Registry;
        if (typeof(TState) == typeof(CrdtRegistryState) &&
            currentRegistry != null &&
            string.Equals(currentRegistry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return true;
        }

        return DocumentExists(documentId, GetTypeAlias<TState>());
    }

    /// <inheritdoc />
    public bool DocumentExists(string documentId, string? typeAlias = null)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return false;
        }

        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        var currentRegistry = Registry;
        if (currentRegistry != null && string.Equals(currentRegistry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return string.IsNullOrWhiteSpace(typeAlias) ||
                   string.Equals(typeAlias, currentRegistry.TypeAlias, StringComparison.Ordinal) ||
                   string.Equals(typeAlias, Constants.SystemRegistryDocumentId, StringComparison.Ordinal);
        }

        if (TryFindRegistryEntry(documentId, typeAlias, out var entry) && entry != null)
        {
            return !entry.IsDeleted;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (activeDocuments.ContainsKey(compositeKey))
            {
                return true;
            }

            return activeDocuments.TryGetValue(documentId, out var docById) &&
                   string.Equals(docById.TypeAlias, typeAlias, StringComparison.Ordinal);
        }

        if (activeDocuments.ContainsKey(documentId))
        {
            return true;
        }

        foreach (var doc in activeDocuments.Values)
        {
            if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <inheritdoc />
    public string? TryGetShardId(string documentId, string? typeAlias = null)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return null;
        }

        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        var currentRegistry = Registry;
        if (currentRegistry != null && string.Equals(currentRegistry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return currentRegistry.ShardId;
        }

        var cacheKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (shardIdCache.TryGetValue(cacheKey, out var cachedShardId))
        {
            return cachedShardId;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            if (activeDocuments.TryGetValue(cacheKey, out var typedActiveDoc))
            {
                shardIdCache.TryAdd(cacheKey, typedActiveDoc.ShardId);
                return typedActiveDoc.ShardId;
            }

            if (currentRegistry != null)
            {
                var registryDocuments = currentRegistry.ReadData().Documents;
                if ((registryDocuments.TryGetValue(cacheKey, out var entry) ||
                     (registryDocuments.TryGetValue(documentId, out entry) &&
                      string.Equals(entry?.TypeAlias, typeAlias, StringComparison.Ordinal))) &&
                    entry != null)
                {
                    if (entry.IsDeleted)
                    {
                        return null;
                    }

                    var factory = ResolveDocumentFactory(typeAlias);
                    if (factory != null)
                    {
                        return GetOrAddCachedShardId(cacheKey, documentId, factory);
                    }
                }
            }
        }
        else if (activeDocuments.TryGetValue(documentId, out var activeDoc))
        {
            shardIdCache.TryAdd(cacheKey, activeDoc.ShardId);
            return activeDoc.ShardId;
        }

        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            foreach (var doc in activeDocuments.Values)
            {
                if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal))
                {
                    shardIdCache.TryAdd(cacheKey, doc.ShardId);
                    return doc.ShardId;
                }
            }
        }

        if (currentRegistry != null)
        {
            var registryDocuments = currentRegistry.ReadData().Documents;
            if (!CrdtRegistryEntry.TryFindEntry(registryDocuments, documentId, typeAlias, out var entry) &&
                !string.IsNullOrWhiteSpace(typeAlias))
            {
                var factory = ResolveDocumentFactory(typeAlias);
                if (factory != null)
                {
                    return GetOrAddCachedShardId(cacheKey, documentId, factory);
                }
            }
            else if (entry != null && !entry.IsDeleted)
            {
                var factory = ResolveDocumentFactory(entry.TypeAlias);
                if (factory != null)
                {
                    var entryCompositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                    var resolvedShardId = GetOrAddCachedShardId(entryCompositeKey, entry.DocumentId, factory);
                    shardIdCache.TryAdd(cacheKey, resolvedShardId);
                    return resolvedShardId;
                }
            }
        }

        return null;
    }

    /// <inheritdoc />
    public string GetShardId<TState>(string documentId) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        documentId = stringPool.GetOrAdd(documentId);
        var typeAlias = GetTypeAlias<TState>();
        var cacheKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (shardIdCache.TryGetValue(cacheKey, out var cachedShardId))
        {
            return cachedShardId;
        }

        var activeDoc = TryGetLocalDocumentFast<TState>(documentId, typeAlias);
        if (activeDoc != null)
        {
            shardIdCache.TryAdd(cacheKey, activeDoc.ShardId);
            return activeDoc.ShardId;
        }

        var shardIdProvider = ResolveShardIdProvider();
        var shardId = stringPool.GetOrAdd(shardIdProvider.GetShardId<TState>(documentId) ?? documentId);
        shardIdCache.TryAdd(cacheKey, shardId);
        return shardId;
    }

    /// <inheritdoc />
    public string GetOrAddCachedShardId(string compositeKey, string documentId, IDocumentFactory factory)
    {
        if (string.IsNullOrWhiteSpace(compositeKey))
        {
            throw new ArgumentException("Composite key cannot be null or empty.", nameof(compositeKey));
        }

        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        ArgumentNullException.ThrowIfNull(factory);

        if (shardIdCache.TryGetValue(compositeKey, out var shardId))
        {
            return shardId;
        }

        shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
        shardIdCache.TryAdd(compositeKey, shardId);
        return shardId;
    }

    /// <inheritdoc />
    public IDocumentFactory? ResolveDocumentFactory(string typeAlias)
    {
        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            return null;
        }

        if (documentFactoryRegistry.TryGetFactory(typeAlias, out var factory))
        {
            return factory;
        }

        var fallbackMap = Volatile.Read(ref fallbackKeyedFactories);
        if (fallbackMap is null)
        {
            var created = new ConcurrentDictionary<string, IDocumentFactory?>(StringComparer.Ordinal);
            fallbackMap = Interlocked.CompareExchange(ref fallbackKeyedFactories, created, null) ?? created;
        }

        if (fallbackMap.TryGetValue(typeAlias, out var cachedFallback))
        {
            return cachedFallback;
        }

        var resolvedFallback = serviceProvider.GetKeyedService<IDocumentFactory>(typeAlias);
        return fallbackMap.GetOrAdd(typeAlias, resolvedFallback);
    }

    /// <inheritdoc />
    public string? GetTypeAlias<TState>()
    {
        if (typeof(TState) == typeof(CrdtRegistryState))
        {
            return stringPool.GetOrAdd(Constants.SystemRegistryDocumentId);
        }

        return documentFactoryRegistry.TryGetPrimaryAlias(typeof(TState), out var alias) ? alias : null;
    }

    /// <inheritdoc />
    public void RemoveDocumentTracking(string documentId, string? typeAlias, string? registryKey = null)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            shardIdCache.TryRemove(compositeKey, out _);
            shardCatalogIndex.RemoveDocument(compositeKey);
        }

        if (!string.IsNullOrWhiteSpace(registryKey))
        {
            shardIdCache.TryRemove(registryKey, out _);
            shardCatalogIndex.RemoveDocument(registryKey);
        }

        shardIdCache.TryRemove(documentId, out _);
        shardCatalogIndex.RemoveDocument(documentId);
    }

    /// <inheritdoc />
    public void ClearAndDisposeAll()
    {
        var currentRegistry = Interlocked.Exchange(ref registry, null);
        if (currentRegistry is IDisposable registryDisposable)
        {
            try
            {
                registryDisposable.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        foreach (var doc in activeDocuments.Values)
        {
            if (doc is IDisposable disposable)
            {
                try
                {
                    disposable.Dispose();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }

        activeDocuments.Clear();
        shardIdCache.Clear();
        shardCatalogIndex.Clear();
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        ClearAndDisposeAll();
    }

    private IShardIdProvider ResolveShardIdProvider()
    {
        var cached = Volatile.Read(ref cachedShardIdProvider);
        if (cached != null)
        {
            return cached;
        }

        var resolved = serviceProvider.GetRequiredService<IShardIdProvider>();
        return Interlocked.CompareExchange(ref cachedShardIdProvider, resolved, null) ?? resolved;
    }

    private static IEnumerable<IDistributedCrdtDocument> EnumerateWithRegistry(
        IDistributedCrdtDocument<CrdtRegistryState> currentRegistry,
        ICollection<IDistributedCrdtDocument> activeValues)
    {
        yield return currentRegistry;
        foreach (var doc in activeValues)
        {
            yield return doc;
        }
    }
}