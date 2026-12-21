namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="ICrdtTopologyReconciler"/> that decouples O(k) registry catalog delta reconciliation
/// from epoch-guarded consistent-hash ring ownership rebalancing.
/// </summary>
public sealed class CrdtTopologyReconciler : ICrdtTopologyReconciler
{
    private readonly IServiceProvider serviceProvider;
    private readonly IDistributedCrdtStorage storage;
    private readonly IShardDistributionManager distributionManager;
    private readonly ICrdtRemoteProxyClient remoteProxyClient;
    private readonly IDocumentFactoryRegistry documentFactoryRegistry;
    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly DistributedCrdtOptions options;
    private readonly ILogger<CrdtTopologyReconciler> logger;
    private readonly ICrdtStringPool stringPool;

    private IClusterStateTracker? cachedClusterTracker;
    private IShardVersionVectorManager? cachedVersionVectorManager;
    private IDemotedShardHandoffRegistry? cachedHandoffRegistry;
    private ICrdtSnapshotPullCoordinator? cachedPullCoordinator;
    private IShardCatalogIndex? cachedShardCatalogIndex;
    private IPeerRegistry? cachedPeerRegistry;
    private IScopeTopologyProvider? cachedTopologyProvider;
    private volatile bool optionalServicesResolved;

    private IDocumentDemotionCoordinator? cachedDemotionCoordinator;
    private IDocumentPromoter? cachedDocumentPromoter;
    private ICrdtDocumentOrchestrator? cachedOrchestrator;
    private int orchestratorResolved;
    private readonly Lock epochLock = new();
    private RingTopologyEpochDto lastRebalancedEpoch = RingTopologyEpochDto.Uninitialized;
    private long lastCatalogReconciledRegistryVersion = -1;
    private long lastCatalogReconciledNonDeltaVersion = -1;
    private int lastCatalogReconciledEntryCount = -1;

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtTopologyReconciler"/> class.
    /// </summary>
    public CrdtTopologyReconciler(
        IServiceProvider serviceProvider,
        IDistributedCrdtStorage storage,
        IShardDistributionManager distributionManager,
        ICrdtRemoteProxyClient remoteProxyClient,
        IDocumentFactoryRegistry documentFactoryRegistry,
        IDistributedCrdtTelemetry telemetry,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtTopologyReconciler> logger,
        IClusterStateTracker? clusterStateTracker = null,
        IShardVersionVectorManager? versionVectorManager = null,
        ICrdtStringPool? stringPool = null,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        ICrdtSnapshotPullCoordinator? pullCoordinator = null,
        IShardCatalogIndex? shardCatalogIndex = null,
        IDocumentDemotionCoordinator? demotionCoordinator = null,
        IDocumentPromoter? documentPromoter = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.remoteProxyClient = remoteProxyClient ?? throw new ArgumentNullException(nameof(remoteProxyClient));
        this.documentFactoryRegistry = documentFactoryRegistry ?? throw new ArgumentNullException(nameof(documentFactoryRegistry));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.options = options.Value;
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.cachedClusterTracker = clusterStateTracker;
        this.cachedVersionVectorManager = versionVectorManager;
        this.cachedHandoffRegistry = handoffRegistry;
        this.cachedPullCoordinator = pullCoordinator;
        this.cachedShardCatalogIndex = shardCatalogIndex;
        this.cachedDemotionCoordinator = demotionCoordinator;
        this.cachedDocumentPromoter = documentPromoter;
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public RingTopologyEpochDto CaptureCurrentEpoch(IDistributedCrdtDocument<CrdtRegistryState>? registry)
    {
        EnsureServicesResolved();

        var peerEpoch = cachedPeerRegistry is null
            ? 0L
            : (cachedPeerRegistry.TopologyVersion > 0 ? cachedPeerRegistry.TopologyVersion : -1L);

        var tracker = cachedClusterTracker;
        var clusterEpoch = tracker is null
            ? -1L
            : (tracker.TopologyVersion > 0 ? tracker.TopologyVersion : -1L);

        var registryVersion = registry is DistributedCrdtDocument<CrdtRegistryState> concreteRegistry
            ? concreteRegistry.StateVersion
            : -1L;

        return new RingTopologyEpochDto(peerEpoch, clusterEpoch, registryVersion);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public bool IsRingRebalanceRequired(IDistributedCrdtDocument<CrdtRegistryState>? registry)
    {
        if (!CanUsePureRingEpochGuard())
        {
            return true;
        }

        var currentEpoch = CaptureCurrentEpoch(registry);
        return !GetLastRebalancedEpoch().HasSameRingTopology(currentEpoch);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public bool IsCatalogDiffRequired(IDistributedCrdtDocument<CrdtRegistryState>? registry)
    {
        if (registry is null)
        {
            return false;
        }

        var currentEpoch = CaptureCurrentEpoch(registry);
        if (!currentEpoch.IsRegistryVersionValid)
        {
            return true;
        }

        if (registry is DistributedCrdtDocument<CrdtRegistryState> concreteRegistry &&
            concreteRegistry.NonDeltaStateVersion != Volatile.Read(ref lastCatalogReconciledNonDeltaVersion))
        {
            return true;
        }

        var reconciledVersion = Volatile.Read(ref lastCatalogReconciledRegistryVersion);
        if (reconciledVersion != currentEpoch.RegistryMutationVersion)
        {
            return true;
        }

        var currentCount = registry.ReadData().Documents.Count;
        return currentCount != Volatile.Read(ref lastCatalogReconciledEntryCount);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public async Task<CrdtTopologyReconcileOutcomeDto> ReconcileRegistryDeltaAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(pendingDeltaKeys);
        ArgumentNullException.ThrowIfNull(activeDocuments);
        ArgumentNullException.ThrowIfNull(shardIdCache);

        var versionVectorManager = ResolveVersionVectorManager();
        versionVectorManager.EnsureShardRegistered(registry.ShardId);

        if (pendingDeltaKeys.IsEmpty)
        {
            return new CrdtTopologyReconcileOutcomeDto(false, 0, 0, 0, CaptureCurrentEpoch(registry));
        }

        var registryMap = registry.ReadData().Documents;
        var promotedCount = 0;
        var deletedCount = 0;
        HashSet<string>? processedKeys = null;
        HashSet<string>? promotedShardIds = null;
        Dictionary<string, bool>? shardLocalityCache = null;
        List<string>? toDelete = null;

        async ValueTask<bool> IsShardLocalCachedAsync(string targetShardId)
        {
            shardLocalityCache ??= new Dictionary<string, bool>(StringComparer.Ordinal);
            if (shardLocalityCache.TryGetValue(targetShardId, out var isLocal))
            {
                return isLocal;
            }

            isLocal = await distributionManager.IsShardLocalAsync(targetShardId, cancellationToken).ConfigureAwait(false);
            shardLocalityCache[targetShardId] = isLocal;
            return isLocal;
        }

        while (pendingDeltaKeys.TryDequeue(out var deltaKey))
        {
            processedKeys ??= new HashSet<string>(StringComparer.Ordinal);
            if (!processedKeys.Add(deltaKey))
            {
                continue;
            }

            EnsureServicesResolved();

            if (!registryMap.TryGetValue(deltaKey, out var entry) &&
                !CrdtRegistryEntry.TryFindEntry(registryMap, deltaKey, null, out entry))
            {
                cachedShardCatalogIndex?.RemoveDocument(deltaKey);
                continue;
            }

            if (entry == null)
            {
                cachedShardCatalogIndex?.RemoveDocument(deltaKey);
                continue;
            }

            var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
            if (!entry.IsDeleted)
            {
                if (!activeDocuments.TryGetValue(compositeKey, out var existingActiveDoc))
                {
                    var factory = ResolveDocumentFactory(entry.TypeAlias);
                    if (factory != null)
                    {
                        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
                        {
                            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                            shardIdCache.TryAdd(compositeKey, shardId);
                        }

                        cachedShardCatalogIndex?.IndexDocument(shardId, compositeKey);

                        if (await IsShardLocalCachedAsync(shardId).ConfigureAwait(false))
                        {
                            if (await TryPromoteDocumentEntryAsync(entry, compositeKey, factory, activeDocuments, versionVectorManager, cancellationToken).ConfigureAwait(false))
                            {
                                promotedCount++;
                                promotedShardIds ??= new HashSet<string>(StringComparer.Ordinal);
                                promotedShardIds.Add(shardId);
                            }
                        }
                    }
                    else
                    {
                        logger.LogWarning("Cannot find document factory for type alias: {TypeAlias}", entry.TypeAlias);
                    }
                }
                else
                {
                    cachedShardCatalogIndex?.IndexDocument(existingActiveDoc.ShardId, compositeKey);
                }
            }
            else
            {
                cachedShardCatalogIndex?.RemoveDocument(compositeKey);
                if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal))
                {
                    cachedShardCatalogIndex?.RemoveDocument(entry.DocumentId);
                }

                if (activeDocuments.ContainsKey(compositeKey))
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(compositeKey);
                }

                if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal) &&
                    activeDocuments.ContainsKey(entry.DocumentId))
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(entry.DocumentId);
                }
            }
        }

        if (toDelete is { Count: > 0 })
        {
            deletedCount = await DeleteTombstonedActiveDocumentsAsync(
                registry,
                toDelete,
                activeDocuments,
                shardIdCache,
                versionVectorManager,
                cancellationToken).ConfigureAwait(false);
        }

        if (promotedShardIds is { Count: > 0 })
        {
            NotifyPromotedShardsForPull(promotedShardIds);
        }

        var changed = promotedCount > 0 || deletedCount > 0;
        return new CrdtTopologyReconcileOutcomeDto(
            changed,
            promotedCount,
            0,
            deletedCount,
            CaptureCurrentEpoch(registry));
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public async Task<CrdtTopologyReconcileOutcomeDto> ReconcileRegistryCatalogDiffAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        bool forceScan = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(pendingDeltaKeys);
        ArgumentNullException.ThrowIfNull(activeDocuments);
        ArgumentNullException.ThrowIfNull(shardIdCache);

        var versionVectorManager = ResolveVersionVectorManager();
        versionVectorManager.EnsureShardRegistered(registry.ShardId);

        var preEpoch = CaptureCurrentEpoch(registry);
        var preNonDeltaVersion = registry is DistributedCrdtDocument<CrdtRegistryState> preConcrete
            ? preConcrete.NonDeltaStateVersion
            : -1L;
        var registryMap = registry.ReadData().Documents;

        if (!forceScan &&
            pendingDeltaKeys.IsEmpty &&
            preEpoch.IsRegistryVersionValid &&
            (preNonDeltaVersion < 0 || preNonDeltaVersion == Volatile.Read(ref lastCatalogReconciledNonDeltaVersion)) &&
            preEpoch.RegistryMutationVersion == Volatile.Read(ref lastCatalogReconciledRegistryVersion) &&
            registryMap.Count == Volatile.Read(ref lastCatalogReconciledEntryCount))
        {
            return new CrdtTopologyReconcileOutcomeDto(false, 0, 0, 0, preEpoch);
        }

        EnsureServicesResolved();
        DrainQueue(pendingDeltaKeys);

        var promotedCount = 0;
        var deletedCount = 0;
        HashSet<string>? promotedShardIds = null;
        HashSet<string>? validCatalogKeys = cachedShardCatalogIndex != null
            ? new HashSet<string>(Math.Max(16, registryMap.Count), StringComparer.Ordinal)
            : null;
        Dictionary<string, bool>? shardLocalityCache = null;
        List<string>? toDelete = null;

        async ValueTask<bool> IsShardLocalCachedAsync(string targetShardId)
        {
            shardLocalityCache ??= new Dictionary<string, bool>(StringComparer.Ordinal);
            if (shardLocalityCache.TryGetValue(targetShardId, out var isLocal))
            {
                return isLocal;
            }

            isLocal = await distributionManager.IsShardLocalAsync(targetShardId, cancellationToken).ConfigureAwait(false);
            shardLocalityCache[targetShardId] = isLocal;
            return isLocal;
        }

        foreach (var kvp in registryMap)
        {
            var entry = kvp.Value;
            var compositeKey = ResolveCompositeKey(kvp.Key, entry);

            if (!entry.IsDeleted)
            {
                if (!activeDocuments.TryGetValue(compositeKey, out var existingActiveDoc))
                {
                    var factory = ResolveDocumentFactory(entry.TypeAlias);
                    if (factory != null)
                    {
                        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
                        {
                            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                            shardIdCache.TryAdd(compositeKey, shardId);
                        }

                        validCatalogKeys?.Add(compositeKey);
                        cachedShardCatalogIndex?.IndexDocument(shardId, compositeKey);

                        if (await IsShardLocalCachedAsync(shardId).ConfigureAwait(false))
                        {
                            if (await TryPromoteDocumentEntryAsync(entry, compositeKey, factory, activeDocuments, versionVectorManager, cancellationToken).ConfigureAwait(false))
                            {
                                promotedCount++;
                                promotedShardIds ??= new HashSet<string>(StringComparer.Ordinal);
                                promotedShardIds.Add(shardId);
                            }
                        }
                    }
                    else
                    {
                        logger.LogWarning("Cannot find document factory for type alias: {TypeAlias}", entry.TypeAlias);
                    }
                }
                else
                {
                    validCatalogKeys?.Add(compositeKey);
                    cachedShardCatalogIndex?.IndexDocument(existingActiveDoc.ShardId, compositeKey);
                }
            }
            else
            {
                cachedShardCatalogIndex?.RemoveDocument(compositeKey);
                if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal))
                {
                    cachedShardCatalogIndex?.RemoveDocument(entry.DocumentId);
                }

                if (activeDocuments.ContainsKey(compositeKey) || activeDocuments.ContainsKey(entry.DocumentId))
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(compositeKey);
                    if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal))
                    {
                        toDelete.Add(entry.DocumentId);
                    }
                }
            }
        }

        if (!activeDocuments.IsEmpty)
        {
            foreach (var active in activeDocuments)
            {
                if (registryMap.TryGetValue(active.Key, out var directEntry))
                {
                    if (directEntry is { IsDeleted: true })
                    {
                        toDelete ??= new List<string>();
                        toDelete.Add(active.Key);
                    }
                    else
                    {
                        validCatalogKeys?.Add(active.Key);
                        cachedShardCatalogIndex?.IndexDocument(active.Value.ShardId, active.Key);
                    }

                    continue;
                }

                if (registryMap.Count > 0 &&
                    CrdtRegistryEntry.TryFindEntry(registryMap, active.Value.DocumentId, active.Value.TypeAlias, out var entry) &&
                    entry is { IsDeleted: true })
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(active.Key);
                    continue;
                }

                validCatalogKeys?.Add(active.Key);
                cachedShardCatalogIndex?.IndexDocument(active.Value.ShardId, active.Key);
            }
        }

        if (toDelete is { Count: > 0 })
        {
            deletedCount = await DeleteTombstonedActiveDocumentsAsync(
                registry,
                toDelete,
                activeDocuments,
                shardIdCache,
                versionVectorManager,
                cancellationToken).ConfigureAwait(false);
        }

        if (validCatalogKeys != null)
        {
            cachedShardCatalogIndex?.PruneExcept(validCatalogKeys);
        }

        var postEpoch = CaptureCurrentEpoch(registry);
        var postNonDeltaVersion = registry is DistributedCrdtDocument<CrdtRegistryState> postConcrete
            ? postConcrete.NonDeltaStateVersion
            : -1L;
        if (preEpoch.IsRegistryVersionValid &&
            preEpoch.RegistryMutationVersion == postEpoch.RegistryMutationVersion &&
            preNonDeltaVersion == postNonDeltaVersion)
        {
            Volatile.Write(ref lastCatalogReconciledNonDeltaVersion, postNonDeltaVersion);
            Volatile.Write(ref lastCatalogReconciledRegistryVersion, postEpoch.RegistryMutationVersion);
            Volatile.Write(ref lastCatalogReconciledEntryCount, registryMap.Count);
            cachedShardCatalogIndex?.MarkSynchronized(postEpoch.RegistryMutationVersion, postNonDeltaVersion, registryMap.Count);
        }

        if (promotedShardIds is { Count: > 0 })
        {
            NotifyPromotedShardsForPull(promotedShardIds);
        }

        var changed = promotedCount > 0 || deletedCount > 0;
        return new CrdtTopologyReconcileOutcomeDto(
            changed,
            promotedCount,
            0,
            deletedCount,
            postEpoch);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public async Task<CrdtTopologyReconcileOutcomeDto> RebalanceShardRingAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        bool forceRebalance = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(pendingDeltaKeys);
        ArgumentNullException.ThrowIfNull(activeDocuments);
        ArgumentNullException.ThrowIfNull(shardIdCache);

        var versionVectorManager = ResolveVersionVectorManager();
        versionVectorManager.EnsureShardRegistered(registry.ShardId);

        var preEpoch = CaptureCurrentEpoch(registry);
        var preNonDeltaVersion = registry is DistributedCrdtDocument<CrdtRegistryState> preConcrete
            ? preConcrete.NonDeltaStateVersion
            : -1L;

        if (!forceRebalance && CanUsePureRingEpochGuard() && GetLastRebalancedEpoch().HasSameRingTopology(preEpoch))
        {
            var needsFullCatalogDiff = IsCatalogDiffRequired(registry);
            if (!needsFullCatalogDiff)
            {
                if (!pendingDeltaKeys.IsEmpty)
                {
                    return await ReconcileRegistryDeltaAsync(
                        registry,
                        pendingDeltaKeys,
                        activeDocuments,
                        shardIdCache,
                        cancellationToken).ConfigureAwait(false);
                }

                return new CrdtTopologyReconcileOutcomeDto(false, 0, 0, 0, preEpoch);
            }

            return await ReconcileRegistryCatalogDiffAsync(
                registry,
                pendingDeltaKeys,
                activeDocuments,
                shardIdCache,
                forceScan: false,
                cancellationToken).ConfigureAwait(false);
        }

        EnsureServicesResolved();
        DrainQueue(pendingDeltaKeys);

        var registryMap = registry.ReadData().Documents;
        var promotedCount = 0;
        var demotedCount = 0;
        var deletedCount = 0;
        var demotedDocs = new List<DemotedDocumentEntryDto>();
        IDictionary<string, ISet<string>>? demotedCatalogKeysByShard = null;
        HashSet<string>? localCandidateShardsForPull = null;
        HashSet<string>? validCatalogKeys = cachedShardCatalogIndex != null
            ? new HashSet<string>(Math.Max(16, registryMap.Count), StringComparer.Ordinal)
            : null;
        var shardLocalityCache = new Dictionary<string, bool>(StringComparer.Ordinal);

        async ValueTask<bool> IsShardLocalCachedAsync(string targetShardId)
        {
            if (shardLocalityCache.TryGetValue(targetShardId, out var isLocal))
            {
                return isLocal;
            }

            isLocal = await distributionManager.IsShardLocalAsync(targetShardId, cancellationToken).ConfigureAwait(false);
            shardLocalityCache[targetShardId] = isLocal;
            return isLocal;
        }

        List<string>? toDelete = null;
        List<string>? toDemote = null;

        foreach (var kvp in registryMap)
        {
            var entry = kvp.Value;
            var compositeKey = ResolveCompositeKey(kvp.Key, entry);

            if (!entry.IsDeleted)
            {
                if (!activeDocuments.TryGetValue(compositeKey, out var activeDoc))
                {
                    var factory = ResolveDocumentFactory(entry.TypeAlias);
                    if (factory != null)
                    {
                        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
                        {
                            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                            shardIdCache.TryAdd(compositeKey, shardId);
                        }

                        validCatalogKeys?.Add(compositeKey);
                        cachedShardCatalogIndex?.IndexDocument(shardId, compositeKey);

                        if (await IsShardLocalCachedAsync(shardId).ConfigureAwait(false))
                        {
                            if (await TryPromoteDocumentEntryAsync(entry, compositeKey, factory, activeDocuments, versionVectorManager, cancellationToken).ConfigureAwait(false))
                            {
                                promotedCount++;
                                localCandidateShardsForPull ??= new HashSet<string>(StringComparer.Ordinal);
                                localCandidateShardsForPull.Add(shardId);
                            }
                        }
                        else
                        {
                            RecordDemotedCatalogKey(ref demotedCatalogKeysByShard, shardId, compositeKey);
                        }
                    }
                    else
                    {
                        logger.LogWarning("Cannot find document factory for type alias: {TypeAlias}", entry.TypeAlias);
                    }
                }
                else
                {
                    validCatalogKeys?.Add(compositeKey);
                    cachedShardCatalogIndex?.IndexDocument(activeDoc.ShardId, compositeKey);

                    if (!await IsShardLocalCachedAsync(activeDoc.ShardId).ConfigureAwait(false))
                    {
                        RecordDemotedCatalogKey(ref demotedCatalogKeysByShard, activeDoc.ShardId, compositeKey);
                        if (activeDocuments.TryRemove(compositeKey, out var removedDoc))
                        {
                            demotedDocs.Add(new DemotedDocumentEntryDto(compositeKey, removedDoc));
                            logger.LogDebug("Removed CRDT document footprint: {DocumentId} ({TypeAlias})", entry.DocumentId, entry.TypeAlias);
                        }
                    }
                    else
                    {
                        localCandidateShardsForPull ??= new HashSet<string>(StringComparer.Ordinal);
                        localCandidateShardsForPull.Add(activeDoc.ShardId);
                    }
                }
            }
            else
            {
                cachedShardCatalogIndex?.RemoveDocument(compositeKey);
                if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal))
                {
                    cachedShardCatalogIndex?.RemoveDocument(entry.DocumentId);
                }

                if (activeDocuments.ContainsKey(compositeKey) || activeDocuments.ContainsKey(entry.DocumentId))
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(compositeKey);
                    if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal))
                    {
                        toDelete.Add(entry.DocumentId);
                    }
                }
            }
        }

        foreach (var active in activeDocuments)
        {
            if (registryMap.TryGetValue(active.Key, out var directEntry))
            {
                if (directEntry is { IsDeleted: true })
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(active.Key);
                }
                else
                {
                    validCatalogKeys?.Add(active.Key);
                    cachedShardCatalogIndex?.IndexDocument(active.Value.ShardId, active.Key);
                }

                continue;
            }

            if (CrdtRegistryEntry.TryFindEntry(registryMap, active.Value.DocumentId, active.Value.TypeAlias, out var entry))
            {
                if (entry != null && entry.IsDeleted)
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(active.Key);
                    continue;
                }
            }
            else if (!await IsShardLocalCachedAsync(active.Value.ShardId).ConfigureAwait(false))
            {
                RecordDemotedCatalogKey(ref demotedCatalogKeysByShard, active.Value.ShardId, active.Key);
                toDemote ??= new List<string>();
                toDemote.Add(active.Key);
            }

            validCatalogKeys?.Add(active.Key);
            cachedShardCatalogIndex?.IndexDocument(active.Value.ShardId, active.Key);
        }

        if (toDemote is { Count: > 0 })
        {
            for (int i = 0; i < toDemote.Count; i++)
            {
                var demoteKey = toDemote[i];
                if (activeDocuments.TryRemove(demoteKey, out var doc))
                {
                    demotedDocs.Add(new DemotedDocumentEntryDto(demoteKey, doc));
                    logger.LogDebug("Removed CRDT document footprint: {DocumentId} ({TypeAlias})", doc.DocumentId, doc.TypeAlias);
                }
            }
        }

        if (demotedDocs.Count > 0)
        {
            demotedCount = ResolveDemotionCoordinator(versionVectorManager).ScheduleDemotionsOnDocumentStripes(
                registry,
                demotedDocs,
                demotedCatalogKeysByShard,
                activeDocuments);
        }

        PruneStaleShardsFromVersionVectorManager(registry, activeDocuments, demotedCatalogKeysByShard, versionVectorManager);

        if (toDelete is { Count: > 0 })
        {
            deletedCount = await DeleteTombstonedActiveDocumentsAsync(
                registry,
                toDelete,
                activeDocuments,
                shardIdCache,
                versionVectorManager,
                cancellationToken).ConfigureAwait(false);
        }

        if (validCatalogKeys != null)
        {
            cachedShardCatalogIndex?.PruneExcept(validCatalogKeys);
        }

        var postEpoch = CaptureCurrentEpoch(registry);
        var postNonDeltaVersion = registry is DistributedCrdtDocument<CrdtRegistryState> postConcrete
            ? postConcrete.NonDeltaStateVersion
            : -1L;
        if (preEpoch.HasSameRingTopology(postEpoch))
        {
            SetLastRebalancedEpoch(postEpoch);
        }

        if (preEpoch.IsRegistryVersionValid &&
            preEpoch.RegistryMutationVersion == postEpoch.RegistryMutationVersion &&
            preNonDeltaVersion == postNonDeltaVersion)
        {
            Volatile.Write(ref lastCatalogReconciledNonDeltaVersion, postNonDeltaVersion);
            Volatile.Write(ref lastCatalogReconciledRegistryVersion, postEpoch.RegistryMutationVersion);
            Volatile.Write(ref lastCatalogReconciledEntryCount, registryMap.Count);
            cachedShardCatalogIndex?.MarkSynchronized(postEpoch.RegistryMutationVersion, postNonDeltaVersion, registryMap.Count);
        }
        else if (postEpoch.RegistryMutationVersion >= 0 &&
                 preEpoch.RegistryMutationVersion == postEpoch.RegistryMutationVersion &&
                 preNonDeltaVersion == postNonDeltaVersion)
        {
            cachedShardCatalogIndex?.MarkSynchronized(postEpoch.RegistryMutationVersion, postNonDeltaVersion, registryMap.Count);
        }

        EnsureServicesResolved();
        if (cachedClusterTracker != null)
        {
            var trackedPeers = cachedClusterTracker.GetTrackedPeerStates();
            for (int i = 0; i < trackedPeers.Count; i++)
            {
                var peerState = trackedPeers[i].State;
                if (peerState == null)
                {
                    continue;
                }

                foreach (var remoteShardId in peerState.Keys)
                {
                    if (!string.IsNullOrWhiteSpace(remoteShardId) &&
                        !string.Equals(remoteShardId, registry.ShardId, StringComparison.Ordinal) &&
                        await IsShardLocalCachedAsync(remoteShardId).ConfigureAwait(false))
                    {
                        localCandidateShardsForPull ??= new HashSet<string>(StringComparer.Ordinal);
                        localCandidateShardsForPull.Add(stringPool.GetOrAdd(remoteShardId));
                    }
                }
            }
        }

        if (localCandidateShardsForPull is { Count: > 0 })
        {
            NotifyPromotedShardsForPull(localCandidateShardsForPull);
        }

        var changed = promotedCount > 0 || demotedCount > 0 || deletedCount > 0;
        return new CrdtTopologyReconcileOutcomeDto(
            changed,
            promotedCount,
            demotedCount,
            deletedCount,
            postEpoch);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public void TryMarkCatalogSynchronized(
        IDistributedCrdtDocument<CrdtRegistryState>? registry,
        ConcurrentQueue<string> pendingDeltaKeys,
        long observedRegistryVersion)
    {
        ArgumentNullException.ThrowIfNull(pendingDeltaKeys);

        if (observedRegistryVersion <= 0 ||
            registry is not DistributedCrdtDocument<CrdtRegistryState> concreteRegistry ||
            !pendingDeltaKeys.IsEmpty)
        {
            return;
        }

        var nonDeltaVersion = concreteRegistry.NonDeltaStateVersion;
        if (nonDeltaVersion != Volatile.Read(ref lastCatalogReconciledNonDeltaVersion))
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

        Volatile.Write(ref lastCatalogReconciledRegistryVersion, observedRegistryVersion);
        Volatile.Write(ref lastCatalogReconciledEntryCount, currentCount);
        EnsureServicesResolved();
        cachedShardCatalogIndex?.TryMarkSynchronized(registry, pendingDeltaKeys, observedRegistryVersion);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public bool TryReclaimInFlightDemotedDocument(string compositeKey, out IDistributedCrdtDocument? document)
    {
        return ResolveDemotionCoordinator().TryReclaimInFlightDemotedDocument(compositeKey, out document);
    }

    /// <summary>
    /// Attempts to retrieve a document that is currently awaiting or executing demotion on its own stripe without reclaiming ownership.
    /// </summary>
    internal bool TryGetInFlightDemotingDocument(string compositeKey, out IDistributedCrdtDocument? document)
    {
        return ResolveDemotionCoordinator().TryGetInFlightDemotingDocument(compositeKey, out document);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task WaitForPendingDemotionsAsync(CancellationToken cancellationToken = default)
    {
        return ResolveDemotionCoordinator().WaitForPendingDemotionsAsync(cancellationToken);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task WaitForDocumentDemotionIfPendingAsync(
        string documentId,
        string? typeAlias = null,
        CancellationToken cancellationToken = default)
    {
        return ResolveDemotionCoordinator().WaitForDocumentDemotionIfPendingAsync(documentId, typeAlias, cancellationToken);
    }

    private void EnsureServicesResolved()
    {
        if (optionalServicesResolved)
        {
            return;
        }

        cachedClusterTracker ??= serviceProvider.GetService<IClusterStateTracker>();
        cachedVersionVectorManager ??= serviceProvider.GetService<IShardVersionVectorManager>();
        cachedHandoffRegistry ??= serviceProvider.GetService<IDemotedShardHandoffRegistry>();
        cachedPullCoordinator ??= serviceProvider.GetService<ICrdtSnapshotPullCoordinator>();
        cachedShardCatalogIndex ??= serviceProvider.GetService<IShardCatalogIndex>();
        cachedDemotionCoordinator ??= serviceProvider.GetService<IDocumentDemotionCoordinator>();
        cachedDocumentPromoter ??= serviceProvider.GetService<IDocumentPromoter>();
        cachedPeerRegistry = serviceProvider.GetService<IPeerRegistry>();
        cachedTopologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        optionalServicesResolved = true;
    }

    private IShardVersionVectorManager ResolveVersionVectorManager()
    {
        EnsureServicesResolved();
        return cachedVersionVectorManager ??= serviceProvider.GetRequiredService<IShardVersionVectorManager>();
    }

    private IDocumentDemotionCoordinator ResolveDemotionCoordinator(IShardVersionVectorManager? resolvedVersionVectorManager = null)
    {
        EnsureServicesResolved();
        if (cachedDemotionCoordinator is not null)
        {
            return cachedDemotionCoordinator;
        }

        var vvm = resolvedVersionVectorManager ?? ResolveVersionVectorManager();
        var fallback = new DocumentDemotionCoordinator(
            distributionManager,
            vvm,
            serviceProvider.GetService<ILogger<DocumentDemotionCoordinator>>()
                ?? Microsoft.Extensions.Logging.Abstractions.NullLogger<DocumentDemotionCoordinator>.Instance,
            serviceProvider.GetService<IDocumentCommandStripePool>(),
            cachedHandoffRegistry,
            cachedShardCatalogIndex);

        return Interlocked.CompareExchange(ref cachedDemotionCoordinator, fallback, null) ?? fallback;
    }

    private IDocumentPromoter ResolveDocumentPromoter(IShardVersionVectorManager? resolvedVersionVectorManager = null)
    {
        EnsureServicesResolved();
        if (cachedDocumentPromoter is not null)
        {
            return cachedDocumentPromoter;
        }

        var vvm = resolvedVersionVectorManager ?? ResolveVersionVectorManager();
        var fallback = new DocumentPromoter(
            serviceProvider,
            serviceProvider.GetService<IActiveDocumentCatalog>(),
            cachedShardCatalogIndex,
            distributionManager,
            vvm,
            serviceProvider.GetService<IDocumentCommandPipeline>(),
            telemetry,
            stringPool,
            Options.Create(options),
            logger,
            ResolveDemotionCoordinator(vvm),
            cachedHandoffRegistry,
            cachedPullCoordinator);

        return Interlocked.CompareExchange(ref cachedDocumentPromoter, fallback, null) ?? fallback;
    }

    private ICrdtDocumentOrchestrator? ResolveOrchestrator()
    {
        if (Volatile.Read(ref orchestratorResolved) != 0)
        {
            return Volatile.Read(ref cachedOrchestrator);
        }

        var resolved = serviceProvider.GetService<ICrdtDocumentOrchestrator>();
        Volatile.Write(ref cachedOrchestrator, resolved);
        Volatile.Write(ref orchestratorResolved, 1);
        return resolved;
    }

    private bool CanUsePureRingEpochGuard()
    {
        EnsureServicesResolved();
        return distributionManager is IRingEpochGuardedShardDistributionManager { CanUseRingTopologyEpochGuard: true } &&
               cachedTopologyProvider is null or DefaultScopeTopologyProvider;
    }

    private IDocumentFactory? ResolveDocumentFactory(string typeAlias)
    {
        if (documentFactoryRegistry.TryGetFactory(typeAlias, out var factory))
        {
            return factory;
        }

        return serviceProvider.GetKeyedService<IDocumentFactory>(typeAlias);
    }

    [StripeExecutionContext]
    private async Task<bool> TryPromoteDocumentEntryAsync(
        CrdtRegistryEntry entry,
        string compositeKey,
        IDocumentFactory factory,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        IShardVersionVectorManager versionVectorManager,
        CancellationToken cancellationToken)
    {
        var outcome = await ResolveDocumentPromoter(versionVectorManager).PromoteKnownLocalEntryAsync(
            entry,
            compositeKey,
            factory,
            activeDocuments,
            orchestrator: null,
            notifySnapshotPull: false,
            cancellationToken).ConfigureAwait(false);

        return outcome.WasNewlyPromoted;
    }

    [StripeExecutionContext]
    private async Task<int> DeleteTombstonedActiveDocumentsAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        IReadOnlyList<string> keysToDelete,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        IShardVersionVectorManager versionVectorManager,
        CancellationToken cancellationToken)
    {
        EnsureServicesResolved();
        var deletedCount = 0;

        for (int i = 0; i < keysToDelete.Count; i++)
        {
            var compositeKey = keysToDelete[i];
            cachedShardCatalogIndex?.RemoveDocument(compositeKey);
            if (shardIdCache.TryRemove(compositeKey, out var cachedShardForDeleted))
            {
                cachedHandoffRegistry?.RemoveDocumentKey(cachedShardForDeleted, compositeKey);
            }

            if (activeDocuments.TryRemove(compositeKey, out var doc))
            {
                shardIdCache.TryRemove(doc.DocumentId, out _);
                cachedShardCatalogIndex?.RemoveDocument(doc.DocumentId);
                var shardId = doc.ShardId;
                cachedHandoffRegistry?.RemoveDocumentKey(shardId, compositeKey);

                try
                {
                    if (doc is IDisposable disposable)
                    {
                        disposable.Dispose();
                    }
                }
                catch (ObjectDisposedException)
                {
                }

                await storage.DeleteDocumentAsync(shardId, compositeKey, cancellationToken).ConfigureAwait(false);
                if (!string.Equals(compositeKey, doc.DocumentId, StringComparison.Ordinal))
                {
                    await storage.DeleteDocumentAsync(shardId, doc.DocumentId, cancellationToken).ConfigureAwait(false);
                }

                var shardStillInUse = string.Equals(registry.ShardId, shardId, StringComparison.Ordinal);
                if (!shardStillInUse)
                {
                    foreach (var remainingDoc in activeDocuments.Values)
                    {
                        if (string.Equals(remainingDoc.ShardId, shardId, StringComparison.Ordinal))
                        {
                            shardStillInUse = true;
                            break;
                        }
                    }
                }

                if (!shardStillInUse)
                {
                    versionVectorManager.RemoveShard(shardId);
                }

                deletedCount++;
                telemetry.RecordOrchestratorDocumentDeleted(doc.DocumentId);
                logger.LogDebug("Deleted active CRDT document: {DocumentId} ({TypeAlias})", doc.DocumentId, doc.TypeAlias);
            }
        }

        return deletedCount;
    }

    [StripeExecutionContext]
    private void NotifyPromotedShardsForPull(IEnumerable<string> shardIds)
    {
        if (!options.EnableSharding)
        {
            return;
        }

        ResolveDocumentPromoter().NotifyShardsPromoted(
            ResolveOrchestrator(),
            shardIds,
            respectShardingOption: true);
    }

    private static void RecordDemotedCatalogKey(
        ref IDictionary<string, ISet<string>>? demotedCatalogKeysByShard,
        string shardId,
        string compositeKey)
    {
        demotedCatalogKeysByShard ??= new Dictionary<string, ISet<string>>(StringComparer.Ordinal);
        if (!demotedCatalogKeysByShard.TryGetValue(shardId, out var keySet))
        {
            keySet = new HashSet<string>(StringComparer.Ordinal);
            demotedCatalogKeysByShard[shardId] = keySet;
        }

        keySet.Add(compositeKey);
    }

    private static string ResolveCompositeKey(string mapKey, CrdtRegistryEntry entry)
    {
        var alias = entry.TypeAlias;
        var docId = entry.DocumentId;
        if (!string.IsNullOrEmpty(alias) &&
            !string.IsNullOrEmpty(docId) &&
            mapKey.Length == alias.Length + 1 + docId.Length &&
            mapKey[alias.Length] == ':' &&
            mapKey.StartsWith(alias, StringComparison.Ordinal) &&
            mapKey.EndsWith(docId, StringComparison.Ordinal))
        {
            return mapKey;
        }

        return CrdtRegistryEntry.GetRegistryKey(alias, docId);
    }

    private RingTopologyEpochDto GetLastRebalancedEpoch()
    {
        lock (epochLock)
        {
            return lastRebalancedEpoch;
        }
    }

    private void SetLastRebalancedEpoch(RingTopologyEpochDto epoch)
    {
        lock (epochLock)
        {
            lastRebalancedEpoch = epoch;
        }
    }

    private void PruneStaleShardsFromVersionVectorManager(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        IDictionary<string, ISet<string>>? demotedCatalogKeysByShard,
        IShardVersionVectorManager versionVectorManager)
    {
        if (!options.EnableSharding || activeDocuments.IsEmpty)
        {
            return;
        }

        EnsureServicesResolved();

        var activeShards = new HashSet<string>(StringComparer.Ordinal)
        {
            registry.ShardId
        };

        foreach (var remainingDoc in activeDocuments.Values)
        {
            activeShards.Add(remainingDoc.ShardId);
        }

        ResolveDemotionCoordinator(versionVectorManager).AddInFlightDemotingShards(activeShards);

        var currentSnapshot = versionVectorManager.GetFullSnapshot();

        foreach (var shardKvp in currentSnapshot)
        {
            var shardId = shardKvp.Key;
            if (!activeShards.Contains(shardId))
            {
                if (cachedHandoffRegistry != null &&
                    !cachedHandoffRegistry.TryGetHandoffShard(shardId, out _) &&
                    demotedCatalogKeysByShard != null &&
                    demotedCatalogKeysByShard.TryGetValue(shardId, out var catalogKeySet) &&
                    catalogKeySet.Count > 0)
                {
                    var catalogKeys = new List<string>(catalogKeySet.Count);
                    foreach (var key in catalogKeySet)
                    {
                        catalogKeys.Add(key);
                    }

                    cachedHandoffRegistry.RecordDemotedShard(shardId, shardKvp.Value, catalogKeys);
                }

                versionVectorManager.RemoveShard(shardId);
            }
        }
    }

    private static void DrainQueue(ConcurrentQueue<string> queue)
    {
        while (queue.TryDequeue(out _))
        {
        }
    }
}