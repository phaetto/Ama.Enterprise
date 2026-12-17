namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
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
    private IPeerRegistry? cachedPeerRegistry;
    private IScopeTopologyProvider? cachedTopologyProvider;
    private volatile bool optionalServicesResolved;

    private readonly Lock epochLock = new();
    private RingTopologyEpochDto lastRebalancedEpoch = RingTopologyEpochDto.Uninitialized;
    private long lastCatalogReconciledRegistryVersion = -1;
    private long lastCatalogReconciledNonDeltaVersion = -1;
    private int lastCatalogReconciledEntryCount = -1;

    private readonly record struct DemotedDocumentEntry(string CompositeKey, IDistributedCrdtDocument Document);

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
        ICrdtSnapshotPullCoordinator? pullCoordinator = null)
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
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
    }

    /// <inheritdoc />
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

            if (!registryMap.TryGetValue(deltaKey, out var entry) &&
                !TryFindRegistryEntry(registryMap, deltaKey, null, out entry))
            {
                continue;
            }

            if (entry == null)
            {
                continue;
            }

            var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
            if (!entry.IsDeleted)
            {
                if (!activeDocuments.ContainsKey(compositeKey))
                {
                    var factory = ResolveDocumentFactory(entry.TypeAlias);
                    if (factory != null)
                    {
                        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
                        {
                            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                            shardIdCache.TryAdd(compositeKey, shardId);
                        }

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
            }
            else
            {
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

        DrainQueue(pendingDeltaKeys);

        var promotedCount = 0;
        var deletedCount = 0;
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

        foreach (var kvp in registryMap)
        {
            var entry = kvp.Value;
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);

            if (!entry.IsDeleted)
            {
                if (!activeDocuments.ContainsKey(compositeKey))
                {
                    var factory = ResolveDocumentFactory(entry.TypeAlias);
                    if (factory != null)
                    {
                        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
                        {
                            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                            shardIdCache.TryAdd(compositeKey, shardId);
                        }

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
            }
            else if (activeDocuments.ContainsKey(compositeKey) || activeDocuments.ContainsKey(entry.DocumentId))
            {
                toDelete ??= new List<string>();
                toDelete.Add(compositeKey);
                if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal))
                {
                    toDelete.Add(entry.DocumentId);
                }
            }
        }

        if (!activeDocuments.IsEmpty && registryMap.Count > 0)
        {
            foreach (var active in activeDocuments)
            {
                if (TryFindRegistryEntry(registryMap, active.Value.DocumentId, active.Value.TypeAlias, out var entry) &&
                    entry is { IsDeleted: true })
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(active.Key);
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

        DrainQueue(pendingDeltaKeys);

        var registryMap = registry.ReadData().Documents;
        var promotedCount = 0;
        var demotedCount = 0;
        var deletedCount = 0;
        var demotedDocs = new List<DemotedDocumentEntry>();
        HashSet<string>? localCandidateShardsForPull = null;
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
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);

            if (!entry.IsDeleted)
            {
                if (!activeDocuments.ContainsKey(compositeKey))
                {
                    var factory = ResolveDocumentFactory(entry.TypeAlias);
                    if (factory != null)
                    {
                        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
                        {
                            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                            shardIdCache.TryAdd(compositeKey, shardId);
                        }

                        if (await IsShardLocalCachedAsync(shardId).ConfigureAwait(false))
                        {
                            if (await TryPromoteDocumentEntryAsync(entry, compositeKey, factory, activeDocuments, versionVectorManager, cancellationToken).ConfigureAwait(false))
                            {
                                promotedCount++;
                                localCandidateShardsForPull ??= new HashSet<string>(StringComparer.Ordinal);
                                localCandidateShardsForPull.Add(shardId);
                            }
                        }
                    }
                    else
                    {
                        logger.LogWarning("Cannot find document factory for type alias: {TypeAlias}", entry.TypeAlias);
                    }
                }
                else if (activeDocuments.TryGetValue(compositeKey, out var activeDoc))
                {
                    if (!await IsShardLocalCachedAsync(activeDoc.ShardId).ConfigureAwait(false))
                    {
                        if (activeDocuments.TryRemove(compositeKey, out var removedDoc))
                        {
                            demotedDocs.Add(new DemotedDocumentEntry(compositeKey, removedDoc));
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
            else if (activeDocuments.ContainsKey(compositeKey) || activeDocuments.ContainsKey(entry.DocumentId))
            {
                toDelete ??= new List<string>();
                toDelete.Add(compositeKey);
                if (!string.Equals(compositeKey, entry.DocumentId, StringComparison.Ordinal))
                {
                    toDelete.Add(entry.DocumentId);
                }
            }
        }

        foreach (var active in activeDocuments)
        {
            if (TryFindRegistryEntry(registryMap, active.Value.DocumentId, active.Value.TypeAlias, out var entry))
            {
                if (entry != null && entry.IsDeleted)
                {
                    toDelete ??= new List<string>();
                    toDelete.Add(active.Key);
                }
            }
            else if (!await IsShardLocalCachedAsync(active.Value.ShardId).ConfigureAwait(false))
            {
                toDemote ??= new List<string>();
                toDemote.Add(active.Key);
            }
        }

        if (toDemote is { Count: > 0 })
        {
            for (int i = 0; i < toDemote.Count; i++)
            {
                var demoteKey = toDemote[i];
                if (activeDocuments.TryRemove(demoteKey, out var doc))
                {
                    demotedDocs.Add(new DemotedDocumentEntry(demoteKey, doc));
                    logger.LogDebug("Removed CRDT document footprint: {DocumentId} ({TypeAlias})", doc.DocumentId, doc.TypeAlias);
                }
            }
        }

        if (demotedDocs.Count > 0)
        {
            demotedCount = await DemoteActiveDocumentsSafelyAsync(
                registry,
                demotedDocs,
                activeDocuments,
                shardIdCache,
                versionVectorManager,
                cancellationToken).ConfigureAwait(false);
        }

        PruneStaleShardsFromVersionVectorManager(registry, activeDocuments, shardIdCache, versionVectorManager);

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
        cachedPeerRegistry = serviceProvider.GetService<IPeerRegistry>();
        cachedTopologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        optionalServicesResolved = true;
    }

    private IShardVersionVectorManager ResolveVersionVectorManager()
    {
        EnsureServicesResolved();
        return cachedVersionVectorManager ??= serviceProvider.GetRequiredService<IShardVersionVectorManager>();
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

    private async Task<bool> TryPromoteDocumentEntryAsync(
        CrdtRegistryEntry entry,
        string compositeKey,
        IDocumentFactory factory,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        IShardVersionVectorManager versionVectorManager,
        CancellationToken cancellationToken)
    {
        var doc = factory.CreateDocument(serviceProvider, entry.DocumentId);
        await doc.InitializeAsync(cancellationToken).ConfigureAwait(false);

        if (activeDocuments.TryAdd(compositeKey, doc))
        {
            telemetry.RecordOrchestratorDocumentCreated(entry.DocumentId);
            logger.LogDebug("Mapped new active CRDT document: {DocumentId} ({TypeAlias})", entry.DocumentId, entry.TypeAlias);
            versionVectorManager.EnsureShardRegistered(doc.ShardId);

            EnsureServicesResolved();
            if (cachedHandoffRegistry != null && cachedHandoffRegistry.TryRemoveHandoffShard(doc.ShardId, out var restoredHandoff))
            {
                versionVectorManager.MergeShardState(
                    doc.ShardId,
                    new Ama.CRDT.Models.ShardVersionVectorMap { [doc.ShardId] = restoredHandoff.FinalDvv });
            }

            return true;
        }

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

        return false;
    }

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
            if (shardIdCache.TryRemove(compositeKey, out var cachedShardForDeleted))
            {
                cachedHandoffRegistry?.RemoveDocumentKey(cachedShardForDeleted, compositeKey);
            }

            if (activeDocuments.TryRemove(compositeKey, out var doc))
            {
                shardIdCache.TryRemove(doc.DocumentId, out _);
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

    private async Task<int> DemoteActiveDocumentsSafelyAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        IReadOnlyList<DemotedDocumentEntry> docs,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        IShardVersionVectorManager versionVectorManager,
        CancellationToken cancellationToken)
    {
        EnsureServicesResolved();

        bool[] completedDemotionFlags;
        if (docs.Count == 1)
        {
            completedDemotionFlags = [await DemoteSingleDocumentCoreAsync(docs[0].Document, cancellationToken).ConfigureAwait(false)];
        }
        else
        {
            var tasks = new Task<bool>[docs.Count];
            for (int i = 0; i < docs.Count; i++)
            {
                tasks[i] = DemoteSingleDocumentCoreAsync(docs[i].Document, cancellationToken);
            }

            completedDemotionFlags = await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        var registryMap = registry.ReadData().Documents;
        var completedDemotions = 0;
        Dictionary<string, List<string>>? demotedDocKeysByShard = null;
        Dictionary<string, Ama.CRDT.Models.DottedVersionVector>? fallbackDvvByShard = null;

        for (int i = 0; i < docs.Count; i++)
        {
            if (completedDemotionFlags[i])
            {
                completedDemotions++;
                var demotedEntry = docs[i];
                var demotedShardId = demotedEntry.Document.ShardId;
                demotedDocKeysByShard ??= new Dictionary<string, List<string>>(StringComparer.Ordinal);
                if (!demotedDocKeysByShard.TryGetValue(demotedShardId, out var keyList))
                {
                    keyList = new List<string>();
                    demotedDocKeysByShard[demotedShardId] = keyList;
                }

                var canonicalKey = string.IsNullOrWhiteSpace(demotedEntry.Document.TypeAlias)
                    ? demotedEntry.Document.DocumentId
                    : CrdtRegistryEntry.GetRegistryKey(demotedEntry.Document.TypeAlias, demotedEntry.Document.DocumentId);
                keyList.Add(canonicalKey);

                var docLocalState = demotedEntry.Document.GetLocalState();
                if (docLocalState.TryGetValue(demotedShardId, out var docShardDvv))
                {
                    fallbackDvvByShard ??= new Dictionary<string, Ama.CRDT.Models.DottedVersionVector>(StringComparer.Ordinal);
                    fallbackDvvByShard[demotedShardId] = docShardDvv;
                }

                continue;
            }

            var entry = docs[i];
            var isTombstoned = TryFindRegistryEntry(registryMap, entry.Document.DocumentId, entry.Document.TypeAlias, out var regEntry) &&
                               regEntry is { IsDeleted: true };

            if (!isTombstoned && activeDocuments.TryAdd(entry.CompositeKey, entry.Document))
            {
                versionVectorManager.EnsureShardRegistered(entry.Document.ShardId);
                logger.LogDebug(
                    "Restored active CRDT document {DocumentId} ({TypeAlias}) after ring flap returned shard {ShardId} to local ownership.",
                    entry.Document.DocumentId,
                    entry.Document.TypeAlias,
                    entry.Document.ShardId);
            }
            else
            {
                try
                {
                    if (entry.Document is IDisposable disposable)
                    {
                        disposable.Dispose();
                    }
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }

        var activeShards = new HashSet<string>(StringComparer.Ordinal)
        {
            registry.ShardId
        };

        foreach (var remainingDoc in activeDocuments.Values)
        {
            activeShards.Add(remainingDoc.ShardId);
        }

        if (cachedHandoffRegistry != null && demotedDocKeysByShard is { Count: > 0 })
        {
            foreach (var shardKvp in demotedDocKeysByShard)
            {
                var demotedShardId = shardKvp.Key;
                if (activeShards.Contains(demotedShardId))
                {
                    continue;
                }

                var docKeys = shardKvp.Value;
                IncludeAdditionalCatalogKeysForShard(registryMap, shardIdCache, demotedShardId, docKeys);

                var shardSnapshot = versionVectorManager.GetShardSnapshot(demotedShardId);
                if (!shardSnapshot.TryGetValue(demotedShardId, out var finalDvv) &&
                    (fallbackDvvByShard == null || !fallbackDvvByShard.TryGetValue(demotedShardId, out finalDvv)))
                {
                    finalDvv = new Ama.CRDT.Models.DottedVersionVector();
                }

                cachedHandoffRegistry.RecordDemotedShard(demotedShardId, finalDvv, docKeys);
            }
        }

        var checkedShards = new HashSet<string>(StringComparer.Ordinal);

        for (int i = 0; i < docs.Count; i++)
        {
            if (!completedDemotionFlags[i])
            {
                continue;
            }

            var doc = docs[i].Document;
            if (checkedShards.Add(doc.ShardId) && !activeShards.Contains(doc.ShardId))
            {
                versionVectorManager.RemoveShard(doc.ShardId);
            }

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
        }

        return completedDemotions;
    }

    private async Task<bool> DemoteSingleDocumentCoreAsync(IDistributedCrdtDocument doc, CancellationToken cancellationToken)
    {
        try
        {
            if (doc is IDemotableCrdtDocument demotableDoc)
            {
                await demotableDoc.PrepareForDemotionAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await doc.FlushAsync(cancellationToken).ConfigureAwait(false);
                await doc.CheckpointAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to flush and checkpoint document {DocumentId} ({TypeAlias}) prior to shard demotion.", doc.DocumentId, doc.TypeAlias);
        }

        if (await distributionManager.IsShardLocalAsync(doc.ShardId, cancellationToken).ConfigureAwait(false))
        {
            logger.LogDebug(
                "Aborting demotion for document {DocumentId} ({TypeAlias}) because shard {ShardId} returned to local ownership.",
                doc.DocumentId,
                doc.TypeAlias,
                doc.ShardId);
            return false;
        }

        return true;
    }

    private void NotifyPromotedShardsForPull(IEnumerable<string> shardIds)
    {
        EnsureServicesResolved();
        if (cachedPullCoordinator == null)
        {
            return;
        }

        var orchestrator = serviceProvider.GetService<ICrdtDocumentOrchestrator>();
        if (orchestrator != null)
        {
            cachedPullCoordinator.NotifyLocalShardsPromoted(orchestrator, shardIds);
        }
    }

    private void IncludeAdditionalCatalogKeysForShard(
        IDictionary<string, CrdtRegistryEntry> registryMap,
        ConcurrentDictionary<string, string> shardIdCache,
        string targetShardId,
        List<string> docKeys)
    {
        foreach (var entry in registryMap.Values)
        {
            if (entry == null || entry.IsDeleted)
            {
                continue;
            }

            var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
            if (!shardIdCache.TryGetValue(compositeKey, out var entryShardId))
            {
                var factory = ResolveDocumentFactory(entry.TypeAlias);
                if (factory != null)
                {
                    entryShardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                    shardIdCache.TryAdd(compositeKey, entryShardId);
                }
            }

            if (string.Equals(entryShardId, targetShardId, StringComparison.Ordinal) && !docKeys.Contains(compositeKey))
            {
                docKeys.Add(compositeKey);
            }
        }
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
        ConcurrentDictionary<string, string> shardIdCache,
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

        var currentSnapshot = versionVectorManager.GetFullSnapshot();
        IDictionary<string, CrdtRegistryEntry>? registryMap = null;

        foreach (var shardKvp in currentSnapshot)
        {
            var shardId = shardKvp.Key;
            if (!activeShards.Contains(shardId))
            {
                if (cachedHandoffRegistry != null && !cachedHandoffRegistry.TryGetHandoffShard(shardId, out _))
                {
                    registryMap ??= registry.ReadData().Documents;
                    var catalogKeys = new List<string>();
                    IncludeAdditionalCatalogKeysForShard(registryMap, shardIdCache, shardId, catalogKeys);
                    if (catalogKeys.Count > 0)
                    {
                        cachedHandoffRegistry.RecordDemotedShard(shardId, shardKvp.Value, catalogKeys);
                    }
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

    private static bool TryFindRegistryEntry(
        IDictionary<string, CrdtRegistryEntry> registryMap,
        string documentId,
        string? typeAlias,
        out CrdtRegistryEntry? entry)
    {
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (registryMap.TryGetValue(compositeKey, out entry))
            {
                return true;
            }

            if (registryMap.TryGetValue(documentId, out var legacyEntry) &&
                string.Equals(legacyEntry.TypeAlias, typeAlias, StringComparison.Ordinal))
            {
                entry = legacyEntry;
                return true;
            }

            foreach (var candidate in registryMap.Values)
            {
                if (string.Equals(candidate.DocumentId, documentId, StringComparison.Ordinal) &&
                    string.Equals(candidate.TypeAlias, typeAlias, StringComparison.Ordinal))
                {
                    entry = candidate;
                    return true;
                }
            }

            entry = null;
            return false;
        }

        if (registryMap.TryGetValue(documentId, out entry))
        {
            return true;
        }

        CrdtRegistryEntry? deletedMatch = null;
        foreach (var candidate in registryMap.Values)
        {
            if (string.Equals(candidate.DocumentId, documentId, StringComparison.Ordinal))
            {
                if (!candidate.IsDeleted)
                {
                    entry = candidate;
                    return true;
                }

                deletedMatch ??= candidate;
            }
        }

        if (deletedMatch != null)
        {
            entry = deletedMatch;
            return true;
        }

        entry = null;
        return false;
    }
}