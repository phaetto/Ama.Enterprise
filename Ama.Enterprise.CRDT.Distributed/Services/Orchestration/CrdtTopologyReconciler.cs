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

    private readonly Lock epochLock = new();
    private readonly ConcurrentDictionary<string, PendingDocumentDemotionState> inFlightDemotions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> inFlightDemotionCountsByShard = new(StringComparer.Ordinal);
    private RingTopologyEpochDto lastRebalancedEpoch = RingTopologyEpochDto.Uninitialized;
    private long lastCatalogReconciledRegistryVersion = -1;
    private long lastCatalogReconciledNonDeltaVersion = -1;
    private int lastCatalogReconciledEntryCount = -1;

    private readonly record struct DemotedDocumentEntry(string CompositeKey, IDistributedCrdtDocument Document);

    private sealed class PendingDocumentDemotionState(
        string compositeKey,
        string canonicalKey,
        IDistributedCrdtDocument document)
    {
        public const int StateInFlight = 0;
        public const int StateCheckpointedAndFinalizing = 1;
        public const int StateReclaimed = 2;

        private int shardCountReleased;

        public string CompositeKey { get; } = compositeKey;

        public string CanonicalKey { get; } = canonicalKey;

        public string ShardId { get; } = document.ShardId;

        public IDistributedCrdtDocument Document { get; } = document;

        public TaskCompletionSource CompletionTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int State;

        public bool TryMarkShardCountReleased() => Interlocked.Exchange(ref shardCountReleased, 1) == 0;
    }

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
        IShardCatalogIndex? shardCatalogIndex = null)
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
        var demotedDocs = new List<DemotedDocumentEntry>();
        Dictionary<string, HashSet<string>>? demotedCatalogKeysByShard = null;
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
                    demotedDocs.Add(new DemotedDocumentEntry(demoteKey, doc));
                    logger.LogDebug("Removed CRDT document footprint: {DocumentId} ({TypeAlias})", doc.DocumentId, doc.TypeAlias);
                }
            }
        }

        if (demotedDocs.Count > 0)
        {
            demotedCount = ScheduleDemotionsOnDocumentStripes(
                registry,
                demotedDocs,
                demotedCatalogKeysByShard,
                activeDocuments,
                shardIdCache,
                versionVectorManager);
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
        document = null;
        if (string.IsNullOrWhiteSpace(compositeKey))
        {
            return false;
        }

        if (!inFlightDemotions.TryGetValue(compositeKey, out var pendingState))
        {
            return false;
        }

        if (Interlocked.CompareExchange(
                ref pendingState.State,
                PendingDocumentDemotionState.StateReclaimed,
                PendingDocumentDemotionState.StateInFlight) != PendingDocumentDemotionState.StateInFlight)
        {
            return false;
        }

        inFlightDemotions.TryRemove(new KeyValuePair<string, PendingDocumentDemotionState>(compositeKey, pendingState));
        ReleaseInFlightShardCount(pendingState);
        pendingState.CompletionTcs.TrySetResult();
        document = pendingState.Document;
        return true;
    }

    /// <summary>
    /// Attempts to retrieve a document that is currently awaiting or executing demotion on its own stripe without reclaiming ownership.
    /// </summary>
    internal bool TryGetInFlightDemotingDocument(string compositeKey, out IDistributedCrdtDocument? document)
    {
        document = null;
        if (string.IsNullOrWhiteSpace(compositeKey))
        {
            return false;
        }

        if (inFlightDemotions.TryGetValue(compositeKey, out var pendingState) &&
            Volatile.Read(ref pendingState.State) == PendingDocumentDemotionState.StateInFlight)
        {
            document = pendingState.Document;
            return true;
        }

        return false;
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async Task WaitForPendingDemotionsAsync(CancellationToken cancellationToken = default)
    {
        if (inFlightDemotions.IsEmpty)
        {
            return;
        }

        var stripePool = serviceProvider.GetService<IDocumentCommandStripePool>();
        if (stripePool is { IsCurrentThreadStripeProcessor: true })
        {
            throw new InvalidOperationException(
                "Cross-stripe synchronous demotion wait forbidden: WaitForPendingDemotionsAsync cannot be awaited from inside an active command stripe worker.");
        }

        while (!inFlightDemotions.IsEmpty)
        {
            List<Task>? pendingTasks = null;
            foreach (var kvp in inFlightDemotions)
            {
                pendingTasks ??= new List<Task>();
                pendingTasks.Add(kvp.Value.CompletionTcs.Task);
            }

            if (pendingTasks is null || pendingTasks.Count == 0)
            {
                break;
            }

            await Task.WhenAll(pendingTasks).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async Task WaitForDocumentDemotionIfPendingAsync(
        string documentId,
        string? typeAlias = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId) || inFlightDemotions.IsEmpty)
        {
            return;
        }

        var stripePool = serviceProvider.GetService<IDocumentCommandStripePool>();
        if (stripePool is { IsCurrentThreadStripeProcessor: true })
        {
            return;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (inFlightDemotions.TryGetValue(compositeKey, out var exactPending))
            {
                await exactPending.CompletionTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
        }

        if (inFlightDemotions.TryGetValue(documentId, out var directPending))
        {
            await directPending.CompletionTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        foreach (var kvp in inFlightDemotions)
        {
            if (string.Equals(kvp.Value.Document.DocumentId, documentId, StringComparison.Ordinal) &&
                (string.IsNullOrWhiteSpace(typeAlias) || string.Equals(kvp.Value.Document.TypeAlias, typeAlias, StringComparison.Ordinal)))
            {
                await kvp.Value.CompletionTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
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

    [StripeExecutionContext]
    private async Task<bool> TryPromoteDocumentEntryAsync(
        CrdtRegistryEntry entry,
        string compositeKey,
        IDocumentFactory factory,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        IShardVersionVectorManager versionVectorManager,
        CancellationToken cancellationToken)
    {
        if (TryReclaimInFlightDemotedDocument(compositeKey, out var reclaimedDoc) && reclaimedDoc is not null)
        {
            if (activeDocuments.TryAdd(compositeKey, reclaimedDoc))
            {
                EnsureServicesResolved();
                cachedShardCatalogIndex?.IndexDocument(reclaimedDoc.ShardId, compositeKey);
                versionVectorManager.EnsureShardRegistered(reclaimedDoc.ShardId);
                if (cachedHandoffRegistry != null && cachedHandoffRegistry.TryRemoveHandoffShard(reclaimedDoc.ShardId, out var restoredFromReclaim))
                {
                    versionVectorManager.MergeShardState(
                        reclaimedDoc.ShardId,
                        new Ama.CRDT.Models.ShardVersionVectorMap { [reclaimedDoc.ShardId] = restoredFromReclaim.FinalDvv });
                }

                logger.LogDebug("Reclaimed in-flight demoting CRDT document into active ownership: {DocumentId} ({TypeAlias})", entry.DocumentId, entry.TypeAlias);
                return true;
            }

            try
            {
                if (reclaimedDoc is IDisposable disposableReclaimed)
                {
                    disposableReclaimed.Dispose();
                }
            }
            catch (ObjectDisposedException)
            {
            }

            return false;
        }

        var doc = factory.CreateDocument(serviceProvider, entry.DocumentId);
        await doc.InitializeAsync(cancellationToken).ConfigureAwait(false);

        if (activeDocuments.TryAdd(compositeKey, doc))
        {
            EnsureServicesResolved();
            cachedShardCatalogIndex?.IndexDocument(doc.ShardId, compositeKey);
            telemetry.RecordOrchestratorDocumentCreated(entry.DocumentId);
            logger.LogDebug("Mapped new active CRDT document: {DocumentId} ({TypeAlias})", entry.DocumentId, entry.TypeAlias);
            versionVectorManager.EnsureShardRegistered(doc.ShardId);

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
    private int ScheduleDemotionsOnDocumentStripes(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        IReadOnlyList<DemotedDocumentEntry> docs,
        Dictionary<string, HashSet<string>>? demotedCatalogKeysByShard,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        IShardVersionVectorManager versionVectorManager)
    {
        EnsureServicesResolved();

        var activeShards = new HashSet<string>(StringComparer.Ordinal)
        {
            registry.ShardId
        };

        foreach (var remainingDoc in activeDocuments.Values)
        {
            activeShards.Add(remainingDoc.ShardId);
        }

        // Pre-record initial handoff metadata before any shard pruning so anti-entropy advisories never observe a causal gap
        // while each demoted document drains its own worker stripe asynchronously.
        if (cachedHandoffRegistry != null)
        {
            Dictionary<string, HashSet<string>>? initialKeysByShard = null;
            Dictionary<string, IDistributedCrdtDocument>? representativeDocByShard = null;

            for (int i = 0; i < docs.Count; i++)
            {
                var demotedDoc = docs[i].Document;
                var demotedShardId = demotedDoc.ShardId;
                if (activeShards.Contains(demotedShardId))
                {
                    continue;
                }

                initialKeysByShard ??= new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
                if (!initialKeysByShard.TryGetValue(demotedShardId, out var keySet))
                {
                    keySet = new HashSet<string>(StringComparer.Ordinal);
                    if (demotedCatalogKeysByShard != null &&
                        demotedCatalogKeysByShard.TryGetValue(demotedShardId, out var catalogKeySet))
                    {
                        keySet.UnionWith(catalogKeySet);
                    }

                    initialKeysByShard[demotedShardId] = keySet;
                    representativeDocByShard ??= new Dictionary<string, IDistributedCrdtDocument>(StringComparer.Ordinal);
                    representativeDocByShard[demotedShardId] = demotedDoc;
                }

                var canonicalKey = string.IsNullOrWhiteSpace(demotedDoc.TypeAlias)
                    ? demotedDoc.DocumentId
                    : CrdtRegistryEntry.GetRegistryKey(demotedDoc.TypeAlias, demotedDoc.DocumentId);
                keySet.Add(canonicalKey);
            }

            if (initialKeysByShard is { Count: > 0 })
            {
                foreach (var shardKvp in initialKeysByShard)
                {
                    var demotedShardId = shardKvp.Key;
                    var docKeys = new List<string>(shardKvp.Value.Count);
                    foreach (var key in shardKvp.Value)
                    {
                        docKeys.Add(key);
                    }

                    var shardSnapshot = versionVectorManager.GetShardSnapshot(demotedShardId);
                    if (!shardSnapshot.TryGetValue(demotedShardId, out var initialDvv))
                    {
                        if (representativeDocByShard != null &&
                            representativeDocByShard.TryGetValue(demotedShardId, out var repDoc) &&
                            repDoc.GetLocalState().TryGetValue(demotedShardId, out var repDvv))
                        {
                            initialDvv = repDvv;
                        }
                        else
                        {
                            initialDvv = new Ama.CRDT.Models.DottedVersionVector();
                        }
                    }

                    cachedHandoffRegistry.RecordDemotedShard(demotedShardId, initialDvv, docKeys);
                }
            }
        }

        var scheduledDemotions = 0;
        for (int i = 0; i < docs.Count; i++)
        {
            var demotedEntry = docs[i];
            var doc = demotedEntry.Document;
            var canonicalKey = string.IsNullOrWhiteSpace(doc.TypeAlias)
                ? doc.DocumentId
                : CrdtRegistryEntry.GetRegistryKey(doc.TypeAlias, doc.DocumentId);

            var pendingState = new PendingDocumentDemotionState(demotedEntry.CompositeKey, canonicalKey, doc);
            IncrementInFlightDemotionCount(pendingState.ShardId);
            inFlightDemotions[demotedEntry.CompositeKey] = pendingState;

            if (doc is IDemotableCrdtDocument demotableDoc)
            {
                var scheduled = demotableDoc.TryScheduleDemotionOnOwnStripe(
                    (_, ct) => FinalizeScheduledDocumentDemotionAsync(
                        registry,
                        pendingState,
                        activeDocuments,
                        shardIdCache,
                        versionVectorManager,
                        ct));

                if (scheduled)
                {
                    scheduledDemotions++;
                    continue;
                }

                // Fallback only if the stripe pool or document was already disposed during node shutdown
                inFlightDemotions.TryRemove(new KeyValuePair<string, PendingDocumentDemotionState>(demotedEntry.CompositeKey, pendingState));
                ReleaseInFlightShardCount(pendingState);
                pendingState.CompletionTcs.TrySetResult();
                DisposeDocumentQuietly(doc);
            }
            else
            {
                scheduledDemotions++;
                RunDetachedFallbackDemotion(
                    registry,
                    pendingState,
                    activeDocuments,
                    shardIdCache,
                    versionVectorManager);
            }
        }

        return scheduledDemotions;
    }

    [AllowDetachedStripeDispatch]
    private void RunDetachedFallbackDemotion(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        PendingDocumentDemotionState pendingState,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        IShardVersionVectorManager versionVectorManager)
    {
        _ = DetachedTaskRunner.Run(async () =>
        {
            try
            {
                await pendingState.Document.FlushAsync(CancellationToken.None).ConfigureAwait(false);
                await pendingState.Document.CheckpointAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Failed to flush and checkpoint document {DocumentId} ({TypeAlias}) prior to fallback shard demotion.",
                    pendingState.Document.DocumentId,
                    pendingState.Document.TypeAlias);
            }
            finally
            {
                await FinalizeScheduledDocumentDemotionAsync(
                    registry,
                    pendingState,
                    activeDocuments,
                    shardIdCache,
                    versionVectorManager,
                    CancellationToken.None).ConfigureAwait(false);
            }
        }, CancellationToken.None);
    }

    [StripeExecutionContext]
    private async ValueTask FinalizeScheduledDocumentDemotionAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        PendingDocumentDemotionState pendingState,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ConcurrentDictionary<string, string> shardIdCache,
        IShardVersionVectorManager versionVectorManager,
        CancellationToken cancellationToken)
    {
        var doc = pendingState.Document;
        try
        {
            if (Interlocked.CompareExchange(
                    ref pendingState.State,
                    PendingDocumentDemotionState.StateCheckpointedAndFinalizing,
                    PendingDocumentDemotionState.StateInFlight) != PendingDocumentDemotionState.StateInFlight)
            {
                return;
            }

            EnsureServicesResolved();
            var registryMap = registry.ReadData().Documents;
            var isTombstoned =
                (registryMap.TryGetValue(pendingState.CanonicalKey, out var regEntry) && regEntry is { IsDeleted: true }) ||
                (registryMap.TryGetValue(doc.DocumentId, out regEntry) &&
                 regEntry is { IsDeleted: true } &&
                 (string.IsNullOrWhiteSpace(doc.TypeAlias) || string.Equals(regEntry.TypeAlias, doc.TypeAlias, StringComparison.Ordinal)));

            var returnedToLocal = false;
            if (!isTombstoned)
            {
                try
                {
                    returnedToLocal = await distributionManager.IsShardLocalAsync(doc.ShardId, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    returnedToLocal = false;
                }
            }

            if (returnedToLocal && activeDocuments.TryAdd(pendingState.CompositeKey, doc))
            {
                ReleaseInFlightShardCount(pendingState);
                cachedShardCatalogIndex?.IndexDocument(doc.ShardId, pendingState.CompositeKey);
                versionVectorManager.EnsureShardRegistered(doc.ShardId);
                if (cachedHandoffRegistry != null && cachedHandoffRegistry.TryRemoveHandoffShard(doc.ShardId, out var restoredHandoff))
                {
                    versionVectorManager.MergeShardState(
                        doc.ShardId,
                        new Ama.CRDT.Models.ShardVersionVectorMap { [doc.ShardId] = restoredHandoff.FinalDvv });
                }

                logger.LogDebug(
                    "Restored active CRDT document {DocumentId} ({TypeAlias}) after ring flap returned shard {ShardId} to local ownership.",
                    doc.DocumentId,
                    doc.TypeAlias,
                    doc.ShardId);
                return;
            }

            var demotedShardId = pendingState.ShardId;
            var remainingInFlightForShard = ReleaseInFlightShardCount(pendingState);

            if (isTombstoned)
            {
                cachedShardCatalogIndex?.RemoveDocument(pendingState.CompositeKey);
                cachedShardCatalogIndex?.RemoveDocument(pendingState.CanonicalKey);
                cachedHandoffRegistry?.RemoveDocumentKey(demotedShardId, pendingState.CompositeKey);
                cachedHandoffRegistry?.RemoveDocumentKey(demotedShardId, pendingState.CanonicalKey);
            }

            if (remainingInFlightForShard == 0)
            {
                var shardStillActive = IsShardReferencedByActiveDocuments(registry, activeDocuments, demotedShardId);
                if (!shardStillActive)
                {
                    if (cachedHandoffRegistry != null && !isTombstoned)
                    {
                        var shardSnapshot = versionVectorManager.GetShardSnapshot(demotedShardId);
                        if (!shardSnapshot.TryGetValue(demotedShardId, out var finalDvv))
                        {
                            var docLocalState = doc.GetLocalState();
                            if (!docLocalState.TryGetValue(demotedShardId, out finalDvv))
                            {
                                finalDvv = new Ama.CRDT.Models.DottedVersionVector();
                            }
                        }

                        cachedHandoffRegistry.RecordDemotedShard(demotedShardId, finalDvv, [pendingState.CanonicalKey]);
                    }

                    if (!HasInFlightDemotionsForShard(demotedShardId))
                    {
                        versionVectorManager.RemoveShard(demotedShardId);
                    }
                }
            }

            DisposeDocumentQuietly(doc);
        }
        finally
        {
            ReleaseInFlightShardCount(pendingState);
            inFlightDemotions.TryRemove(new KeyValuePair<string, PendingDocumentDemotionState>(pendingState.CompositeKey, pendingState));
            pendingState.CompletionTcs.TrySetResult();
        }
    }

    private static bool IsShardReferencedByActiveDocuments(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        string shardId)
    {
        if (string.Equals(registry.ShardId, shardId, StringComparison.Ordinal))
        {
            return true;
        }

        foreach (var remainingDoc in activeDocuments.Values)
        {
            if (string.Equals(remainingDoc.ShardId, shardId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private void IncrementInFlightDemotionCount(string shardId)
    {
        inFlightDemotionCountsByShard.AddOrUpdate(
            shardId,
            1,
            static (_, current) => current + 1);
    }

    private int ReleaseInFlightShardCount(PendingDocumentDemotionState pendingState)
    {
        if (!pendingState.TryMarkShardCountReleased())
        {
            return inFlightDemotionCountsByShard.TryGetValue(pendingState.ShardId, out var existing)
                ? Math.Max(0, existing)
                : 0;
        }

        var shardId = pendingState.ShardId;
        while (inFlightDemotionCountsByShard.TryGetValue(shardId, out var current))
        {
            if (current <= 1)
            {
                if (inFlightDemotionCountsByShard.TryRemove(new KeyValuePair<string, int>(shardId, current)))
                {
                    return 0;
                }
            }
            else if (inFlightDemotionCountsByShard.TryUpdate(shardId, current - 1, current))
            {
                return current - 1;
            }
        }

        return 0;
    }

    private bool HasInFlightDemotionsForShard(string shardId)
    {
        return inFlightDemotionCountsByShard.TryGetValue(shardId, out var count) && count > 0;
    }

    private static void DisposeDocumentQuietly(IDistributedCrdtDocument doc)
    {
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

    private void NotifyPromotedShardsForPull(IEnumerable<string> shardIds)
    {
        if (!options.EnableSharding)
        {
            return;
        }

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

    private static void RecordDemotedCatalogKey(
        ref Dictionary<string, HashSet<string>>? demotedCatalogKeysByShard,
        string shardId,
        string compositeKey)
    {
        demotedCatalogKeysByShard ??= new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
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
        Dictionary<string, HashSet<string>>? demotedCatalogKeysByShard,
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

        foreach (var inFlightShardKvp in inFlightDemotionCountsByShard)
        {
            if (inFlightShardKvp.Value > 0)
            {
                activeShards.Add(inFlightShardKvp.Key);
            }
        }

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