namespace Ama.Enterprise.CRDT.Distributed.Services;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.MapReduce;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

/// <summary>
/// Centralized gateway that manages distributed CRDT documents and coordinates topology, remote proxy calls, anti-entropy, and Map/Reduce jobs.
/// </summary>
public sealed class CrdtDocumentOrchestrator : ICrdtDocumentOrchestrator, IDocumentCommandTarget, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly IAsyncCrdtPatcher patcher;
    private readonly IShardDistributionManager distributionManager;
    private readonly ICrdtRemoteProxyClient remoteProxyClient;
    private readonly ICrdtMapReduceCoordinator mapReduceCoordinator;
    private readonly ICrdtAntiEntropyCoordinator antiEntropyCoordinator;
    private readonly IDocumentCommandPipeline commandPipeline;
    private readonly ICrdtTopologyReconciler topologyReconciler;
    private readonly IActiveDocumentCatalog documentCatalog;
    private readonly IDocumentPromoter documentPromoter;
    private readonly IStabilizedRingRebalanceScheduler ringRebalanceScheduler;
    private readonly IShardVersionVectorManager versionVectorManager;
    private readonly string scopeReplicaId;
    private readonly ICrdtOrchestratorObserver[] orchestratorObservers;
    private readonly ILogger<CrdtDocumentOrchestrator> logger;
    private readonly ICrdtStringPool stringPool;

    private DistributedCrdtScopeManager? scopeManager;
    private int scopeManagerResolved;
    private IDistributedCrdtScope? cachedParentScope;
    private ICrdtSnapshotPullCoordinator? snapshotPullCoordinator;
    private int snapshotPullCoordinatorResolved;

    private readonly SemaphoreSlim initializeLock = new(1, 1);
    private readonly TaskCompletionSource initializationGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentQueue<string> pendingRegistryDeltaKeys = new();

    private int deltaSyncPending;
    private int catalogSyncPending;
    private int ringRebalancePending;
    private int inFlightDirectPromotions;
    private int disposed;
    private int initializationStage = (int)OrchestratorInitializationStage.NotStarted;
    private int initializingCount;
    private int initializingOnTargetStripe;

    /// <inheritdoc />
    string IDocumentCommandTarget.ScopeReplicaId => scopeReplicaId;

    /// <inheritdoc />
    string IDocumentCommandTarget.DocumentId => Constants.SystemRegistryDocumentId;

    /// <inheritdoc />
    string IDocumentCommandTarget.ShardId => Constants.SystemRegistryDocumentId;

    /// <inheritdoc />
    bool IDocumentCommandTarget.IsInitialized => InitializationStage == OrchestratorInitializationStage.Initialized;

    /// <inheritdoc />
    bool IDocumentCommandTarget.IsExternallyInitializing =>
        Volatile.Read(ref initializingCount) > 0 && Volatile.Read(ref initializingOnTargetStripe) == 0;

    /// <inheritdoc />
    ValueTask IDocumentCommandTarget.WaitForInitializationGateAsync()
    {
        if (InitializationStage == OrchestratorInitializationStage.Initialized || Volatile.Read(ref disposed) != 0)
        {
            return ValueTask.CompletedTask;
        }

        return new ValueTask(initializationGate.Task);
    }

    /// <summary>
    /// Gets a value indicating whether the current execution context is already running inside this orchestrator's command processing loop.
    /// </summary>
    public bool IsCurrentThreadOrchestratorProcessor => commandPipeline.IsCurrentThreadProcessingTarget(this);

    private bool IsInsideObserverCallback => commandPipeline.CurrentExecutionFrame is { IsInsideObserverCallback: true };

    /// <summary>
    /// Gets the number of commands currently queued or executing across the shared scope command pipeline.
    /// </summary>
    public int PendingCommandCount => commandPipeline.PendingCommandCount;

    /// <summary>
    /// Gets a value indicating whether an anti-entropy dispatch or incoming state sync response is currently active.
    /// </summary>
    public bool IsAntiEntropyBusy => antiEntropyCoordinator.IsAntiEntropyBusy;

    /// <inheritdoc />
    public OrchestratorInitializationStage InitializationStage => (OrchestratorInitializationStage)Volatile.Read(ref initializationStage);

    /// <inheritdoc />
    public IDistributedCrdtDocument<CrdtRegistryState> Registry => documentCatalog.Registry!;

    /// <inheritdoc />
    public int ActiveDocumentCount => documentCatalog.ActiveDocumentCount;

    /// <summary>
    /// Gets the secondary O(1) <c>ShardId -&gt; CompositeKeys</c> catalog index maintained by this orchestrator.
    /// </summary>
    internal IShardCatalogIndex ShardCatalogIndex => documentCatalog.ShardCatalogIndex;

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtDocumentOrchestrator"/> class.
    /// </summary>
    public CrdtDocumentOrchestrator(
        IServiceProvider serviceProvider,
        IDistributedCrdtStorage storage,
        IAsyncCrdtPatcher patcher,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtDocumentOrchestrator> logger,
        IShardDistributionManager distributionManager,
        ICrdtRemoteProxyClient remoteProxyClient,
        ICrdtMapReduceCoordinator mapReduceCoordinator,
        ICrdtAntiEntropyCoordinator antiEntropyCoordinator,
        IEnumerable<ICrdtOrchestratorObserver> orchestratorObservers,
        IDistributedCrdtTelemetry telemetry,
        IDocumentFactoryRegistry documentFactoryRegistry,
        IDocumentCommandPipeline commandPipeline,
        ICrdtTopologyReconciler topologyReconciler,
        IShardCatalogIndex shardCatalogIndex,
        ICrdtStringPool stringPool,
        IShardVersionVectorManager? versionVectorManager = null,
        CrdtScopeContext? scopeContext = null,
        ReplicaContext? replicaContext = null,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        ICrdtSnapshotPullCoordinator? snapshotPullCoordinator = null,
        IShardIdProvider? shardIdProvider = null,
        IDocumentDemotionCoordinator? demotionCoordinator = null,
        IActiveDocumentCatalog? documentCatalog = null,
        IDocumentPromoter? documentPromoter = null,
        IStabilizedRingRebalanceScheduler? ringRebalanceScheduler = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serviceProvider);
        ArgumentNullException.ThrowIfNull(storage);
        ArgumentNullException.ThrowIfNull(telemetry);
        ArgumentNullException.ThrowIfNull(documentFactoryRegistry);
        ArgumentNullException.ThrowIfNull(shardCatalogIndex);

        this.serviceProvider = SystemRegistryServiceProvider.ResolveOrWrap(serviceProvider);
        this.patcher = patcher ?? throw new ArgumentNullException(nameof(patcher));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.remoteProxyClient = remoteProxyClient ?? throw new ArgumentNullException(nameof(remoteProxyClient));
        this.mapReduceCoordinator = mapReduceCoordinator ?? throw new ArgumentNullException(nameof(mapReduceCoordinator));
        this.antiEntropyCoordinator = antiEntropyCoordinator ?? throw new ArgumentNullException(nameof(antiEntropyCoordinator));
        ArgumentNullException.ThrowIfNull(orchestratorObservers);
        this.orchestratorObservers = orchestratorObservers as ICrdtOrchestratorObserver[] ?? new List<ICrdtOrchestratorObserver>(orchestratorObservers).ToArray();
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.commandPipeline = commandPipeline ?? throw new ArgumentNullException(nameof(commandPipeline));
        this.topologyReconciler = topologyReconciler ?? throw new ArgumentNullException(nameof(topologyReconciler));
        this.stringPool = stringPool ?? throw new ArgumentNullException(nameof(stringPool));
        this.versionVectorManager = versionVectorManager ?? this.serviceProvider.GetRequiredService<IShardVersionVectorManager>();

        var resolvedDemotionCoordinator = demotionCoordinator ?? this.serviceProvider.GetService<IDocumentDemotionCoordinator>();
        var resolvedHandoffRegistry = handoffRegistry ?? this.serviceProvider.GetService<IDemotedShardHandoffRegistry>();

        if (snapshotPullCoordinator is not null)
        {
            this.snapshotPullCoordinator = snapshotPullCoordinator;
            this.snapshotPullCoordinatorResolved = 1;
        }

        this.documentCatalog = documentCatalog
            ?? this.serviceProvider.GetService<IActiveDocumentCatalog>()
            ?? new ActiveDocumentCatalog(
                this.serviceProvider,
                documentFactoryRegistry,
                shardCatalogIndex,
                this.stringPool,
                resolvedDemotionCoordinator,
                shardIdProvider);

        this.documentPromoter = documentPromoter
            ?? this.serviceProvider.GetService<IDocumentPromoter>()
            ?? new DocumentPromoter(
                this.serviceProvider,
                this.documentCatalog,
                this.distributionManager,
                this.versionVectorManager,
                this.commandPipeline,
                telemetry,
                this.stringPool,
                options,
                this.serviceProvider.GetService<ILogger<DocumentPromoter>>() ?? NullLogger<DocumentPromoter>.Instance,
                resolvedDemotionCoordinator,
                resolvedHandoffRegistry,
                snapshotPullCoordinator);

        this.ringRebalanceScheduler = ringRebalanceScheduler
            ?? this.serviceProvider.GetService<IStabilizedRingRebalanceScheduler>()
            ?? new StabilizedRingRebalanceScheduler(
                options,
                this.serviceProvider.GetService<ILogger<StabilizedRingRebalanceScheduler>>() ?? NullLogger<StabilizedRingRebalanceScheduler>.Instance);

        var resolvedScopeContext = scopeContext ?? this.serviceProvider.GetService<CrdtScopeContext>();
        var resolvedReplicaContext = replicaContext ?? this.serviceProvider.GetService<ReplicaContext>();
        var resolvedScopeReplicaId = !string.IsNullOrWhiteSpace(resolvedScopeContext?.ReplicaId)
            ? resolvedScopeContext.ReplicaId
            : (!string.IsNullOrWhiteSpace(resolvedReplicaContext?.ReplicaId) ? resolvedReplicaContext.ReplicaId : "default-scope");
        this.scopeReplicaId = this.stringPool.GetOrAdd(resolvedScopeReplicaId);
    }

    /// <summary>
    /// Determines whether this orchestrator shares the specified scoped <see cref="IDocumentCommandPipeline"/> instance.
    /// </summary>
    internal bool SharesCommandPipeline(IDocumentCommandPipeline? pipeline) => ReferenceEquals(commandPipeline, pipeline);

    /// <summary>
    /// Determines in O(1) time whether the specified composite key is currently loaded in active local memory.
    /// </summary>
    internal bool HasActiveDocumentKey(string compositeKey) => documentCatalog.HasActiveDocumentKey(compositeKey);

    /// <summary>
    /// Fast-path lookup for a locally loaded document using a pre-resolved type alias and document identifier.
    /// </summary>
    internal IDistributedCrdtDocument<TState>? TryGetLocalDocumentFast<TState>(string documentId, string? resolvedTypeAlias) where TState : class, new() =>
        documentCatalog.TryGetLocalDocumentFast<TState>(documentId, resolvedTypeAlias);

    /// <summary>
    /// Attempts an O(1) lookup of an active or currently demoting in-memory document without promoting or scanning all documents.
    /// </summary>
    internal IDistributedCrdtDocument? TryGetActiveOrDemotingDocument(string documentId, string? typeAlias) =>
        documentCatalog.TryGetActiveOrDemotingDocument(documentId, typeAlias);

    /// <inheritdoc />
    public Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref disposed) != 0 ||
            (InitializationStage == OrchestratorInitializationStage.Initialized && documentCatalog.Registry != null))
        {
            return Task.CompletedTask;
        }

        return InitializeSlowAsync(cancellationToken);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task ReevaluateTopologyAsync(CancellationToken cancellationToken = default)
    {
        return ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <summary>
    /// Queues extracted delta registry keys without scheduling an orchestrator command, allowing an acknowledged caller to await a single delta pass.
    /// </summary>
    [StripeExecutionContext]
    internal void QueueRegistryDeltaKeys(IReadOnlyList<string> registryKeys)
    {
        ArgumentNullException.ThrowIfNull(registryKeys);

        for (int i = 0; i < registryKeys.Count; i++)
        {
            var key = registryKeys[i];
            if (!string.IsNullOrWhiteSpace(key))
            {
                pendingRegistryDeltaKeys.Enqueue(stringPool.GetOrAdd(key));
            }
        }
    }

    /// <summary>
    /// Non-blocking stripe-internal fast path that queues delta registry entry keys and schedules a coalesced delta reconciliation pass.
    /// </summary>
    [StripeExecutionContext]
    internal void EnqueueRegistryEntriesEvaluationFromStripe(IReadOnlyList<string> registryKeys)
    {
        ArgumentNullException.ThrowIfNull(registryKeys);

        var enqueuedAny = false;
        for (int i = 0; i < registryKeys.Count; i++)
        {
            var key = registryKeys[i];
            if (!string.IsNullOrWhiteSpace(key))
            {
                pendingRegistryDeltaKeys.Enqueue(stringPool.GetOrAdd(key));
                enqueuedAny = true;
            }
        }

        if (enqueuedAny)
        {
            TryScheduleTopologyCommandFromStripe(DocumentCommandType.ReconcileRegistryDelta, ref deltaSyncPending);
        }
    }

    /// <summary>
    /// Enqueues a batch of delta registry entry keys and schedules a single coalesced delta reconciliation pass.
    /// </summary>
    internal Task EnqueueRegistryEntriesEvaluationAsync(IReadOnlyList<string> registryKeys, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(registryKeys);

        var enqueuedAny = false;
        for (int i = 0; i < registryKeys.Count; i++)
        {
            var key = registryKeys[i];
            if (!string.IsNullOrWhiteSpace(key))
            {
                pendingRegistryDeltaKeys.Enqueue(stringPool.GetOrAdd(key));
                enqueuedAny = true;
            }
        }

        if (!enqueuedAny)
        {
            return Task.CompletedTask;
        }

        return ScheduleOrchestratorTopologyCommandFireAndForgetAsync(
            DocumentCommandType.ReconcileRegistryDelta,
            ref deltaSyncPending,
            cancellationToken);
    }

    /// <summary>
    /// Enqueues a delta topology re-evaluation for a specific registry entry key so single-document registry additions
    /// or deletions do not trigger an O(N) full registry scan.
    /// </summary>
    internal Task EnqueueRegistryEntryEvaluationAsync(string registryKey, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(registryKey))
        {
            return Task.CompletedTask;
        }

        pendingRegistryDeltaKeys.Enqueue(stringPool.GetOrAdd(registryKey));
        return ScheduleOrchestratorTopologyCommandFireAndForgetAsync(
            DocumentCommandType.ReconcileRegistryDelta,
            ref deltaSyncPending,
            cancellationToken);
    }

    /// <summary>
    /// Reconciles queued delta entries from the system registry in O(k) without scanning unrelated shards or running ring demotions.
    /// </summary>
    internal Task ReconcileRegistryDeltaAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        return ExecuteOrEnqueueTopologyCommandAsync(
            DocumentCommandType.ReconcileRegistryDelta,
            ref deltaSyncPending,
            deliveryMode,
            cancellationToken);
    }

    /// <summary>
    /// Reconciles the system registry catalog for promotions and tombstones without triggering ring demotions or outbound snapshot pushes.
    /// </summary>
    internal Task ReconcileRegistryCatalogAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        return ExecuteOrEnqueueTopologyCommandAsync(
            DocumentCommandType.ReconcileRegistryCatalog,
            ref catalogSyncPending,
            deliveryMode,
            cancellationToken);
    }

    /// <summary>
    /// Evaluates epoch-guarded consistent-hash ring shard ownership to promote newly owned shards and demote unowned shards.
    /// </summary>
    internal Task RebalanceShardRingAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        return ExecuteOrEnqueueTopologyCommandAsync(
            DocumentCommandType.RebalanceShardRing,
            ref ringRebalancePending,
            deliveryMode,
            cancellationToken);
    }

    /// <summary>
    /// Advances the reconciled catalog version stamp when no direct promotions or delta keys remain in flight.
    /// </summary>
    [StripeExecutionContext]
    internal void TryMarkCatalogSynchronized()
    {
        if (Volatile.Read(ref inFlightDirectPromotions) != 0 || !pendingRegistryDeltaKeys.IsEmpty)
        {
            return;
        }

        var registry = documentCatalog.Registry;
        if (registry is not DistributedCrdtDocument<CrdtRegistryState> concreteRegistry)
        {
            return;
        }

        var observedVersion = concreteRegistry.StateVersion;
        if (observedVersion <= 0 || Volatile.Read(ref inFlightDirectPromotions) != 0 || !pendingRegistryDeltaKeys.IsEmpty)
        {
            return;
        }

        topologyReconciler.TryMarkCatalogSynchronized(registry, pendingRegistryDeltaKeys, observedVersion);
        documentCatalog.ShardCatalogIndex.TryMarkSynchronized(registry, pendingRegistryDeltaKeys, observedVersion);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task EnsureRingEpochRebalancedAsync(CancellationToken cancellationToken = default)
    {
        return EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public Task EnsureRingEpochRebalancedAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return Task.CompletedTask;
        }

        ResolveSnapshotPullCoordinator()?.NotifyPeerTopologyChanged();

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            if (InitializationStage != OrchestratorInitializationStage.Initialized)
            {
                Interlocked.Exchange(ref ringRebalancePending, 1);
                return Task.CompletedTask;
            }

            if (!topologyReconciler.IsRingRebalanceRequired(documentCatalog.Registry))
            {
                ringRebalanceScheduler.CancelPending();
                return Task.CompletedTask;
            }

            if (ringRebalanceScheduler.ShouldStabilize)
            {
                ringRebalanceScheduler.Schedule(OnStabilizedRingRebalanceElapsedAsync);
                return Task.CompletedTask;
            }

            ringRebalanceScheduler.CancelPending();
            return ScheduleOrchestratorTopologyCommandFireAndForgetAsync(
                DocumentCommandType.RebalanceShardRing,
                ref ringRebalancePending,
                cancellationToken);
        }

        return ExecuteAcknowledgedEnsureRingRebalancedAsync(cancellationToken);
    }

    /// <inheritdoc />
    public Task ReevaluateTopologyAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        ringRebalanceScheduler.CancelPending();
        return ExecuteOrEnqueueTopologyCommandAsync(
            DocumentCommandType.ReevaluateTopology,
            ref ringRebalancePending,
            deliveryMode,
            cancellationToken);
    }

    /// <inheritdoc />
    public IReadOnlyList<IDistributedCrdtDocument> GetActiveDocuments() => documentCatalog.GetActiveDocuments();

    /// <inheritdoc />
    public IEnumerable<IDistributedCrdtDocument> EnumerateActiveDocuments(bool includeRegistry = true) =>
        documentCatalog.EnumerateActiveDocuments(includeRegistry);

    /// <inheritdoc />
    public IDistributedCrdtDocument<TState>? TryGetLocalDocument<TState>(string documentId) where TState : class, new() =>
        documentCatalog.TryGetLocalDocument<TState>(documentId);

    /// <inheritdoc />
    public ValueTask<bool> DocumentExistsAsync(string documentId, CancellationToken cancellationToken = default) =>
        new(documentCatalog.DocumentExists(documentId, null));

    /// <inheritdoc />
    public ValueTask<bool> DocumentExistsAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new() =>
        new(documentCatalog.DocumentExists<TState>(documentId));

    /// <inheritdoc />
    public ValueTask<bool> DocumentExistsAsync(string documentId, string? typeAlias, CancellationToken cancellationToken = default) =>
        new(documentCatalog.DocumentExists(documentId, typeAlias));

    /// <inheritdoc />
    public ValueTask<string?> TryGetShardIdAsync(string documentId, CancellationToken cancellationToken = default) =>
        new(documentCatalog.TryGetShardId(documentId, null));

    /// <inheritdoc />
    public ValueTask<string?> TryGetShardIdAsync(string documentId, string? typeAlias, CancellationToken cancellationToken = default) =>
        new(documentCatalog.TryGetShardId(documentId, typeAlias));

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async ValueTask<IDistributedCrdtDocument?> ResolveOrPromoteLocalDocumentAsync(
        string documentId,
        string? typeAlias = null,
        CancellationToken cancellationToken = default)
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

        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        var registry = documentCatalog.Registry;
        if (registry != null && string.Equals(registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return registry;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (documentCatalog.ActiveDocuments.TryGetValue(compositeKey, out var existingTypedDoc))
            {
                return existingTypedDoc;
            }
        }
        else
        {
            if (documentCatalog.ActiveDocuments.TryGetValue(documentId, out var existingDoc))
            {
                return existingDoc;
            }

            foreach (var doc in documentCatalog.ActiveDocuments.Values)
            {
                if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal))
                {
                    return doc;
                }
            }
        }

        var resolvedAlias = documentCatalog.ResolvePromotableTypeAlias(documentId, typeAlias, out _);
        if (string.IsNullOrWhiteSpace(resolvedAlias))
        {
            return null;
        }

        var resolvedKey = CrdtRegistryEntry.GetRegistryKey(resolvedAlias, documentId);
        if (documentCatalog.ActiveDocuments.TryGetValue(resolvedKey, out var alreadyActiveDoc))
        {
            return alreadyActiveDoc;
        }

        var factory = documentCatalog.ResolveDocumentFactory(resolvedAlias);
        if (factory == null)
        {
            return null;
        }

        var shardId = documentCatalog.GetOrAddCachedShardId(resolvedKey, documentId, factory);
        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        if (IsCurrentThreadOrchestratorProcessor && !IsInsideObserverCallback)
        {
            await ProcessPromoteDocumentInternalAsync(documentId, resolvedAlias, cancellationToken).ConfigureAwait(false);
            documentCatalog.ActiveDocuments.TryGetValue(resolvedKey, out var inlinePromotedDoc);
            return inlinePromotedDoc;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.CreateDocument;
        cmd.DocumentId = documentId;
        cmd.TypeAlias = resolvedAlias;
        cmd.CancellationToken = cancellationToken;

        try
        {
            await commandPipeline.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            commandPipeline.ReturnCommand(cmd);
        }

        documentCatalog.ActiveDocuments.TryGetValue(resolvedKey, out var promotedDoc);
        return promotedDoc;
    }

    /// <inheritdoc />
    public async ValueTask<byte[]> TryLoadStoredDocumentSnapshotBytesAsync(
        string documentId,
        string? typeAlias = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Array.Empty<byte>();
        }

        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        var registry = documentCatalog.Registry;
        if (registry != null && string.Equals(registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            var registrySnapshot = await registry.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
            return registrySnapshot.SnapshotData;
        }

        var resolvedAlias = typeAlias;
        if (documentCatalog.TryFindRegistryEntry(documentId, resolvedAlias, out var entry) && entry != null)
        {
            if (entry.IsDeleted)
            {
                return Array.Empty<byte>();
            }

            if (string.IsNullOrWhiteSpace(resolvedAlias))
            {
                resolvedAlias = entry.TypeAlias;
            }
        }

        if (string.IsNullOrWhiteSpace(resolvedAlias))
        {
            return Array.Empty<byte>();
        }

        resolvedAlias = stringPool.GetOrAdd(resolvedAlias);
        var factory = documentCatalog.ResolveDocumentFactory(resolvedAlias);
        if (factory == null)
        {
            return Array.Empty<byte>();
        }

        if (!commandPipeline.IsCurrentThreadPipelineProcessor)
        {
            await topologyReconciler.WaitForDocumentDemotionIfPendingAsync(documentId, resolvedAlias, cancellationToken).ConfigureAwait(false);
        }

        var compositeKey = CrdtRegistryEntry.GetRegistryKey(resolvedAlias, documentId);
        var shardId = documentCatalog.GetOrAddCachedShardId(compositeKey, documentId, factory);
        return await factory.TryLoadSerializedDocumentFromStorageAsync(serviceProvider, shardId, documentId, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async ValueTask<TState> GetDocumentDataAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);

        var localTypedDoc = documentCatalog.TryGetLocalDocument<TState>(documentId);
        if (localTypedDoc != null)
        {
            return localTypedDoc.ReadData();
        }

        var documentTypeAlias = documentCatalog.GetTypeAlias<TState>();
        var shardId = documentCatalog.GetShardId<TState>(documentId);
        var isLocal = await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false);

        if (isLocal)
        {
            var promotedDoc = await ResolveOrPromoteLocalDocumentAsync(documentId, documentTypeAlias, cancellationToken).ConfigureAwait(false);
            if (promotedDoc is IDistributedCrdtDocument<TState> promotedTypedDoc)
            {
                return promotedTypedDoc.ReadData();
            }
        }

        var remoteDoc = await remoteProxyClient.GetRemoteDocumentStateAsync<TState>(documentId, shardId, documentTypeAlias, cancellationToken).ConfigureAwait(false);
        return remoteDoc.Data!;
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async ValueTask<CrdtDocument<TState>> GetDocumentStateAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);

        var localTypedDoc = documentCatalog.TryGetLocalDocument<TState>(documentId);
        if (localTypedDoc != null)
        {
            return localTypedDoc.ReadFullDocument();
        }

        var documentTypeAlias = documentCatalog.GetTypeAlias<TState>();
        var shardId = documentCatalog.GetShardId<TState>(documentId);
        var isLocal = await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false);

        if (isLocal)
        {
            var promotedDoc = await ResolveOrPromoteLocalDocumentAsync(documentId, documentTypeAlias, cancellationToken).ConfigureAwait(false);
            if (promotedDoc is IDistributedCrdtDocument<TState> promotedTypedDoc)
            {
                return promotedTypedDoc.ReadFullDocument();
            }
        }

        return await remoteProxyClient.GetRemoteDocumentStateAsync<TState>(documentId, shardId, documentTypeAlias, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task<bool> ApplyIntentAsync<TState>(string documentId, IOperationIntent intent, string targetProperty, CancellationToken cancellationToken = default) where TState : class, new()
    {
        return ApplyIntentAsync<TState>(documentId, intent, targetProperty, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<bool> ApplyIntentAsync<TState>(
        string documentId,
        IOperationIntent intent,
        string targetProperty,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        ArgumentNullException.ThrowIfNull(intent);

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrEmpty(targetProperty))
        {
            targetProperty = stringPool.GetOrAdd(targetProperty);
        }

        var registry = documentCatalog.Registry;
        if (registry != null && string.Equals(registry.DocumentId, documentId, StringComparison.Ordinal) && registry is IDistributedCrdtDocument<TState> registryTyped)
        {
            if (deliveryMode == IntentDeliveryMode.Acknowledged && registryTyped is DistributedCrdtDocument<CrdtRegistryState> concreteRegistry)
            {
                var applied = await concreteRegistry.ApplyRemoteIntentWithTriggerModeAsync(
                    intent,
                    targetProperty,
                    patcher,
                    deliveryMode,
                    RegistryObserverTriggerMode.QueueKeysOnly,
                    cancellationToken).ConfigureAwait(false);

                if (applied)
                {
                    await ReconcilePendingRegistryMutationsAfterAcknowledgedWriteAsync(cancellationToken).ConfigureAwait(false);
                }

                return applied;
            }

            var fallbackApplied = await registryTyped.ApplyRemoteIntentAsync(intent, targetProperty, patcher, deliveryMode, cancellationToken).ConfigureAwait(false);
            if (fallbackApplied && deliveryMode == IntentDeliveryMode.Acknowledged)
            {
                await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
            }

            return fallbackApplied;
        }

        var fastTypedDoc = documentCatalog.TryGetLocalDocument<TState>(documentId);
        if (fastTypedDoc != null)
        {
            return await fastTypedDoc.ApplyRemoteIntentAsync(intent, targetProperty, patcher, deliveryMode, cancellationToken).ConfigureAwait(false);
        }

        var documentTypeAlias = documentCatalog.GetTypeAlias<TState>();
        var shardId = documentCatalog.GetShardId<TState>(documentId);
        var isLocal = await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false);

        if (isLocal)
        {
            var activeDoc = await ResolveOrPromoteLocalDocumentForDeliveryModeAsync(documentId, documentTypeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
            if (activeDoc is IDistributedCrdtDocument<TState> typedDoc)
            {
                return await typedDoc.ApplyRemoteIntentAsync(intent, targetProperty, patcher, deliveryMode, cancellationToken).ConfigureAwait(false);
            }
        }

        return await remoteProxyClient.ForwardIntentAsync(
            documentId,
            shardId,
            documentTypeAlias,
            intent,
            targetProperty,
            deliveryMode,
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task ApplyPatchAsync<TState>(string documentId, CrdtPatch patch, CancellationToken cancellationToken = default) where TState : class, new()
    {
        return ApplyPatchAsync<TState>(documentId, patch, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public async Task ApplyPatchAsync<TState>(
        string documentId,
        CrdtPatch patch,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        if (patch.Operations == null || patch.Operations.Count == 0)
        {
            return;
        }

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);

        var registry = documentCatalog.Registry;
        if (registry != null && string.Equals(registry.DocumentId, documentId, StringComparison.Ordinal) && registry is IDistributedCrdtDocument<TState> registryTyped)
        {
            if (deliveryMode == IntentDeliveryMode.Acknowledged && registryTyped is DistributedCrdtDocument<CrdtRegistryState> concreteRegistry)
            {
                await concreteRegistry.ApplyPatchWithTriggerModeAsync(
                    patch,
                    deliveryMode,
                    RegistryObserverTriggerMode.QueueKeysOnly,
                    cancellationToken).ConfigureAwait(false);

                await ReconcilePendingRegistryMutationsAfterAcknowledgedWriteAsync(cancellationToken).ConfigureAwait(false);
                return;
            }

            await registryTyped.ApplyPatchAsync(patch, deliveryMode, cancellationToken).ConfigureAwait(false);
            if (deliveryMode == IntentDeliveryMode.Acknowledged)
            {
                await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        var fastTypedDoc = documentCatalog.TryGetLocalDocument<TState>(documentId);
        if (fastTypedDoc != null)
        {
            await fastTypedDoc.ApplyPatchAsync(patch, deliveryMode, cancellationToken).ConfigureAwait(false);
            return;
        }

        var documentTypeAlias = documentCatalog.GetTypeAlias<TState>();
        var shardId = documentCatalog.GetShardId<TState>(documentId);
        var isLocal = await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false);

        if (isLocal)
        {
            var activeDoc = await ResolveOrPromoteLocalDocumentForDeliveryModeAsync(documentId, documentTypeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
            if (activeDoc is IDistributedCrdtDocument<TState> typedDoc)
            {
                await typedDoc.ApplyPatchAsync(patch, deliveryMode, cancellationToken).ConfigureAwait(false);
                return;
            }
        }

        await remoteProxyClient.ForwardPatchAsync(documentId, shardId, documentTypeAlias, patch, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task CreateDocumentAsync(string documentId, string typeAlias, CancellationToken cancellationToken = default)
    {
        return CreateDocumentAsync(documentId, typeAlias, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public async Task CreateDocumentAsync(
        string documentId,
        string typeAlias,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            throw new ArgumentException("Type alias cannot be null or empty.", nameof(typeAlias));
        }

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);
        typeAlias = stringPool.GetOrAdd(typeAlias);

        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        var registry = documentCatalog.Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var registryKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        var intent = new MapSetIntent(registryKey, new CrdtRegistryEntry(documentId, typeAlias, false));

        if (registry is DistributedCrdtDocument<CrdtRegistryState> concreteRegistry)
        {
            if (deliveryMode == IntentDeliveryMode.FireAndForget)
            {
                var promotedLocalDoc = await EnsureLocalDocumentRegisteredForFireAndForgetAsync(
                    documentId,
                    typeAlias,
                    isBrandNewCreation: true,
                    cancellationToken).ConfigureAwait(false);

                var ffTriggerMode = promotedLocalDoc is not null
                    ? RegistryObserverTriggerMode.SuppressAll
                    : RegistryObserverTriggerMode.Default;

                var ffApplied = await concreteRegistry.ApplyRemoteIntentWithTriggerModeAsync(
                    intent,
                    nameof(CrdtRegistryState.Documents),
                    patcher,
                    deliveryMode,
                    ffTriggerMode,
                    cancellationToken).ConfigureAwait(false);

                LogDocumentCreationIntentResult(ffApplied, documentId, typeAlias);
                return;
            }

            Interlocked.Increment(ref inFlightDirectPromotions);
            try
            {
                var applied = await concreteRegistry.ApplyRemoteIntentWithTriggerModeAsync(
                    intent,
                    nameof(CrdtRegistryState.Documents),
                    patcher,
                    deliveryMode,
                    RegistryObserverTriggerMode.SuppressAll,
                    cancellationToken).ConfigureAwait(false);

                if (applied)
                {
                    await ScheduleOrAwaitSingleDocumentPromotionAsync(documentId, typeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
                }

                LogDocumentCreationIntentResult(applied, documentId, typeAlias);
            }
            finally
            {
                if (Interlocked.Decrement(ref inFlightDirectPromotions) == 0)
                {
                    TryMarkCatalogSynchronized();
                }
            }

            return;
        }

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            await EnsureLocalDocumentRegisteredForFireAndForgetAsync(documentId, typeAlias, isBrandNewCreation: true, cancellationToken).ConfigureAwait(false);
        }

        var fallbackSuccess = await registry.ApplyRemoteIntentAsync(
            intent,
            nameof(CrdtRegistryState.Documents),
            patcher,
            deliveryMode,
            cancellationToken).ConfigureAwait(false);

        if (fallbackSuccess && deliveryMode != IntentDeliveryMode.FireAndForget)
        {
            await ScheduleOrAwaitSingleDocumentPromotionAsync(documentId, typeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
        }

        LogDocumentCreationIntentResult(fallbackSuccess, documentId, typeAlias);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task DeleteDocumentAsync(string documentId, CancellationToken cancellationToken = default)
    {
        return DeleteDocumentAsync(documentId, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public Task DeleteDocumentAsync(string documentId, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        return DeleteDocumentInternalAsync(documentId, null, deliveryMode, cancellationToken);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task DeleteDocumentAsync(string documentId, string typeAlias, CancellationToken cancellationToken = default)
    {
        return DeleteDocumentAsync(documentId, typeAlias, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public Task DeleteDocumentAsync(string documentId, string typeAlias, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            throw new ArgumentException("Type alias cannot be null or empty.", nameof(typeAlias));
        }

        return DeleteDocumentInternalAsync(documentId, typeAlias, deliveryMode, cancellationToken);
    }

    /// <inheritdoc />
    public Task ProvideSnapshotAsync(string documentId, string targetReplicaId, PeerId targetPeerId, CancellationToken cancellationToken = default)
    {
        return antiEntropyCoordinator.ProvideSnapshotAsync(this, documentId, null, targetReplicaId, targetPeerId, null, null, cancellationToken);
    }

    /// <inheritdoc />
    public Task ProvideSnapshotAsync(string documentId, string? typeAlias, string targetReplicaId, PeerId targetPeerId, CancellationToken cancellationToken = default)
    {
        return antiEntropyCoordinator.ProvideSnapshotAsync(this, documentId, typeAlias, targetReplicaId, targetPeerId, null, null, cancellationToken);
    }

    /// <inheritdoc />
    public Task ProvideSnapshotAsync(
        string documentId,
        string? typeAlias,
        string targetReplicaId,
        PeerId targetPeerId,
        IReadOnlyList<string>? shardDocumentIds,
        ShardVersionVectorMap? consistentGlobalState = null,
        CancellationToken cancellationToken = default)
    {
        return antiEntropyCoordinator.ProvideSnapshotAsync(
            this,
            documentId,
            typeAlias,
            targetReplicaId,
            targetPeerId,
            shardDocumentIds,
            consistentGlobalState,
            cancellationToken);
    }

    /// <inheritdoc />
    public Task<CrdtAntiEntropyWorkLoadDto> EvaluateAndDispatchAntiEntropyStateAsync(CancellationToken cancellationToken = default)
    {
        return antiEntropyCoordinator.EvaluateAndDispatchAntiEntropyStateAsync(this, cancellationToken);
    }

    /// <inheritdoc />
    public Task DispatchAntiEntropyStateAsync(CancellationToken cancellationToken = default)
    {
        return antiEntropyCoordinator.DispatchAntiEntropyStateAsync(this, cancellationToken);
    }

    /// <inheritdoc />
    public Task DispatchAntiEntropyStateAsync(PeerId targetPeerId, CancellationToken cancellationToken = default)
    {
        return antiEntropyCoordinator.DispatchAntiEntropyStateAsync(this, targetPeerId, cancellationToken);
    }

    /// <inheritdoc />
    public Task DispatchTopologyAnnouncementAsync(PeerId targetPeerId, CancellationToken cancellationToken = default)
    {
        return antiEntropyCoordinator.DispatchTopologyAnnouncementAsync(this, targetPeerId, cancellationToken);
    }

    /// <summary>
    /// Attempts to acquire a global anti-entropy work scope if the node is not overloaded or already busy.
    /// </summary>
    public IDisposable? TryAcquireAntiEntropyWorkScope()
    {
        return antiEntropyCoordinator.TryAcquireAntiEntropyWorkScope(PendingCommandCount);
    }

    /// <summary>
    /// Attempts to acquire a per-shard anti-entropy work scope if the shard and node queues are not busy.
    /// </summary>
    public IDisposable? TryAcquireAntiEntropyWorkScope(string shardId)
    {
        return antiEntropyCoordinator.TryAcquireAntiEntropyWorkScope(shardId, PendingCommandCount);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        await commandPipeline.FlushAsync(cancellationToken).ConfigureAwait(false);

        if (InitializationStage == OrchestratorInitializationStage.Initialized && Volatile.Read(ref disposed) == 0)
        {
            var reconciledAny = false;
            var registry = documentCatalog.Registry;

            if (topologyReconciler.IsRingRebalanceRequired(registry))
            {
                await EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                reconciledAny = true;
            }
            else
            {
                ringRebalanceScheduler.CancelPending();

                if (!pendingRegistryDeltaKeys.IsEmpty || Volatile.Read(ref deltaSyncPending) != 0)
                {
                    await ReconcileRegistryDeltaAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                    reconciledAny = true;
                }

                if (Volatile.Read(ref catalogSyncPending) != 0 || topologyReconciler.IsCatalogDiffRequired(registry))
                {
                    await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                    reconciledAny = true;
                }
            }

            if (reconciledAny)
            {
                await commandPipeline.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        if (!commandPipeline.IsCurrentThreadPipelineProcessor)
        {
            await topologyReconciler.WaitForPendingDemotionsAsync(cancellationToken).ConfigureAwait(false);
        }

        var currentRegistry = documentCatalog.Registry;
        if (currentRegistry != null)
        {
            await currentRegistry.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        foreach (var doc in documentCatalog.ActiveDocuments.Values)
        {
            await doc.FlushAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async Task<TResult> ExecuteMapReduceAsync<TState, TInput, TAccumulate, TResult>(
        TInput input,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        var resultDto = await ExecuteMapReduceAsync<TState, TInput, TAccumulate, TResult>(
            input,
            default,
            cancellationToken).ConfigureAwait(false);
        return resultDto.Result;
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task<TResult> QueryClusterAsync<TState, TQuery, TResult>(
        TQuery query,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        return ExecuteMapReduceAsync<TState, TQuery, TResult, TResult>(query, cancellationToken);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task<CrdtMapReduceResultDto<TResult>> QueryClusterAsync<TState, TQuery, TResult>(
        TQuery query,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        return ExecuteMapReduceAsync<TState, TQuery, TResult, TResult>(query, scope, cancellationToken);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task<CrdtMapReduceResultDto<TResult>> ExecuteMapReduceAsync<TState, TInput, TAccumulate, TResult>(
        TInput input,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        return mapReduceCoordinator.ExecuteMapReduceAsync<TState, TInput, TAccumulate, TResult>(
            this,
            documentCatalog.GetTypeAlias<TState>(),
            input,
            scope,
            cancellationToken);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    async Task IDocumentCommandTarget.ExecuteCommandInternalAsync(PooledDocumentCommand cmd)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        switch (cmd.Type)
        {
            case DocumentCommandType.Initialize:
                await ProcessInitializeInternalAsync(cmd.CancellationToken).ConfigureAwait(false);
                break;
            case DocumentCommandType.CreateDocument:
                await ProcessPromoteDocumentInternalAsync(cmd.DocumentId!, cmd.TypeAlias!, cmd.CancellationToken).ConfigureAwait(false);
                break;
            case DocumentCommandType.ReconcileRegistryDelta:
            case DocumentCommandType.ReconcileRegistryCatalog:
            case DocumentCommandType.RebalanceShardRing:
            case DocumentCommandType.ReevaluateTopology:
                await DispatchTopologyReconciliationByTypeAsync(cmd.Type, cmd.CancellationToken).ConfigureAwait(false);
                break;
            case DocumentCommandType.NotifyTopologyChanged:
                await NotifyTopologyChangedAsync(cmd.CancellationToken).ConfigureAwait(false);
                break;
            case DocumentCommandType.FlushBarrier:
                break;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        initializationGate.TrySetResult();
        ringRebalanceScheduler.Dispose();
        documentCatalog.ClearAndDisposeAll();
        initializeLock.Dispose();
    }

    private ValueTask WaitForOrchestratorInitializedAsync(CancellationToken cancellationToken)
    {
        if (InitializationStage == OrchestratorInitializationStage.Initialized || Volatile.Read(ref disposed) != 0)
        {
            return ValueTask.CompletedTask;
        }

        return new ValueTask(initializationGate.Task.WaitAsync(cancellationToken));
    }

    private async Task InitializeSlowAsync(CancellationToken cancellationToken)
    {
        await initializeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref disposed) != 0 ||
                (InitializationStage == OrchestratorInitializationStage.Initialized && documentCatalog.Registry != null))
            {
                return;
            }

            await ProcessInitializeInternalAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            initializeLock.Release();
        }
    }

    [StripeExecutionContext]
    private async Task ProcessInitializeInternalAsync(CancellationToken cancellationToken)
    {
        if (InitializationStage == OrchestratorInitializationStage.Initialized && documentCatalog.Registry != null)
        {
            return;
        }

        var runningOnOwnStripe = IsCurrentThreadOrchestratorProcessor;
        if (runningOnOwnStripe)
        {
            Interlocked.Increment(ref initializingOnTargetStripe);
        }

        Interlocked.Increment(ref initializingCount);
        Volatile.Write(ref initializationStage, (int)OrchestratorInitializationStage.Initializing);

        try
        {
            var registryState = new CrdtRegistryState();
            var registryDocument = DocumentFactory<CrdtRegistryState>.CreateDocumentInstance(
                serviceProvider,
                registryState,
                Constants.SystemRegistryDocumentId,
                stringPool);
            documentCatalog.SetRegistry(registryDocument);

            await registryDocument.InitializeAsync(cancellationToken).ConfigureAwait(false);

            versionVectorManager.EnsureShardRegistered(registryDocument.ShardId);

            ringRebalanceScheduler.CancelPending();
            Interlocked.Exchange(ref deltaSyncPending, 0);
            Interlocked.Exchange(ref catalogSyncPending, 0);
            Interlocked.Exchange(ref ringRebalancePending, 0);

            var initialOutcome = await topologyReconciler.RebalanceShardRingAsync(
                registryDocument,
                pendingRegistryDeltaKeys,
                documentCatalog.ActiveDocuments,
                documentCatalog.ShardIdCache,
                forceRebalance: true,
                cancellationToken).ConfigureAwait(false);

            Volatile.Write(ref initializationStage, (int)OrchestratorInitializationStage.Initialized);
            initializationGate.TrySetResult();

            if (initialOutcome.TopologyChanged)
            {
                await NotifyTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
            }

            if (Interlocked.Exchange(ref ringRebalancePending, 0) != 0 && topologyReconciler.IsRingRebalanceRequired(registryDocument))
            {
                ScheduleRingRebalanceFromStripe();
            }

            if (Volatile.Read(ref ringRebalancePending) == 0)
            {
                if (Interlocked.Exchange(ref catalogSyncPending, 0) != 0 || topologyReconciler.IsCatalogDiffRequired(registryDocument))
                {
                    TryScheduleTopologyCommandFromStripe(DocumentCommandType.ReconcileRegistryCatalog, ref catalogSyncPending);
                }
                else if (Interlocked.Exchange(ref deltaSyncPending, 0) != 0 || !pendingRegistryDeltaKeys.IsEmpty)
                {
                    TryScheduleTopologyCommandFromStripe(DocumentCommandType.ReconcileRegistryDelta, ref deltaSyncPending);
                }
            }
        }
        catch
        {
            Volatile.Write(ref initializationStage, (int)OrchestratorInitializationStage.NotStarted);
            throw;
        }
        finally
        {
            Interlocked.Decrement(ref initializingCount);
            if (runningOnOwnStripe)
            {
                Interlocked.Decrement(ref initializingOnTargetStripe);
            }
        }
    }

    [StripeExecutionContext]
    private async Task ProcessPromoteDocumentInternalAsync(string documentId, string typeAlias, CancellationToken cancellationToken)
    {
        var outcome = await documentPromoter.PromoteLocalDocumentOnStripeAsync(
            documentId,
            typeAlias,
            this,
            cancellationToken).ConfigureAwait(false);

        if (outcome.WasNewlyPromoted)
        {
            await NotifyTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask<IDistributedCrdtDocument?> ResolveOrPromoteLocalDocumentForDeliveryModeAsync(
        string documentId,
        string? typeAlias,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken)
    {
        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var resolvedAlias = documentCatalog.ResolvePromotableTypeAlias(documentId, typeAlias, out _);
            if (!string.IsNullOrWhiteSpace(resolvedAlias))
            {
                return await EnsureLocalDocumentRegisteredForFireAndForgetAsync(
                    documentId,
                    resolvedAlias,
                    isBrandNewCreation: false,
                    cancellationToken).ConfigureAwait(false);
            }

            return null;
        }

        return await ResolveOrPromoteLocalDocumentAsync(documentId, typeAlias, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<IDistributedCrdtDocument?> EnsureLocalDocumentRegisteredForFireAndForgetAsync(
        string documentId,
        string typeAlias,
        bool isBrandNewCreation,
        CancellationToken cancellationToken)
    {
        var scheduleInitOnTargetStripe = IsInsideObserverCallback || commandPipeline.IsCurrentThreadPipelineProcessor;
        var outcome = await documentPromoter.EnsureLocalDocumentForFireAndForgetAsync(
            documentId,
            typeAlias,
            isBrandNewCreation,
            scheduleInitOnTargetStripe,
            this,
            cancellationToken).ConfigureAwait(false);

        if (outcome.WasNewlyPromoted)
        {
            await NotifyOrScheduleTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
        }

        return outcome.Document;
    }

    private async Task ScheduleOrAwaitSingleDocumentPromotionAsync(
        string documentId,
        string typeAlias,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken)
    {
        var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (documentCatalog.ActiveDocuments.TryGetValue(compositeKey, out var existingDoc))
        {
            documentCatalog.ShardCatalogIndex.IndexDocument(existingDoc.ShardId, compositeKey);
            return;
        }

        var factory = documentCatalog.ResolveDocumentFactory(typeAlias);
        if (factory == null)
        {
            return;
        }

        var shardId = documentCatalog.GetOrAddCachedShardId(compositeKey, documentId, factory);
        documentCatalog.ShardCatalogIndex.IndexDocument(shardId, compositeKey);

        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        if (IsCurrentThreadOrchestratorProcessor && !IsInsideObserverCallback)
        {
            await ProcessPromoteDocumentInternalAsync(documentId, typeAlias, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var ffCmd = commandPipeline.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.CreateDocument;
            ffCmd.DocumentId = documentId;
            ffCmd.TypeAlias = typeAlias;
            ffCmd.IsFireAndForget = true;
            ffCmd.CancellationToken = CancellationToken.None;

            try
            {
                if (commandPipeline.TryEnqueueFireAndForget(ffCmd))
                {
                    return;
                }
            }
            catch
            {
                commandPipeline.ReturnCommand(ffCmd);
                throw;
            }

            if (commandPipeline.IsCurrentThreadPipelineProcessor)
            {
                commandPipeline.ReturnCommand(ffCmd);
                _ = ReconcileRegistryCatalogAsync(IntentDeliveryMode.FireAndForget, CancellationToken.None);
                return;
            }

            try
            {
                await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                commandPipeline.ReturnCommand(ffCmd);
                throw;
            }

            return;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.CreateDocument;
        cmd.DocumentId = documentId;
        cmd.TypeAlias = typeAlias;
        cmd.CancellationToken = cancellationToken;

        try
        {
            await commandPipeline.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            commandPipeline.ReturnCommand(cmd);
        }
    }

    private async Task ReconcilePendingRegistryMutationsAfterAcknowledgedWriteAsync(CancellationToken cancellationToken)
    {
        if (!pendingRegistryDeltaKeys.IsEmpty)
        {
            await ReconcileRegistryDeltaAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
        }
        else if (topologyReconciler.IsCatalogDiffRequired(documentCatalog.Registry))
        {
            await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
        }
    }

    private Task ExecuteOrEnqueueTopologyCommandAsync(
        DocumentCommandType commandType,
        ref int pendingFlag,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken)
    {
        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            return ScheduleOrchestratorTopologyCommandFireAndForgetAsync(commandType, ref pendingFlag, cancellationToken);
        }

        return ExecuteAcknowledgedTopologyCommandAsync(commandType, cancellationToken);
    }

    private async Task ExecuteAcknowledgedTopologyCommandAsync(
        DocumentCommandType commandType,
        CancellationToken cancellationToken)
    {
        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        if (IsCurrentThreadOrchestratorProcessor && !IsInsideObserverCallback)
        {
            await DispatchTopologyReconciliationByTypeAsync(commandType, cancellationToken).ConfigureAwait(false);
            return;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = commandType;
        cmd.CancellationToken = cancellationToken;

        try
        {
            await commandPipeline.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            commandPipeline.ReturnCommand(cmd);
        }

        if ((commandType is DocumentCommandType.RebalanceShardRing or DocumentCommandType.ReevaluateTopology) &&
            !commandPipeline.IsCurrentThreadPipelineProcessor)
        {
            await topologyReconciler.WaitForPendingDemotionsAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private Task ScheduleOrchestratorTopologyCommandFireAndForgetAsync(
        DocumentCommandType commandType,
        ref int pendingFlag,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return Task.CompletedTask;
        }

        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            Interlocked.Exchange(ref pendingFlag, 1);
            return Task.CompletedTask;
        }

        if (Interlocked.Exchange(ref pendingFlag, 1) == 1)
        {
            return Task.CompletedTask;
        }

        return EnqueueFireAndForgetTopologyCommandCoreAsync(commandType, cancellationToken);
    }

    private async Task EnqueueFireAndForgetTopologyCommandCoreAsync(
        DocumentCommandType commandType,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            ResetPendingFlagForCommandType(commandType);
            return;
        }

        var ffCmd = commandPipeline.RentCommand();
        ffCmd.Target = this;
        ffCmd.Type = commandType;
        ffCmd.PriorityOverride = CrdtCommandPriority.Normal;
        ffCmd.IsFireAndForget = true;
        ffCmd.CancellationToken = CancellationToken.None;

        try
        {
            if (commandPipeline.TryEnqueueFireAndForget(ffCmd))
            {
                return;
            }
        }
        catch
        {
            ResetPendingFlagForCommandType(commandType);
            commandPipeline.ReturnCommand(ffCmd);
            throw;
        }

        if (Volatile.Read(ref disposed) != 0)
        {
            ResetPendingFlagForCommandType(commandType);
            commandPipeline.ReturnCommand(ffCmd);
            return;
        }

        if (IsCurrentThreadOrchestratorProcessor && !IsInsideObserverCallback)
        {
            ResetPendingFlagForCommandType(commandType);
            commandPipeline.ReturnCommand(ffCmd);
            await DispatchTopologyReconciliationByTypeAsync(commandType, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            ResetPendingFlagForCommandType(commandType);
            commandPipeline.ReturnCommand(ffCmd);
            throw;
        }
    }

    private void ResetPendingFlagForCommandType(DocumentCommandType commandType)
    {
        switch (commandType)
        {
            case DocumentCommandType.ReconcileRegistryDelta:
                Interlocked.Exchange(ref deltaSyncPending, 0);
                break;
            case DocumentCommandType.ReconcileRegistryCatalog:
                Interlocked.Exchange(ref catalogSyncPending, 0);
                break;
            case DocumentCommandType.RebalanceShardRing:
            case DocumentCommandType.ReevaluateTopology:
                Interlocked.Exchange(ref ringRebalancePending, 0);
                break;
        }
    }

    [StripeExecutionContext]
    private async Task DispatchTopologyReconciliationByTypeAsync(DocumentCommandType commandType, CancellationToken cancellationToken)
    {
        ResetPendingFlagForCommandType(commandType);

        try
        {
            var registry = documentCatalog.Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
            CrdtTopologyReconcileOutcomeDto outcome;

            switch (commandType)
            {
                case DocumentCommandType.ReconcileRegistryDelta:
                    outcome = await topologyReconciler.ReconcileRegistryDeltaAsync(
                        registry,
                        pendingRegistryDeltaKeys,
                        documentCatalog.ActiveDocuments,
                        documentCatalog.ShardIdCache,
                        cancellationToken).ConfigureAwait(false);
                    TryMarkCatalogSynchronized();
                    break;
                case DocumentCommandType.ReconcileRegistryCatalog:
                    outcome = await topologyReconciler.ReconcileRegistryCatalogDiffAsync(
                        registry,
                        pendingRegistryDeltaKeys,
                        documentCatalog.ActiveDocuments,
                        documentCatalog.ShardIdCache,
                        forceScan: false,
                        cancellationToken).ConfigureAwait(false);
                    break;
                case DocumentCommandType.RebalanceShardRing:
                    if (!topologyReconciler.IsRingRebalanceRequired(registry))
                    {
                        outcome = new CrdtTopologyReconcileOutcomeDto(
                            false,
                            0,
                            0,
                            0,
                            topologyReconciler.CaptureCurrentEpoch(registry));
                        break;
                    }

                    outcome = await topologyReconciler.RebalanceShardRingAsync(
                        registry,
                        pendingRegistryDeltaKeys,
                        documentCatalog.ActiveDocuments,
                        documentCatalog.ShardIdCache,
                        forceRebalance: false,
                        cancellationToken).ConfigureAwait(false);
                    break;
                default:
                    outcome = await topologyReconciler.RebalanceShardRingAsync(
                        registry,
                        pendingRegistryDeltaKeys,
                        documentCatalog.ActiveDocuments,
                        documentCatalog.ShardIdCache,
                        forceRebalance: false,
                        cancellationToken).ConfigureAwait(false);
                    break;
            }

            if (outcome.TopologyChanged)
            {
                await NotifyTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to reconcile orchestrator document topology for command {CommandType}.", commandType);
            throw;
        }
    }

    private async Task DeleteDocumentInternalAsync(
        string documentId,
        string? typeAlias,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        var registry = documentCatalog.Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var registryData = registry.ReadData();

        var matchingKeys = new List<KeyValuePair<string, CrdtRegistryEntry>>();
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (registryData.Documents.TryGetValue(compositeKey, out var compositeEntry) && !compositeEntry.IsDeleted)
            {
                matchingKeys.Add(new KeyValuePair<string, CrdtRegistryEntry>(compositeKey, compositeEntry));
            }
            else if (registryData.Documents.TryGetValue(documentId, out var legacyEntry) &&
                     !legacyEntry.IsDeleted &&
                     string.Equals(legacyEntry.TypeAlias, typeAlias, StringComparison.Ordinal))
            {
                matchingKeys.Add(new KeyValuePair<string, CrdtRegistryEntry>(documentId, legacyEntry));
            }
        }
        else
        {
            foreach (var kvp in registryData.Documents)
            {
                if (!kvp.Value.IsDeleted &&
                    (string.Equals(kvp.Key, documentId, StringComparison.Ordinal) ||
                     string.Equals(kvp.Value.DocumentId, documentId, StringComparison.Ordinal)))
                {
                    matchingKeys.Add(kvp);
                }
            }
        }

        if (matchingKeys.Count == 0)
        {
            return;
        }

        var concreteRegistry = registry as DistributedCrdtDocument<CrdtRegistryState>;
        var appliedAny = false;

        foreach (var match in matchingKeys)
        {
            var intent = new MapSetIntent(match.Key, match.Value with { IsDeleted = true });
            bool success;
            if (concreteRegistry is not null)
            {
                var triggerMode = deliveryMode == IntentDeliveryMode.Acknowledged
                    ? RegistryObserverTriggerMode.QueueKeysOnly
                    : RegistryObserverTriggerMode.Default;

                success = await concreteRegistry.ApplyRemoteIntentWithTriggerModeAsync(
                    intent,
                    nameof(CrdtRegistryState.Documents),
                    patcher,
                    deliveryMode,
                    triggerMode,
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                success = await ApplyIntentAsync<CrdtRegistryState>(
                    registry.DocumentId,
                    intent,
                    nameof(CrdtRegistryState.Documents),
                    deliveryMode,
                    cancellationToken).ConfigureAwait(false);
            }

            if (success)
            {
                appliedAny = true;
                documentCatalog.RemoveDocumentTracking(match.Value.DocumentId, match.Value.TypeAlias, match.Key);
                logger.LogDebug("Forwarded delete intent for document {DocumentId} ({TypeAlias}).", match.Value.DocumentId, match.Value.TypeAlias);
            }
            else
            {
                logger.LogWarning("Failed to forward delete intent for document {DocumentId} ({TypeAlias}).", match.Value.DocumentId, match.Value.TypeAlias);
            }
        }

        if (appliedAny && concreteRegistry is not null && deliveryMode == IntentDeliveryMode.Acknowledged)
        {
            await ReconcilePendingRegistryMutationsAfterAcknowledgedWriteAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private void LogDocumentCreationIntentResult(bool applied, string documentId, string typeAlias)
    {
        if (applied)
        {
            logger.LogDebug("Forwarded creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
        }
        else
        {
            logger.LogWarning("Failed to forward creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
        }
    }

    private void TouchParentScopeActivity()
    {
        var parentScope = Volatile.Read(ref cachedParentScope);
        if (parentScope is not null)
        {
            parentScope.TouchActivity();
            return;
        }

        var manager = Volatile.Read(ref scopeManager);
        if (manager is null && Volatile.Read(ref scopeManagerResolved) == 0)
        {
            manager = serviceProvider.GetService<DistributedCrdtScopeManager>();
            Volatile.Write(ref scopeManager, manager);
            Volatile.Write(ref scopeManagerResolved, 1);
        }

        if (manager is not null && manager.TryGetScope(scopeReplicaId, out parentScope) && parentScope is not null)
        {
            Volatile.Write(ref cachedParentScope, parentScope);
            parentScope.TouchActivity();
        }
    }

    private ICrdtSnapshotPullCoordinator? ResolveSnapshotPullCoordinator()
    {
        if (Volatile.Read(ref snapshotPullCoordinatorResolved) != 0)
        {
            return Volatile.Read(ref snapshotPullCoordinator);
        }

        var resolved = serviceProvider.GetService<ICrdtSnapshotPullCoordinator>();
        Volatile.Write(ref snapshotPullCoordinator, resolved);
        Volatile.Write(ref snapshotPullCoordinatorResolved, 1);
        return resolved;
    }

    [StripeExecutionContext]
    private async Task NotifyTopologyChangedAsync(CancellationToken cancellationToken)
    {
        if (orchestratorObservers.Length == 0)
        {
            return;
        }

        using var observerScope = commandPipeline.EnterObserverCallbackScope(this);
        for (int i = 0; i < orchestratorObservers.Length; i++)
        {
            try
            {
                await orchestratorObservers[i].OnTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error notifying orchestrator observer.");
            }
        }
    }

    private Task NotifyOrScheduleTopologyChangedAsync(CancellationToken cancellationToken)
    {
        if (IsInsideObserverCallback || (commandPipeline.IsCurrentThreadPipelineProcessor && !IsCurrentThreadOrchestratorProcessor))
        {
            ScheduleNotifyTopologyChangedFireAndForget();
            return Task.CompletedTask;
        }

        return NotifyTopologyChangedAsync(cancellationToken);
    }

    private void ScheduleNotifyTopologyChangedFireAndForget()
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        var notifyCmd = commandPipeline.RentCommand();
        notifyCmd.Target = this;
        notifyCmd.Type = DocumentCommandType.NotifyTopologyChanged;
        notifyCmd.IsFireAndForget = true;
        notifyCmd.CancellationToken = CancellationToken.None;

        try
        {
            if (!commandPipeline.TryEnqueueFireAndForget(notifyCmd))
            {
                commandPipeline.ReturnCommand(notifyCmd);
            }
        }
        catch
        {
            commandPipeline.ReturnCommand(notifyCmd);
            throw;
        }
    }

    private async Task ExecuteAcknowledgedEnsureRingRebalancedAsync(CancellationToken cancellationToken)
    {
        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        ringRebalanceScheduler.CancelPending();

        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        var mustValidateStripeOrObserverBarrier =
            IsInsideObserverCallback ||
            (commandPipeline.IsCurrentThreadPipelineProcessor && !IsCurrentThreadOrchestratorProcessor);

        if (!mustValidateStripeOrObserverBarrier && !topologyReconciler.IsRingRebalanceRequired(documentCatalog.Registry))
        {
            return;
        }

        await ExecuteAcknowledgedTopologyCommandAsync(DocumentCommandType.RebalanceShardRing, cancellationToken).ConfigureAwait(false);
    }

    [StripeExecutionContext]
    private void ScheduleRingRebalanceFromStripe()
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        ResolveSnapshotPullCoordinator()?.NotifyPeerTopologyChanged();

        if (!topologyReconciler.IsRingRebalanceRequired(documentCatalog.Registry))
        {
            ringRebalanceScheduler.CancelPending();
            return;
        }

        if (ringRebalanceScheduler.ShouldStabilize)
        {
            ringRebalanceScheduler.Schedule(OnStabilizedRingRebalanceElapsedAsync);
            return;
        }

        ringRebalanceScheduler.CancelPending();
        TryScheduleTopologyCommandFromStripe(DocumentCommandType.RebalanceShardRing, ref ringRebalancePending);
    }

    private Task OnStabilizedRingRebalanceElapsedAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref disposed) != 0 || !topologyReconciler.IsRingRebalanceRequired(documentCatalog.Registry))
        {
            return Task.CompletedTask;
        }

        return ScheduleOrchestratorTopologyCommandFireAndForgetAsync(
            DocumentCommandType.RebalanceShardRing,
            ref ringRebalancePending,
            cancellationToken);
    }

    [StripeExecutionContext]
    private void TryScheduleTopologyCommandFromStripe(DocumentCommandType commandType, ref int pendingFlag)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            Interlocked.Exchange(ref pendingFlag, 1);
            return;
        }

        if (Interlocked.Exchange(ref pendingFlag, 1) == 1)
        {
            return;
        }

        var ffCmd = commandPipeline.RentCommand();
        ffCmd.Target = this;
        ffCmd.Type = commandType;
        ffCmd.PriorityOverride = CrdtCommandPriority.Normal;
        ffCmd.IsFireAndForget = true;
        ffCmd.CancellationToken = CancellationToken.None;

        try
        {
            if (!commandPipeline.TryEnqueueFireAndForget(ffCmd))
            {
                ResetPendingFlagForCommandType(commandType);
                commandPipeline.ReturnCommand(ffCmd);
            }
        }
        catch
        {
            ResetPendingFlagForCommandType(commandType);
            commandPipeline.ReturnCommand(ffCmd);
            throw;
        }
    }
}