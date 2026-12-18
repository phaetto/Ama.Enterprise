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
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Centralized gateway that manages distributed CRDT documents and coordinates topology, remote proxy calls, anti-entropy, and Map/Reduce jobs.
/// </summary>
public sealed class CrdtDocumentOrchestrator : ICrdtDocumentOrchestrator, IDocumentCommandTarget, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly IDistributedCrdtStorage storage;
    private readonly IAsyncCrdtPatcher patcher;
    private readonly IShardDistributionManager distributionManager;
    private readonly ICrdtRemoteProxyClient remoteProxyClient;
    private readonly ICrdtMapReduceCoordinator mapReduceCoordinator;
    private readonly ICrdtAntiEntropyCoordinator antiEntropyCoordinator;
    private readonly IDocumentFactoryRegistry documentFactoryRegistry;
    private readonly IDocumentCommandStripePool stripePool;
    private readonly bool ownsFallbackStripePool;
    private readonly ICrdtTopologyReconciler topologyReconciler;
    private readonly string scopeReplicaId;
    private DistributedCrdtScopeManager? scopeManager;
    private readonly ICrdtOrchestratorObserver[] orchestratorObservers;
    private readonly ILogger<CrdtDocumentOrchestrator> logger;
    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ICrdtStringPool stringPool;
    private readonly DistributedCrdtOptions options;

    private readonly ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> shardIdCache = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim initializeLock = new(1, 1);
    private readonly TaskCompletionSource initializationGate = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private const long MaxRingStabilizationDeferralMultiplier = 5L;

    private readonly Lock ringStabilizationLock = new();
    private readonly CancellationTokenSource disposeCts = new();
    private CancellationTokenSource? ringStabilizationCts;
    private long ringStabilizationFirstQueuedTicks;

    private int deltaSyncPending;
    private int catalogSyncPending;
    private int ringRebalancePending;
    private int inFlightDirectPromotions;
    private readonly ConcurrentQueue<string> pendingRegistryDeltaKeys = new();
    private int scopePendingCommandCount;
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
    public bool IsCurrentThreadOrchestratorProcessor => stripePool.IsCurrentThreadProcessingTarget(this);

    private bool IsInsideObserverCallback => stripePool.CurrentExecutionFrame is { IsInsideObserverCallback: true };

    /// <summary>
    /// Gets the number of commands currently queued or executing for this orchestrator scope.
    /// </summary>
    public int PendingCommandCount => Math.Max(0, Volatile.Read(ref scopePendingCommandCount));

    /// <summary>
    /// Gets a value indicating whether an anti-entropy dispatch or incoming state sync response is currently active.
    /// </summary>
    public bool IsAntiEntropyBusy => antiEntropyCoordinator.IsAntiEntropyBusy;

    /// <inheritdoc />
    public OrchestratorInitializationStage InitializationStage => (OrchestratorInitializationStage)Volatile.Read(ref initializationStage);

    /// <inheritdoc />
    public IDistributedCrdtDocument<CrdtRegistryState> Registry { get; private set; } = null!;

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
        IDocumentFactoryRegistry? documentFactoryRegistry = null,
        ICrdtStringPool? stringPool = null,
        IDocumentCommandStripePool? stripePool = null,
        ICrdtTopologyReconciler? topologyReconciler = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.patcher = patcher ?? throw new ArgumentNullException(nameof(patcher));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.remoteProxyClient = remoteProxyClient ?? throw new ArgumentNullException(nameof(remoteProxyClient));
        this.mapReduceCoordinator = mapReduceCoordinator ?? throw new ArgumentNullException(nameof(mapReduceCoordinator));
        this.antiEntropyCoordinator = antiEntropyCoordinator ?? throw new ArgumentNullException(nameof(antiEntropyCoordinator));
        ArgumentNullException.ThrowIfNull(orchestratorObservers);
        this.orchestratorObservers = orchestratorObservers as ICrdtOrchestratorObserver[] ?? new List<ICrdtOrchestratorObserver>(orchestratorObservers).ToArray();
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.documentFactoryRegistry = documentFactoryRegistry
            ?? this.serviceProvider.GetService<IDocumentFactoryRegistry>()
            ?? new DocumentFactoryRegistry(this.serviceProvider.GetServices<IDocumentFactory>(), this.stringPool);
        this.options = options.Value;

        var scopeContext = this.serviceProvider.GetService<CrdtScopeContext>();
        var replicaContext = this.serviceProvider.GetService<ReplicaContext>();
        var resolvedScopeReplicaId = !string.IsNullOrWhiteSpace(scopeContext?.ReplicaId)
            ? scopeContext.ReplicaId
            : (!string.IsNullOrWhiteSpace(replicaContext?.ReplicaId) ? replicaContext.ReplicaId : "default-scope");
        this.scopeReplicaId = this.stringPool.GetOrAdd(resolvedScopeReplicaId);

        var resolvedStripePool = stripePool ?? this.serviceProvider.GetService<IDocumentCommandStripePool>();
        if (resolvedStripePool is null)
        {
            var loggerFactory = this.serviceProvider.GetService<ILoggerFactory>();
            var poolLogger = loggerFactory?.CreateLogger<DocumentCommandStripePool>()
                ?? Microsoft.Extensions.Logging.Abstractions.NullLogger<DocumentCommandStripePool>.Instance;
            resolvedStripePool = new DocumentCommandStripePool(options, this.telemetry, poolLogger);
            this.ownsFallbackStripePool = true;
        }

        this.stripePool = resolvedStripePool;

        var resolvedTopologyReconciler = topologyReconciler ?? this.serviceProvider.GetService<ICrdtTopologyReconciler>();
        if (resolvedTopologyReconciler is null)
        {
            var loggerFactory = this.serviceProvider.GetService<ILoggerFactory>();
            var reconcilerLogger = loggerFactory?.CreateLogger<CrdtTopologyReconciler>()
                ?? Microsoft.Extensions.Logging.Abstractions.NullLogger<CrdtTopologyReconciler>.Instance;
            resolvedTopologyReconciler = new CrdtTopologyReconciler(
                this.serviceProvider,
                this.storage,
                this.distributionManager,
                this.remoteProxyClient,
                this.documentFactoryRegistry,
                this.telemetry,
                options,
                reconcilerLogger,
                this.serviceProvider.GetService<IClusterStateTracker>(),
                this.serviceProvider.GetService<IShardVersionVectorManager>(),
                this.stringPool);
        }

        this.topologyReconciler = resolvedTopologyReconciler;
    }

    /// <inheritdoc />
    public Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref disposed) != 0 ||
            (InitializationStage == OrchestratorInitializationStage.Initialized && Registry != null))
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
    /// Non-blocking stripe-internal fast path that queues delta registry entry keys and schedules a coalesced delta reconciliation pass via <see cref="IDocumentCommandStripePool.TryEnqueueFireAndForget"/>.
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
    /// or deletions do not trigger an $O(N)$ full registry scan.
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

        var registry = Registry;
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

        serviceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyPeerTopologyChanged();

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            if (InitializationStage != OrchestratorInitializationStage.Initialized)
            {
                Interlocked.Exchange(ref ringRebalancePending, 1);
                return Task.CompletedTask;
            }

            if (!topologyReconciler.IsRingRebalanceRequired(Registry))
            {
                CancelPendingRingStabilizationTimer();
                return Task.CompletedTask;
            }

            if (options.EnableSharding && options.TopologyStabilizationDelayMilliseconds > 0)
            {
                ScheduleStabilizedRingRebalance();
                return Task.CompletedTask;
            }

            CancelPendingRingStabilizationTimer();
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
        CancelPendingRingStabilizationTimer();
        return ExecuteOrEnqueueTopologyCommandAsync(
            DocumentCommandType.ReevaluateTopology,
            ref ringRebalancePending,
            deliveryMode,
            cancellationToken);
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

        var cmd = stripePool.RentCommand();
        cmd.Target = this;
        cmd.Type = commandType;
        cmd.CancellationToken = cancellationToken;

        Interlocked.Increment(ref scopePendingCommandCount);
        try
        {
            await stripePool.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            stripePool.ReturnCommand(cmd);
        }

        if ((commandType is DocumentCommandType.RebalanceShardRing or DocumentCommandType.ReevaluateTopology) &&
            !stripePool.IsCurrentThreadStripeProcessor)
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

        var ffCmd = stripePool.RentCommand();
        ffCmd.Target = this;
        ffCmd.Type = commandType;
        ffCmd.PriorityOverride = CrdtCommandPriority.Normal;
        ffCmd.IsFireAndForget = true;
        ffCmd.CancellationToken = CancellationToken.None;

        Interlocked.Increment(ref scopePendingCommandCount);
        try
        {
            if (stripePool.TryEnqueueFireAndForget(ffCmd))
            {
                return;
            }
        }
        catch
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            ResetPendingFlagForCommandType(commandType);
            stripePool.ReturnCommand(ffCmd);
            throw;
        }

        if (Volatile.Read(ref disposed) != 0)
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            ResetPendingFlagForCommandType(commandType);
            stripePool.ReturnCommand(ffCmd);
            return;
        }

        if (IsCurrentThreadOrchestratorProcessor && !IsInsideObserverCallback)
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            ResetPendingFlagForCommandType(commandType);
            stripePool.ReturnCommand(ffCmd);
            await DispatchTopologyReconciliationByTypeAsync(commandType, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await stripePool.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            ResetPendingFlagForCommandType(commandType);
            stripePool.ReturnCommand(ffCmd);
            throw;
        }
    }

    /// <inheritdoc />
    public IReadOnlyList<IDistributedCrdtDocument> GetActiveDocuments()
    {
        var registry = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var activeDocs = new List<IDistributedCrdtDocument>(activeDocuments.Count + 1) { registry };
        activeDocs.AddRange(activeDocuments.Values);
        return activeDocs;
    }

    /// <inheritdoc />
    public IDistributedCrdtDocument<TState>? TryGetLocalDocument<TState>(string documentId) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId)) return null;

        documentId = stringPool.GetOrAdd(documentId);

        if (Registry != null && Registry.DocumentId == documentId && Registry is IDistributedCrdtDocument<TState> registryTyped)
        {
            return registryTyped;
        }

        var typeAlias = GetTypeAlias<TState>();
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (activeDocuments.TryGetValue(compositeKey, out var docByComposite) && docByComposite is IDistributedCrdtDocument<TState> typedByComposite)
            {
                return typedByComposite;
            }
        }

        if (documentFactoryRegistry.TryGetAllAliases(typeof(TState), out var allAliases) && allAliases.Count > 1)
        {
            for (int i = 0; i < allAliases.Count; i++)
            {
                var candidateAlias = allAliases[i];
                if (string.Equals(candidateAlias, typeAlias, StringComparison.Ordinal))
                {
                    continue;
                }

                var candidateKey = CrdtRegistryEntry.GetRegistryKey(candidateAlias, documentId);
                if (activeDocuments.TryGetValue(candidateKey, out var candidateDoc) && candidateDoc is IDistributedCrdtDocument<TState> typedCandidate)
                {
                    return typedCandidate;
                }
            }
        }

        if (activeDocuments.TryGetValue(documentId, out var doc) && doc is IDistributedCrdtDocument<TState> typedDoc)
        {
            return typedDoc;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            return null;
        }

        foreach (var activeDoc in activeDocuments.Values)
        {
            if (string.Equals(activeDoc.DocumentId, documentId, StringComparison.Ordinal) && activeDoc is IDistributedCrdtDocument<TState> matchedTypedDoc)
            {
                return matchedTypedDoc;
            }
        }

        return null;
    }

    /// <summary>
    /// Fast-path lookup for a locally loaded document using a pre-resolved type alias and document identifier without redundant string pooling or linear fallback scans.
    /// </summary>
    internal IDistributedCrdtDocument<TState>? TryGetLocalDocumentFast<TState>(string documentId, string? resolvedTypeAlias) where TState : class, new()
    {
        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal) && Registry is IDistributedCrdtDocument<TState> registryTyped)
        {
            return registryTyped;
        }

        if (!string.IsNullOrEmpty(resolvedTypeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(resolvedTypeAlias, documentId);
            if (activeDocuments.TryGetValue(compositeKey, out var docByComposite) && docByComposite is IDistributedCrdtDocument<TState> typedByComposite)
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
                if (activeDocuments.TryGetValue(candidateKey, out var candidateDoc) && candidateDoc is IDistributedCrdtDocument<TState> typedCandidate)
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

    /// <summary>
    /// Attempts an O(1) lookup of an active or currently demoting in-memory document without promoting or scanning all documents.
    /// </summary>
    internal IDistributedCrdtDocument? TryGetActiveOrDemotingDocument(string documentId, string? typeAlias)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return null;
        }

        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return Registry;
        }

        var concreteReconciler = topologyReconciler as CrdtTopologyReconciler;

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (activeDocuments.TryGetValue(compositeKey, out var activeByComposite))
            {
                return activeByComposite;
            }

            if (concreteReconciler != null && concreteReconciler.TryGetInFlightDemotingDocument(compositeKey, out var demotingByComposite))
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

        if (concreteReconciler != null && concreteReconciler.TryGetInFlightDemotingDocument(documentId, out var directDemotingDoc))
        {
            return directDemotingDoc;
        }

        if (Registry != null)
        {
            var registryMap = Registry.ReadData().Documents;
            if (TryFindRegistryEntry(registryMap, documentId, null, out var entry) && entry != null && !entry.IsDeleted)
            {
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                if (activeDocuments.TryGetValue(compositeKey, out var resolvedActive))
                {
                    return resolvedActive;
                }

                if (concreteReconciler != null && concreteReconciler.TryGetInFlightDemotingDocument(compositeKey, out var resolvedDemoting))
                {
                    return resolvedDemoting;
                }
            }
        }

        return null;
    }

    /// <summary>
    /// Enumerates active in-memory documents without allocating a snapshot list.
    /// </summary>
    internal IEnumerable<IDistributedCrdtDocument> EnumerateActiveDocuments()
    {
        return activeDocuments.Values;
    }

    /// <inheritdoc />
    public ValueTask<bool> DocumentExistsAsync(string documentId, CancellationToken cancellationToken = default)
    {
        return DocumentExistsAsync(documentId, null, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> DocumentExistsAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId)) return new ValueTask<bool>(false);

        if (typeof(TState) == typeof(CrdtRegistryState) && Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return new ValueTask<bool>(true);
        }

        var typeAlias = GetTypeAlias<TState>();
        return DocumentExistsAsync(documentId, typeAlias, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> DocumentExistsAsync(string documentId, string? typeAlias, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId)) return new ValueTask<bool>(false);

        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            var matchesRegistry = string.IsNullOrWhiteSpace(typeAlias) ||
                   string.Equals(typeAlias, Registry.TypeAlias, StringComparison.Ordinal) ||
                   string.Equals(typeAlias, Constants.SystemRegistryDocumentId, StringComparison.Ordinal);
            return new ValueTask<bool>(matchesRegistry);
        }

        if (Registry != null)
        {
            var registryData = Registry.ReadData();
            if (TryFindRegistryEntry(registryData.Documents, documentId, typeAlias, out var entry) && entry != null)
            {
                return new ValueTask<bool>(!entry.IsDeleted);
            }
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (activeDocuments.ContainsKey(compositeKey))
            {
                return new ValueTask<bool>(true);
            }

            if (activeDocuments.TryGetValue(documentId, out var docById) && string.Equals(docById.TypeAlias, typeAlias, StringComparison.Ordinal))
            {
                return new ValueTask<bool>(true);
            }

            return new ValueTask<bool>(false);
        }

        if (activeDocuments.ContainsKey(documentId))
        {
            return new ValueTask<bool>(true);
        }

        foreach (var doc in activeDocuments.Values)
        {
            if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal))
            {
                return new ValueTask<bool>(true);
            }
        }

        return new ValueTask<bool>(false);
    }

    /// <inheritdoc />
    public ValueTask<string?> TryGetShardIdAsync(string documentId, CancellationToken cancellationToken = default)
    {
        return TryGetShardIdAsync(documentId, null, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<string?> TryGetShardIdAsync(string documentId, string? typeAlias, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId)) return new ValueTask<string?>((string?)null);

        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return new ValueTask<string?>(Registry.ShardId);
        }

        var cacheKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (shardIdCache.TryGetValue(cacheKey, out var cachedShardId))
        {
            return new ValueTask<string?>(cachedShardId);
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            if (activeDocuments.TryGetValue(cacheKey, out var typedActiveDoc))
            {
                shardIdCache.TryAdd(cacheKey, typedActiveDoc.ShardId);
                return new ValueTask<string?>(typedActiveDoc.ShardId);
            }

            if (Registry != null)
            {
                var registryData = Registry.ReadData();
                if ((registryData.Documents.TryGetValue(cacheKey, out var entry) ||
                     (registryData.Documents.TryGetValue(documentId, out entry) &&
                      string.Equals(entry?.TypeAlias, typeAlias, StringComparison.Ordinal))) &&
                    entry != null)
                {
                    if (entry.IsDeleted)
                    {
                        return new ValueTask<string?>((string?)null);
                    }

                    var factory = ResolveDocumentFactory(typeAlias);
                    if (factory != null)
                    {
                        var resolvedShardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
                        shardIdCache.TryAdd(cacheKey, resolvedShardId);
                        return new ValueTask<string?>(resolvedShardId);
                    }
                }
            }
        }
        else if (activeDocuments.TryGetValue(documentId, out var activeDoc))
        {
            shardIdCache.TryAdd(cacheKey, activeDoc.ShardId);
            return new ValueTask<string?>(activeDoc.ShardId);
        }

        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            foreach (var doc in activeDocuments.Values)
            {
                if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal))
                {
                    shardIdCache.TryAdd(cacheKey, doc.ShardId);
                    return new ValueTask<string?>(doc.ShardId);
                }
            }
        }

        if (Registry != null)
        {
            var registryData = Registry.ReadData();
            if (!TryFindRegistryEntry(registryData.Documents, documentId, typeAlias, out var entry) && !string.IsNullOrWhiteSpace(typeAlias))
            {
                var factory = ResolveDocumentFactory(typeAlias);
                if (factory != null)
                {
                    var resolvedShardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
                    shardIdCache.TryAdd(cacheKey, resolvedShardId);
                    return new ValueTask<string?>(resolvedShardId);
                }
            }
            else if (entry != null && !entry.IsDeleted)
            {
                var factory = ResolveDocumentFactory(entry.TypeAlias);
                if (factory != null)
                {
                    var resolvedShardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, entry.DocumentId));
                    shardIdCache.TryAdd(CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId), resolvedShardId);
                    shardIdCache.TryAdd(cacheKey, resolvedShardId);
                    return new ValueTask<string?>(resolvedShardId);
                }
            }
        }

        return new ValueTask<string?>((string?)null);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async ValueTask<IDistributedCrdtDocument?> ResolveOrPromoteLocalDocumentAsync(string documentId, string? typeAlias = null, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId)) return null;

        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            return Registry;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (activeDocuments.TryGetValue(compositeKey, out var existingTypedDoc))
            {
                return existingTypedDoc;
            }
        }
        else
        {
            if (activeDocuments.TryGetValue(documentId, out var existingDoc))
            {
                return existingDoc;
            }

            foreach (var doc in activeDocuments.Values)
            {
                if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal))
                {
                    return doc;
                }
            }
        }

        var resolvedAlias = typeAlias;
        if (Registry != null)
        {
            var registryData = Registry.ReadData();
            if (string.IsNullOrWhiteSpace(resolvedAlias))
            {
                if (TryFindRegistryEntry(registryData.Documents, documentId, null, out var entry) && entry != null)
                {
                    if (entry.IsDeleted)
                    {
                        return null;
                    }

                    resolvedAlias = entry.TypeAlias;
                }
            }
            else
            {
                var compositeLookupKey = CrdtRegistryEntry.GetRegistryKey(resolvedAlias, documentId);
                if ((registryData.Documents.TryGetValue(compositeLookupKey, out var entry) ||
                     (registryData.Documents.TryGetValue(documentId, out entry) &&
                      string.Equals(entry?.TypeAlias, resolvedAlias, StringComparison.Ordinal))) &&
                    entry is { IsDeleted: true })
                {
                    return null;
                }

                if (entry == null &&
                    TryFindRegistryEntry(registryData.Documents, documentId, null, out var fallbackEntry) &&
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

        if (string.IsNullOrWhiteSpace(resolvedAlias))
        {
            return null;
        }

        resolvedAlias = stringPool.GetOrAdd(resolvedAlias);
        var resolvedKey = CrdtRegistryEntry.GetRegistryKey(resolvedAlias, documentId);
        if (activeDocuments.TryGetValue(resolvedKey, out var alreadyActiveDoc))
        {
            return alreadyActiveDoc;
        }

        var factory = ResolveDocumentFactory(resolvedAlias);
        if (factory == null)
        {
            return null;
        }

        if (!shardIdCache.TryGetValue(resolvedKey, out var shardId))
        {
            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
            shardIdCache.TryAdd(resolvedKey, shardId);
        }

        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        if (IsCurrentThreadOrchestratorProcessor && !IsInsideObserverCallback)
        {
            await ProcessPromoteDocumentInternalAsync(documentId, resolvedAlias, cancellationToken).ConfigureAwait(false);
            activeDocuments.TryGetValue(resolvedKey, out var inlinePromotedDoc);
            return inlinePromotedDoc;
        }

        var cmd = stripePool.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.CreateDocument;
        cmd.DocumentId = documentId;
        cmd.TypeAlias = resolvedAlias;
        cmd.CancellationToken = cancellationToken;

        Interlocked.Increment(ref scopePendingCommandCount);
        try
        {
            await stripePool.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            stripePool.ReturnCommand(cmd);
        }

        activeDocuments.TryGetValue(resolvedKey, out var promotedDoc);
        return promotedDoc;
    }

    private async ValueTask<IDistributedCrdtDocument?> ResolveOrPromoteLocalDocumentAsync(
        string documentId,
        string? typeAlias,
        IntentDeliveryMode deliveryMode,
        CancellationToken cancellationToken)
    {
        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var resolvedAlias = typeAlias;
            if (string.IsNullOrWhiteSpace(resolvedAlias) && Registry != null)
            {
                var registryData = Registry.ReadData();
                if (TryFindRegistryEntry(registryData.Documents, documentId, null, out var entry) &&
                    entry is { IsDeleted: false })
                {
                    resolvedAlias = entry.TypeAlias;
                }
            }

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
        documentId = stringPool.GetOrAdd(documentId);
        typeAlias = stringPool.GetOrAdd(typeAlias);

        var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (activeDocuments.TryGetValue(compositeKey, out var existingDoc))
        {
            return existingDoc;
        }

        var hadExistingRegistryEntry = false;
        if (Registry != null)
        {
            var registryMap = Registry.ReadData().Documents;
            if ((registryMap.TryGetValue(compositeKey, out var existingEntry) || registryMap.TryGetValue(documentId, out existingEntry))
                && existingEntry != null)
            {
                if (existingEntry.IsDeleted)
                {
                    return null;
                }

                hadExistingRegistryEntry = true;
            }
        }

        var factory = ResolveDocumentFactory(typeAlias);
        if (factory == null)
        {
            return null;
        }

        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
        {
            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
            shardIdCache.TryAdd(compositeKey, shardId);
        }

        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        if (activeDocuments.TryGetValue(compositeKey, out existingDoc))
        {
            return existingDoc;
        }

        var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();

        if (topologyReconciler.TryReclaimInFlightDemotedDocument(compositeKey, out var reclaimedDoc) && reclaimedDoc is not null)
        {
            if (activeDocuments.TryAdd(compositeKey, reclaimedDoc))
            {
                versionVectorManager.EnsureShardRegistered(reclaimedDoc.ShardId);
                var handoffRegistry = serviceProvider.GetService<IDemotedShardHandoffRegistry>();
                if (handoffRegistry != null && handoffRegistry.TryRemoveHandoffShard(reclaimedDoc.ShardId, out var restoredFromReclaim))
                {
                    versionVectorManager.MergeShardState(reclaimedDoc.ShardId, new ShardVersionVectorMap { [reclaimedDoc.ShardId] = restoredFromReclaim.FinalDvv });
                }

                serviceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyLocalShardsPromoted(this, [reclaimedDoc.ShardId]);
                await NotifyOrScheduleTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
                return reclaimedDoc;
            }

            try
            {
                if (reclaimedDoc is IDisposable disposableReclaimed) disposableReclaimed.Dispose();
            }
            catch (ObjectDisposedException) { }

            activeDocuments.TryGetValue(compositeKey, out existingDoc);
            return existingDoc;
        }

        var skipStorageLoad = isBrandNewCreation && !hadExistingRegistryEntry;
        var shouldScheduleInitOnTargetStripe = !skipStorageLoad && (IsInsideObserverCallback || stripePool.IsCurrentThreadStripeProcessor);
        IDistributedCrdtDocument doc;
        if (skipStorageLoad)
        {
            doc = factory.CreateNewlyCreatedLocalDocument(serviceProvider, documentId);
        }
        else if (shouldScheduleInitOnTargetStripe && factory.CreateDocument(serviceProvider, documentId) is var createdDoc && createdDoc is IDocumentCommandTarget docTarget)
        {
            doc = createdDoc;
            var initCmd = stripePool.RentCommand();
            initCmd.Target = docTarget;
            initCmd.Type = DocumentCommandType.Initialize;
            initCmd.IsFireAndForget = true;
            initCmd.CancellationToken = CancellationToken.None;

            bool enqueuedInit;
            try
            {
                enqueuedInit = stripePool.TryEnqueueFireAndForget(initCmd);
            }
            catch
            {
                stripePool.ReturnCommand(initCmd);
                if (doc is IDisposable failedDisposable)
                {
                    failedDisposable.Dispose();
                }

                throw;
            }

            if (!enqueuedInit)
            {
                stripePool.ReturnCommand(initCmd);
                await doc.InitializeAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        else
        {
            doc = factory.CreateDocument(serviceProvider, documentId);
            await doc.InitializeAsync(cancellationToken).ConfigureAwait(false);
        }

        if (!activeDocuments.TryAdd(compositeKey, doc))
        {
            try
            {
                if (doc is IDisposable d) d.Dispose();
            }
            catch (ObjectDisposedException) { }

            activeDocuments.TryGetValue(compositeKey, out existingDoc);
            return existingDoc;
        }

        telemetry.RecordOrchestratorDocumentCreated(documentId);
        logger.LogDebug("Mapped new active CRDT document (fire-and-forget): {DocumentId} ({TypeAlias})", documentId, typeAlias);

        versionVectorManager.EnsureShardRegistered(doc.ShardId);

        if (!skipStorageLoad)
        {
            var handoffRegistry = serviceProvider.GetService<IDemotedShardHandoffRegistry>();
            if (handoffRegistry != null && handoffRegistry.TryRemoveHandoffShard(doc.ShardId, out var restoredHandoff))
            {
                versionVectorManager.MergeShardState(doc.ShardId, new ShardVersionVectorMap { [doc.ShardId] = restoredHandoff.FinalDvv });
            }

            serviceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyLocalShardsPromoted(this, [doc.ShardId]);
        }

        await NotifyOrScheduleTopologyChangedAsync(cancellationToken).ConfigureAwait(false);

        return doc;
    }

    /// <inheritdoc />
    public async ValueTask<byte[]> TryLoadStoredDocumentSnapshotBytesAsync(string documentId, string? typeAlias = null, CancellationToken cancellationToken = default)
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

        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal))
        {
            var registrySnapshot = await Registry.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
            return registrySnapshot.SnapshotData;
        }

        var resolvedAlias = typeAlias;
        if (Registry != null)
        {
            var registryData = Registry.ReadData();
            if (TryFindRegistryEntry(registryData.Documents, documentId, resolvedAlias, out var entry) && entry != null)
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
        }

        if (string.IsNullOrWhiteSpace(resolvedAlias))
        {
            return Array.Empty<byte>();
        }

        resolvedAlias = stringPool.GetOrAdd(resolvedAlias);
        var factory = ResolveDocumentFactory(resolvedAlias);
        if (factory == null)
        {
            return Array.Empty<byte>();
        }

        if (!stripePool.IsCurrentThreadStripeProcessor)
        {
            await topologyReconciler.WaitForDocumentDemotionIfPendingAsync(documentId, resolvedAlias, cancellationToken).ConfigureAwait(false);
        }

        var compositeKey = CrdtRegistryEntry.GetRegistryKey(resolvedAlias, documentId);
        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
        {
            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
            shardIdCache.TryAdd(compositeKey, shardId);
        }

        return await factory.TryLoadSerializedDocumentFromStorageAsync(serviceProvider, shardId, documentId, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async ValueTask<TState> GetDocumentDataAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);

        var localTypedDoc = TryGetLocalDocument<TState>(documentId);
        if (localTypedDoc != null)
        {
            return localTypedDoc.ReadData();
        }

        var documentTypeAlias = GetTypeAlias<TState>();
        var shardId = await GetShardIdAsync<TState>(documentId, cancellationToken).ConfigureAwait(false);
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
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);

        var localTypedDoc = TryGetLocalDocument<TState>(documentId);
        if (localTypedDoc != null)
        {
            return localTypedDoc.ReadFullDocument();
        }

        var documentTypeAlias = GetTypeAlias<TState>();
        var shardId = await GetShardIdAsync<TState>(documentId, cancellationToken).ConfigureAwait(false);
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
    public async Task<bool> ApplyIntentAsync<TState>(string documentId, IOperationIntent intent, string targetProperty, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        ArgumentNullException.ThrowIfNull(intent);

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrEmpty(targetProperty))
        {
            targetProperty = stringPool.GetOrAdd(targetProperty);
        }

        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal) && Registry is IDistributedCrdtDocument<TState> registryTyped)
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
                    if (!pendingRegistryDeltaKeys.IsEmpty)
                    {
                        await ReconcileRegistryDeltaAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                    }
                    else if (topologyReconciler.IsCatalogDiffRequired(Registry))
                    {
                        await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                    }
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

        var fastTypedDoc = TryGetLocalDocument<TState>(documentId);
        if (fastTypedDoc != null)
        {
            return await fastTypedDoc.ApplyRemoteIntentAsync(intent, targetProperty, patcher, deliveryMode, cancellationToken).ConfigureAwait(false);
        }

        var documentTypeAlias = GetTypeAlias<TState>();
        var shardId = await GetShardIdAsync<TState>(documentId, cancellationToken).ConfigureAwait(false);
        var isLocal = await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false);

        if (isLocal)
        {
            var activeDoc = await ResolveOrPromoteLocalDocumentAsync(documentId, documentTypeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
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
    public async Task ApplyPatchAsync<TState>(string documentId, CrdtPatch patch, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));

        if (patch.Operations == null || patch.Operations.Count == 0)
        {
            return;
        }

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);

        if (Registry != null && string.Equals(Registry.DocumentId, documentId, StringComparison.Ordinal) && Registry is IDistributedCrdtDocument<TState> registryTyped)
        {
            if (deliveryMode == IntentDeliveryMode.Acknowledged && registryTyped is DistributedCrdtDocument<CrdtRegistryState> concreteRegistry)
            {
                await concreteRegistry.ApplyPatchWithTriggerModeAsync(
                    patch,
                    deliveryMode,
                    RegistryObserverTriggerMode.QueueKeysOnly,
                    cancellationToken).ConfigureAwait(false);

                if (!pendingRegistryDeltaKeys.IsEmpty)
                {
                    await ReconcileRegistryDeltaAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                }
                else if (topologyReconciler.IsCatalogDiffRequired(Registry))
                {
                    await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                }

                return;
            }

            await registryTyped.ApplyPatchAsync(patch, deliveryMode, cancellationToken).ConfigureAwait(false);
            if (deliveryMode == IntentDeliveryMode.Acknowledged)
            {
                await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        var fastTypedDoc = TryGetLocalDocument<TState>(documentId);
        if (fastTypedDoc != null)
        {
            await fastTypedDoc.ApplyPatchAsync(patch, deliveryMode, cancellationToken).ConfigureAwait(false);
            return;
        }

        var documentTypeAlias = GetTypeAlias<TState>();
        var shardId = await GetShardIdAsync<TState>(documentId, cancellationToken).ConfigureAwait(false);
        var isLocal = await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false);

        if (isLocal)
        {
            var activeDoc = await ResolveOrPromoteLocalDocumentAsync(documentId, documentTypeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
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
    public async Task CreateDocumentAsync(string documentId, string typeAlias, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        if (string.IsNullOrWhiteSpace(typeAlias)) throw new ArgumentException("Type alias cannot be null or empty.", nameof(typeAlias));

        TouchParentScopeActivity();
        documentId = stringPool.GetOrAdd(documentId);
        typeAlias = stringPool.GetOrAdd(typeAlias);

        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        var registry = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var registryKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        var intent = new MapSetIntent(registryKey, new CrdtRegistryEntry(documentId, typeAlias, false));

        if (Registry is DistributedCrdtDocument<CrdtRegistryState> concreteRegistry)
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

                if (ffApplied)
                {
                    logger.LogDebug("Forwarded creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
                }
                else
                {
                    logger.LogWarning("Failed to forward creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
                }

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
                    await PromoteSingleDocumentAsync(documentId, typeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
                    logger.LogDebug("Forwarded creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
                }
                else
                {
                    logger.LogWarning("Failed to forward creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
                }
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

        if (Registry is IDistributedCrdtDocument<CrdtRegistryState> registryTyped)
        {
            if (deliveryMode == IntentDeliveryMode.FireAndForget)
            {
                await EnsureLocalDocumentRegisteredForFireAndForgetAsync(documentId, typeAlias, isBrandNewCreation: true, cancellationToken).ConfigureAwait(false);
            }

            var applied = await registryTyped.ApplyRemoteIntentAsync(intent, nameof(CrdtRegistryState.Documents), patcher, deliveryMode, cancellationToken).ConfigureAwait(false);
            if (applied)
            {
                if (deliveryMode != IntentDeliveryMode.FireAndForget)
                {
                    await PromoteSingleDocumentAsync(documentId, typeAlias, deliveryMode, cancellationToken).ConfigureAwait(false);
                }

                logger.LogDebug("Forwarded creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
            }
            else
            {
                logger.LogWarning("Failed to forward creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
            }

            return;
        }

        var success = await ApplyIntentAsync<CrdtRegistryState>(registry.DocumentId, intent, nameof(CrdtRegistryState.Documents), deliveryMode, cancellationToken).ConfigureAwait(false);

        if (success)
        {
            logger.LogDebug("Forwarded creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
        }
        else
        {
            logger.LogWarning("Failed to forward creation intent for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
        }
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
        if (string.IsNullOrWhiteSpace(typeAlias)) throw new ArgumentException("Type alias cannot be null or empty.", nameof(typeAlias));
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

        var commandPipeline = serviceProvider.GetRequiredService<IDocumentCommandPipeline>();
        await commandPipeline.FlushAsync(cancellationToken).ConfigureAwait(false);
        if (ownsFallbackStripePool)
        {
            await stripePool.FlushScopeAsync(scopeReplicaId, cancellationToken).ConfigureAwait(false);
        }

        if (InitializationStage == OrchestratorInitializationStage.Initialized && Volatile.Read(ref disposed) == 0)
        {
            var reconciledAny = false;

            if (topologyReconciler.IsRingRebalanceRequired(Registry))
            {
                await EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                reconciledAny = true;
            }
            else
            {
                CancelPendingRingStabilizationTimer();

                if (!pendingRegistryDeltaKeys.IsEmpty || Volatile.Read(ref deltaSyncPending) != 0)
                {
                    await ReconcileRegistryDeltaAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                    reconciledAny = true;
                }

                if (Volatile.Read(ref catalogSyncPending) != 0 || topologyReconciler.IsCatalogDiffRequired(Registry))
                {
                    await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
                    reconciledAny = true;
                }
            }

            if (reconciledAny)
            {
                await commandPipeline.FlushAsync(cancellationToken).ConfigureAwait(false);
                if (ownsFallbackStripePool)
                {
                    await stripePool.FlushScopeAsync(scopeReplicaId, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        if (!stripePool.IsCurrentThreadStripeProcessor)
        {
            await topologyReconciler.WaitForPendingDemotionsAsync(cancellationToken).ConfigureAwait(false);
        }

        if (Registry != null)
        {
            await Registry.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        foreach (var doc in activeDocuments.Values)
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
            GetTypeAlias<TState>(),
            input,
            scope,
            cancellationToken);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    async Task IDocumentCommandTarget.ExecuteCommandInternalAsync(PooledDocumentCommand cmd)
    {
        try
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
        finally
        {
            if (cmd.IsFireAndForget)
            {
                Interlocked.Decrement(ref scopePendingCommandCount);
            }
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
        CancelPendingRingStabilizationTimer();

        try
        {
            disposeCts.Cancel();
            disposeCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        if (ownsFallbackStripePool && stripePool is IDisposable disposableStripePool)
        {
            disposableStripePool.Dispose();
        }

        if (Registry is IDisposable rd)
        {
            rd.Dispose();
        }

        foreach (var doc in activeDocuments.Values)
        {
            if (doc is IDisposable d) d.Dispose();
        }

        activeDocuments.Clear();
        shardIdCache.Clear();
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

    [StripeExecutionContext]
    private async Task NotifyTopologyChangedAsync(CancellationToken cancellationToken)
    {
        if (orchestratorObservers.Length == 0)
        {
            return;
        }

        using var observerScope = stripePool.EnterObserverCallbackScope(this);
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

    private async Task InitializeSlowAsync(CancellationToken cancellationToken)
    {
        await initializeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref disposed) != 0 ||
                (InitializationStage == OrchestratorInitializationStage.Initialized && Registry != null))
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
        if (InitializationStage == OrchestratorInitializationStage.Initialized && Registry != null)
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
            if (Registry is IDisposable existingRegistryDisposable)
            {
                try
                {
                    existingRegistryDisposable.Dispose();
                }
                catch (ObjectDisposedException) { }
            }

            var registryState = new CrdtRegistryState();
            Registry = DocumentFactory<CrdtRegistryState>.CreateDocumentInstance(
                serviceProvider,
                registryState,
                Constants.SystemRegistryDocumentId,
                stringPool);
            shardIdCache.TryAdd(Registry.DocumentId, Registry.ShardId);

            await Registry.InitializeAsync(cancellationToken).ConfigureAwait(false);

            var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
            versionVectorManager.EnsureShardRegistered(Registry.ShardId);

            CancelPendingRingStabilizationTimer();
            Interlocked.Exchange(ref deltaSyncPending, 0);
            Interlocked.Exchange(ref catalogSyncPending, 0);
            Interlocked.Exchange(ref ringRebalancePending, 0);

            var initialOutcome = await topologyReconciler.RebalanceShardRingAsync(
                Registry,
                pendingRegistryDeltaKeys,
                activeDocuments,
                shardIdCache,
                forceRebalance: true,
                cancellationToken).ConfigureAwait(false);

            Volatile.Write(ref initializationStage, (int)OrchestratorInitializationStage.Initialized);
            initializationGate.TrySetResult();

            if (initialOutcome.TopologyChanged)
            {
                await NotifyTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
            }

            if (Interlocked.Exchange(ref ringRebalancePending, 0) != 0 && topologyReconciler.IsRingRebalanceRequired(Registry))
            {
                ScheduleRingRebalanceFromStripe();
            }

            if (Volatile.Read(ref ringRebalancePending) == 0)
            {
                if (Interlocked.Exchange(ref catalogSyncPending, 0) != 0 || topologyReconciler.IsCatalogDiffRequired(Registry))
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
        documentId = stringPool.GetOrAdd(documentId);
        typeAlias = stringPool.GetOrAdd(typeAlias);

        var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (activeDocuments.ContainsKey(compositeKey))
        {
            return;
        }

        var registry = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var registryMap = registry.ReadData().Documents;
        if ((registryMap.TryGetValue(compositeKey, out var existingEntry) || registryMap.TryGetValue(documentId, out existingEntry))
            && existingEntry != null
            && existingEntry.IsDeleted)
        {
            return;
        }

        var factory = ResolveDocumentFactory(typeAlias);
        if (factory == null)
        {
            logger.LogWarning("Cannot find document factory for type alias: {TypeAlias}", typeAlias);
            return;
        }

        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
        {
            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
            shardIdCache.TryAdd(compositeKey, shardId);
        }

        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        if (topologyReconciler.TryReclaimInFlightDemotedDocument(compositeKey, out var reclaimedDoc) && reclaimedDoc is not null)
        {
            if (activeDocuments.TryAdd(compositeKey, reclaimedDoc))
            {
                var reclaimVvm = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
                reclaimVvm.EnsureShardRegistered(reclaimedDoc.ShardId);

                var reclaimHandoff = serviceProvider.GetService<IDemotedShardHandoffRegistry>();
                if (reclaimHandoff != null && reclaimHandoff.TryRemoveHandoffShard(reclaimedDoc.ShardId, out var restoredFromReclaim))
                {
                    reclaimVvm.MergeShardState(reclaimedDoc.ShardId, new ShardVersionVectorMap { [reclaimedDoc.ShardId] = restoredFromReclaim.FinalDvv });
                }

                serviceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyLocalShardsPromoted(this, [reclaimedDoc.ShardId]);
                await NotifyTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
                return;
            }

            try
            {
                if (reclaimedDoc is IDisposable disposableReclaimed) disposableReclaimed.Dispose();
            }
            catch (ObjectDisposedException) { }

            return;
        }

        var doc = factory.CreateDocument(serviceProvider, documentId);
        await doc.InitializeAsync(cancellationToken).ConfigureAwait(false);

        if (activeDocuments.TryAdd(compositeKey, doc))
        {
            telemetry.RecordOrchestratorDocumentCreated(documentId);
            logger.LogDebug("Mapped new active CRDT document: {DocumentId} ({TypeAlias})", documentId, typeAlias);

            var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
            versionVectorManager.EnsureShardRegistered(doc.ShardId);

            var handoffRegistry = serviceProvider.GetService<IDemotedShardHandoffRegistry>();
            if (handoffRegistry != null && handoffRegistry.TryRemoveHandoffShard(doc.ShardId, out var restoredHandoff))
            {
                versionVectorManager.MergeShardState(doc.ShardId, new ShardVersionVectorMap { [doc.ShardId] = restoredHandoff.FinalDvv });
            }

            serviceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyLocalShardsPromoted(this, [doc.ShardId]);

            await NotifyTopologyChangedAsync(cancellationToken).ConfigureAwait(false);
        }
        else
        {
            try
            {
                if (doc is IDisposable d) d.Dispose();
            }
            catch (ObjectDisposedException) { }
        }
    }

    private async Task PromoteSingleDocumentAsync(string documentId, string typeAlias, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken)
    {
        var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (activeDocuments.ContainsKey(compositeKey))
        {
            return;
        }

        var factory = ResolveDocumentFactory(typeAlias);
        if (factory == null)
        {
            return;
        }

        if (!shardIdCache.TryGetValue(compositeKey, out var shardId))
        {
            shardId = stringPool.GetOrAdd(factory.GetShardId(serviceProvider, documentId));
            shardIdCache.TryAdd(compositeKey, shardId);
        }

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
            var ffCmd = stripePool.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.CreateDocument;
            ffCmd.DocumentId = documentId;
            ffCmd.TypeAlias = typeAlias;
            ffCmd.IsFireAndForget = true;
            ffCmd.CancellationToken = CancellationToken.None;

            Interlocked.Increment(ref scopePendingCommandCount);
            try
            {
                if (stripePool.TryEnqueueFireAndForget(ffCmd))
                {
                    return;
                }
            }
            catch
            {
                Interlocked.Decrement(ref scopePendingCommandCount);
                stripePool.ReturnCommand(ffCmd);
                throw;
            }

            var pipeline = serviceProvider.GetService<IDocumentCommandPipeline>();
            if (pipeline != null && pipeline.IsCurrentThreadPipelineProcessor)
            {
                Interlocked.Decrement(ref scopePendingCommandCount);
                stripePool.ReturnCommand(ffCmd);
                _ = ReconcileRegistryCatalogAsync(IntentDeliveryMode.FireAndForget, CancellationToken.None);
                return;
            }

            try
            {
                await stripePool.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                Interlocked.Decrement(ref scopePendingCommandCount);
                stripePool.ReturnCommand(ffCmd);
                throw;
            }

            return;
        }

        var cmd = stripePool.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.CreateDocument;
        cmd.DocumentId = documentId;
        cmd.TypeAlias = typeAlias;
        cmd.CancellationToken = cancellationToken;

        Interlocked.Increment(ref scopePendingCommandCount);
        try
        {
            await stripePool.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            stripePool.ReturnCommand(cmd);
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
            var registry = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
            CrdtTopologyReconcileOutcomeDto outcome;

            switch (commandType)
            {
                case DocumentCommandType.ReconcileRegistryDelta:
                    outcome = await topologyReconciler.ReconcileRegistryDeltaAsync(
                        registry,
                        pendingRegistryDeltaKeys,
                        activeDocuments,
                        shardIdCache,
                        cancellationToken).ConfigureAwait(false);
                    TryMarkCatalogSynchronized();
                    break;
                case DocumentCommandType.ReconcileRegistryCatalog:
                    outcome = await topologyReconciler.ReconcileRegistryCatalogDiffAsync(
                        registry,
                        pendingRegistryDeltaKeys,
                        activeDocuments,
                        shardIdCache,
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
                        activeDocuments,
                        shardIdCache,
                        forceRebalance: false,
                        cancellationToken).ConfigureAwait(false);
                    break;
                default:
                    outcome = await topologyReconciler.RebalanceShardRingAsync(
                        registry,
                        pendingRegistryDeltaKeys,
                        activeDocuments,
                        shardIdCache,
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

    private async Task DeleteDocumentInternalAsync(string documentId, string? typeAlias, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));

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

        var registry = Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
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

        var concreteRegistry = Registry as DistributedCrdtDocument<CrdtRegistryState>;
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
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(match.Value.TypeAlias, match.Value.DocumentId);
                shardIdCache.TryRemove(compositeKey, out _);
                shardIdCache.TryRemove(match.Key, out _);
                shardIdCache.TryRemove(documentId, out _);
                logger.LogDebug("Forwarded delete intent for document {DocumentId} ({TypeAlias}).", match.Value.DocumentId, match.Value.TypeAlias);
            }
            else
            {
                logger.LogWarning("Failed to forward delete intent for document {DocumentId} ({TypeAlias}).", match.Value.DocumentId, match.Value.TypeAlias);
            }
        }

        if (appliedAny && concreteRegistry is not null && deliveryMode == IntentDeliveryMode.Acknowledged)
        {
            if (!pendingRegistryDeltaKeys.IsEmpty)
            {
                await ReconcileRegistryDeltaAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
            }
            else if (topologyReconciler.IsCatalogDiffRequired(Registry))
            {
                await ReconcileRegistryCatalogAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
            }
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

    private ValueTask<string> GetShardIdAsync<TState>(string documentId, CancellationToken cancellationToken) where TState : class, new()
    {
        documentId = stringPool.GetOrAdd(documentId);
        var typeAlias = GetTypeAlias<TState>();
        var cacheKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (shardIdCache.TryGetValue(cacheKey, out var cachedShardId))
        {
            return new ValueTask<string>(cachedShardId);
        }

        var activeDoc = TryGetLocalDocument<TState>(documentId);
        if (activeDoc != null)
        {
            shardIdCache.TryAdd(cacheKey, activeDoc.ShardId);
            return new ValueTask<string>(activeDoc.ShardId);
        }

        var shardIdProvider = serviceProvider.GetRequiredService<IShardIdProvider>();
        var shardId = stringPool.GetOrAdd(shardIdProvider.GetShardId<TState>(documentId) ?? documentId);
        shardIdCache.TryAdd(cacheKey, shardId);
        return new ValueTask<string>(shardId);
    }

    private IDocumentFactory? ResolveDocumentFactory(string typeAlias)
    {
        if (documentFactoryRegistry.TryGetFactory(typeAlias, out var factory))
        {
            return factory;
        }

        return serviceProvider.GetKeyedService<IDocumentFactory>(typeAlias);
    }

    private string? GetTypeAlias<TState>()
    {
        if (typeof(TState) == typeof(CrdtRegistryState))
        {
            return stringPool.GetOrAdd(Constants.SystemRegistryDocumentId);
        }

        return documentFactoryRegistry.TryGetPrimaryAlias(typeof(TState), out var alias) ? alias : null;
    }

    private void TouchParentScopeActivity()
    {
        var manager = scopeManager ??= serviceProvider.GetService<DistributedCrdtScopeManager>();
        if (manager != null && manager.TryGetScope(scopeReplicaId, out var parentScope) && parentScope != null)
        {
            parentScope.TouchActivity();
        }
    }

    private Task NotifyOrScheduleTopologyChangedAsync(CancellationToken cancellationToken)
    {
        if (IsInsideObserverCallback || (stripePool.IsCurrentThreadStripeProcessor && !IsCurrentThreadOrchestratorProcessor))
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

        var notifyCmd = stripePool.RentCommand();
        notifyCmd.Target = this;
        notifyCmd.Type = DocumentCommandType.NotifyTopologyChanged;
        notifyCmd.IsFireAndForget = true;
        notifyCmd.CancellationToken = CancellationToken.None;

        Interlocked.Increment(ref scopePendingCommandCount);
        try
        {
            if (!stripePool.TryEnqueueFireAndForget(notifyCmd))
            {
                Interlocked.Decrement(ref scopePendingCommandCount);
                stripePool.ReturnCommand(notifyCmd);
            }
        }
        catch
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            stripePool.ReturnCommand(notifyCmd);
            throw;
        }
    }

    private async Task ExecuteAcknowledgedEnsureRingRebalancedAsync(CancellationToken cancellationToken)
    {
        if (InitializationStage != OrchestratorInitializationStage.Initialized)
        {
            await WaitForOrchestratorInitializedAsync(cancellationToken).ConfigureAwait(false);
        }

        CancelPendingRingStabilizationTimer();

        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        var mustValidateStripeOrObserverBarrier =
            IsInsideObserverCallback ||
            (stripePool.IsCurrentThreadStripeProcessor && !IsCurrentThreadOrchestratorProcessor);

        if (!mustValidateStripeOrObserverBarrier && !topologyReconciler.IsRingRebalanceRequired(Registry))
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

        serviceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyPeerTopologyChanged();

        if (!topologyReconciler.IsRingRebalanceRequired(Registry))
        {
            CancelPendingRingStabilizationTimer();
            return;
        }

        if (options.EnableSharding && options.TopologyStabilizationDelayMilliseconds > 0)
        {
            ScheduleStabilizedRingRebalance();
            return;
        }

        CancelPendingRingStabilizationTimer();
        TryScheduleTopologyCommandFromStripe(DocumentCommandType.RebalanceShardRing, ref ringRebalancePending);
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

        var ffCmd = stripePool.RentCommand();
        ffCmd.Target = this;
        ffCmd.Type = commandType;
        ffCmd.PriorityOverride = CrdtCommandPriority.Normal;
        ffCmd.IsFireAndForget = true;
        ffCmd.CancellationToken = CancellationToken.None;

        Interlocked.Increment(ref scopePendingCommandCount);
        try
        {
            if (!stripePool.TryEnqueueFireAndForget(ffCmd))
            {
                Interlocked.Decrement(ref scopePendingCommandCount);
                ResetPendingFlagForCommandType(commandType);
                stripePool.ReturnCommand(ffCmd);
            }
        }
        catch
        {
            Interlocked.Decrement(ref scopePendingCommandCount);
            ResetPendingFlagForCommandType(commandType);
            stripePool.ReturnCommand(ffCmd);
            throw;
        }
    }

    [AllowDetachedStripeDispatch]
    private void ScheduleStabilizedRingRebalance()
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        CancellationTokenSource? previousCts = null;
        CancellationTokenSource? nextCts = null;

        lock (ringStabilizationLock)
        {
            if (Volatile.Read(ref disposed) != 0)
            {
                return;
            }

            var nowTicks = Environment.TickCount64;
            var delayMs = Math.Max(1, options.TopologyStabilizationDelayMilliseconds);
            var maxDeferralMs = Math.Max((long)delayMs, delayMs * MaxRingStabilizationDeferralMultiplier);

            if (ringStabilizationCts is null)
            {
                ringStabilizationFirstQueuedTicks = nowTicks;
                nextCts = CancellationTokenSource.CreateLinkedTokenSource(disposeCts.Token);
                ringStabilizationCts = nextCts;
            }
            else
            {
                var elapsedMs = nowTicks - ringStabilizationFirstQueuedTicks;
                if (elapsedMs + delayMs <= maxDeferralMs)
                {
                    previousCts = ringStabilizationCts;
                    nextCts = CancellationTokenSource.CreateLinkedTokenSource(disposeCts.Token);
                    ringStabilizationCts = nextCts;
                }
            }
        }

        if (previousCts is not null)
        {
            try
            {
                previousCts.Cancel();
                previousCts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        if (nextCts is not null)
        {
            var restoreFlow = false;
            try
            {
                if (!ExecutionContext.IsFlowSuppressed())
                {
                    ExecutionContext.SuppressFlow();
                    restoreFlow = true;
                }

                _ = ExecuteStabilizedRingRebalanceTimerAsync(nextCts);
            }
            finally
            {
                if (restoreFlow)
                {
                    ExecutionContext.RestoreFlow();
                }
            }
        }
    }

    private void CancelPendingRingStabilizationTimer()
    {
        CancellationTokenSource? ctsToCancel;
        lock (ringStabilizationLock)
        {
            ctsToCancel = ringStabilizationCts;
            ringStabilizationCts = null;
            ringStabilizationFirstQueuedTicks = 0;
        }

        if (ctsToCancel is not null)
        {
            try
            {
                ctsToCancel.Cancel();
                ctsToCancel.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private async Task ExecuteStabilizedRingRebalanceTimerAsync(CancellationTokenSource currentCts)
    {
        try
        {
            await Task.Delay(
                TimeSpan.FromMilliseconds(Math.Max(1, options.TopologyStabilizationDelayMilliseconds)),
                currentCts.Token).ConfigureAwait(false);

            var isCurrent = false;
            lock (ringStabilizationLock)
            {
                if (ReferenceEquals(ringStabilizationCts, currentCts))
                {
                    ringStabilizationCts = null;
                    ringStabilizationFirstQueuedTicks = 0;
                    isCurrent = true;
                }
            }

            if (!isCurrent || Volatile.Read(ref disposed) != 0)
            {
                return;
            }

            if (!topologyReconciler.IsRingRebalanceRequired(Registry))
            {
                return;
            }

            await ScheduleOrchestratorTopologyCommandFireAndForgetAsync(
                DocumentCommandType.RebalanceShardRing,
                ref ringRebalancePending,
                CancellationToken.None).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to execute stabilized shard ring rebalance.");
        }
        finally
        {
            try
            {
                currentCts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }
}