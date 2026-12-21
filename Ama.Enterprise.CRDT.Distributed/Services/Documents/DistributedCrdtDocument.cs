namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq.Expressions;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services;
using Ama.CRDT.Services.GarbageCollection;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Generic document manager responsible for maintaining the state of a specific CRDT tree processing active shards.
/// </summary>
public sealed class DistributedCrdtDocument<TState> : IDistributedCrdtDocument<TState>, IDocumentCommandTarget, IDemotableCrdtDocument, IDisposable where TState : class, new()
{
    private static readonly ConcurrentDictionary<string, Expression<Func<TState, object>>> PropertySelectorCache = new(StringComparer.Ordinal);
    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<IServiceProvider, CrdtAotContext[]> AotContextsCache = new();

    private readonly IServiceProvider serviceProvider;
    private readonly IShardVersionVectorManager versionVectorManager;
    private readonly IAsyncCrdtApplicator applicator;
    private readonly ICrdtApplicator syncApplicator;
    private readonly IAsyncCrdtMerger merger;
    private readonly ICrdtMetadataManager metadataManager;
    private readonly ICrdtSerializer serializer;
    private readonly IDistributedCrdtStorage storage;
    private readonly IDocumentIdProvider documentIdProvider;
    private readonly IShardDistributionManager distributionManager;
    private readonly IDocumentCommandPipeline commandPipeline;
    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ICrdtMemoryEstimator memoryEstimator;
    private readonly ICrdtStringPool stringPool;
    private readonly ILogger<DistributedCrdtDocument<TState>> logger;
    private readonly IAsyncCrdtPatcher? defaultPatcher;
    private readonly Ama.CRDT.Services.Journaling.ICrdtOperationJournal? operationJournal;
    private readonly StorageJournalForwarder? journalForwarder;
    private readonly ReplicaContext? replicaContext;
    private readonly ICompactionPolicyFactory[] compactionPolicyFactories;
    private readonly IDocumentPostMutationHook<TState>? postMutationHook;
    private CrdtAotContext[]? aotContexts;

    private readonly IDocumentStateObserver<TState>[] stateObservers;
    private readonly IDocumentPatchObserver[] patchObservers;

    private readonly bool avoidBlindWrites;
    private readonly ActiveSyncBatchDebouncer activeSyncDebouncer;
    private readonly ICrdtDocumentBuffer<TState> documentBuffer;
    private readonly SemaphoreSlim initializeLock = new(1, 1);
    private readonly TaskCompletionSource initializationGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int hasCompletedInitialStorageLoad;
    private int initializingCount;
    private int initializingOnTargetStripe;

    private long stateVersion = 1;
    private long nonDeltaStateVersion = 1;
    private volatile bool isDirty;
    private volatile bool isDisposed;

    /// <summary>
    /// Gets a monotonically increasing version counter incremented whenever the in-memory document buffer stores a new state.
    /// </summary>
    public long StateVersion => Volatile.Read(ref stateVersion);

    /// <summary>
    /// Gets a monotonically increasing version counter incremented whenever the in-memory document buffer stores a full-document hydration,
    /// snapshot merge, journal replay, reset, eviction, or non-delta mutation requiring a full catalog diff.
    /// </summary>
    public long NonDeltaStateVersion => Volatile.Read(ref nonDeltaStateVersion);

    /// <inheritdoc />
    public string ScopeReplicaId { get; }

    /// <inheritdoc />
    public string ShardId { get; }

    /// <inheritdoc />
    public string DocumentId { get; }

    /// <inheritdoc />
    public string TypeAlias { get; }

    /// <inheritdoc />
    bool IDocumentCommandTarget.IsInitialized => Volatile.Read(ref hasCompletedInitialStorageLoad) != 0;

    /// <inheritdoc />
    bool IDocumentCommandTarget.IsExternallyInitializing =>
        Volatile.Read(ref initializingCount) > 0 && Volatile.Read(ref initializingOnTargetStripe) == 0;

    /// <inheritdoc />
    ValueTask IDocumentCommandTarget.WaitForInitializationGateAsync()
    {
        if (Volatile.Read(ref hasCompletedInitialStorageLoad) != 0 || isDisposed)
        {
            return ValueTask.CompletedTask;
        }

        return new ValueTask(initializationGate.Task);
    }

    /// <inheritdoc />
    public CrdtDocumentResidencyMode ResidencyMode => documentBuffer.Mode;

    /// <inheritdoc />
    public CrdtDocument<TState> CurrentDocument => ReadFullDocument();

    /// <summary>
    /// Initializes a new instance of the <see cref="DistributedCrdtDocument{TState}"/> class.
    /// </summary>
    public DistributedCrdtDocument(
        TState initialState,
        IServiceProvider serviceProvider,
        IShardVersionVectorManager versionVectorManager,
        IAsyncCrdtApplicator applicator,
        ICrdtApplicator syncApplicator,
        IAsyncCrdtMerger merger,
        ICrdtMetadataManager metadataManager,
        IOptions<DistributedCrdtOptions> options,
        ICrdtSerializer serializer,
        IDistributedCrdtStorage storage,
        ILogger<DistributedCrdtDocument<TState>> logger,
        IDocumentIdProvider documentIdProvider,
        IShardIdProvider shardIdProvider,
        IShardDistributionManager distributionManager,
        IDocumentCommandPipeline commandPipeline,
        IDistributedCrdtTelemetry telemetry,
        ICrdtMemoryEstimator memoryEstimator,
        ICrdtStringPool stringPool,
        IEnumerable<IDocumentStateObserver<TState>> stateObservers,
        IEnumerable<IDocumentPatchObserver> patchObservers,
        string? typeAlias = null,
        CrdtDocumentResidencyMode? residencyMode = null,
        ICrdtPackedBufferLruCache? packedBufferLruCache = null,
        IAsyncCrdtPatcher? patcher = null,
        Ama.CRDT.Services.Journaling.ICrdtOperationJournal? operationJournal = null,
        ReplicaContext? replicaContext = null,
        CrdtScopeContext? scopeContext = null,
        IEnumerable<ICompactionPolicyFactory>? compactionPolicyFactories = null,
        CrdtAotContext[]? aotContexts = null,
        IDocumentPostMutationHook<TState>? postMutationHook = null,
        bool postMutationHookResolved = false)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(initialState);
        ArgumentNullException.ThrowIfNull(documentIdProvider);
        ArgumentNullException.ThrowIfNull(shardIdProvider);
        ArgumentNullException.ThrowIfNull(distributionManager);

        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.versionVectorManager = versionVectorManager ?? throw new ArgumentNullException(nameof(versionVectorManager));
        this.applicator = applicator ?? throw new ArgumentNullException(nameof(applicator));
        this.syncApplicator = syncApplicator ?? throw new ArgumentNullException(nameof(syncApplicator));
        this.merger = merger ?? throw new ArgumentNullException(nameof(merger));
        this.metadataManager = metadataManager ?? throw new ArgumentNullException(nameof(metadataManager));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.documentIdProvider = documentIdProvider as SystemRegistryDocumentIdProviderDecorator
            ?? new SystemRegistryDocumentIdProviderDecorator(documentIdProvider);
        this.distributionManager = distributionManager;
        this.commandPipeline = commandPipeline ?? throw new ArgumentNullException(nameof(commandPipeline));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.memoryEstimator = memoryEstimator ?? throw new ArgumentNullException(nameof(memoryEstimator));
        this.stringPool = stringPool ?? throw new ArgumentNullException(nameof(stringPool));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.defaultPatcher = patcher ?? this.serviceProvider.GetService<IAsyncCrdtPatcher>();
        this.operationJournal = operationJournal ?? this.serviceProvider.GetService<Ama.CRDT.Services.Journaling.ICrdtOperationJournal>();
        this.journalForwarder = this.operationJournal as StorageJournalForwarder;
        this.replicaContext = replicaContext ?? this.serviceProvider.GetService<ReplicaContext>();
        this.postMutationHook = postMutationHook ?? (postMutationHookResolved ? null : this.serviceProvider.GetService<IDocumentPostMutationHook<TState>>());

        var resolvedPolicyFactories = compactionPolicyFactories ?? this.serviceProvider.GetServices<ICompactionPolicyFactory>();
        this.compactionPolicyFactories = resolvedPolicyFactories as ICompactionPolicyFactory[]
            ?? new List<ICompactionPolicyFactory>(resolvedPolicyFactories).ToArray();
        this.aotContexts = aotContexts;

        ArgumentNullException.ThrowIfNull(stateObservers);
        ArgumentNullException.ThrowIfNull(patchObservers);

        this.stateObservers = stateObservers as IDocumentStateObserver<TState>[] ?? new List<IDocumentStateObserver<TState>>(stateObservers).ToArray();
        this.patchObservers = patchObservers as IDocumentPatchObserver[] ?? new List<IDocumentPatchObserver>(patchObservers).ToArray();

        this.avoidBlindWrites = options.Value.AvoidBlindCheckpointWrites;

        var metadata = metadataManager.Initialize(initialState);
        var initialDocument = new CrdtDocument<TState>(initialState, metadata);

        var resolvedScopeContext = scopeContext ?? this.serviceProvider.GetService<CrdtScopeContext>();
        var resolvedScopeReplicaId = !string.IsNullOrEmpty(resolvedScopeContext?.ReplicaId)
            ? resolvedScopeContext.ReplicaId
            : (this.replicaContext?.ReplicaId ?? string.Empty);

        ScopeReplicaId = this.stringPool.GetOrAdd(resolvedScopeReplicaId);
        DocumentId = this.stringPool.GetOrAdd(this.documentIdProvider.GetDocumentId(initialState).ToString() ?? string.Empty);

        var isSystemRegistryDoc = string.Equals(DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal);
        TypeAlias = this.stringPool.GetOrAdd(ResolveTypeAlias(this.serviceProvider, typeAlias, isSystemRegistryDoc));
        ShardId = this.stringPool.GetOrAdd(isSystemRegistryDoc
            ? DocumentId
            : shardIdProvider.GetShardId(initialDocument) ?? string.Empty);

        this.activeSyncDebouncer = new ActiveSyncBatchDebouncer(
            DocumentId,
            options.Value.ActiveSyncEnabled,
            options.Value.ActiveSyncDebounceMilliseconds,
            options.Value.ActiveSyncMaxBatchSize,
            NotifyPatchGeneratedAsync,
            this.logger);

        var effectiveResidencyMode = isSystemRegistryDoc
            ? CrdtDocumentResidencyMode.Unpacked
            : (residencyMode ?? options.Value.DefaultDocumentResidencyMode);

        var lruCache = packedBufferLruCache ?? this.serviceProvider.GetService<ICrdtPackedBufferLruCache>();
        this.documentBuffer = CreateDocumentBuffer(effectiveResidencyMode, initialDocument, metadataManager, serializer, lruCache);
    }

    /// <inheritdoc />
    public TState ReadData()
    {
        using (EnterDocumentLock())
        {
            return documentBuffer.GetData();
        }
    }

    /// <inheritdoc />
    public CrdtDocument<TState> ReadFullDocument()
    {
        using (EnterDocumentLock())
        {
            return documentBuffer.UnpackFullDocument();
        }
    }

    /// <inheritdoc />
    public ValueTask<TState> GetDataAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return new ValueTask<TState>(ReadData());
    }

    /// <inheritdoc />
    public ValueTask<CrdtDocument<TState>> GetDocumentAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return new ValueTask<CrdtDocument<TState>>(ReadFullDocument());
    }

    /// <inheritdoc />
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        if (isDisposed || Volatile.Read(ref hasCompletedInitialStorageLoad) != 0)
        {
            return;
        }

        await initializeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (isDisposed || Volatile.Read(ref hasCompletedInitialStorageLoad) != 0)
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

    /// <inheritdoc />
    public Task<bool> ApplyIntentAsync(
        IOperationIntent intent,
        string targetProperty,
        IntentDeliveryMode deliveryMode = IntentDeliveryMode.Acknowledged,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(intent);

        var patcher = defaultPatcher ?? serviceProvider.GetRequiredService<IAsyncCrdtPatcher>();
        return ApplyRemoteIntentAsync(intent, targetProperty, patcher, deliveryMode, cancellationToken);
    }

    /// <inheritdoc />
    public Task<bool> ApplyRemoteIntentAsync(
        IOperationIntent intent,
        string targetProperty,
        IAsyncCrdtPatcher patcher,
        IntentDeliveryMode deliveryMode = IntentDeliveryMode.Acknowledged,
        CancellationToken cancellationToken = default)
    {
        return ApplyRemoteIntentWithTriggerModeAsync(
            intent,
            targetProperty,
            patcher,
            deliveryMode,
            RegistryObserverTriggerMode.Default,
            cancellationToken);
    }

    internal async Task<bool> ApplyRemoteIntentWithTriggerModeAsync(
        IOperationIntent intent,
        string targetProperty,
        IAsyncCrdtPatcher patcher,
        IntentDeliveryMode deliveryMode,
        RegistryObserverTriggerMode registryTriggerMode,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(intent);

        if (isDisposed)
        {
            return false;
        }

        var localPatcher = defaultPatcher ?? patcher;
        ArgumentNullException.ThrowIfNull(localPatcher);

        if (!string.IsNullOrEmpty(targetProperty))
        {
            targetProperty = stringPool.GetOrAdd(targetProperty);
        }

        await ApplyExternalJournalBackpressureIfNeededAsync(cancellationToken).ConfigureAwait(false);

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var ffCmd = commandPipeline.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.ApplyRemoteIntent;
            ffCmd.Intent = intent;
            ffCmd.TargetProperty = targetProperty;
            ffCmd.Patcher = localPatcher;
            ffCmd.RegistryTriggerMode = registryTriggerMode;

            await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            return true;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.ApplyRemoteIntent;
        cmd.Intent = intent;
        cmd.TargetProperty = targetProperty;
        cmd.Patcher = localPatcher;
        cmd.RegistryTriggerMode = registryTriggerMode;
        cmd.CancellationToken = cancellationToken;

        try
        {
            await commandPipeline.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
            return true;
        }
        finally
        {
            commandPipeline.ReturnCommand(cmd);
        }
    }

    /// <inheritdoc />
    public Task ApplyPatchAsync(CrdtPatch patch, CancellationToken cancellationToken = default)
    {
        return ApplyPatchAsync(patch, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public Task ApplyPatchAsync(CrdtPatch patch, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        return ApplyPatchWithTriggerModeAsync(patch, deliveryMode, RegistryObserverTriggerMode.Default, cancellationToken);
    }

    internal async Task ApplyPatchWithTriggerModeAsync(
        CrdtPatch patch,
        IntentDeliveryMode deliveryMode,
        RegistryObserverTriggerMode registryTriggerMode,
        CancellationToken cancellationToken = default)
    {
        if (isDisposed) return;

        await ApplyExternalJournalBackpressureIfNeededAsync(cancellationToken).ConfigureAwait(false);

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var ffCmd = commandPipeline.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.ApplyPatch;
            ffCmd.Patch = patch;
            ffCmd.RegistryTriggerMode = registryTriggerMode;

            await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            return;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.ApplyPatch;
        cmd.Patch = patch;
        cmd.RegistryTriggerMode = registryTriggerMode;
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

    /// <inheritdoc />
    public ShardVersionVectorMap GetLocalState()
    {
        return versionVectorManager.GetShardSnapshot(ShardId);
    }

    /// <inheritdoc />
    public Task ApplyRemotePatchAsync(CrdtPatch patch, CancellationToken cancellationToken = default)
    {
        return ApplyRemotePatchAsync(patch, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public async Task ApplyRemotePatchAsync(CrdtPatch patch, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        if (isDisposed) return;

        await ApplyExternalJournalBackpressureIfNeededAsync(cancellationToken).ConfigureAwait(false);

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var ffCmd = commandPipeline.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.ApplyRemotePatch;
            ffCmd.Patch = patch;

            await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            return;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.ApplyRemotePatch;
        cmd.Patch = patch;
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

    /// <inheritdoc />
    public async Task ApplyJournaledPatchAsync(CrdtPatch patch, CancellationToken cancellationToken = default)
    {
        if (isDisposed) return;

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.ApplyJournaledPatch;
        cmd.Patch = patch;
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

    /// <inheritdoc />
    public async Task<CrdtSnapshotDataDto> GetSnapshotDataAsync(CancellationToken cancellationToken = default)
    {
        if (isDisposed || commandPipeline.IsCurrentThreadProcessingTarget(this))
        {
            byte[] snapshotData;
            using (EnterDocumentLock())
            {
                snapshotData = documentBuffer.GetSerializedBytes();
            }

            return new CrdtSnapshotDataDto(snapshotData, GetLocalState());
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.GetSnapshotData;
        cmd.CancellationToken = cancellationToken;

        try
        {
            await commandPipeline.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
            return new CrdtSnapshotDataDto(cmd.ResultSnapshotData!, cmd.ResultGlobalState!);
        }
        finally
        {
            commandPipeline.ReturnCommand(cmd);
        }
    }

    /// <inheritdoc />
    public Task MergeSnapshotAsync(byte[] snapshotData, ShardVersionVectorMap globalState, CancellationToken cancellationToken = default)
    {
        return MergeSnapshotAsync(snapshotData, globalState, null, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public Task MergeSnapshotAsync(byte[] snapshotData, ShardVersionVectorMap globalState, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        return MergeSnapshotAsync(snapshotData, globalState, null, deliveryMode, cancellationToken);
    }

    /// <inheritdoc />
    public Task MergeSnapshotAsync(
        byte[] snapshotData,
        ShardVersionVectorMap globalState,
        IReadOnlyList<string>? expectedShardDocumentIds,
        IntentDeliveryMode deliveryMode = IntentDeliveryMode.Acknowledged,
        CancellationToken cancellationToken = default)
    {
        return MergeSnapshotWithTriggerModeAsync(
            snapshotData,
            globalState,
            expectedShardDocumentIds,
            deliveryMode,
            RegistryObserverTriggerMode.Default,
            cancellationToken);
    }

    internal async Task MergeSnapshotWithTriggerModeAsync(
        byte[] snapshotData,
        ShardVersionVectorMap globalState,
        IReadOnlyList<string>? expectedShardDocumentIds,
        IntentDeliveryMode deliveryMode,
        RegistryObserverTriggerMode registryTriggerMode,
        CancellationToken cancellationToken = default)
    {
        if (snapshotData is null || snapshotData.Length == 0 || isDisposed) return;
        ArgumentNullException.ThrowIfNull(globalState);

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var ffCmd = commandPipeline.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.MergeSnapshot;
            ffCmd.SnapshotData = snapshotData;
            ffCmd.GlobalState = globalState;
            ffCmd.ExpectedShardDocumentIds = expectedShardDocumentIds;
            ffCmd.RegistryTriggerMode = registryTriggerMode;

            await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            return;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.MergeSnapshot;
        cmd.SnapshotData = snapshotData;
        cmd.GlobalState = globalState;
        cmd.ExpectedShardDocumentIds = expectedShardDocumentIds;
        cmd.RegistryTriggerMode = registryTriggerMode;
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

    /// <inheritdoc />
    public async Task CheckpointAsync(CancellationToken cancellationToken = default)
    {
        if (isDisposed) return;

        var isInsideObserverCallback = commandPipeline.CurrentExecutionFrame is { IsInsideObserverCallback: true };
        if (!isInsideObserverCallback && avoidBlindWrites && !isDirty) return;

        if (isInsideObserverCallback ||
            ((!((IDocumentCommandTarget)this).IsInitialized || documentBuffer.IsPinned) &&
             !commandPipeline.IsCurrentThreadProcessingTarget(this)))
        {
            var cmd = commandPipeline.RentCommand();
            cmd.Target = this;
            cmd.Type = DocumentCommandType.Checkpoint;
            cmd.CancellationToken = cancellationToken;

            try
            {
                await commandPipeline.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
                return;
            }
            finally
            {
                commandPipeline.ReturnCommand(cmd);
            }
        }

        await ExecuteCheckpointDirectAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public bool TryPrepareCheckpoint(out SerializedDocumentCheckpointDto checkpoint)
    {
        checkpoint = default;
        if (isDisposed)
        {
            return false;
        }

        if (avoidBlindWrites && !isDirty)
        {
            return false;
        }

        byte[] snapshotBytes;
        using (EnterDocumentLock())
        {
            if (documentBuffer.IsPinned || (avoidBlindWrites && !isDirty))
            {
                return false;
            }

            snapshotBytes = documentBuffer.GetSerializedBytes();
            isDirty = false;
        }

        checkpoint = new SerializedDocumentCheckpointDto(ShardId, GetStorageDocumentKey(), snapshotBytes);
        return true;
    }

    /// <inheritdoc />
    public void RestoreDirtyAfterFailedCheckpoint()
    {
        if (isDisposed)
        {
            return;
        }

        using (EnterDocumentLock())
        {
            isDirty = true;
        }
    }

    /// <inheritdoc />
    public Task EvictReplicaAsync(string replicaId, CancellationToken cancellationToken = default)
    {
        return EvictReplicaAsync(replicaId, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public async Task EvictReplicaAsync(string replicaId, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(replicaId)) throw new ArgumentException("Replica ID cannot be null or empty.", nameof(replicaId));

        if (isDisposed) return;

        replicaId = stringPool.GetOrAdd(replicaId);

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var ffCmd = commandPipeline.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.EvictReplica;
            ffCmd.ReplicaIdToEvict = replicaId;

            await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            return;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.EvictReplica;
        cmd.ReplicaIdToEvict = replicaId;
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

    /// <inheritdoc />
    public async Task ResetLocalStateAsync(string oldReplicaId, CancellationToken cancellationToken = default)
    {
        if (isDisposed) return;

        if (!string.IsNullOrEmpty(oldReplicaId))
        {
            oldReplicaId = stringPool.GetOrAdd(oldReplicaId);
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.ResetLocalState;
        cmd.OldReplicaId = oldReplicaId;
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

    /// <inheritdoc />
    public Task CompactMetadataAsync(CancellationToken cancellationToken = default)
    {
        return CompactMetadataAsync(IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public async Task CompactMetadataAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        if (isDisposed) return;

        if (deliveryMode == IntentDeliveryMode.FireAndForget)
        {
            var ffCmd = commandPipeline.RentCommand();
            ffCmd.Target = this;
            ffCmd.Type = DocumentCommandType.CompactMetadata;

            await commandPipeline.EnqueueFireAndForgetAsync(ffCmd, cancellationToken).ConfigureAwait(false);
            return;
        }

        var cmd = commandPipeline.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.CompactMetadata;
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

    /// <inheritdoc />
    public Task FlushAsync(CancellationToken cancellationToken = default)
    {
        return activeSyncDebouncer.FlushAsync(cancellationToken);
    }

    /// <inheritdoc />
    bool IDemotableCrdtDocument.TryScheduleDemotionOnOwnStripe(Func<IDocumentCommandTarget, CancellationToken, ValueTask> onDemotionCheckpointedAsync)
    {
        ArgumentNullException.ThrowIfNull(onDemotionCheckpointedAsync);

        if (isDisposed)
        {
            return false;
        }

        var demoteCmd = commandPipeline.RentCommand();
        demoteCmd.Target = this;
        demoteCmd.Type = DocumentCommandType.Demote;
        demoteCmd.PriorityOverride = CrdtCommandPriority.Low;
        demoteCmd.DemotionCallback = onDemotionCheckpointedAsync;
        demoteCmd.IsFireAndForget = true;
        demoteCmd.CancellationToken = CancellationToken.None;

        if (commandPipeline.TryEnqueueFireAndForget(demoteCmd))
        {
            return true;
        }

        commandPipeline.ReturnCommand(demoteCmd);
        return false;
    }

    /// <inheritdoc />
    public async ValueTask<long> EstimateObjectSizeAsync(CancellationToken cancellationToken = default)
    {
        var footprint = await EstimateMemoryFootprintAsync(cancellationToken).ConfigureAwait(false);
        return footprint.WholeDocumentBytes;
    }

    /// <inheritdoc />
    public ValueTask<DocumentMemoryFootprintDto> EstimateMemoryFootprintAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var debounceCapacity = activeSyncDebouncer.GetBufferCapacity();
        var localState = GetLocalState();
        var resolvedAotContexts = GetAotContexts();

        DocumentMemoryFootprintDto footprint;
        using (EnterDocumentLock())
        {
            footprint = documentBuffer.EstimateFootprint(
                memoryEstimator,
                DocumentId,
                ShardId,
                debounceCapacity,
                localState,
                resolvedAotContexts);
        }

        return new ValueTask<DocumentMemoryFootprintDto>(footprint);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public async Task ExecuteCommandInternalAsync(PooledDocumentCommand cmd)
    {
        ArgumentNullException.ThrowIfNull(cmd);

        switch (cmd.Type)
        {
            case DocumentCommandType.Initialize:
                await ProcessInitializeInternalAsync(cmd.CancellationToken).ConfigureAwait(false);
                break;
            case DocumentCommandType.ApplyRemoteIntent:
                await ProcessApplyRemoteIntentInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.ApplyPatch:
                await ProcessApplyPatchInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.ApplyRemotePatch:
                await ProcessApplyRemotePatchInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.ApplyJournaledPatch:
                await ProcessApplyJournaledPatchInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.GetSnapshotData:
                await ProcessGetSnapshotDataInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.MergeSnapshot:
                await ProcessMergeSnapshotInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.Checkpoint:
                await ProcessCheckpointInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.EvictReplica:
                await ProcessEvictReplicaInternalAsync(cmd).ConfigureAwait(false);
                break;
            case DocumentCommandType.ResetLocalState:
                await ProcessResetLocalStateInternalAsync(cmd.CancellationToken).ConfigureAwait(false);
                break;
            case DocumentCommandType.CompactMetadata:
                await ProcessCompactMetadataInternalAsync(cmd.CancellationToken).ConfigureAwait(false);
                break;
            case DocumentCommandType.Demote:
                await ProcessDemoteInternalAsync(cmd).ConfigureAwait(false);
                break;
        }
    }

    /// <summary>
    /// Marks the document as initialized for a newly created local document without issuing storage lookup queries.
    /// </summary>
    internal void MarkAsNewlyCreatedLocalDocument()
    {
        Volatile.Write(ref hasCompletedInitialStorageLoad, 1);
        initializationGate.TrySetResult();
    }

    /// <inheritdoc />
    public void Dispose()
    {
        isDisposed = true;
        initializationGate.TrySetResult();
        activeSyncDebouncer.Dispose();
        documentBuffer.Dispose();
        initializeLock.Dispose();
    }

    private static ICrdtDocumentBuffer<TState> CreateDocumentBuffer(
        CrdtDocumentResidencyMode residencyMode,
        CrdtDocument<TState> initialDocument,
        ICrdtMetadataManager metadataManager,
        ICrdtSerializer serializer,
        ICrdtPackedBufferLruCache? lruCache)
    {
        return residencyMode switch
        {
            CrdtDocumentResidencyMode.PackedMetadata => new PackedMetadataDocumentBuffer<TState>(initialDocument, metadataManager, serializer, lruCache),
            CrdtDocumentResidencyMode.FullySerialized => new FullySerializedDocumentBuffer<TState>(initialDocument, serializer, lruCache),
            _ => new UnpackedDocumentBuffer<TState>(initialDocument, serializer)
        };
    }

    private static Expression<Func<TState, object>> GetOrAddPropertySelector(string? targetProperty)
    {
        var key = targetProperty is not null ? CrdtStringPool.Shared.GetOrAdd(targetProperty) : string.Empty;
        return PropertySelectorCache.GetOrAdd(key, prop =>
        {
            var parameter = Expression.Parameter(typeof(TState), "x");
            Expression propertyExpression = string.IsNullOrWhiteSpace(prop)
                ? parameter
                : Expression.PropertyOrField(parameter, prop);
            var converted = Expression.Convert(propertyExpression, typeof(object));
            return Expression.Lambda<Func<TState, object>>(converted, parameter);
        });
    }

    private static DocumentPostMutationMode MapPostMutationMode(RegistryObserverTriggerMode triggerMode)
    {
        return triggerMode switch
        {
            RegistryObserverTriggerMode.QueueKeysOnly => DocumentPostMutationMode.QueueDeltaOnly,
            RegistryObserverTriggerMode.SuppressAll => DocumentPostMutationMode.SuppressInternalNotifications,
            _ => DocumentPostMutationMode.Default
        };
    }

    [StripeExecutionContext]
    private async Task NotifyStateChangedAsync(CancellationToken cancellationToken, bool skipInternalObservers = false)
    {
        if (stateObservers.Length == 0)
        {
            return;
        }

        if (skipInternalObservers &&
            postMutationHook is not null &&
            stateObservers.Length == 1 &&
            postMutationHook.ShouldSkipStateObserver(stateObservers[0]))
        {
            return;
        }

        using var observerScope = commandPipeline.EnterObserverCallbackScope(this);
        for (int i = 0; i < stateObservers.Length; i++)
        {
            var observer = stateObservers[i];
            if (skipInternalObservers && postMutationHook is not null && postMutationHook.ShouldSkipStateObserver(observer))
            {
                continue;
            }

            try
            {
                await observer.OnStateChangedAsync(DocumentId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error notifying state observer for document {DocumentId}.", DocumentId);
            }
        }
    }

    [StripeExecutionContext]
    private async Task NotifyPatchGeneratedAsync(CrdtPatch patch, CancellationToken cancellationToken)
    {
        if (patchObservers.Length == 0)
        {
            return;
        }

        using var observerScope = commandPipeline.EnterObserverCallbackScope(this);
        for (int i = 0; i < patchObservers.Length; i++)
        {
            try
            {
                await patchObservers[i].OnPatchGeneratedAsync(DocumentId, TypeAlias, patch, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error notifying patch observer for document {DocumentId}.", DocumentId);
            }
        }
    }

    [StripeExecutionContext]
    private async Task ProcessInitializeInternalAsync(CancellationToken cancellationToken)
    {
        if (isDisposed || Volatile.Read(ref hasCompletedInitialStorageLoad) != 0)
        {
            return;
        }

        var runningOnOwnStripe = commandPipeline.IsCurrentThreadProcessingTarget(this);
        if (runningOnOwnStripe)
        {
            Interlocked.Increment(ref initializingOnTargetStripe);
        }

        Interlocked.Increment(ref initializingCount);

        try
        {
            var isLocalShard = await distributionManager.IsShardLocalAsync(ShardId, cancellationToken).ConfigureAwait(false);
            if (!isLocalShard)
            {
                logger.LogWarning("Document initialized for a remote shard {ShardId}. The Orchestrator should handle remote requests.", ShardId);
            }

            var loadedResult = await DocumentStorageHydrator<TState>.LoadWithSeedFallbackAsync(
                storage,
                ShardId,
                DocumentId,
                TypeAlias,
                preferSerializedBytes: ResidencyMode == CrdtDocumentResidencyMode.FullySerialized,
                logger,
                cancellationToken).ConfigureAwait(false);

            var rawStoredBytes = loadedResult.RawStoredBytes;
            var localStoredDoc = loadedResult.LocalStoredDoc;
            var orphanedDoc = loadedResult.OrphanedDoc;
            var markDirtyOnHydrate = loadedResult.LoadedFromMigratedShard || loadedResult.LoadedFromSeedStorage;

            if (rawStoredBytes is { Length: > 0 } && orphanedDoc is null)
            {
                await ApplyHydratedRawBytesAsync(rawStoredBytes, markDirtyOnHydrate, cancellationToken).ConfigureAwait(false);
                return;
            }

            if (rawStoredBytes is { Length: > 0 } && localStoredDoc is null)
            {
                localStoredDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(rawStoredBytes);
            }

            CrdtDocument<TState>? storedDoc = null;
            if (localStoredDoc is not null && orphanedDoc is not null)
            {
                var mergedStoredDoc = localStoredDoc.Value;
                await merger.MergeStateAsync(mergedStoredDoc, orphanedDoc.Value, cancellationToken).ConfigureAwait(false);
                storedDoc = mergedStoredDoc;
                markDirtyOnHydrate = true;
                logger.LogInformation("Merged local and orphaned state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
            }
            else if (localStoredDoc is not null)
            {
                storedDoc = localStoredDoc;
            }
            else if (orphanedDoc is not null)
            {
                storedDoc = orphanedDoc;
                logger.LogInformation("Loaded orphaned state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
            }

            if (storedDoc is not null)
            {
                await ApplyHydratedDocumentAsync(storedDoc.Value, markDirtyOnHydrate, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                Volatile.Write(ref hasCompletedInitialStorageLoad, 1);
                initializationGate.TrySetResult();
            }
        }
        catch (Exception ex)
        {
            Volatile.Write(ref hasCompletedInitialStorageLoad, 0);
            logger.LogError(ex, "Failed to load initial state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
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
    private async Task ApplyHydratedRawBytesAsync(byte[] rawStoredBytes, bool markDirtyOnHydrate, CancellationToken cancellationToken)
    {
        var hasUnpersistedLocalMutations = false;
        using (EnterDocumentLock())
        {
            if (!isDirty)
            {
                documentBuffer.StoreSerializedBytes(rawStoredBytes);
                Interlocked.Increment(ref stateVersion);
                Interlocked.Increment(ref nonDeltaStateVersion);
                if (markDirtyOnHydrate)
                {
                    isDirty = true;
                }
            }
            else
            {
                hasUnpersistedLocalMutations = true;
            }
        }

        if (!hasUnpersistedLocalMutations)
        {
            using (EnterDocumentLock())
            {
                var unpackedStoredDoc = documentBuffer.UnpackFullDocument();
                MergeDocumentMetadataIntoShardVersionVector(unpackedStoredDoc, forceMergeForSingleDocumentShard: true);
            }
        }
        else
        {
            var storedDocFromRaw = serializer.DeserializeFromBytes<CrdtDocument<TState>>(rawStoredBytes);
            await MergeHydratedWithPendingLocalMutationsAsync(storedDocFromRaw, cancellationToken).ConfigureAwait(false);
        }

        Volatile.Write(ref hasCompletedInitialStorageLoad, 1);
        initializationGate.TrySetResult();

        await NotifyStateChangedAsync(cancellationToken).ConfigureAwait(false);
        logger.LogInformation("Loaded initial serialized state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
    }

    [StripeExecutionContext]
    private async Task ApplyHydratedDocumentAsync(CrdtDocument<TState> storedDoc, bool markDirtyOnHydrate, CancellationToken cancellationToken)
    {
        var hasUnpersistedLocalMutations = false;
        using (EnterDocumentLock())
        {
            if (!isDirty)
            {
                documentBuffer.StoreFullDocument(storedDoc);
                Interlocked.Increment(ref stateVersion);
                Interlocked.Increment(ref nonDeltaStateVersion);
                if (markDirtyOnHydrate)
                {
                    isDirty = true;
                }

                MergeDocumentMetadataIntoShardVersionVector(storedDoc, forceMergeForSingleDocumentShard: true);
            }
            else
            {
                hasUnpersistedLocalMutations = true;
            }
        }

        if (hasUnpersistedLocalMutations)
        {
            await MergeHydratedWithPendingLocalMutationsAsync(storedDoc, cancellationToken).ConfigureAwait(false);
        }

        Volatile.Write(ref hasCompletedInitialStorageLoad, 1);
        initializationGate.TrySetResult();

        await NotifyStateChangedAsync(cancellationToken).ConfigureAwait(false);
        logger.LogInformation("Loaded initial state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
    }

    [StripeExecutionContext]
    private async Task MergeHydratedWithPendingLocalMutationsAsync(CrdtDocument<TState> storedDoc, CancellationToken cancellationToken)
    {
        CrdtDocument<TState> currentDoc;
        using (EnterDocumentLock())
        {
            currentDoc = documentBuffer.UnpackFullDocument();
            documentBuffer.Pin();
        }

        try
        {
            await merger.MergeStateAsync(currentDoc, storedDoc, cancellationToken).ConfigureAwait(false);

            using (EnterDocumentLock())
            {
                MergeDocumentMetadataIntoShardVersionVector(currentDoc, forceMergeForSingleDocumentShard: true);
                documentBuffer.StoreFullDocument(currentDoc);
                Interlocked.Increment(ref stateVersion);
                Interlocked.Increment(ref nonDeltaStateVersion);
                isDirty = true;
            }
        }
        finally
        {
            documentBuffer.Unpin();
        }
    }

    private ValueTask ApplyExternalJournalBackpressureIfNeededAsync(CancellationToken cancellationToken)
    {
        if (commandPipeline.IsCurrentThreadPipelineProcessor ||
            commandPipeline.CurrentExecutionFrame is { IsInsideObserverCallback: true } ||
            journalForwarder is null)
        {
            return ValueTask.CompletedTask;
        }

        return journalForwarder.WaitIfHardThresholdExceededAsync(cancellationToken);
    }

    [StripeExecutionContext]
    private async Task ProcessDemoteInternalAsync(PooledDocumentCommand cmd)
    {
        var callback = cmd.DemotionCallback;
        try
        {
            if (!isDisposed)
            {
                await FlushAsync(cmd.CancellationToken).ConfigureAwait(false);
                await EnsureCheckpointSavedForDemotionOnStripeAsync(cmd.CancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to flush and checkpoint document {DocumentId} ({TypeAlias}) prior to shard demotion.", DocumentId, TypeAlias);
        }
        finally
        {
            if (callback is not null)
            {
                await callback(this, cmd.CancellationToken).ConfigureAwait(false);
            }
        }
    }

    [StripeExecutionContext]
    private async Task EnsureCheckpointSavedForDemotionOnStripeAsync(CancellationToken cancellationToken)
    {
        if (isDisposed)
        {
            return;
        }

        if (!avoidBlindWrites || isDirty)
        {
            await ExecuteCheckpointDirectAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        var storageDocKey = GetStorageDocumentKey();
        var existingBytes = await storage.LoadSerializedDocumentAsync(ShardId, storageDocKey, cancellationToken).ConfigureAwait(false);
        if (existingBytes is { Length: > 0 })
        {
            return;
        }

        byte[] snapshotBytes;
        using (EnterDocumentLock())
        {
            if (documentBuffer.IsPinned)
            {
                snapshotBytes = Array.Empty<byte>();
            }
            else
            {
                snapshotBytes = documentBuffer.GetSerializedBytes();
                isDirty = false;
            }
        }

        if (snapshotBytes.Length > 0)
        {
            await storage.SaveSerializedDocumentAsync<TState>(ShardId, storageDocKey, snapshotBytes, cancellationToken).ConfigureAwait(false);
        }
    }

    private void MergeDocumentMetadataIntoShardVersionVector(CrdtDocument<TState> doc, bool forceMergeForSingleDocumentShard = false)
    {
        var metadata = doc.Metadata;
        if (metadata?.VersionVector is null || metadata.VersionVector.Count == 0)
        {
            return;
        }

        var isSystemRegistry = string.Equals(DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal);
        if (!isSystemRegistry && !forceMergeForSingleDocumentShard)
        {
            versionVectorManager.EnsureShardRegistered(ShardId);
            return;
        }

        var map = new ShardVersionVectorMap
        {
            [ShardId] = SnapshotCausalAdvanceEvaluator.CreateDottedVersionVectorFromMetadata(metadata)
        };

        versionVectorManager.MergeShardState(ShardId, map);
    }

    [StripeExecutionContext]
    private async Task ProcessApplyRemoteIntentInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            var propertySelector = GetOrAddPropertySelector(cmd.TargetProperty);
            CrdtPatch generatedPatch;
            IReadOnlyList<string>? deltaKeys = null;

            if (cmd.Patcher is ICrdtPatcher syncPatcher)
            {
                CrdtOperation operation;
                using (EnterDocumentLock())
                {
                    var docState = documentBuffer.UnpackFullDocument();
                    lock (versionVectorManager.SyncRoot)
                    {
                        operation = syncPatcher.GenerateOperation(docState, propertySelector, cmd.Intent!);
                        operation = NormalizeGeneratedOperationShardAndClock(operation);
                    }

                    generatedPatch = new CrdtPatch([operation]);
                    cmd.Patch = generatedPatch;

                    if (postMutationHook is not null)
                    {
                        var delta = postMutationHook.ExtractIntentDelta(cmd.Intent, cmd.TargetProperty, generatedPatch);
                        deltaKeys = delta.DeltaKeys;
                        if (!delta.IsDelta)
                        {
                            Interlocked.Increment(ref nonDeltaStateVersion);
                        }
                    }

                    lock (versionVectorManager.SyncRoot)
                    {
                        var result = syncApplicator.ApplyPatch(docState, generatedPatch);
                        documentBuffer.StoreFullDocument(result.Document);
                        Interlocked.Increment(ref stateVersion);
                    }

                    isDirty = true;
                }

                await AppendOperationsToJournalAsync(generatedPatch.Operations!, cmd.CancellationToken).ConfigureAwait(false);
            }
            else
            {
                CrdtDocument<TState> docState;
                using (EnterDocumentLock())
                {
                    docState = documentBuffer.UnpackFullDocument();
                    documentBuffer.Pin();
                }

                try
                {
                    var operation = await cmd.Patcher!.GenerateOperationAsync(docState, propertySelector, cmd.Intent!, cmd.CancellationToken).ConfigureAwait(false);
                    lock (versionVectorManager.SyncRoot)
                    {
                        operation = NormalizeGeneratedOperationShardAndClock(operation);
                    }

                    generatedPatch = new CrdtPatch([operation]);
                    cmd.Patch = generatedPatch;

                    using (EnterDocumentLock())
                    {
                        if (postMutationHook is not null)
                        {
                            var delta = postMutationHook.ExtractIntentDelta(cmd.Intent, cmd.TargetProperty, generatedPatch);
                            deltaKeys = delta.DeltaKeys;
                            if (!delta.IsDelta)
                            {
                                Interlocked.Increment(ref nonDeltaStateVersion);
                            }
                        }

                        lock (versionVectorManager.SyncRoot)
                        {
                            var result = syncApplicator.ApplyPatch(docState, generatedPatch);
                            documentBuffer.StoreFullDocument(result.Document);
                            Interlocked.Increment(ref stateVersion);
                        }

                        isDirty = true;
                    }
                }
                finally
                {
                    documentBuffer.Unpin();
                }

                await AppendOperationsToJournalAsync(generatedPatch.Operations!, cmd.CancellationToken).ConfigureAwait(false);
            }

            telemetry.RecordDocumentPatchApplied(DocumentId);
            telemetry.RecordDocumentIntentApplied(DocumentId);

            await HandlePostMutationNotificationsAsync(
                deltaKeys,
                cmd.RegistryTriggerMode,
                cmd.IsFireAndForget,
                cmd.CancellationToken).ConfigureAwait(false);

            await activeSyncDebouncer.RecordOrBroadcastAsync(generatedPatch, cmd.CancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            telemetry.RecordDocumentIntentFailed(DocumentId);
            logger.LogError(ex, "Failed to apply forwarded intent to local document {DocumentId}.", DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private async Task ProcessApplyPatchInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            CrdtPatch patchToApply;
            IReadOnlyList<string>? deltaKeys = null;
            using (EnterDocumentLock())
            {
                var currentDoc = documentBuffer.UnpackFullDocument();
                lock (versionVectorManager.SyncRoot)
                {
                    patchToApply = NormalizePatchShardId(cmd.Patch!.Value);
                    cmd.Patch = patchToApply;

                    if (postMutationHook is not null)
                    {
                        var delta = postMutationHook.ExtractPatchDelta(patchToApply);
                        deltaKeys = delta.DeltaKeys;
                        if (!delta.IsDelta)
                        {
                            Interlocked.Increment(ref nonDeltaStateVersion);
                        }
                    }

                    var result = syncApplicator.ApplyPatch(currentDoc, patchToApply);
                    documentBuffer.StoreFullDocument(result.Document);
                    Interlocked.Increment(ref stateVersion);
                }

                isDirty = true;
            }

            if (patchToApply.Operations is { Count: > 0 })
            {
                await AppendOperationsToJournalAsync(patchToApply.Operations, cmd.CancellationToken).ConfigureAwait(false);
            }

            telemetry.RecordDocumentPatchApplied(DocumentId);
            await HandlePostMutationNotificationsAsync(
                deltaKeys,
                cmd.RegistryTriggerMode,
                cmd.IsFireAndForget,
                cmd.CancellationToken).ConfigureAwait(false);
            await activeSyncDebouncer.RecordOrBroadcastAsync(patchToApply, cmd.CancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to apply local patch to document {DocumentId}.", DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private async Task ProcessApplyRemotePatchInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            var incomingOps = cmd.Patch!.Value.Operations;
            if (incomingOps is null || incomingOps.Count == 0)
            {
                return;
            }

            var localReplicaId = replicaContext?.ReplicaId;
            var patchToApply = cmd.Patch.Value;

            if (!string.IsNullOrEmpty(localReplicaId))
            {
                List<CrdtOperation>? filteredOps = null;
                var droppedOwnOps = false;

                for (int i = 0; i < incomingOps.Count; i++)
                {
                    var op = incomingOps[i];
                    if (string.Equals(op.ReplicaId, localReplicaId, StringComparison.Ordinal))
                    {
                        if (!droppedOwnOps)
                        {
                            droppedOwnOps = true;
                            filteredOps = new List<CrdtOperation>(incomingOps.Count - 1);
                            for (int j = 0; j < i; j++)
                            {
                                filteredOps.Add(incomingOps[j]);
                            }
                        }
                    }
                    else if (droppedOwnOps)
                    {
                        filteredOps!.Add(op);
                    }
                }

                if (droppedOwnOps)
                {
                    if (filteredOps is null || filteredOps.Count == 0)
                    {
                        return;
                    }

                    patchToApply = new CrdtPatch(filteredOps);
                }
            }

            IReadOnlyList<string>? deltaKeys = null;
            using (EnterDocumentLock())
            {
                var currentDoc = documentBuffer.UnpackFullDocument();
                lock (versionVectorManager.SyncRoot)
                {
                    patchToApply = NormalizePatchShardId(patchToApply);

                    if (postMutationHook is not null)
                    {
                        var delta = postMutationHook.ExtractPatchDelta(patchToApply);
                        deltaKeys = delta.DeltaKeys;
                        if (!delta.IsDelta)
                        {
                            Interlocked.Increment(ref nonDeltaStateVersion);
                        }
                    }

                    var result = syncApplicator.ApplyPatch(currentDoc, patchToApply);
                    documentBuffer.StoreFullDocument(result.Document);
                    Interlocked.Increment(ref stateVersion);
                }

                isDirty = true;
            }

            await AppendOperationsToJournalAsync(patchToApply.Operations!, cmd.CancellationToken).ConfigureAwait(false);

            telemetry.RecordDocumentPatchApplied(DocumentId);
            await HandlePostMutationNotificationsAsync(
                deltaKeys,
                cmd.RegistryTriggerMode,
                cmd.IsFireAndForget,
                cmd.CancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to apply remote patch to document {DocumentId}.", DocumentId);
            throw;
        }
    }

    private Task AppendOperationsToJournalAsync(IReadOnlyList<CrdtOperation> operations, CancellationToken cancellationToken)
    {
        var storageDocKey = GetStorageDocumentKey();
        if (operationJournal is not null)
        {
            return operationJournal.AppendAsync(storageDocKey, operations, cancellationToken);
        }

        return storage.AppendAsync(storageDocKey, operations, cancellationToken);
    }

    [StripeExecutionContext]
    private Task HandlePostMutationNotificationsAsync(
        IReadOnlyList<string>? deltaKeys,
        RegistryObserverTriggerMode triggerMode,
        bool isFireAndForgetCommand,
        CancellationToken cancellationToken)
    {
        var skipInternalObservers = postMutationHook is not null &&
            postMutationHook.OnPostMutation(deltaKeys, MapPostMutationMode(triggerMode), isFireAndForgetCommand);

        return NotifyStateChangedAsync(cancellationToken, skipInternalObservers);
    }

    private CrdtOperation NormalizeGeneratedOperationShardAndClock(CrdtOperation operation)
    {
        if (string.IsNullOrEmpty(ShardId) || string.Equals(operation.ShardId, ShardId, StringComparison.Ordinal))
        {
            return operation;
        }

        var normalizedShardClock = operation.ShardClock;
        if (!string.IsNullOrEmpty(operation.ReplicaId))
        {
            var shardSnapshot = versionVectorManager.GetShardSnapshot(ShardId);
            if (shardSnapshot.TryGetValue(ShardId, out var currentDvv) &&
                currentDvv.Versions.TryGetValue(operation.ReplicaId, out var currentMax))
            {
                normalizedShardClock = Math.Max(currentMax + 1, operation.ShardClock);
            }
            else if (normalizedShardClock <= 0)
            {
                normalizedShardClock = Math.Max(1L, operation.Clock);
            }

            var map = new ShardVersionVectorMap
            {
                [ShardId] = new DottedVersionVector(
                    new Dictionary<string, long>(StringComparer.Ordinal) { [operation.ReplicaId] = normalizedShardClock },
                    new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
            };
            versionVectorManager.MergeShardState(ShardId, map);
        }

        return operation with { ShardId = ShardId, ShardClock = normalizedShardClock };
    }

    private CrdtPatch NormalizePatchShardId(CrdtPatch patch)
    {
        var ops = patch.Operations;
        if (ops is null || ops.Count == 0 || string.IsNullOrEmpty(ShardId))
        {
            return patch;
        }

        List<CrdtOperation>? normalized = null;

        lock (versionVectorManager.SyncRoot)
        {
            DottedVersionVector? shardDvv = null;

            if (replicaContext is not null)
            {
                if (!replicaContext.ShardVersionVectors.TryGetValue(ShardId, out shardDvv))
                {
                    shardDvv = new DottedVersionVector();
                    replicaContext.ShardVersionVectors[ShardId] = shardDvv;
                }
            }

            for (int i = 0; i < ops.Count; i++)
            {
                var op = ops[i];
                var effectiveClock = op.ShardClock > 0 ? op.ShardClock : op.Clock;
                var needsShardIdNormalization = !string.Equals(op.ShardId, ShardId, StringComparison.Ordinal);
                var needsClockNormalization = op.ShardClock <= 0 && effectiveClock > 0;

                if (needsShardIdNormalization || needsClockNormalization)
                {
                    if (normalized is null)
                    {
                        normalized = new List<CrdtOperation>(ops.Count);
                        for (int j = 0; j < i; j++)
                        {
                            normalized.Add(ops[j]);
                        }
                    }

                    op = op with
                    {
                        ShardId = ShardId,
                        ShardClock = effectiveClock > 0 ? effectiveClock : op.ShardClock
                    };
                    normalized.Add(op);
                }
                else if (normalized is not null)
                {
                    normalized.Add(op);
                }

                if (shardDvv is not null && effectiveClock > 0 && !string.IsNullOrEmpty(op.ReplicaId))
                {
                    shardDvv.Add(stringPool.GetOrAdd(op.ReplicaId), effectiveClock);
                }
            }
        }

        return normalized is not null ? new CrdtPatch(normalized) : patch;
    }

    [StripeExecutionContext]
    private async Task ProcessApplyJournaledPatchInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            using (EnterDocumentLock())
            {
                var currentDoc = documentBuffer.UnpackFullDocument();
                lock (versionVectorManager.SyncRoot)
                {
                    var patchToApply = NormalizePatchShardId(cmd.Patch!.Value);
                    var result = syncApplicator.ApplyPatch(currentDoc, patchToApply);
                    documentBuffer.StoreFullDocument(result.Document);
                    Interlocked.Increment(ref stateVersion);
                    Interlocked.Increment(ref nonDeltaStateVersion);
                }

                isDirty = true;
            }

            telemetry.RecordDocumentPatchApplied(DocumentId);
            await NotifyStateChangedAsync(cmd.CancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to apply journaled patch to document {DocumentId}.", DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private Task ProcessGetSnapshotDataInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            byte[] snapshotBytes;
            using (EnterDocumentLock())
            {
                snapshotBytes = documentBuffer.GetSerializedBytes();
            }

            cmd.ResultSnapshotData = snapshotBytes;
            cmd.ResultGlobalState = GetLocalState();
            return Task.CompletedTask;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to get snapshot data for document {DocumentId}.", DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private async Task ProcessMergeSnapshotInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            var snapshotDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(cmd.SnapshotData!);

            CrdtDocument<TState> currentDoc;
            bool stateChanged;
            using (EnterDocumentLock())
            {
                currentDoc = documentBuffer.UnpackFullDocument();
                stateChanged = SnapshotCausalAdvanceEvaluator.HasIncomingSnapshotAdvance(
                    currentDoc.Metadata,
                    snapshotDoc.Metadata,
                    cmd.GlobalState,
                    ShardId,
                    ScopeReplicaId,
                    versionVectorManager);

                if (stateChanged)
                {
                    documentBuffer.Pin();
                }
            }

            if (stateChanged)
            {
                try
                {
                    await merger.MergeStateAsync(currentDoc, snapshotDoc, cmd.CancellationToken).ConfigureAwait(false);

                    using (EnterDocumentLock())
                    {
                        documentBuffer.StoreFullDocument(currentDoc);
                        Interlocked.Increment(ref stateVersion);
                        Interlocked.Increment(ref nonDeltaStateVersion);
                        isDirty = true;
                    }
                }
                finally
                {
                    documentBuffer.Unpin();
                }
            }

            if (cmd.GlobalState is not null && cmd.GlobalState.Count > 0)
            {
                var compositeDocId = GetStorageDocumentKey();
                IReadOnlyList<string> requiredShardDocIds;

                if (cmd.ExpectedShardDocumentIds is { Count: > 0 })
                {
                    if (ContainsOrdinal(cmd.ExpectedShardDocumentIds, compositeDocId))
                    {
                        requiredShardDocIds = cmd.ExpectedShardDocumentIds;
                    }
                    else
                    {
                        var copy = new List<string>(cmd.ExpectedShardDocumentIds.Count + 1);
                        for (int i = 0; i < cmd.ExpectedShardDocumentIds.Count; i++)
                        {
                            copy.Add(cmd.ExpectedShardDocumentIds[i]);
                        }

                        copy.Add(compositeDocId);
                        requiredShardDocIds = copy;
                    }
                }
                else
                {
                    requiredShardDocIds = [compositeDocId];
                }

                versionVectorManager.RecordDocumentSnapshotMerge(ShardId, compositeDocId, cmd.GlobalState, requiredShardDocIds);
            }
            else
            {
                using (EnterDocumentLock())
                {
                    MergeDocumentMetadataIntoShardVersionVector(currentDoc);
                }
            }

            telemetry.RecordDocumentSnapshotMerged(DocumentId);
            if (stateChanged)
            {
                var skipInternalObservers = postMutationHook is not null && cmd.RegistryTriggerMode != RegistryObserverTriggerMode.Default;
                await NotifyStateChangedAsync(cmd.CancellationToken, skipInternalObservers).ConfigureAwait(false);
                logger.LogInformation("Merged full state snapshot for document {DocumentId}.", DocumentId);
            }
            else
            {
                logger.LogDebug("Merged redundant state snapshot for document {DocumentId} without new causal state changes.", DocumentId);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to merge snapshot for document {DocumentId}.", DocumentId);
            throw;
        }
    }

    private static bool ContainsOrdinal(IReadOnlyList<string> list, string value)
    {
        for (int i = 0; i < list.Count; i++)
        {
            if (string.Equals(list[i], value, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    [StripeExecutionContext]
    private Task ProcessCheckpointInternalAsync(PooledDocumentCommand cmd)
    {
        return ExecuteCheckpointDirectAsync(cmd.CancellationToken);
    }

    [StripeExecutionContext]
    private async Task ExecuteCheckpointDirectAsync(CancellationToken cancellationToken)
    {
        byte[]? snapshotBytes = null;
        var shouldSave = false;

        try
        {
            using (EnterDocumentLock())
            {
                if (documentBuffer.IsPinned || (avoidBlindWrites && !isDirty))
                {
                    return;
                }

                snapshotBytes = documentBuffer.GetSerializedBytes();
                isDirty = false;
                shouldSave = true;
            }

            if (!shouldSave)
            {
                return;
            }

            var storageDocKey = GetStorageDocumentKey();
            await storage.SaveSerializedDocumentAsync<TState>(ShardId, storageDocKey, snapshotBytes!, cancellationToken).ConfigureAwait(false);

            telemetry.RecordDocumentCheckpointSaved(DocumentId);
            logger.LogDebug("Saved checkpoint to storage for document {DocumentId}.", DocumentId);
        }
        catch (TaskCanceledException)
        {
            if (shouldSave)
            {
                using (EnterDocumentLock())
                {
                    isDirty = true;
                }
            }
        }
        catch (Exception ex)
        {
            if (shouldSave)
            {
                using (EnterDocumentLock())
                {
                    isDirty = true;
                }
            }

            logger.LogError(ex, "Failed to save checkpoint to storage for document {DocumentId}.", DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private async Task ProcessEvictReplicaInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            using (EnterDocumentLock())
            {
                var currentDoc = documentBuffer.UnpackFullDocument();
                metadataManager.EvictReplica(currentDoc, cmd.ReplicaIdToEvict!);
                documentBuffer.StoreFullDocument(currentDoc);
                Interlocked.Increment(ref stateVersion);
                Interlocked.Increment(ref nonDeltaStateVersion);
                isDirty = true;
            }

            telemetry.RecordDocumentReplicaEviction(DocumentId);
            await NotifyStateChangedAsync(cmd.CancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to evict replica {ReplicaId} from document {DocumentId}.", cmd.ReplicaIdToEvict, DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private async Task ProcessResetLocalStateInternalAsync(CancellationToken cancellationToken)
    {
        try
        {
            using (EnterDocumentLock())
            {
                var freshInitialState = documentIdProvider.CreateDocumentWithId<TState>(DocumentId) ?? new TState();
                var metadata = metadataManager.Initialize(freshInitialState);
                var resetDoc = new CrdtDocument<TState>(freshInitialState, metadata);
                documentBuffer.StoreFullDocument(resetDoc);
                Interlocked.Increment(ref stateVersion);
                Interlocked.Increment(ref nonDeltaStateVersion);
                isDirty = true;
            }

            telemetry.RecordDocumentStateReset(DocumentId);
            await NotifyStateChangedAsync(cancellationToken).ConfigureAwait(false);
            logger.LogInformation("Performed a hard reset for document {DocumentId}.", DocumentId);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to reset local state for document {DocumentId}.", DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private Task ProcessCompactMetadataInternalAsync(CancellationToken cancellationToken)
    {
        try
        {
            using (EnterDocumentLock())
            {
                CrdtDocument<TState>? currentDoc = null;
                var compactedAny = false;
                for (int i = 0; i < compactionPolicyFactories.Length; i++)
                {
                    currentDoc ??= documentBuffer.UnpackFullDocument();
                    var policy = compactionPolicyFactories[i].CreatePolicy();
                    metadataManager.Compact(currentDoc.Value, policy);
                    compactedAny = true;
                }

                if (compactedAny && currentDoc.HasValue)
                {
                    documentBuffer.StoreFullDocument(currentDoc.Value);
                    isDirty = true;
                }
            }

            telemetry.RecordDocumentMetadataCompacted(DocumentId);
            logger.LogTrace("Compacted CRDT metadata for document {DocumentId}.", DocumentId);
            return Task.CompletedTask;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to compact metadata for document {DocumentId}.", DocumentId);
            throw;
        }
    }

    private DocumentBufferLockScope EnterDocumentLock()
    {
        documentBuffer.EnterLock();
        return new DocumentBufferLockScope(documentBuffer);
    }

    private CrdtAotContext[] GetAotContexts()
    {
        var cached = Volatile.Read(ref aotContexts);
        if (cached is not null)
        {
            return cached;
        }

        var resolvedArray = AotContextsCache.GetValue(serviceProvider, static sp =>
        {
            var resolved = sp.GetServices<CrdtAotContext>();
            var list = new List<CrdtAotContext>();
            foreach (var ctx in resolved)
            {
                list.Add(ctx);
            }

            return list.ToArray();
        });

        Volatile.Write(ref aotContexts, resolvedArray);
        return resolvedArray;
    }

    private static string ResolveTypeAlias(IServiceProvider sp, string? explicitTypeAlias, bool isSystemRegistryDoc)
    {
        if (!string.IsNullOrWhiteSpace(explicitTypeAlias))
        {
            return explicitTypeAlias;
        }

        if (isSystemRegistryDoc)
        {
            return Constants.SystemRegistryDocumentId;
        }

        var registry = sp.GetService<IDocumentFactoryRegistry>();
        if (registry is not null && registry.TryGetPrimaryAlias(typeof(TState), out var registeredAlias))
        {
            return registeredAlias;
        }

        foreach (var factory in sp.GetServices<IDocumentFactory>())
        {
            if (factory.StateType == typeof(TState))
            {
                return factory.TypeAlias;
            }
        }

        return typeof(TState).Name;
    }

    private string GetStorageDocumentKey()
    {
        return DocumentStorageHydrator<TState>.ResolveStorageDocumentKey(DocumentId, TypeAlias);
    }

    private readonly struct DocumentBufferLockScope : IDisposable
    {
        private readonly ICrdtDocumentBuffer<TState> buffer;

        public DocumentBufferLockScope(ICrdtDocumentBuffer<TState> buffer)
        {
            this.buffer = buffer;
        }

        public void Dispose()
        {
            buffer.ExitLock();
        }
    }
}