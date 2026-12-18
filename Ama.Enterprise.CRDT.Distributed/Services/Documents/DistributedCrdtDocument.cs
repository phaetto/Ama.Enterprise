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
using Ama.Enterprise.CRDT.Distributed;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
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
    private readonly IShardDistributionManager distributionManager;
    private readonly IDocumentCommandPipeline commandPipeline;
    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ICrdtStringPool stringPool;
    private readonly ILogger<DistributedCrdtDocument<TState>> logger;
    private readonly Ama.CRDT.Services.Journaling.ICrdtOperationJournal? operationJournal;
    private readonly StorageJournalForwarder? journalForwarder;
    
    private readonly IDocumentStateObserver<TState>[] stateObservers;
    private readonly IDocumentPatchObserver[] patchObservers;

    private readonly bool activeSyncEnabled;
    private readonly int activeSyncDebounceMs;
    private readonly int activeSyncMaxBatchSize;
    private readonly bool avoidBlindWrites;
    
    private readonly ICrdtDocumentBuffer<TState> documentBuffer;
    private readonly SemaphoreSlim initializeLock = new(1, 1);
    private readonly TaskCompletionSource initializationGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int hasCompletedInitialStorageLoad;
    private int initializingCount;
    private int initializingOnTargetStripe;
    
    private readonly object debounceSyncRoot = new();
    private List<CrdtOperation>? debounceBuffer;
    private Timer? debounceTimer;
    private Task? inFlightDebounceBroadcast;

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
    /// snapshot merge, journal replay, reset, eviction, or non-delta registry mutation requiring a full catalog diff.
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
        IEnumerable<IDocumentStateObserver<TState>> stateObservers,
        IEnumerable<IDocumentPatchObserver> patchObservers,
        string? typeAlias = null,
        ICrdtStringPool? stringPool = null,
        CrdtDocumentResidencyMode? residencyMode = null)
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
        this.distributionManager = distributionManager;
        this.commandPipeline = commandPipeline ?? throw new ArgumentNullException(nameof(commandPipeline));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.operationJournal = this.serviceProvider.GetService<Ama.CRDT.Services.Journaling.ICrdtOperationJournal>();
        this.journalForwarder = this.operationJournal as StorageJournalForwarder;
        
        ArgumentNullException.ThrowIfNull(stateObservers);
        ArgumentNullException.ThrowIfNull(patchObservers);

        this.stateObservers = stateObservers as IDocumentStateObserver<TState>[] ?? new List<IDocumentStateObserver<TState>>(stateObservers).ToArray();
        this.patchObservers = patchObservers as IDocumentPatchObserver[] ?? new List<IDocumentPatchObserver>(patchObservers).ToArray();

        this.activeSyncEnabled = options.Value.ActiveSyncEnabled;
        this.activeSyncDebounceMs = options.Value.ActiveSyncDebounceMilliseconds;
        this.activeSyncMaxBatchSize = options.Value.ActiveSyncMaxBatchSize;
        this.avoidBlindWrites = options.Value.AvoidBlindCheckpointWrites;

        var metadata = metadataManager.Initialize(initialState);
        var initialDocument = new CrdtDocument<TState>(initialState, metadata);

        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        var replicaContext = serviceProvider.GetService<ReplicaContext>();
        var resolvedScopeReplicaId = !string.IsNullOrEmpty(scopeContext?.ReplicaId)
            ? scopeContext.ReplicaId
            : (replicaContext?.ReplicaId ?? string.Empty);

        ScopeReplicaId = this.stringPool.GetOrAdd(resolvedScopeReplicaId);
        DocumentId = this.stringPool.GetOrAdd(documentIdProvider.GetDocumentId(initialState).ToString() ?? string.Empty);
        TypeAlias = this.stringPool.GetOrAdd(ResolveTypeAlias(serviceProvider, typeAlias));
        ShardId = this.stringPool.GetOrAdd(initialState is CrdtRegistryState
            ? DocumentId
            : shardIdProvider.GetShardId(initialDocument) ?? string.Empty);

        var effectiveResidencyMode = typeof(TState) == typeof(CrdtRegistryState)
            ? CrdtDocumentResidencyMode.Unpacked
            : (residencyMode ?? options.Value.DefaultDocumentResidencyMode);

        var lruCache = serviceProvider.GetService<ICrdtPackedBufferLruCache>();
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

        var patcher = serviceProvider.GetRequiredService<IAsyncCrdtPatcher>();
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

        var localPatcher = serviceProvider.GetService<IAsyncCrdtPatcher>() ?? patcher;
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
        if (snapshotData == null || snapshotData.Length == 0 || isDisposed) return;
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
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        List<CrdtOperation>? opsToBroadcast = null;
        Task? pendingBroadcast;

        lock (debounceSyncRoot)
        {
            if (debounceTimer is not null)
            {
                debounceTimer.Dispose();
                debounceTimer = null;
            }

            if (debounceBuffer != null && debounceBuffer.Count > 0)
            {
                opsToBroadcast = debounceBuffer;
                debounceBuffer = null;
            }

            pendingBroadcast = inFlightDebounceBroadcast;
            if (pendingBroadcast is not null && pendingBroadcast.IsCompleted)
            {
                inFlightDebounceBroadcast = null;
                pendingBroadcast = null;
            }
        }

        if (pendingBroadcast is not null)
        {
            await pendingBroadcast.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        if (opsToBroadcast != null && opsToBroadcast.Count > 0)
        {
            var batchedPatch = new CrdtPatch(opsToBroadcast);
            await NotifyPatchGeneratedAsync(batchedPatch, cancellationToken).ConfigureAwait(false);
        }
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

        var debounceCapacity = -1;
        lock (debounceSyncRoot)
        {
            if (debounceBuffer != null)
            {
                debounceCapacity = debounceBuffer.Capacity;
            }
        }

        var estimator = serviceProvider.GetService<ICrdtMemoryEstimator>() ?? new CrdtMemoryEstimator();
        var localState = GetLocalState();
        var aotContexts = GetAotContexts();

        DocumentMemoryFootprintDto footprint;
        using (EnterDocumentLock())
        {
            footprint = documentBuffer.EstimateFootprint(
                estimator,
                DocumentId,
                ShardId,
                debounceCapacity,
                localState,
                aotContexts);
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

    /// <inheritdoc />
    public void Dispose()
    {
        isDisposed = true;
        initializationGate.TrySetResult();

        lock (debounceSyncRoot)
        {
            debounceTimer?.Dispose();
            debounceTimer = null;
            debounceBuffer = null;
            inFlightDebounceBroadcast = null;
        }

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

    [StripeExecutionContext]
    private async Task NotifyStateChangedAsync(CancellationToken cancellationToken, bool skipOrchestratorRegistryObserver = false)
    {
        if (stateObservers.Length == 0)
        {
            return;
        }

        if (skipOrchestratorRegistryObserver &&
            stateObservers.Length == 1 &&
            stateObservers[0] is OrchestratorRegistryStateObserver)
        {
            return;
        }

        using var observerScope = commandPipeline.EnterObserverCallbackScope(this);
        for (int i = 0; i < stateObservers.Length; i++)
        {
            var observer = stateObservers[i];
            if (skipOrchestratorRegistryObserver && observer is OrchestratorRegistryStateObserver)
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
                logger.LogWarning("Document initialized for a remote shard {ShardId}. The Orchestrator should handle remote requests.", this.ShardId);
            }

            var isMemoryStorage = IsPureMemoryStorage(storage);

            var storageDocKey = GetStorageDocumentKey();
            var loadedResult = await TryLoadFromReadOnlyStorageAsync(storage, storageDocKey, !isMemoryStorage, cancellationToken).ConfigureAwait(false);
            var loadedFromSeedStorage = false;

            if (!loadedResult.HasPayload && storage.SeedStorage != null)
            {
                var seedIsMemory = storage.SeedStorage is MemoryCrdtStorage;
                loadedResult = await TryLoadFromReadOnlyStorageAsync(storage.SeedStorage, storageDocKey, !seedIsMemory, cancellationToken).ConfigureAwait(false);
                if (loadedResult.HasPayload)
                {
                    loadedFromSeedStorage = true;
                    logger.LogInformation("Hydrated initial state for document {DocumentId} ({TypeAlias}) from read-only seed storage.", DocumentId, TypeAlias);
                }
            }

            var rawStoredBytes = loadedResult.RawStoredBytes;
            var localStoredDoc = loadedResult.LocalStoredDoc;
            var orphanedDoc = loadedResult.OrphanedDoc;
            var loadedFromMigratedShard = loadedResult.LoadedFromMigratedShard;

            if (rawStoredBytes is { Length: > 0 } && orphanedDoc == null)
            {
                var hasUnpersistedLocalMutations = false;
                using (EnterDocumentLock())
                {
                    if (!isDirty)
                    {
                        documentBuffer.StoreSerializedBytes(rawStoredBytes);
                        Interlocked.Increment(ref stateVersion);
                        Interlocked.Increment(ref nonDeltaStateVersion);
                        if (loadedFromMigratedShard || loadedFromSeedStorage)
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
                    CrdtDocument<TState> currentDoc;
                    using (EnterDocumentLock())
                    {
                        currentDoc = documentBuffer.UnpackFullDocument();
                        documentBuffer.Pin();
                    }

                    try
                    {
                        await merger.MergeStateAsync(currentDoc, storedDocFromRaw, cancellationToken).ConfigureAwait(false);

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

                Volatile.Write(ref hasCompletedInitialStorageLoad, 1);
                initializationGate.TrySetResult();

                await NotifyStateChangedAsync(cancellationToken).ConfigureAwait(false);
                logger.LogInformation("Loaded initial serialized state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
                return;
            }

            if (rawStoredBytes is { Length: > 0 } && localStoredDoc == null)
            {
                localStoredDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(rawStoredBytes);
            }

            CrdtDocument<TState>? storedDoc = null;
            if (localStoredDoc != null && orphanedDoc != null)
            {
                var mergedStoredDoc = localStoredDoc.Value;
                await merger.MergeStateAsync(mergedStoredDoc, orphanedDoc.Value, cancellationToken).ConfigureAwait(false);
                storedDoc = mergedStoredDoc;
                logger.LogInformation("Merged local and orphaned state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
            }
            else if (localStoredDoc != null)
            {
                storedDoc = localStoredDoc;
            }
            else if (orphanedDoc != null)
            {
                storedDoc = orphanedDoc;
                logger.LogInformation("Loaded orphaned state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
            }

            if (storedDoc != null)
            {
                var hasUnpersistedLocalMutations = false;
                using (EnterDocumentLock())
                {
                    if (!isDirty)
                    {
                        documentBuffer.StoreFullDocument(storedDoc.Value);
                        Interlocked.Increment(ref stateVersion);
                        Interlocked.Increment(ref nonDeltaStateVersion);
                        if ((localStoredDoc != null && orphanedDoc != null) || loadedFromMigratedShard || loadedFromSeedStorage)
                        {
                            isDirty = true;
                        }

                        MergeDocumentMetadataIntoShardVersionVector(storedDoc.Value, forceMergeForSingleDocumentShard: true);
                    }
                    else
                    {
                        hasUnpersistedLocalMutations = true;
                    }
                }

                if (hasUnpersistedLocalMutations)
                {
                    CrdtDocument<TState> currentDoc;
                    using (EnterDocumentLock())
                    {
                        currentDoc = documentBuffer.UnpackFullDocument();
                        documentBuffer.Pin();
                    }

                    try
                    {
                        await merger.MergeStateAsync(currentDoc, storedDoc.Value, cancellationToken).ConfigureAwait(false);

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

                Volatile.Write(ref hasCompletedInitialStorageLoad, 1);
                initializationGate.TrySetResult();

                await NotifyStateChangedAsync(cancellationToken).ConfigureAwait(false);
                logger.LogInformation("Loaded initial state for document {DocumentId} ({TypeAlias}) from storage.", DocumentId, TypeAlias);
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

    /// <summary>
    /// Marks the document as initialized for a newly created local document without issuing storage lookup queries.
    /// </summary>
    internal void MarkAsNewlyCreatedLocalDocument()
    {
        Volatile.Write(ref hasCompletedInitialStorageLoad, 1);
        initializationGate.TrySetResult();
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
        if (metadata?.VersionVector == null || metadata.VersionVector.Count == 0)
        {
            return;
        }

        // Document-level metadata VersionVector tracks per-document clocks (CrdtOperation.Clock),
        // whereas ShardVersionVectors track shard-wide clocks (CrdtOperation.ShardClock).
        // When a shard is re-promoted after demotion (or has a 1:1 document-to-shard mapping where no other
        // active document shares the shard), restoring the document's VersionVector prevents the shard DVV
        // from resetting to empty/0 and causing endless anti-entropy resync loops.
        var isSystemRegistry = typeof(TState) == typeof(CrdtRegistryState) ||
                               string.Equals(DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal);

        if (!isSystemRegistry)
        {
            if (!forceMergeForSingleDocumentShard)
            {
                versionVectorManager.EnsureShardRegistered(ShardId);
                return;
            }
        }

        var versions = new Dictionary<string, long>(metadata.VersionVector, StringComparer.Ordinal);
        var dots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);

        if (metadata.SeenExceptions != null)
        {
            foreach (var op in metadata.SeenExceptions)
            {
                if (!string.IsNullOrEmpty(op.ReplicaId) && op.Clock > 0)
                {
                    if (!dots.TryGetValue(op.ReplicaId, out var dotSet))
                    {
                        dotSet = new HashSet<long>();
                        dots[op.ReplicaId] = dotSet;
                    }

                    dotSet.Add(op.Clock);
                }
            }
        }

        var map = new ShardVersionVectorMap
        {
            [ShardId] = new DottedVersionVector(versions, dots)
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
            List<string>? registryDeltaKeys = null;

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

                    if (typeof(TState) == typeof(CrdtRegistryState) &&
                        !TryExtractRegistryDeltaKeysForIntent(cmd.Intent, cmd.TargetProperty, generatedPatch, out registryDeltaKeys))
                    {
                        Interlocked.Increment(ref nonDeltaStateVersion);
                    }

                    lock (versionVectorManager.SyncRoot)
                    {
                        var result = syncApplicator.ApplyPatch(docState, generatedPatch);
                        documentBuffer.StoreFullDocument(result.Document);
                        Interlocked.Increment(ref stateVersion);
                    }
                    isDirty = true;
                }

                var storageDocKey = GetStorageDocumentKey();
                var syncJournal = operationJournal ?? serviceProvider.GetService<Ama.CRDT.Services.Journaling.ICrdtOperationJournal>();
                if (syncJournal != null)
                {
                    await syncJournal.AppendAsync(storageDocKey, generatedPatch.Operations!, cmd.CancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await storage.AppendAsync(storageDocKey, generatedPatch.Operations!, cmd.CancellationToken).ConfigureAwait(false);
                }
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
                        if (typeof(TState) == typeof(CrdtRegistryState) &&
                            !TryExtractRegistryDeltaKeysForIntent(cmd.Intent, cmd.TargetProperty, generatedPatch, out registryDeltaKeys))
                        {
                            Interlocked.Increment(ref nonDeltaStateVersion);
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

                var storageDocKey = GetStorageDocumentKey();
                var asyncJournal = operationJournal ?? serviceProvider.GetService<Ama.CRDT.Services.Journaling.ICrdtOperationJournal>();
                if (asyncJournal != null)
                {
                    await asyncJournal.AppendAsync(storageDocKey, generatedPatch.Operations!, cmd.CancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await storage.AppendAsync(storageDocKey, generatedPatch.Operations!, cmd.CancellationToken).ConfigureAwait(false);
                }
            }

            telemetry.RecordDocumentPatchApplied(DocumentId);
            telemetry.RecordDocumentIntentApplied(DocumentId);

            await HandlePostMutationNotificationsAsync(
                registryDeltaKeys,
                cmd.RegistryTriggerMode,
                cmd.IsFireAndForget,
                cmd.CancellationToken).ConfigureAwait(false);

            await TriggerActiveSyncBroadcastAsync(generatedPatch, cmd.CancellationToken).ConfigureAwait(false);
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
            List<string>? registryDeltaKeys = null;
            using (EnterDocumentLock())
            {
                var currentDoc = documentBuffer.UnpackFullDocument();
                lock (versionVectorManager.SyncRoot)
                {
                    patchToApply = NormalizePatchShardId(cmd.Patch!.Value);
                    cmd.Patch = patchToApply;

                    if (typeof(TState) == typeof(CrdtRegistryState) &&
                        !TryExtractRegistryDeltaKeysFromPatch(patchToApply, out registryDeltaKeys))
                    {
                        Interlocked.Increment(ref nonDeltaStateVersion);
                    }

                    var result = syncApplicator.ApplyPatch(currentDoc, patchToApply);
                    documentBuffer.StoreFullDocument(result.Document);
                    Interlocked.Increment(ref stateVersion);
                }
                isDirty = true;
            }

            if (patchToApply.Operations != null && patchToApply.Operations.Count > 0)
            {
                var storageDocKey = GetStorageDocumentKey();
                var journal = operationJournal ?? serviceProvider.GetService<Ama.CRDT.Services.Journaling.ICrdtOperationJournal>();
                if (journal != null)
                {
                    await journal.AppendAsync(storageDocKey, patchToApply.Operations, cmd.CancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await storage.AppendAsync(storageDocKey, patchToApply.Operations, cmd.CancellationToken).ConfigureAwait(false);
                }
            }

            telemetry.RecordDocumentPatchApplied(DocumentId);
            await HandlePostMutationNotificationsAsync(
                registryDeltaKeys,
                cmd.RegistryTriggerMode,
                cmd.IsFireAndForget,
                cmd.CancellationToken).ConfigureAwait(false);
            await TriggerActiveSyncBroadcastAsync(patchToApply, cmd.CancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to apply local patch to document {DocumentId}.", DocumentId);
            throw;
        }
    }

    [StripeExecutionContext]
    private async Task TriggerActiveSyncBroadcastAsync(CrdtPatch patch, CancellationToken cancellationToken)
    {
        if (!activeSyncEnabled || patch.Operations == null || patch.Operations.Count == 0)
        {
            return;
        }

        if (activeSyncDebounceMs <= 0)
        {
            await NotifyPatchGeneratedAsync(patch, cancellationToken).ConfigureAwait(false);
            return;
        }

        List<CrdtOperation>? opsToBroadcast = null;

        lock (debounceSyncRoot)
        {
            if (isDisposed)
            {
                return;
            }

            if (inFlightDebounceBroadcast is not null && inFlightDebounceBroadcast.IsCompleted)
            {
                inFlightDebounceBroadcast = null;
            }

            if (debounceBuffer is null)
            {
                if (activeSyncMaxBatchSize > 0 && patch.Operations.Count >= activeSyncMaxBatchSize)
                {
                    // Single patch already meets the batch threshold; broadcast directly outside the lock.
                }
                else
                {
                    debounceBuffer = new List<CrdtOperation>(patch.Operations.Count);
                    debounceBuffer.AddRange(patch.Operations);
                    ArmDebounceTimerLocked(debounceBuffer);
                    return;
                }
            }
            else
            {
                debounceBuffer.AddRange(patch.Operations);

                if (activeSyncMaxBatchSize > 0 && debounceBuffer.Count >= activeSyncMaxBatchSize)
                {
                    opsToBroadcast = debounceBuffer;
                    debounceBuffer = null;

                    if (debounceTimer is not null)
                    {
                        debounceTimer.Dispose();
                        debounceTimer = null;
                    }
                }
                else
                {
                    // Fixed-window throttle: keep the existing timer deadline so sustained writes
                    // flush at least once every activeSyncDebounceMs without starvation.
                    return;
                }
            }
        }

        var patchToBroadcast = opsToBroadcast is not null
            ? new CrdtPatch(opsToBroadcast)
            : patch;

        await NotifyPatchGeneratedAsync(patchToBroadcast, cancellationToken).ConfigureAwait(false);
    }

    private void ArmDebounceTimerLocked(List<CrdtOperation> windowBuffer)
    {
        var restoreFlow = false;
        try
        {
            if (!ExecutionContext.IsFlowSuppressed())
            {
                ExecutionContext.SuppressFlow();
                restoreFlow = true;
            }

            debounceTimer = new Timer(OnDebounceTimerFired, windowBuffer, activeSyncDebounceMs, Timeout.Infinite);
        }
        finally
        {
            if (restoreFlow)
            {
                ExecutionContext.RestoreFlow();
            }
        }
    }

    private void OnDebounceTimerFired(object? state)
    {
        lock (debounceSyncRoot)
        {
            if (isDisposed || !ReferenceEquals(state, debounceBuffer))
            {
                return;
            }

            if (debounceTimer is not null)
            {
                debounceTimer.Dispose();
                debounceTimer = null;
            }

            if (debounceBuffer == null || debounceBuffer.Count == 0)
            {
                debounceBuffer = null;
                return;
            }

            var batchedPatch = new CrdtPatch(debounceBuffer);
            debounceBuffer = null;

            var previousBroadcast = inFlightDebounceBroadcast;
            var currentBroadcast = Task.Run(() => BroadcastDebouncedPatchAsync(batchedPatch));
            inFlightDebounceBroadcast = previousBroadcast is null || previousBroadcast.IsCompleted
                ? currentBroadcast
                : Task.WhenAll(previousBroadcast, currentBroadcast);
        }
    }

    private async Task BroadcastDebouncedPatchAsync(CrdtPatch batchedPatch)
    {
        if (isDisposed)
        {
            return;
        }

        try
        {
            await NotifyPatchGeneratedAsync(batchedPatch, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Unhandled exception while broadcasting debounced patch for document {DocumentId}.", DocumentId);
        }
    }

    [StripeExecutionContext]
    private async Task ProcessApplyRemotePatchInternalAsync(PooledDocumentCommand cmd)
    {
        try
        {
            var incomingOps = cmd.Patch!.Value.Operations;
            if (incomingOps == null || incomingOps.Count == 0)
            {
                return;
            }

            var replicaContext = serviceProvider.GetService<ReplicaContext>();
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
                    if (filteredOps == null || filteredOps.Count == 0)
                    {
                        return;
                    }

                    patchToApply = new CrdtPatch(filteredOps);
                }
            }

            List<string>? registryDeltaKeys = null;
            using (EnterDocumentLock())
            {
                var currentDoc = documentBuffer.UnpackFullDocument();
                lock (versionVectorManager.SyncRoot)
                {
                    patchToApply = NormalizePatchShardId(patchToApply);

                    if (typeof(TState) == typeof(CrdtRegistryState) &&
                        !TryExtractRegistryDeltaKeysFromPatch(patchToApply, out registryDeltaKeys))
                    {
                        Interlocked.Increment(ref nonDeltaStateVersion);
                    }

                    var result = syncApplicator.ApplyPatch(currentDoc, patchToApply);
                    documentBuffer.StoreFullDocument(result.Document);
                    Interlocked.Increment(ref stateVersion);
                }
                isDirty = true;
            }

            var storageDocKey = GetStorageDocumentKey();
            var journal = operationJournal ?? serviceProvider.GetService<Ama.CRDT.Services.Journaling.ICrdtOperationJournal>();
            if (journal != null)
            {
                await journal.AppendAsync(storageDocKey, patchToApply.Operations!, cmd.CancellationToken).ConfigureAwait(false);
            }
            else
            {
                await storage.AppendAsync(storageDocKey, patchToApply.Operations!, cmd.CancellationToken).ConfigureAwait(false);
            }

            telemetry.RecordDocumentPatchApplied(DocumentId);
            await HandlePostMutationNotificationsAsync(
                registryDeltaKeys,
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

    [StripeExecutionContext]
    private async Task HandlePostMutationNotificationsAsync(
        IReadOnlyList<string>? registryDeltaKeys,
        RegistryObserverTriggerMode triggerMode,
        bool isFireAndForgetCommand,
        CancellationToken cancellationToken)
    {
        if (typeof(TState) != typeof(CrdtRegistryState))
        {
            await NotifyStateChangedAsync(cancellationToken, skipOrchestratorRegistryObserver: false).ConfigureAwait(false);
            return;
        }

        var concreteOrchestrator = serviceProvider.GetService<ICrdtDocumentOrchestrator>() as CrdtDocumentOrchestrator;

        switch (triggerMode)
        {
            case RegistryObserverTriggerMode.SuppressAll:
                if (isFireAndForgetCommand && registryDeltaKeys is { Count: > 0 } && concreteOrchestrator is not null)
                {
                    concreteOrchestrator.TryMarkCatalogSynchronized();
                }

                await NotifyStateChangedAsync(cancellationToken, skipOrchestratorRegistryObserver: true).ConfigureAwait(false);
                return;

            case RegistryObserverTriggerMode.QueueKeysOnly:
                if (registryDeltaKeys is { Count: > 0 } && concreteOrchestrator is not null)
                {
                    concreteOrchestrator.QueueRegistryDeltaKeys(registryDeltaKeys);
                }

                await NotifyStateChangedAsync(cancellationToken, skipOrchestratorRegistryObserver: true).ConfigureAwait(false);
                return;

            default:
                if (registryDeltaKeys is { Count: > 0 } && concreteOrchestrator is not null)
                {
                    concreteOrchestrator.EnqueueRegistryEntriesEvaluationFromStripe(registryDeltaKeys);
                    await NotifyStateChangedAsync(cancellationToken, skipOrchestratorRegistryObserver: true).ConfigureAwait(false);
                }
                else
                {
                    await NotifyStateChangedAsync(cancellationToken, skipOrchestratorRegistryObserver: false).ConfigureAwait(false);
                }

                return;
        }
    }

    private static bool TryExtractRegistryDeltaKeysForIntent(
        IOperationIntent? intent,
        string? targetProperty,
        CrdtPatch generatedPatch,
        out List<string>? deltaKeys)
    {
        if (string.Equals(targetProperty, nameof(CrdtRegistryState.Documents), StringComparison.Ordinal) &&
            intent is MapSetIntent { Key: string registryKey } mapSet &&
            !string.IsNullOrWhiteSpace(registryKey))
        {
            deltaKeys = new List<string>(2) { registryKey };
            if (mapSet.Value is CrdtRegistryEntry entry)
            {
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                if (!string.Equals(compositeKey, registryKey, StringComparison.Ordinal))
                {
                    deltaKeys.Add(compositeKey);
                }
            }

            return true;
        }

        return TryExtractRegistryDeltaKeysFromPatch(generatedPatch, out deltaKeys);
    }

    private static bool TryExtractRegistryDeltaKeysFromPatch(CrdtPatch patch, out List<string>? deltaKeys)
    {
        deltaKeys = null;
        var ops = patch.Operations;
        if (ops == null || ops.Count == 0)
        {
            return false;
        }

        for (int i = 0; i < ops.Count; i++)
        {
            var val = ops[i].Value;
            if (val is KeyValuePair<object, object?> kvpObj && kvpObj.Value is CrdtRegistryEntry entryFromObj)
            {
                deltaKeys ??= new List<string>(ops.Count);
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(entryFromObj.TypeAlias, entryFromObj.DocumentId);
                if (kvpObj.Key is string keyStr && !string.IsNullOrWhiteSpace(keyStr))
                {
                    deltaKeys.Add(keyStr);
                    if (!string.Equals(compositeKey, keyStr, StringComparison.Ordinal))
                    {
                        deltaKeys.Add(compositeKey);
                    }
                }
                else
                {
                    deltaKeys.Add(compositeKey);
                }
            }
            else if (val is KeyValuePair<string, CrdtRegistryEntry> kvpTyped && kvpTyped.Value != null)
            {
                deltaKeys ??= new List<string>(ops.Count);
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(kvpTyped.Value.TypeAlias, kvpTyped.Value.DocumentId);
                if (!string.IsNullOrWhiteSpace(kvpTyped.Key))
                {
                    deltaKeys.Add(kvpTyped.Key);
                    if (!string.Equals(compositeKey, kvpTyped.Key, StringComparison.Ordinal))
                    {
                        deltaKeys.Add(compositeKey);
                    }
                }
                else
                {
                    deltaKeys.Add(compositeKey);
                }
            }
            else if (val is CrdtRegistryEntry directEntry)
            {
                deltaKeys ??= new List<string>(ops.Count);
                deltaKeys.Add(CrdtRegistryEntry.GetRegistryKey(directEntry.TypeAlias, directEntry.DocumentId));
            }
            else
            {
                deltaKeys = null;
                return false;
            }
        }

        return deltaKeys is { Count: > 0 };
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
        if (ops == null || ops.Count == 0 || string.IsNullOrEmpty(ShardId))
        {
            return patch;
        }

        List<CrdtOperation>? normalized = null;
        var replicaContext = serviceProvider.GetService<ReplicaContext>();
        DottedVersionVector? shardDvv = null;

        if (replicaContext != null)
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
                if (normalized == null)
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
            else if (normalized != null)
            {
                normalized.Add(op);
            }

            if (shardDvv != null && effectiveClock > 0 && !string.IsNullOrEmpty(op.ReplicaId))
            {
                lock (shardDvv)
                {
                    shardDvv.Add(stringPool.GetOrAdd(op.ReplicaId), effectiveClock);
                }
            }
        }

        return normalized != null ? new CrdtPatch(normalized) : patch;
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

            var globalState = GetLocalState();

            cmd.ResultSnapshotData = snapshotBytes;
            cmd.ResultGlobalState = globalState;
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
                stateChanged = HasIncomingSnapshotAdvance(currentDoc.Metadata, snapshotDoc.Metadata, cmd.GlobalState);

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

            if (cmd.GlobalState != null && cmd.GlobalState.Count > 0)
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
                    // When a snapshot is received without an explicit multi-document batch list (e.g., single-document
                    // ProvideSnapshotAsync or demotion push), advance the shard DVV immediately for this document
                    // rather than blocking indefinitely waiting for other active documents in the shard.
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
                var skipOrchestratorRegistryObserver = cmd.RegistryTriggerMode != RegistryObserverTriggerMode.Default;
                await NotifyStateChangedAsync(cmd.CancellationToken, skipOrchestratorRegistryObserver).ConfigureAwait(false);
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

    private bool HasIncomingSnapshotAdvance(CrdtMetadata? localMeta, CrdtMetadata? incomingMeta, ShardVersionVectorMap? incomingGlobalState)
    {
        if (incomingMeta == null)
        {
            return false;
        }

        if (localMeta == null)
        {
            return true;
        }

        var localVector = CreateDottedVersionVectorFromMetadata(localMeta);
        var incomingVector = CreateDottedVersionVectorFromMetadata(incomingMeta);

        if (!IsVersionVectorEmpty(incomingVector) && DoesVectorAdvanceOver(localVector, incomingVector, sanitizeLiveLocalReplica: false))
        {
            return true;
        }

        if (incomingGlobalState != null)
        {
            if (incomingGlobalState.TryGetValue(ShardId, out var incomingShardDvv) && !IsVersionVectorEmpty(incomingShardDvv))
            {
                var localShardState = GetLocalState();
                var effectiveLocalVector = localShardState.TryGetValue(ShardId, out var localShardDvv)
                    ? CombineVersionVectors(localShardDvv, localVector)
                    : localVector;

                if (DoesVectorAdvanceOver(effectiveLocalVector, incomingShardDvv, sanitizeLiveLocalReplica: true))
                {
                    return true;
                }
            }
            else if (IsVersionVectorEmpty(incomingVector) && IsVersionVectorEmpty(localVector))
            {
                foreach (var dvv in incomingGlobalState.Values)
                {
                    if (!IsVersionVectorEmpty(dvv))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private bool DoesVectorAdvanceOver(DottedVersionVector baselineVector, DottedVersionVector candidateVector, bool sanitizeLiveLocalReplica)
    {
        foreach (var kvp in candidateVector.Versions)
        {
            if (kvp.Value <= 0)
            {
                continue;
            }

            var localVer = baselineVector.Versions.TryGetValue(kvp.Key, out var lv) ? lv : 0L;
            if (sanitizeLiveLocalReplica &&
                localVer > 0 &&
                !string.IsNullOrEmpty(ScopeReplicaId) &&
                string.Equals(kvp.Key, ScopeReplicaId, StringComparison.Ordinal))
            {
                continue;
            }

            if (kvp.Value > localVer)
            {
                return true;
            }
        }

        foreach (var kvp in candidateVector.Dots)
        {
            var localVer = baselineVector.Versions.TryGetValue(kvp.Key, out var lv) ? lv : 0L;
            if (sanitizeLiveLocalReplica &&
                localVer > 0 &&
                !string.IsNullOrEmpty(ScopeReplicaId) &&
                string.Equals(kvp.Key, ScopeReplicaId, StringComparison.Ordinal))
            {
                continue;
            }

            baselineVector.Dots.TryGetValue(kvp.Key, out var localDots);

            foreach (var dot in kvp.Value)
            {
                if (dot > localVer && (localDots == null || !localDots.Contains(dot)))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static DottedVersionVector CombineVersionVectors(DottedVersionVector primary, DottedVersionVector secondary)
    {
        var versions = new Dictionary<string, long>(StringComparer.Ordinal);
        if (primary.Versions != null)
        {
            foreach (var kvp in primary.Versions)
            {
                if (kvp.Value > 0)
                {
                    versions[kvp.Key] = kvp.Value;
                }
            }
        }

        if (secondary.Versions != null)
        {
            foreach (var kvp in secondary.Versions)
            {
                if (kvp.Value > 0 && (!versions.TryGetValue(kvp.Key, out var cur) || kvp.Value > cur))
                {
                    versions[kvp.Key] = kvp.Value;
                }
            }
        }

        var dots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
        MergeDotsAboveVersion(primary.Dots, versions, dots);
        MergeDotsAboveVersion(secondary.Dots, versions, dots);

        return new DottedVersionVector(versions, dots);
    }

    private static void MergeDotsAboveVersion(
        IDictionary<string, ISet<long>>? sourceDots,
        Dictionary<string, long> maxVersions,
        Dictionary<string, ISet<long>> targetDots)
    {
        if (sourceDots == null)
        {
            return;
        }

        foreach (var kvp in sourceDots)
        {
            if (kvp.Value == null || kvp.Value.Count == 0)
            {
                continue;
            }

            var maxVer = maxVersions.TryGetValue(kvp.Key, out var v) ? v : 0L;
            foreach (var dot in kvp.Value)
            {
                if (dot > maxVer)
                {
                    if (!targetDots.TryGetValue(kvp.Key, out var set))
                    {
                        set = new HashSet<long>();
                        targetDots[kvp.Key] = set;
                    }

                    set.Add(dot);
                }
            }
        }
    }

    private static DottedVersionVector CreateDottedVersionVectorFromMetadata(CrdtMetadata metadata)
    {
        var versions = metadata.VersionVector != null && metadata.VersionVector.Count > 0
            ? new Dictionary<string, long>(metadata.VersionVector, StringComparer.Ordinal)
            : new Dictionary<string, long>(StringComparer.Ordinal);

        var dots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
        if (metadata.SeenExceptions != null && metadata.SeenExceptions.Count > 0)
        {
            foreach (var op in metadata.SeenExceptions)
            {
                if (!string.IsNullOrEmpty(op.ReplicaId) && op.Clock > 0)
                {
                    if (!dots.TryGetValue(op.ReplicaId, out var dotSet))
                    {
                        dotSet = new HashSet<long>();
                        dots[op.ReplicaId] = dotSet;
                    }

                    dotSet.Add(op.Clock);
                }
            }
        }

        return new DottedVersionVector(versions, dots);
    }

    private static bool IsVersionVectorEmpty(DottedVersionVector vector)
    {
        if (vector.Versions != null)
        {
            foreach (var v in vector.Versions.Values)
            {
                if (v > 0)
                {
                    return false;
                }
            }
        }

        if (vector.Dots != null)
        {
            foreach (var dots in vector.Dots.Values)
            {
                if (dots != null && dots.Count > 0)
                {
                    return false;
                }
            }
        }

        return true;
    }

    private IReadOnlyList<string> GetActiveDocumentIdsForShard()
    {
        var compositeSelf = GetStorageDocumentKey();
        var orchestrator = serviceProvider.GetService<ICrdtDocumentOrchestrator>();
        if (orchestrator == null)
        {
            return [compositeSelf];
        }

        try
        {
            var docs = orchestrator.GetActiveDocuments();
            var list = new List<string>();
            foreach (var doc in docs)
            {
                if (string.Equals(doc.ShardId, ShardId, StringComparison.Ordinal)
                    && !string.Equals(doc.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
                {
                    list.Add(CrdtRegistryEntry.GetRegistryKey(doc.TypeAlias, doc.DocumentId));
                }
            }

            if (!list.Contains(compositeSelf))
            {
                list.Add(compositeSelf);
            }

            return list;
        }
        catch (InvalidOperationException)
        {
            return [compositeSelf];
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

                // Obtain serialized document bytes inside the document lock (O(1) buffer copy in FullySerialized mode).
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
                var documentIdProvider = serviceProvider.GetService<IDocumentIdProvider>();
                var freshInitialState = documentIdProvider != null
                    ? documentIdProvider.CreateDocumentWithId<TState>(DocumentId)
                    : new TState();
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
            var policyFactories = serviceProvider.GetServices<ICompactionPolicyFactory>();

            using (EnterDocumentLock())
            {
                CrdtDocument<TState>? currentDoc = null;
                var compactedAny = false;
                foreach (var factory in policyFactories)
                {
                    currentDoc ??= documentBuffer.UnpackFullDocument();
                    var policy = factory.CreatePolicy();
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

    private CrdtAotContext[] GetAotContexts()
    {
        return AotContextsCache.GetValue(serviceProvider, static sp =>
        {
            var resolved = sp.GetServices<CrdtAotContext>();
            var list = new List<CrdtAotContext>();
            foreach (var ctx in resolved)
            {
                list.Add(ctx);
            }

            return list.ToArray();
        });
    }

    private static string ResolveTypeAlias(IServiceProvider sp, string? explicitTypeAlias)
    {
        if (!string.IsNullOrWhiteSpace(explicitTypeAlias))
        {
            return explicitTypeAlias;
        }

        if (typeof(TState) == typeof(CrdtRegistryState))
        {
            return Constants.SystemRegistryDocumentId;
        }

        var registry = sp.GetService<IDocumentFactoryRegistry>();
        if (registry != null && registry.TryGetPrimaryAlias(typeof(TState), out var registeredAlias))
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
        if (typeof(TState) == typeof(CrdtRegistryState) || string.IsNullOrWhiteSpace(TypeAlias))
        {
            return DocumentId;
        }

        return CrdtRegistryEntry.GetRegistryKey(TypeAlias, DocumentId);
    }

    private readonly record struct StorageLoadResultDto(
        byte[]? RawStoredBytes,
        CrdtDocument<TState>? LocalStoredDoc,
        CrdtDocument<TState>? OrphanedDoc,
        bool LoadedFromMigratedShard)
    {
        public bool HasPayload =>
            RawStoredBytes is { Length: > 0 } ||
            LocalStoredDoc != null ||
            OrphanedDoc != null;
    }

    private static bool IsPureMemoryStorage(IDistributedCrdtStorage candidate)
    {
        if (candidate is BufferedDistributedCrdtStorageDecorator buffered)
        {
            candidate = buffered.InnerStorage;
        }

        if (candidate is SeedFallbackDistributedCrdtStorageDecorator seedFallback)
        {
            candidate = seedFallback.PrimaryStorage;
        }

        return candidate is MemoryCrdtStorage;
    }

    private async Task<StorageLoadResultDto> TryLoadFromReadOnlyStorageAsync(
        IDistributedCrdtReadOnlyStorage sourceStorage,
        string storageDocKey,
        bool allowOrphanedLookup,
        CancellationToken cancellationToken)
    {
        byte[]? rawStoredBytes = null;
        CrdtDocument<TState>? localStoredDoc = null;
        CrdtDocument<TState>? orphanedDoc = null;
        var loadedFromMigratedShard = false;

        if (ResidencyMode == CrdtDocumentResidencyMode.FullySerialized)
        {
            rawStoredBytes = await sourceStorage.LoadSerializedDocumentAsync(ShardId, storageDocKey, cancellationToken).ConfigureAwait(false);
            if ((rawStoredBytes == null || rawStoredBytes.Length == 0) && !string.Equals(storageDocKey, DocumentId, StringComparison.Ordinal))
            {
                rawStoredBytes = await sourceStorage.LoadSerializedDocumentAsync(ShardId, DocumentId, cancellationToken).ConfigureAwait(false);
            }

            if (rawStoredBytes == null || rawStoredBytes.Length == 0)
            {
                rawStoredBytes = await sourceStorage.LoadSerializedDocumentFromAnyShardAsync(storageDocKey, cancellationToken).ConfigureAwait(false);
                if ((rawStoredBytes == null || rawStoredBytes.Length == 0) && !string.Equals(storageDocKey, DocumentId, StringComparison.Ordinal))
                {
                    rawStoredBytes = await sourceStorage.LoadSerializedDocumentFromAnyShardAsync(DocumentId, cancellationToken).ConfigureAwait(false);
                }

                if (rawStoredBytes is { Length: > 0 })
                {
                    loadedFromMigratedShard = true;
                    logger.LogInformation("Loaded serialized state for document {DocumentId} ({TypeAlias}) from a previous shard mapping into current shard {ShardId}.", DocumentId, TypeAlias, ShardId);
                }
            }
        }

        if (rawStoredBytes == null || rawStoredBytes.Length == 0)
        {
            localStoredDoc = await sourceStorage.LoadDocumentAsync<TState>(ShardId, storageDocKey, cancellationToken).ConfigureAwait(false);
            if (localStoredDoc == null && !string.Equals(storageDocKey, DocumentId, StringComparison.Ordinal))
            {
                localStoredDoc = await sourceStorage.LoadDocumentAsync<TState>(ShardId, DocumentId, cancellationToken).ConfigureAwait(false);
            }

            if (localStoredDoc == null)
            {
                localStoredDoc = await sourceStorage.LoadDocumentFromAnyShardAsync<TState>(storageDocKey, cancellationToken).ConfigureAwait(false);
                if (localStoredDoc == null && !string.Equals(storageDocKey, DocumentId, StringComparison.Ordinal))
                {
                    localStoredDoc = await sourceStorage.LoadDocumentFromAnyShardAsync<TState>(DocumentId, cancellationToken).ConfigureAwait(false);
                }

                if (localStoredDoc != null)
                {
                    loadedFromMigratedShard = true;
                    logger.LogInformation("Loaded state for document {DocumentId} ({TypeAlias}) from a previous shard mapping into current shard {ShardId}.", DocumentId, TypeAlias, ShardId);
                }
            }
        }

        if (allowOrphanedLookup)
        {
            orphanedDoc = await sourceStorage.LoadOrphanedDocumentAsync<TState>(ShardId, storageDocKey, cancellationToken).ConfigureAwait(false);
            if (orphanedDoc == null && !string.Equals(storageDocKey, DocumentId, StringComparison.Ordinal))
            {
                orphanedDoc = await sourceStorage.LoadOrphanedDocumentAsync<TState>(ShardId, DocumentId, cancellationToken).ConfigureAwait(false);
            }
        }

        return new StorageLoadResultDto(rawStoredBytes, localStoredDoc, orphanedDoc, loadedFromMigratedShard);
    }
}