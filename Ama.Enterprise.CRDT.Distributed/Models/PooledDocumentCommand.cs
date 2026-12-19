namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;

/// <summary>
/// Defines the command types processed by the shared document and orchestrator state machine pipeline.
/// </summary>
public enum DocumentCommandType
{
    /// <summary>
    /// Initializes the document or orchestrator state from storage.
    /// </summary>
    Initialize,

    /// <summary>
    /// Generates and applies an operation intent.
    /// </summary>
    ApplyRemoteIntent,

    /// <summary>
    /// Applies a locally generated CRDT patch.
    /// </summary>
    ApplyPatch,

    /// <summary>
    /// Applies a remotely received CRDT patch.
    /// </summary>
    ApplyRemotePatch,

    /// <summary>
    /// Applies a journaled CRDT patch during replay.
    /// </summary>
    ApplyJournaledPatch,

    /// <summary>
    /// Serializes the document and retrieves its shard version vector snapshot.
    /// </summary>
    GetSnapshotData,

    /// <summary>
    /// Merges a full state snapshot into the document.
    /// </summary>
    MergeSnapshot,

    /// <summary>
    /// Persists the current document checkpoint to storage.
    /// </summary>
    Checkpoint,

    /// <summary>
    /// Evicts a replica's metadata from the document.
    /// </summary>
    EvictReplica,

    /// <summary>
    /// Resets the local state of the document to its initial state.
    /// </summary>
    ResetLocalState,

    /// <summary>
    /// Compacts CRDT metadata using the configured compaction policy.
    /// </summary>
    CompactMetadata,

    /// <summary>
    /// Promotes or creates a document within the orchestrator.
    /// </summary>
    CreateDocument,

    /// <summary>
    /// Deletes a document within the orchestrator.
    /// </summary>
    DeleteDocument,

    /// <summary>
    /// Re-evaluates shard locality and active document topology within the orchestrator.
    /// </summary>
    ReevaluateTopology,

    /// <summary>
    /// Reconciles queued delta entries from the system document registry in O(k) without scanning unrelated shards.
    /// </summary>
    ReconcileRegistryDelta,

    /// <summary>
    /// Reconciles the full system document registry catalog for promotions and tombstones without triggering ring demotions.
    /// </summary>
    ReconcileRegistryCatalog,

    /// <summary>
    /// Evaluates epoch-guarded consistent-hash ring shard ownership to promote newly local shards and demote unowned shards.
    /// </summary>
    RebalanceShardRing,

    /// <summary>
    /// Notifies registered orchestrator topology observers asynchronously on the orchestrator stripe after a fire-and-forget topology change.
    /// </summary>
    NotifyTopologyChanged,

    /// <summary>
    /// Drains previously queued commands on the document's own stripe, flushes debounced patches, persists a checkpoint, and finalizes shard demotion.
    /// </summary>
    Demote,

    /// <summary>
    /// No-op barrier command used to wait until all previously queued commands in the pipeline have completed.
    /// </summary>
    FlushBarrier
}

/// <summary>
/// A zero-allocation custom awaitable envelope implementing an <see cref="IValueTaskSource"/> object pool for the unified shard-affinitized command stripe pipeline.
/// </summary>
public sealed class PooledDocumentCommand : IValueTaskSource
{
    private ManualResetValueTaskSourceCore<bool> core;
    private short capturedVersion;
    private int pendingLifecycleRefs;
    private DocumentCommandPipeline? scopePendingOwner;

    /// <summary>
    /// Initializes a new instance of the <see cref="PooledDocumentCommand"/> class.
    /// </summary>
    public PooledDocumentCommand()
    {
        // Vital: Forces the continuation of the ValueTask to run on the ThreadPool.
        // If false, SetResult() executes the caller's continuation inline, which can hijack the
        // channel reader thread and block it (e.g., if the caller executes a synchronous wait like Console.ReadLine).
        core.RunContinuationsAsynchronously = true;
    }

    /// <summary>
    /// Gets or sets the target document or orchestrator processor that executes this command.
    /// </summary>
    public IDocumentCommandTarget? Target { get; set; }

    /// <summary>
    /// Gets or sets the command type.
    /// </summary>
    public DocumentCommandType Type { get; set; }

    /// <summary>
    /// Gets or sets the optional explicit priority lane override. When <see langword="null"/>, the priority lane is derived from <see cref="Type"/>.
    /// </summary>
    public CrdtCommandPriority? PriorityOverride { get; set; }

    /// <summary>
    /// Gets the effective execution priority lane for this command.
    /// </summary>
    public CrdtCommandPriority EffectivePriority => PriorityOverride ?? GetDefaultPriority(Type);

    /// <summary>
    /// Gets or sets the document identifier for orchestrator promotion or creation commands.
    /// </summary>
    public string? DocumentId { get; set; }

    /// <summary>
    /// Gets or sets the document type alias for orchestrator promotion or creation commands.
    /// </summary>
    public string? TypeAlias { get; set; }

    /// <summary>
    /// Gets or sets the operation intent to apply.
    /// </summary>
    public IOperationIntent? Intent { get; set; }

    /// <summary>
    /// Gets or sets the target property name for the intent.
    /// </summary>
    public string? TargetProperty { get; set; }

    /// <summary>
    /// Gets or sets the patcher used to generate the CRDT operation.
    /// </summary>
    public IAsyncCrdtPatcher? Patcher { get; set; }

    /// <summary>
    /// Gets or sets the CRDT patch payload.
    /// </summary>
    public CrdtPatch? Patch { get; set; }

    /// <summary>
    /// Gets or sets the serialized snapshot payload.
    /// </summary>
    public byte[]? SnapshotData { get; set; }

    /// <summary>
    /// Gets or sets the global shard version vector map.
    /// </summary>
    public ShardVersionVectorMap? GlobalState { get; set; }

    /// <summary>
    /// Gets or sets the optional expected list of document keys in the shard snapshot batch as determined by the sender.
    /// </summary>
    public IReadOnlyList<string>? ExpectedShardDocumentIds { get; set; }

    /// <summary>
    /// Gets or sets an optional explicit timestamp.
    /// </summary>
    public CrdtTimestamp? ExplicitTimestamp { get; set; }

    /// <summary>
    /// Gets or sets the replica identifier to evict.
    /// </summary>
    public string? ReplicaIdToEvict { get; set; }

    /// <summary>
    /// Gets or sets the old replica identifier when resetting local state.
    /// </summary>
    public string? OldReplicaId { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the caller does not await completion of this command.
    /// </summary>
    public bool IsFireAndForget { get; set; }

    /// <summary>
    /// Gets or sets how system registry mutations notify the orchestrator reconciliation pipeline.
    /// </summary>
    internal RegistryObserverTriggerMode RegistryTriggerMode { get; set; }

    /// <summary>
    /// Gets or sets the zero-based nested command cascade depth inherited from the spawning stripe frame.
    /// </summary>
    internal int SpawnDepth { get; set; }

    /// <summary>
    /// Gets or sets the spawning worker stripe index, or <c>-1</c> when enqueued from an external caller.
    /// </summary>
    internal int ParentStripeIndex { get; set; } = -1;

    /// <summary>
    /// Gets or sets the parent command type when spawned from an active stripe frame.
    /// </summary>
    internal DocumentCommandType ParentCommandType { get; set; }

    /// <summary>
    /// Gets or sets the parent target document identifier when spawned from an active stripe frame.
    /// </summary>
    internal string? ParentDocumentId { get; set; }

    /// <summary>
    /// Gets or sets the parent target shard identifier when spawned from an active stripe frame.
    /// </summary>
    internal string? ParentShardId { get; set; }

    /// <summary>
    /// Gets or sets the parent scope replica identifier when spawned from an active stripe frame.
    /// </summary>
    internal string? ParentScopeReplicaId { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the parent frame was inside an observer callback when spawning this command.
    /// </summary>
    internal bool ParentWasInsideObserverCallback { get; set; }

    /// <summary>
    /// Gets or sets the multi-hop formatted ancestor lineage string (allocated lazily only for cascade depths of 2 or deeper).
    /// </summary>
    internal string? CommandLineage { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether this command acquired a bounded backpressure permit from a stripe queue's capacity limiter.
    /// </summary>
    internal bool AcquiredCapacityPermit { get; set; }

    /// <summary>
    /// Gets or sets the asynchronous finalizer callback invoked on the document's own stripe after a <see cref="DocumentCommandType.Demote"/> command flushes and checkpoints.
    /// </summary>
    internal Func<IDocumentCommandTarget, CancellationToken, ValueTask>? DemotionCallback { get; set; }

    /// <summary>
    /// Gets or sets the cancellation token for the command.
    /// </summary>
    public CancellationToken CancellationToken { get; set; }

    /// <summary>
    /// Gets or sets the output serialized snapshot bytes.
    /// </summary>
    public byte[]? ResultSnapshotData { get; set; }

    /// <summary>
    /// Gets or sets the output shard version vector map.
    /// </summary>
    public ShardVersionVectorMap? ResultGlobalState { get; set; }

    /// <summary>
    /// Determines the default <see cref="CrdtCommandPriority"/> lane for a specified <see cref="DocumentCommandType"/>.
    /// </summary>
    /// <param name="type">The command type.</param>
    /// <returns>The default priority lane.</returns>
    public static CrdtCommandPriority GetDefaultPriority(DocumentCommandType type)
    {
        return type switch
        {
            DocumentCommandType.Initialize => CrdtCommandPriority.High,
            DocumentCommandType.CreateDocument => CrdtCommandPriority.High,
            DocumentCommandType.DeleteDocument => CrdtCommandPriority.High,
            DocumentCommandType.ReevaluateTopology => CrdtCommandPriority.High,
            DocumentCommandType.ReconcileRegistryDelta => CrdtCommandPriority.High,
            DocumentCommandType.ReconcileRegistryCatalog => CrdtCommandPriority.High,
            DocumentCommandType.RebalanceShardRing => CrdtCommandPriority.High,
            DocumentCommandType.GetSnapshotData => CrdtCommandPriority.High,
            DocumentCommandType.Checkpoint => CrdtCommandPriority.High,
            DocumentCommandType.NotifyTopologyChanged => CrdtCommandPriority.Normal,
            DocumentCommandType.Demote => CrdtCommandPriority.Low,
            DocumentCommandType.FlushBarrier => CrdtCommandPriority.Low,
            DocumentCommandType.ApplyRemoteIntent => CrdtCommandPriority.Normal,
            DocumentCommandType.ApplyPatch => CrdtCommandPriority.Normal,
            DocumentCommandType.ApplyRemotePatch => CrdtCommandPriority.Normal,
            DocumentCommandType.MergeSnapshot => CrdtCommandPriority.Low,
            DocumentCommandType.ApplyJournaledPatch => CrdtCommandPriority.Low,
            DocumentCommandType.CompactMetadata => CrdtCommandPriority.Low,
            DocumentCommandType.EvictReplica => CrdtCommandPriority.Low,
            DocumentCommandType.ResetLocalState => CrdtCommandPriority.Low,
            _ => CrdtCommandPriority.Normal
        };
    }

    /// <summary>
    /// Records the spawning stripe frame metadata onto this command, avoiding string allocations for depth-0 and depth-1 commands.
    /// </summary>
    /// <param name="parentFrame">The active execution frame spawning this command.</param>
    /// <param name="nextSpawnDepth">The computed spawn depth for this child command.</param>
    internal void RecordSpawnParent(in StripeExecutionFrame parentFrame, int nextSpawnDepth)
    {
        SpawnDepth = nextSpawnDepth;
        ParentStripeIndex = parentFrame.StripeIndex;
        ParentCommandType = parentFrame.CommandType;
        ParentDocumentId = parentFrame.TargetDocumentId;
        ParentShardId = parentFrame.TargetShardId;
        ParentScopeReplicaId = parentFrame.ScopeReplicaId;
        ParentWasInsideObserverCallback = parentFrame.IsInsideObserverCallback;
        CommandLineage = nextSpawnDepth >= 2 ? parentFrame.FormatLineageChain() : null;
    }

    /// <summary>
    /// Returns the formatted ancestor lineage string if this command was spawned from another stripe command, or <see langword="null"/> for root commands.
    /// </summary>
    /// <returns>The formatted parent lineage string, or <see langword="null"/> when <see cref="SpawnDepth"/> is zero.</returns>
    internal string? GetEffectiveParentLineage()
    {
        if (SpawnDepth <= 0)
        {
            return null;
        }

        if (CommandLineage is not null)
        {
            return CommandLineage;
        }

        var singleParent = new StripeExecutionFrame(
            StripeIndex: ParentStripeIndex,
            SpawnDepth: 0,
            CommandType: ParentCommandType,
            TargetDocumentId: ParentDocumentId ?? string.Empty,
            TargetShardId: ParentShardId ?? string.Empty,
            IsInsideObserverCallback: ParentWasInsideObserverCallback,
            ScopeReplicaId: ParentScopeReplicaId ?? string.Empty);

        return singleParent.FormatSingleFrame();
    }

    /// <summary>
    /// Captures the current <see cref="IValueTaskSource"/> version token and initializes lifecycle reference tracking before enqueuing the command to a background worker.
    /// </summary>
    internal void PrepareExecution()
    {
        capturedVersion = core.Version;
        Volatile.Write(ref pendingLifecycleRefs, 2);
    }

    /// <summary>
    /// Drops the background worker lifecycle reference when a command fails to enqueue before reaching a stripe channel.
    /// </summary>
    internal void CancelBeforeEnqueue()
    {
        Volatile.Write(ref pendingLifecycleRefs, 1);
    }

    /// <summary>
    /// Associates this command with the specified scoped <see cref="DocumentCommandPipeline"/> and increments its pending command counter
    /// until the command finishes executing or fails to enqueue.
    /// </summary>
    /// <param name="owner">The scoped command pipeline tracking this fire-and-forget command.</param>
    internal void TrackScopePending(DocumentCommandPipeline owner)
    {
        ArgumentNullException.ThrowIfNull(owner);
        scopePendingOwner = owner;
        owner.IncrementPendingCount();
    }

    /// <summary>
    /// Idempotently detaches any tracked <see cref="DocumentCommandPipeline"/> and decrements its pending command counter once.
    /// </summary>
    internal void ReleaseScopePendingTracking()
    {
        if (scopePendingOwner is null)
        {
            return;
        }

        var owner = Interlocked.Exchange(ref scopePendingOwner, null);
        owner?.DecrementPendingCount();
    }

    /// <summary>
    /// Releases one lifecycle reference and resets the command state only when the final reference is released.
    /// </summary>
    /// <returns><see langword="true"/> if this call released the final reference and reset the command for pool reuse; otherwise, <see langword="false"/>.</returns>
    internal bool TryReleaseAndReset()
    {
        if (Interlocked.Decrement(ref pendingLifecycleRefs) > 0)
        {
            return false;
        }

        ReleaseScopePendingTracking();
        Volatile.Write(ref pendingLifecycleRefs, 0);
        core.Reset();
        Target = null;
        Type = default;
        PriorityOverride = null;
        DocumentId = null;
        TypeAlias = null;
        Intent = null;
        TargetProperty = null;
        Patcher = null;
        Patch = null;
        SnapshotData = null;
        GlobalState = null;
        ExpectedShardDocumentIds = null;
        ExplicitTimestamp = null;
        ReplicaIdToEvict = null;
        OldReplicaId = null;
        IsFireAndForget = false;
        RegistryTriggerMode = RegistryObserverTriggerMode.Default;
        SpawnDepth = 0;
        ParentStripeIndex = -1;
        ParentCommandType = default;
        ParentDocumentId = null;
        ParentShardId = null;
        ParentScopeReplicaId = null;
        ParentWasInsideObserverCallback = false;
        CommandLineage = null;
        AcquiredCapacityPermit = false;
        DemotionCallback = null;
        CancellationToken = default;

        ResultSnapshotData = null;
        ResultGlobalState = null;
        return true;
    }

    /// <summary>
    /// Resets the command state before returning it to the pool.
    /// </summary>
    public void Reset()
    {
        _ = TryReleaseAndReset();
    }

    /// <summary>
    /// Returns a <see cref="ValueTask"/> backed by this pooled command instance.
    /// </summary>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous execution.</returns>
    public ValueTask ExecuteAsync() => new ValueTask(this, capturedVersion);

    /// <summary>
    /// Signals that the command completed and releases the worker lifecycle reference.
    /// </summary>
    /// <returns><see langword="true"/> if the command was also already released by the caller and is ready to return to the pool; otherwise, <see langword="false"/>.</returns>
    public bool SetResult()
    {
        core.SetResult(true);
        return TryReleaseAndReset();
    }

    /// <summary>
    /// Signals that the command faulted with an exception and releases the worker lifecycle reference.
    /// </summary>
    /// <param name="ex">The exception that occurred.</param>
    /// <returns><see langword="true"/> if the command was also already released by the caller and is ready to return to the pool; otherwise, <see langword="false"/>.</returns>
    public bool SetException(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);
        core.SetException(ex);
        return TryReleaseAndReset();
    }

    /// <inheritdoc />
    public void GetResult(short token) => core.GetResult(token);

    /// <inheritdoc />
    public ValueTaskSourceStatus GetStatus(short token) => core.GetStatus(token);

    /// <inheritdoc />
    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        => core.OnCompleted(continuation, state, token, flags);
}