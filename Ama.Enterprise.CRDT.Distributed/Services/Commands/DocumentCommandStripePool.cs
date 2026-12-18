namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System;
using System.Collections.Concurrent;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Singleton shard-affinitized multi-lane priority striped command execution engine that multiplexes
/// CRDT document and orchestrator commands across a fixed number of background worker stripes.
/// </summary>
public sealed class DocumentCommandStripePool : IDocumentCommandStripePool, IDisposable
{
    /// <summary>
    /// The default maximum nested command spawn cascade depth before runaway command diagnostics trigger.
    /// </summary>
    public const int DefaultMaxCommandSpawnDepth = 8;

    private const int MaxPoolSize = 32_768;
    private const int LowLaneFairnessQuota = 32;

    private static readonly AsyncLocal<ExecutionFrameHolder?> CurrentExecutionFrameLocal = new();
    private static readonly Action<object?, object?> RestoreObserverScopeDelegate = RestoreObserverScope;

    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ILogger<DocumentCommandStripePool> logger;
    private readonly PriorityStripeQueue[] stripes;
    private readonly Task[] processingTasks;
    private readonly long[] activeCommandStartTicks;
    private readonly long[] lastReportedStallStartTicks;
    private readonly PooledDocumentCommand?[] activeStripeCommands;
    private readonly ConcurrentDictionary<IDocumentCommandTarget, int>[] pendingStripeInitializes;
    private readonly IDocumentCommandTarget?[] activeInitGateWaitTargets;
    private readonly TaskCompletionSource<Exception>?[] activeInitGateAbortSignals;
    private readonly ConcurrentQueue<PooledDocumentCommand> commandPool = new();
    private readonly CancellationTokenSource disposeCts = new();
    private readonly IDisposable documentTelemetryRegistration;
    private readonly IDisposable orchestratorTelemetryRegistration;
    private readonly Timer? watchdogTimer;
    private readonly bool throwOnCrossStripeSynchronousWait;
    private readonly int maxCommandSpawnDepth;
    private readonly bool throwOnMaxCommandSpawnDepthExceeded;
    private readonly int watchdogStallThresholdMs;
    private int poolCount;
    private int activeCommandCount;
    private int watchdogInspectionRunning;

    /// <inheritdoc />
    public int StripeCount { get; }

    /// <inheritdoc />
    public bool IsCurrentThreadStripeProcessor => CurrentStripeIndex >= 0;

    /// <inheritdoc />
    public StripeExecutionFrame? CurrentExecutionFrame => GetActiveExecutionFrame();

    /// <inheritdoc />
    public int PendingCommandCount => GetTotalQueuedCount() + Volatile.Read(ref activeCommandCount);

    /// <summary>
    /// Gets a value indicating whether cross-stripe synchronous waits throw an immediate <see cref="InvalidOperationException"/>.
    /// </summary>
    public bool ThrowOnCrossStripeSynchronousWait => throwOnCrossStripeSynchronousWait;

    /// <summary>
    /// Gets the maximum allowed nested command cascade depth configured for this stripe pool.
    /// </summary>
    public int MaxCommandSpawnDepth => maxCommandSpawnDepth;

    private static int CurrentStripeIndex => GetActiveExecutionFrame() is { StripeIndex: >= 0 } frame
        ? frame.StripeIndex
        : -1;

    /// <summary>
    /// Initializes a new instance of the <see cref="DocumentCommandStripePool"/> class.
    /// </summary>
    /// <param name="options">The distributed CRDT options.</param>
    /// <param name="telemetry">The centralized telemetry service.</param>
    /// <param name="logger">The logger instance.</param>
    public DocumentCommandStripePool(
        IOptions<DistributedCrdtOptions> options,
        IDistributedCrdtTelemetry telemetry,
        ILogger<DocumentCommandStripePool> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        var opts = options.Value;
        this.throwOnCrossStripeSynchronousWait = opts.ThrowOnCrossStripeSynchronousWait;
        this.maxCommandSpawnDepth = opts.MaxCommandSpawnDepth > 0
            ? opts.MaxCommandSpawnDepth
            : DefaultMaxCommandSpawnDepth;
        this.throwOnMaxCommandSpawnDepthExceeded = opts.ThrowOnMaxCommandSpawnDepthExceeded;
        this.watchdogStallThresholdMs = Math.Max(1, opts.StripeWatchdogStallThresholdMilliseconds);

        this.StripeCount = Math.Max(4, Environment.ProcessorCount * 2);
        this.stripes = new PriorityStripeQueue[this.StripeCount];
        this.processingTasks = new Task[this.StripeCount];
        this.activeCommandStartTicks = new long[this.StripeCount];
        this.lastReportedStallStartTicks = new long[this.StripeCount];
        this.activeStripeCommands = new PooledDocumentCommand?[this.StripeCount];
        this.pendingStripeInitializes = new ConcurrentDictionary<IDocumentCommandTarget, int>[this.StripeCount];
        this.activeInitGateWaitTargets = new IDocumentCommandTarget?[this.StripeCount];
        this.activeInitGateAbortSignals = new TaskCompletionSource<Exception>?[this.StripeCount];

        var capacity = opts.ChannelCapacity;
        var restoreFlow = false;
        try
        {
            if (!ExecutionContext.IsFlowSuppressed())
            {
                ExecutionContext.SuppressFlow();
                restoreFlow = true;
            }

            for (int i = 0; i < this.StripeCount; i++)
            {
                this.stripes[i] = new PriorityStripeQueue(capacity);
                this.pendingStripeInitializes[i] = new ConcurrentDictionary<IDocumentCommandTarget, int>(ReferenceEqualityComparer.Instance);
                var stripeIndex = i;
                this.processingTasks[i] = Task.Run(() => ProcessStripeChannelAsync(stripeIndex));
            }

            if (opts.EnableStripeWatchdog)
            {
                var pollIntervalMs = Math.Max(250, Math.Min(1_000, this.watchdogStallThresholdMs / 2));
                this.watchdogTimer = new Timer(
                    static state => ((DocumentCommandStripePool)state!).OnWatchdogTimerTick(),
                    this,
                    pollIntervalMs,
                    pollIntervalMs);
            }
        }
        finally
        {
            if (restoreFlow)
            {
                ExecutionContext.RestoreFlow();
            }
        }

        this.documentTelemetryRegistration = this.telemetry.RegisterDocumentPipelineMetrics(
            GetTotalQueuedCount,
            () => Volatile.Read(ref this.poolCount));

        this.orchestratorTelemetryRegistration = this.telemetry.RegisterOrchestratorPipelineMetrics(
            () => 0,
            () => Volatile.Read(ref this.poolCount));
    }

    /// <inheritdoc />
    public bool IsCurrentThreadProcessingTarget(IDocumentCommandTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        var currentStripe = CurrentStripeIndex;
        return currentStripe >= 0 && currentStripe == ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
    }

    /// <inheritdoc />
    public bool TrySetObserverCallbackState(bool isInsideObserverCallback, out bool previousState)
    {
        var currentHolder = GetActiveExecutionHolder();
        if (currentHolder is null || currentHolder.Frame.StripeIndex < 0)
        {
            previousState = false;
            return false;
        }

        var frame = currentHolder.Frame;
        previousState = frame.IsInsideObserverCallback;
        if (previousState != isInsideObserverCallback)
        {
            if (previousState && !isInsideObserverCallback)
            {
                currentHolder.MarkExited();
            }

            CurrentExecutionFrameLocal.Value = new ExecutionFrameHolder(frame with { IsInsideObserverCallback = isInsideObserverCallback });
        }

        return true;
    }

    /// <inheritdoc />
    public ObserverCallbackScope EnterObserverCallbackScope(IDocumentCommandTarget? sourceTarget = null)
    {
        var previousHolder = GetActiveExecutionHolder();
        StripeExecutionFrame observerFrame;

        if (previousHolder is not null)
        {
            observerFrame = previousHolder.Frame with { IsInsideObserverCallback = true };
        }
        else
        {
            observerFrame = new StripeExecutionFrame(
                StripeIndex: -1,
                SpawnDepth: 0,
                CommandType: DocumentCommandType.Initialize,
                TargetDocumentId: sourceTarget?.DocumentId ?? string.Empty,
                TargetShardId: sourceTarget?.ShardId ?? string.Empty,
                IsInsideObserverCallback: true,
                ScopeReplicaId: sourceTarget?.ScopeReplicaId ?? string.Empty,
                ParentLineage: null);
        }

        var observerHolder = new ExecutionFrameHolder(observerFrame);
        CurrentExecutionFrameLocal.Value = observerHolder;
        return new ObserverCallbackScope(RestoreObserverScopeDelegate, previousHolder, observerHolder);
    }

    /// <inheritdoc />
    public string CaptureStripeDiagnosticsDump()
    {
        return BuildStripeDiagnosticsDump(GetNonZeroTickCount64());
    }

    /// <inheritdoc />
    public PooledDocumentCommand RentCommand()
    {
        if (commandPool.TryDequeue(out var cmd))
        {
            Interlocked.Decrement(ref poolCount);
            return cmd;
        }

        return new PooledDocumentCommand();
    }

    /// <inheritdoc />
    public void ReturnCommand(PooledDocumentCommand command)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (command.TryReleaseAndReset())
        {
            EnqueueToPool(command);
        }
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async ValueTask EnqueueAndWaitAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        var target = command.Target ?? throw new InvalidOperationException("Command Target must be assigned before enqueuing.");

        var stripeIndex = ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
        var activeHolder = GetActiveExecutionHolder();
        var activeFrame = activeHolder?.Frame;

        if (activeFrame is { StripeIndex: >= 0 } activeStripeFrame && activeStripeFrame.StripeIndex != stripeIndex)
        {
            HandleCrossStripeSynchronousWait(activeStripeFrame, stripeIndex, command, target);
        }
        else if (activeFrame is { IsInsideObserverCallback: true } observerFrame)
        {
            HandleObserverSynchronousReentryWait(observerFrame, stripeIndex, command, target);
        }

        PropagateAndValidateSpawnDepth(activeFrame, stripeIndex, command, target);

        var isOrchestratorCmd = IsOrchestratorCommand(command.Type);

        if (activeFrame is { StripeIndex: >= 0 } sameStripeFrame && sameStripeFrame.StripeIndex == stripeIndex)
        {
            if (!target.IsInitialized && command.Type != DocumentCommandType.Initialize)
            {
                if (!target.IsExternallyInitializing ||
                    target.IsInitializationExpectedOnStripe ||
                    HasPendingStripeInitialize(stripeIndex, target))
                {
                    HandleSameStripeInitializationGateDeadlock(sameStripeFrame, command, target);
                }

                await target.WaitForInitializationGateAsync().ConfigureAwait(false);
            }

            var inlineDocId = target.DocumentId;
            RecordCommandEnqueued(isOrchestratorCmd, inlineDocId);

            var inlineHolder = new ExecutionFrameHolder(new StripeExecutionFrame(
                StripeIndex: stripeIndex,
                SpawnDepth: command.SpawnDepth,
                CommandType: command.Type,
                TargetDocumentId: inlineDocId,
                TargetShardId: target.ShardId,
                IsInsideObserverCallback: sameStripeFrame.IsInsideObserverCallback,
                ScopeReplicaId: target.ScopeReplicaId,
                ParentLineage: command.GetEffectiveParentLineage()));
            CurrentExecutionFrameLocal.Value = inlineHolder;

            try
            {
                command.CancellationToken.ThrowIfCancellationRequested();
                await target.ExecuteCommandInternalAsync(command).ConfigureAwait(false);
                RecordCommandProcessed(isOrchestratorCmd, inlineDocId);
                return;
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                RecordCommandFailure(isOrchestratorCmd, inlineDocId);
                logger.LogError(ex, "Error executing inline command {CommandType} for document {DocumentId}.", command.Type, inlineDocId);
                throw;
            }
            finally
            {
                inlineHolder.MarkExited();
                CurrentExecutionFrameLocal.Value = activeHolder;
            }
        }

        if (!target.IsInitialized && command.Type != DocumentCommandType.Initialize)
        {
            await target.WaitForInitializationGateAsync().ConfigureAwait(false);
        }

        cancellationToken.ThrowIfCancellationRequested();
        command.CancellationToken.ThrowIfCancellationRequested();

        var trackedPendingInit = false;
        if (command.Type == DocumentCommandType.Initialize)
        {
            IncrementPendingStripeInitialize(stripeIndex, target);
            trackedPendingInit = true;
            try
            {
                CheckAndAbortIfStripeWaitingOnTargetInitGate(stripeIndex, target);
            }
            catch
            {
                DecrementPendingStripeInitialize(stripeIndex, target);
                throw;
            }
        }

        command.PrepareExecution();
        var documentId = target.DocumentId;
        var bypassCapacity = ShouldBypassCapacityLimiter(command, activeFrame);

        try
        {
            await stripes[stripeIndex].WriteAsync(command, bypassCapacity, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            if (trackedPendingInit)
            {
                DecrementPendingStripeInitialize(stripeIndex, target);
            }

            command.CancelBeforeEnqueue();
            throw;
        }

        RecordCommandEnqueued(isOrchestratorCmd, documentId);
        await command.ExecuteAsync().ConfigureAwait(false);
    }

    /// <inheritdoc />
    public bool TryEnqueueFireAndForget(PooledDocumentCommand command)
    {
        ArgumentNullException.ThrowIfNull(command);
        var target = command.Target ?? throw new InvalidOperationException("Command Target must be assigned before enqueuing.");

        var stripeIndex = ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
        var activeFrame = GetActiveExecutionFrame();

        PropagateAndValidateSpawnDepth(activeFrame, stripeIndex, command, target);

        var trackedPendingInit = false;
        if (command.Type == DocumentCommandType.Initialize)
        {
            IncrementPendingStripeInitialize(stripeIndex, target);
            trackedPendingInit = true;
            try
            {
                CheckAndAbortIfStripeWaitingOnTargetInitGate(stripeIndex, target);
            }
            catch
            {
                DecrementPendingStripeInitialize(stripeIndex, target);
                throw;
            }
        }

        command.IsFireAndForget = true;
        command.CancellationToken = CancellationToken.None;

        var bypassCapacity = ShouldBypassCapacityLimiter(command, activeFrame);
        if (stripes[stripeIndex].TryWrite(command, bypassCapacity))
        {
            RecordCommandEnqueued(IsOrchestratorCommand(command.Type), target.DocumentId);
            return true;
        }

        if (trackedPendingInit)
        {
            DecrementPendingStripeInitialize(stripeIndex, target);
        }

        return false;
    }

    /// <inheritdoc />
    public async ValueTask EnqueueFireAndForgetAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        var target = command.Target ?? throw new InvalidOperationException("Command Target must be assigned before enqueuing.");

        var stripeIndex = ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
        var activeHolder = GetActiveExecutionHolder();
        var activeFrame = activeHolder?.Frame;

        try
        {
            PropagateAndValidateSpawnDepth(activeFrame, stripeIndex, command, target);
        }
        catch
        {
            ReturnCommand(command);
            throw;
        }

        var isOrchestratorCmd = IsOrchestratorCommand(command.Type);

        if (activeFrame is { StripeIndex: >= 0, IsInsideObserverCallback: false } sameStripeFrame &&
            sameStripeFrame.StripeIndex == stripeIndex &&
            (target.IsInitialized || command.Type == DocumentCommandType.Initialize))
        {
            var inlineDocId = target.DocumentId;
            RecordCommandEnqueued(isOrchestratorCmd, inlineDocId);

            var inlineHolder = new ExecutionFrameHolder(new StripeExecutionFrame(
                StripeIndex: stripeIndex,
                SpawnDepth: command.SpawnDepth,
                CommandType: command.Type,
                TargetDocumentId: inlineDocId,
                TargetShardId: target.ShardId,
                IsInsideObserverCallback: false,
                ScopeReplicaId: target.ScopeReplicaId,
                ParentLineage: command.GetEffectiveParentLineage()));
            CurrentExecutionFrameLocal.Value = inlineHolder;

            try
            {
                await target.ExecuteCommandInternalAsync(command).ConfigureAwait(false);
                RecordCommandProcessed(isOrchestratorCmd, inlineDocId);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                RecordCommandFailure(isOrchestratorCmd, inlineDocId);
                logger.LogError(ex, "Error executing inline fire-and-forget command {CommandType} for document {DocumentId}.", command.Type, inlineDocId);
            }
            finally
            {
                inlineHolder.MarkExited();
                CurrentExecutionFrameLocal.Value = activeHolder;
                ReturnCommand(command);
            }

            return;
        }

        var trackedPendingInit = false;
        if (command.Type == DocumentCommandType.Initialize)
        {
            IncrementPendingStripeInitialize(stripeIndex, target);
            trackedPendingInit = true;
            try
            {
                CheckAndAbortIfStripeWaitingOnTargetInitGate(stripeIndex, target);
            }
            catch
            {
                DecrementPendingStripeInitialize(stripeIndex, target);
                ReturnCommand(command);
                throw;
            }
        }

        var documentId = target.DocumentId;
        command.IsFireAndForget = true;
        command.CancellationToken = CancellationToken.None;

        var bypassCapacity = ShouldBypassCapacityLimiter(command, activeFrame);
        var stripe = stripes[stripeIndex];
        if (stripe.TryWrite(command, bypassCapacity))
        {
            RecordCommandEnqueued(isOrchestratorCmd, documentId);
            return;
        }

        try
        {
            await stripe.WriteAsync(command, bypassCapacity, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            if (trackedPendingInit)
            {
                DecrementPendingStripeInitialize(stripeIndex, target);
            }

            ReturnCommand(command);
            throw;
        }

        RecordCommandEnqueued(isOrchestratorCmd, documentId);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async Task FlushScopeAsync(string scopeReplicaId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scopeReplicaId);

        if (disposeCts.IsCancellationRequested)
        {
            return;
        }

        var activeFrame = GetActiveExecutionFrame();
        if (activeFrame is { StripeIndex: >= 0 } || activeFrame is { IsInsideObserverCallback: true })
        {
            HandleCrossStripeFlushBarrierWait(activeFrame.Value, scopeReplicaId);
        }

        var currentStripe = CurrentStripeIndex;
        var tasks = new Task[StripeCount];

        for (int i = 0; i < StripeCount; i++)
        {
            if (i == currentStripe)
            {
                tasks[i] = Task.CompletedTask;
                continue;
            }

            var cmd = RentCommand();
            cmd.Type = DocumentCommandType.FlushBarrier;
            cmd.PriorityOverride = CrdtCommandPriority.Low;
            cmd.CancellationToken = cancellationToken;
            tasks[i] = FlushStripeAsync(stripes[i], cmd, cancellationToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        watchdogTimer?.Dispose();
        documentTelemetryRegistration.Dispose();
        orchestratorTelemetryRegistration.Dispose();
        disposeCts.Cancel();

        for (int i = 0; i < StripeCount; i++)
        {
            stripes[i].Complete();
        }

        disposeCts.Dispose();

        for (int i = 0; i < StripeCount; i++)
        {
            stripes[i].Dispose();
        }
    }

    private static ExecutionFrameHolder? GetActiveExecutionHolder()
    {
        var holder = CurrentExecutionFrameLocal.Value;
        return holder is { IsExited: false } ? holder : null;
    }

    private static StripeExecutionFrame? GetActiveExecutionFrame()
    {
        return GetActiveExecutionHolder()?.Frame;
    }

    private static void RestoreObserverScope(object? previousObj, object? currentObj)
    {
        if (currentObj is ExecutionFrameHolder currentHolder)
        {
            currentHolder.MarkExited();
        }

        CurrentExecutionFrameLocal.Value = previousObj as ExecutionFrameHolder;
    }

    private static bool ShouldBypassCapacityLimiter(PooledDocumentCommand command, StripeExecutionFrame? activeFrame)
    {
        return activeFrame is { StripeIndex: >= 0 } or { IsInsideObserverCallback: true }
            || command.EffectivePriority == CrdtCommandPriority.High
            || command.Type == DocumentCommandType.NotifyTopologyChanged
            || command.Type == DocumentCommandType.Demote
            || command.Type == DocumentCommandType.FlushBarrier;
    }

    private static bool IsOrchestratorCommand(DocumentCommandType type)
    {
        return type is DocumentCommandType.CreateDocument
            or DocumentCommandType.DeleteDocument
            or DocumentCommandType.ReevaluateTopology
            or DocumentCommandType.ReconcileRegistryDelta
            or DocumentCommandType.ReconcileRegistryCatalog
            or DocumentCommandType.RebalanceShardRing
            or DocumentCommandType.NotifyTopologyChanged;
    }

    private static long GetNonZeroTickCount64()
    {
        var ticks = Environment.TickCount64;
        return ticks <= 0 ? 1L : ticks;
    }

    private void IncrementPendingStripeInitialize(int stripeIndex, IDocumentCommandTarget target)
    {
        pendingStripeInitializes[stripeIndex].AddOrUpdate(
            target,
            static _ => 1,
            static (_, current) => current + 1);
    }

    private void DecrementPendingStripeInitialize(int stripeIndex, IDocumentCommandTarget target)
    {
        var map = pendingStripeInitializes[stripeIndex];
        while (map.TryGetValue(target, out var current))
        {
            if (current <= 1)
            {
                if (map.TryRemove(new KeyValuePair<IDocumentCommandTarget, int>(target, current)))
                {
                    return;
                }
            }
            else if (map.TryUpdate(target, current - 1, current))
            {
                return;
            }
        }
    }

    private bool HasPendingStripeInitialize(int stripeIndex, IDocumentCommandTarget target)
    {
        return pendingStripeInitializes[stripeIndex].TryGetValue(target, out var count) && count > 0;
    }

    private void CheckAndAbortIfStripeWaitingOnTargetInitGate(int stripeIndex, IDocumentCommandTarget target)
    {
        var waitingTarget = Volatile.Read(ref activeInitGateWaitTargets[stripeIndex]);
        if (!ReferenceEquals(waitingTarget, target))
        {
            return;
        }

        var message =
            $"Stripe initialization gate deadlock detected on stripe {stripeIndex}: Worker stripe {stripeIndex} is currently blocked in " +
            $"WaitForInitializationGateAsync for uninitialized target (Doc='{target.DocumentId}', Shard='{target.ShardId}', Scope='{target.ScopeReplicaId}') " +
            $"while DocumentCommandType.Initialize for that same target was scheduled onto stripe {stripeIndex}. " +
            $"Initialize targets before dispatching commands or run InitializeAsync outside the target's stripe queue.";

        logger.LogCritical("{StripeInitGateDeadlock}", message);

        var deadlockException = new InvalidOperationException(message);
        Volatile.Read(ref activeInitGateAbortSignals[stripeIndex])?.TrySetResult(deadlockException);

        if (throwOnCrossStripeSynchronousWait)
        {
            throw deadlockException;
        }
    }

    private void HandleSameStripeInitializationGateDeadlock(
        in StripeExecutionFrame activeFrame,
        PooledDocumentCommand childCommand,
        IDocumentCommandTarget target)
    {
        var message =
            $"Stripe initialization gate deadlock detected on stripe {activeFrame.StripeIndex}: Active context {activeFrame.FormatSingleFrame()} " +
            $"attempted to synchronously await Command={childCommand.Type} on uninitialized target " +
            $"(Doc='{target.DocumentId}', Shard='{target.ShardId}', Scope='{target.ScopeReplicaId}', " +
            $"ExternallyInitializing={target.IsExternallyInitializing}, ExpectedOnStripe={target.IsInitializationExpectedOnStripe}) " +
            $"assigned to the same stripe {activeFrame.StripeIndex}.";

        logger.LogCritical("{SameStripeInitGateDeadlock}", message);

        if (throwOnCrossStripeSynchronousWait)
        {
            throw new InvalidOperationException(message);
        }
    }

    private static async Task WaitForInitializationGateOrAbortAsync(
        IDocumentCommandTarget target,
        Task<Exception> abortTask)
    {
        var gateValueTask = target.WaitForInitializationGateAsync();
        if (gateValueTask.IsCompletedSuccessfully)
        {
            return;
        }

        var gateTask = gateValueTask.AsTask();
        var completed = await Task.WhenAny(gateTask, abortTask).ConfigureAwait(false);
        if (ReferenceEquals(completed, abortTask))
        {
            throw await abortTask.ConfigureAwait(false);
        }

        await gateTask.ConfigureAwait(false);
    }

    private void HandleCrossStripeSynchronousWait(
        in StripeExecutionFrame parentFrame,
        int targetStripeIndex,
        PooledDocumentCommand childCommand,
        IDocumentCommandTarget childTarget)
    {
        var contextGuidance = parentFrame.IsInsideObserverCallback
            ? "outside the stripe worker and observer callback."
            : "outside the stripe worker.";
        var message =
            $"Cross-stripe synchronous wait forbidden: Active stripe {parentFrame.StripeIndex} executing " +
            $"Command={parentFrame.CommandType} (Doc='{parentFrame.TargetDocumentId}', Shard='{parentFrame.TargetShardId}', " +
            $"Scope='{parentFrame.ScopeReplicaId}', Depth={parentFrame.SpawnDepth}, Observer={parentFrame.IsInsideObserverCallback}) " +
            $"attempted to synchronously await Command={childCommand.Type} (Priority={childCommand.EffectivePriority}, " +
            $"Doc='{childTarget.DocumentId}', Shard='{childTarget.ShardId}', Scope='{childTarget.ScopeReplicaId}') " +
            $"assigned to stripe {targetStripeIndex}. Use IntentDeliveryMode.FireAndForget command scheduling or move the wait to detached background work {contextGuidance}";

        if (throwOnCrossStripeSynchronousWait)
        {
            throw new InvalidOperationException(message);
        }

        logger.LogWarning("{CrossStripeWaitWarning}", message);
    }

    private void HandleObserverSynchronousReentryWait(
        in StripeExecutionFrame observerFrame,
        int targetStripeIndex,
        PooledDocumentCommand childCommand,
        IDocumentCommandTarget childTarget)
    {
        var message =
            $"Synchronous pipeline re-entry from observer callback forbidden: Active observer context {observerFrame.FormatSingleFrame()} " +
            $"attempted to synchronously await acknowledged Command={childCommand.Type} (Priority={childCommand.EffectivePriority}, " +
            $"Doc='{childTarget.DocumentId}', Shard='{childTarget.ShardId}', Scope='{childTarget.ScopeReplicaId}') " +
            $"assigned to stripe {targetStripeIndex}. Use IntentDeliveryMode.FireAndForget or offload to detached background work instead of awaiting acknowledged commands inside observer callbacks.";

        if (throwOnCrossStripeSynchronousWait)
        {
            throw new InvalidOperationException(message);
        }

        logger.LogWarning("{ObserverReentryWaitWarning}", message);
    }

    private void HandleCrossStripeFlushBarrierWait(in StripeExecutionFrame activeFrame, string scopeReplicaId)
    {
        var message =
            $"Cross-stripe synchronous flush barrier forbidden: Active context {activeFrame.FormatSingleFrame()} " +
            $"attempted to block on FlushScopeAsync(scopeReplicaId='{scopeReplicaId}') across {StripeCount} worker stripes.";

        if (throwOnCrossStripeSynchronousWait)
        {
            throw new InvalidOperationException(message);
        }

        logger.LogWarning("{CrossStripeFlushWarning}", message);
    }

    private void PropagateAndValidateSpawnDepth(
        StripeExecutionFrame? activeFrame,
        int targetStripeIndex,
        PooledDocumentCommand command,
        IDocumentCommandTarget target)
    {
        if (activeFrame is not ({ StripeIndex: >= 0 } or { IsInsideObserverCallback: true }))
        {
            command.SpawnDepth = 0;
            command.ParentStripeIndex = -1;
            command.ParentWasInsideObserverCallback = false;
            command.CommandLineage = null;
            return;
        }

        var parentFrame = activeFrame.Value;
        var nextDepth = parentFrame.SpawnDepth + 1;
        command.RecordSpawnParent(parentFrame, nextDepth);

        if (nextDepth <= maxCommandSpawnDepth)
        {
            return;
        }

        var childFrame = new StripeExecutionFrame(
            StripeIndex: targetStripeIndex,
            SpawnDepth: nextDepth,
            CommandType: command.Type,
            TargetDocumentId: target.DocumentId,
            TargetShardId: target.ShardId,
            IsInsideObserverCallback: parentFrame.IsInsideObserverCallback,
            ScopeReplicaId: target.ScopeReplicaId,
            ParentLineage: command.GetEffectiveParentLineage());

        var lineageChain = childFrame.FormatLineageChain();
        var message =
            $"Maximum CRDT stripe command cascade spawn depth ({maxCommandSpawnDepth}) exceeded at depth {nextDepth}. " +
            $"Potential runaway command loop detected. Lineage: {lineageChain}";

        logger.LogCritical("{RunawayCommandCascadeDiagnostic}", message);

        if (throwOnMaxCommandSpawnDepthExceeded)
        {
            throw new InvalidOperationException(message);
        }
    }

    private void OnWatchdogTimerTick()
    {
        if (disposeCts.IsCancellationRequested)
        {
            return;
        }

        if (Interlocked.CompareExchange(ref watchdogInspectionRunning, 1, 0) != 0)
        {
            return;
        }

        try
        {
            InspectStalledStripes();
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "Stripe deadlock watchdog tick encountered a transient inspection error.");
        }
        finally
        {
            Volatile.Write(ref watchdogInspectionRunning, 0);
        }
    }

    private void InspectStalledStripes()
    {
        var totalQueued = GetTotalQueuedCount();
        var nowTicks = GetNonZeroTickCount64();
        var foundNewStall = false;

        for (int i = 0; i < StripeCount; i++)
        {
            var startTicks = Volatile.Read(ref activeCommandStartTicks[i]);
            if (startTicks <= 0)
            {
                Volatile.Write(ref lastReportedStallStartTicks[i], 0L);
                continue;
            }

            if (totalQueued <= 0)
            {
                continue;
            }

            var elapsedMs = nowTicks - startTicks;
            if (elapsedMs >= watchdogStallThresholdMs &&
                Volatile.Read(ref lastReportedStallStartTicks[i]) != startTicks)
            {
                Volatile.Write(ref lastReportedStallStartTicks[i], startTicks);
                foundNewStall = true;
            }
        }

        if (!foundNewStall)
        {
            return;
        }

        var dump = BuildStripeDiagnosticsDump(nowTicks);
        logger.LogCritical("{StripeDeadlockWatchdogDump}", dump);
    }

    private string BuildStripeDiagnosticsDump(long nowTicks)
    {
        var sb = new StringBuilder(1024);
        sb.Append("CRDT Command Stripe Pool Watchdog Dump (Stripes=")
          .Append(StripeCount)
          .Append(", Active=")
          .Append(Volatile.Read(ref activeCommandCount))
          .Append(", Queued=")
          .Append(GetTotalQueuedCount())
          .Append(", StallThresholdMs=")
          .Append(watchdogStallThresholdMs)
          .AppendLine("):");

        for (int i = 0; i < StripeCount; i++)
        {
            var queue = stripes[i];
            var startTicks = Volatile.Read(ref activeCommandStartTicks[i]);
            var activeCmd = Volatile.Read(ref activeStripeCommands[i]);

            sb.Append("  Stripe ")
              .Append(i)
              .Append(" [Queued=")
              .Append(queue.Count)
              .Append(" (H=")
              .Append(queue.HighCount)
              .Append(", N=")
              .Append(queue.NormalCount)
              .Append(", L=")
              .Append(queue.LowCount)
              .Append(")]: ");

            if (startTicks > 0 && activeCmd is not null)
            {
                var target = activeCmd.Target;
                var cmdType = activeCmd.Type;
                var priority = activeCmd.EffectivePriority;
                var docId = target?.DocumentId ?? activeCmd.DocumentId ?? string.Empty;
                var shardId = target?.ShardId ?? string.Empty;
                var scopeId = target?.ScopeReplicaId ?? string.Empty;
                var isInit = target?.IsInitialized ?? true;
                var spawnDepth = activeCmd.SpawnDepth;
                var parentLineage = activeCmd.GetEffectiveParentLineage();
                var elapsedMs = Math.Max(0L, nowTicks - startTicks);

                sb.Append("ACTIVE for ")
                  .Append(elapsedMs)
                  .Append("ms");

                if (elapsedMs >= watchdogStallThresholdMs)
                {
                    sb.Append(" [STALLED]");
                }

                sb.Append(" Cmd=")
                  .Append(cmdType)
                  .Append(", Priority=")
                  .Append(priority)
                  .Append(", Doc='")
                  .Append(docId)
                  .Append("', Shard='")
                  .Append(shardId)
                  .Append("', Scope='")
                  .Append(scopeId)
                  .Append("', TargetInitialized=")
                  .Append(isInit)
                  .Append(", SpawnDepth=")
                  .Append(spawnDepth);

                if (!string.IsNullOrEmpty(parentLineage))
                {
                    sb.Append(", ParentLineage=").Append(parentLineage);
                }

                sb.AppendLine();
            }
            else
            {
                sb.AppendLine("IDLE");
            }
        }

        return sb.ToString();
    }

    private void RecordCommandEnqueued(bool isOrchestratorCmd, string documentId)
    {
        if (isOrchestratorCmd)
        {
            telemetry.RecordOrchestratorCommandEnqueued();
        }
        else
        {
            telemetry.RecordDocumentCommandEnqueued(documentId);
        }
    }

    private void RecordCommandProcessed(bool isOrchestratorCmd, string documentId)
    {
        if (isOrchestratorCmd)
        {
            telemetry.RecordOrchestratorCommandProcessed();
        }
        else
        {
            telemetry.RecordDocumentCommandProcessed(documentId);
        }
    }

    private void RecordCommandFailure(bool isOrchestratorCmd, string documentId)
    {
        if (isOrchestratorCmd)
        {
            telemetry.RecordOrchestratorCommandFailure();
        }
        else
        {
            telemetry.RecordDocumentCommandFailure(documentId);
        }
    }

    private void EnqueueToPool(PooledDocumentCommand command)
    {
        if (Interlocked.Increment(ref poolCount) <= MaxPoolSize)
        {
            commandPool.Enqueue(command);
        }
        else
        {
            Interlocked.Decrement(ref poolCount);
        }
    }

    private async Task FlushStripeAsync(
        PriorityStripeQueue stripe,
        PooledDocumentCommand cmd,
        CancellationToken cancellationToken)
    {
        cmd.PrepareExecution();
        var written = false;
        try
        {
            if (stripe.TryWrite(cmd, bypassCapacity: true))
            {
                written = true;
            }
            else
            {
                await stripe.WriteAsync(cmd, bypassCapacity: true, cancellationToken).ConfigureAwait(false);
                written = true;
            }

            await cmd.ExecuteAsync().ConfigureAwait(false);
        }
        catch (InvalidOperationException) when (stripe.IsCompleted)
        {
            if (!written)
            {
                cmd.CancelBeforeEnqueue();
            }
        }
        catch
        {
            if (!written)
            {
                cmd.CancelBeforeEnqueue();
            }

            throw;
        }
        finally
        {
            ReturnCommand(cmd);
        }
    }

    private int ComputeStripeIndex(string? scopeReplicaId, string? shardId)
    {
        var hash = HashCode.Combine(
            StringComparer.Ordinal.GetHashCode(scopeReplicaId ?? string.Empty),
            StringComparer.Ordinal.GetHashCode(shardId ?? string.Empty));
        return (hash & 0x7FFFFFFF) % StripeCount;
    }

    private int GetTotalQueuedCount()
    {
        var total = 0;
        for (int i = 0; i < StripeCount; i++)
        {
            total += stripes[i].Count;
        }

        return total;
    }

    [StripeExecutionContext]
    private async Task ProcessStripeChannelAsync(int stripeIndex)
    {
        var stripe = stripes[stripeIndex];
        var consecutiveHighOrNormalCount = 0;

        try
        {
            while (!disposeCts.IsCancellationRequested)
            {
                while (stripe.TryDequeueNext(ref consecutiveHighOrNormalCount, out var cmd))
                {
                    var target = cmd.Target;
                    if (cmd.Type == DocumentCommandType.Initialize && target is not null)
                    {
                        DecrementPendingStripeInitialize(stripeIndex, target);
                    }

                    var documentId = target?.DocumentId ?? cmd.DocumentId ?? string.Empty;
                    var isOrchestratorCmd = IsOrchestratorCommand(cmd.Type);

                    Interlocked.Increment(ref activeCommandCount);
                    try
                    {
                        Volatile.Write(ref activeStripeCommands[stripeIndex], cmd);
                        Volatile.Write(ref activeCommandStartTicks[stripeIndex], GetNonZeroTickCount64());
                        try
                        {
                            cmd.CancellationToken.ThrowIfCancellationRequested();

                            if (target is not null)
                            {
                                var executionHolder = new ExecutionFrameHolder(new StripeExecutionFrame(
                                    StripeIndex: stripeIndex,
                                    SpawnDepth: cmd.SpawnDepth,
                                    CommandType: cmd.Type,
                                    TargetDocumentId: documentId,
                                    TargetShardId: target.ShardId,
                                    IsInsideObserverCallback: false,
                                    ScopeReplicaId: target.ScopeReplicaId,
                                    ParentLineage: cmd.GetEffectiveParentLineage()));
                                CurrentExecutionFrameLocal.Value = executionHolder;

                                try
                                {
                                    if (!target.IsInitialized && cmd.Type != DocumentCommandType.Initialize)
                                    {
                                        if (target.IsInitializationExpectedOnStripe || HasPendingStripeInitialize(stripeIndex, target))
                                        {
                                            var deadlockMsg =
                                                $"Stripe initialization gate deadlock detected on stripe {stripeIndex}: Command={cmd.Type} for uninitialized target " +
                                                $"(Doc='{documentId}', Shard='{target.ShardId}', Scope='{target.ScopeReplicaId}') blocked ahead of pending stripe initialization.";
                                            logger.LogCritical("{StripeInitGateQueueDeadlock}", deadlockMsg);
                                            throw new InvalidOperationException(deadlockMsg);
                                        }

                                        var abortTcs = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
                                        Volatile.Write(ref activeInitGateAbortSignals[stripeIndex], abortTcs);
                                        Volatile.Write(ref activeInitGateWaitTargets[stripeIndex], target);
                                        Interlocked.MemoryBarrier();

                                        try
                                        {
                                            if (target.IsInitializationExpectedOnStripe || HasPendingStripeInitialize(stripeIndex, target))
                                            {
                                                var deadlockMsg =
                                                    $"Stripe initialization gate deadlock detected on stripe {stripeIndex}: Command={cmd.Type} for uninitialized target " +
                                                    $"(Doc='{documentId}', Shard='{target.ShardId}', Scope='{target.ScopeReplicaId}') blocked ahead of pending stripe initialization.";
                                                logger.LogCritical("{StripeInitGateQueueDeadlock}", deadlockMsg);
                                                throw new InvalidOperationException(deadlockMsg);
                                            }

                                            await WaitForInitializationGateOrAbortAsync(target, abortTcs.Task).ConfigureAwait(false);
                                        }
                                        finally
                                        {
                                            Volatile.Write(ref activeInitGateWaitTargets[stripeIndex], null);
                                            Volatile.Write(ref activeInitGateAbortSignals[stripeIndex], null);
                                        }
                                    }

                                    await target.ExecuteCommandInternalAsync(cmd).ConfigureAwait(false);
                                }
                                finally
                                {
                                    executionHolder.MarkExited();
                                    CurrentExecutionFrameLocal.Value = null;
                                }
                            }
                        }
                        finally
                        {
                            Volatile.Write(ref activeCommandStartTicks[stripeIndex], 0L);
                            Volatile.Write(ref activeStripeCommands[stripeIndex], null);
                        }

                        RecordCommandProcessed(isOrchestratorCmd, documentId);

                        if (cmd.IsFireAndForget)
                        {
                            ReturnCommand(cmd);
                        }
                        else if (cmd.SetResult())
                        {
                            EnqueueToPool(cmd);
                        }
                    }
                    catch (OperationCanceledException)
                    {
                        if (cmd.IsFireAndForget)
                        {
                            ReturnCommand(cmd);
                        }
                        else if (cmd.SetException(new OperationCanceledException("CRDT command operation cancelled.")))
                        {
                            EnqueueToPool(cmd);
                        }
                    }
                    catch (Exception ex)
                    {
                        RecordCommandFailure(isOrchestratorCmd, documentId);
                        logger.LogError(ex, "Error executing command {CommandType} for document {DocumentId} on stripe {StripeIndex}.", cmd.Type, documentId, stripeIndex);
                        if (cmd.IsFireAndForget)
                        {
                            ReturnCommand(cmd);
                        }
                        else if (cmd.SetException(ex))
                        {
                            EnqueueToPool(cmd);
                        }
                    }
                    finally
                    {
                        Interlocked.Decrement(ref activeCommandCount);
                    }
                }

                if (!await stripe.WaitToReadAsync(disposeCts.Token).ConfigureAwait(false))
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        catch (Exception ex)
        {
            logger.LogCritical(ex, "CRDT command stripe {StripeIndex} failed.", stripeIndex);
        }
    }

    /// <summary>
    /// Represents a three-lane lock-free priority queue (<see cref="CrdtCommandPriority.High"/>, <see cref="CrdtCommandPriority.Normal"/>, <see cref="CrdtCommandPriority.Low"/>)
    /// for a single worker stripe with fairness quota enforcement and external-only bounded backpressure.
    /// </summary>
    private sealed class PriorityStripeQueue : IDisposable
    {
        private readonly ConcurrentQueue<PooledDocumentCommand> highLane = new();
        private readonly ConcurrentQueue<PooledDocumentCommand> normalLane = new();
        private readonly ConcurrentQueue<PooledDocumentCommand> lowLane = new();
        private readonly SemaphoreSlim? capacityLimiter;
        private readonly SemaphoreSlim itemSignal = new(0, int.MaxValue);
        private int queuedCount;
        private int signalState;
        private volatile bool isCompleted;

        public PriorityStripeQueue(int capacity)
        {
            if (capacity > 0)
            {
                capacityLimiter = new SemaphoreSlim(capacity, capacity);
            }
        }

        public int Count => Math.Max(0, Volatile.Read(ref queuedCount));

        public int HighCount => highLane.Count;

        public int NormalCount => normalLane.Count;

        public int LowCount => lowLane.Count;

        public bool IsCompleted => isCompleted;

        public bool TryWrite(PooledDocumentCommand command, bool bypassCapacity)
        {
            if (isCompleted)
            {
                return false;
            }

            var acquiredPermit = false;
            if (!bypassCapacity && capacityLimiter is not null)
            {
                if (!capacityLimiter.Wait(0))
                {
                    return false;
                }

                acquiredPermit = true;
            }

            if (isCompleted)
            {
                if (acquiredPermit)
                {
                    capacityLimiter!.Release();
                }

                return false;
            }

            command.AcquiredCapacityPermit = acquiredPermit;
            EnqueueToLane(command);
            return true;
        }

        public async ValueTask WriteAsync(PooledDocumentCommand command, bool bypassCapacity, CancellationToken cancellationToken)
        {
            if (isCompleted)
            {
                throw new InvalidOperationException("The command stripe queue has been completed.");
            }

            var acquiredPermit = false;
            if (!bypassCapacity && capacityLimiter is not null)
            {
                await capacityLimiter.WaitAsync(cancellationToken).ConfigureAwait(false);
                acquiredPermit = true;
            }

            if (isCompleted)
            {
                if (acquiredPermit)
                {
                    capacityLimiter!.Release();
                }

                throw new InvalidOperationException("The command stripe queue has been completed.");
            }

            command.AcquiredCapacityPermit = acquiredPermit;
            EnqueueToLane(command);
        }

        public bool TryDequeueNext(ref int consecutiveHighOrNormalCount, out PooledDocumentCommand command)
        {
            // When the low lane is empty, reset the fairness counter so prior bursts without a Low backlog
            // do not cause an early Low dequeue before 32 High/Normal commands have competed with Low commands.
            if (lowLane.IsEmpty)
            {
                consecutiveHighOrNormalCount = 0;
            }

            if (highLane.TryDequeue(out command!))
            {
                if (!lowLane.IsEmpty)
                {
                    consecutiveHighOrNormalCount++;
                }

                OnCommandDequeued(command);
                return true;
            }

            // Starvation prevention: after 32 consecutive High/Normal commands while Low commands are waiting,
            // service 1 Low command if waiting, EXCEPT when the next Low command is a FlushBarrier or Demote barrier.
            if (consecutiveHighOrNormalCount >= LowLaneFairnessQuota &&
                lowLane.TryPeek(out var peekedLow) &&
                peekedLow.Type != DocumentCommandType.FlushBarrier &&
                peekedLow.Type != DocumentCommandType.Demote &&
                lowLane.TryDequeue(out command!))
            {
                consecutiveHighOrNormalCount = 0;
                OnCommandDequeued(command);
                return true;
            }

            if (normalLane.TryDequeue(out command!))
            {
                if (!lowLane.IsEmpty)
                {
                    consecutiveHighOrNormalCount++;
                }

                OnCommandDequeued(command);
                return true;
            }

            if (lowLane.TryDequeue(out command!))
            {
                consecutiveHighOrNormalCount = 0;
                OnCommandDequeued(command);
                return true;
            }

            command = null!;
            return false;
        }

        public async ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                if (Volatile.Read(ref queuedCount) > 0)
                {
                    return true;
                }

                if (isCompleted)
                {
                    return false;
                }

                // Clear the signal state before checking queuedCount again so a producer that enqueues
                // after we observe queuedCount == 0 will transition signalState 0 -> 1 and release itemSignal.
                Interlocked.Exchange(ref signalState, 0);

                if (Volatile.Read(ref queuedCount) > 0)
                {
                    return true;
                }

                if (isCompleted)
                {
                    return false;
                }

                await itemSignal.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        public void Complete()
        {
            isCompleted = true;
            SignalReader();
        }

        public void Dispose()
        {
            capacityLimiter?.Dispose();
            itemSignal.Dispose();
        }

        private void EnqueueToLane(PooledDocumentCommand command)
        {
            switch (command.EffectivePriority)
            {
                case CrdtCommandPriority.High:
                    highLane.Enqueue(command);
                    break;
                case CrdtCommandPriority.Low:
                    lowLane.Enqueue(command);
                    break;
                default:
                    normalLane.Enqueue(command);
                    break;
            }

            Interlocked.Increment(ref queuedCount);
            SignalReader();
        }

        private void SignalReader()
        {
            if (Interlocked.CompareExchange(ref signalState, 1, 0) == 0)
            {
                try
                {
                    itemSignal.Release();
                }
                catch (ObjectDisposedException)
                {
                }
                catch (SemaphoreFullException)
                {
                }
            }
        }

        private void OnCommandDequeued(PooledDocumentCommand command)
        {
            Interlocked.Decrement(ref queuedCount);
            if (command.AcquiredCapacityPermit)
            {
                command.AcquiredCapacityPermit = false;
                capacityLimiter?.Release();
            }
        }
    }

    private sealed class ExecutionFrameHolder(StripeExecutionFrame frame)
    {
        private int exited;

        public StripeExecutionFrame Frame { get; } = frame;

        public bool IsExited => Volatile.Read(ref exited) != 0;

        public void MarkExited() => Volatile.Write(ref exited, 1);
    }
}