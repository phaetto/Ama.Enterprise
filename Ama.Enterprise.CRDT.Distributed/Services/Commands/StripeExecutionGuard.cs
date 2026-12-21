namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.Logging;

/// <summary>
/// Manages <see cref="AsyncLocal{T}"/> stripe execution frames, observer callback scopes, nested command spawn-depth
/// lineage validation, and runtime deadlock guardrails across cross-stripe waits, flush barriers, and initialization gates.
/// </summary>
internal sealed class StripeExecutionGuard
{
    private static readonly AsyncLocal<ExecutionFrameHolder?> CurrentExecutionFrameLocal = new();
    private static readonly Action<object?, object?> RestoreObserverScopeDelegate = RestoreObserverScope;

    private readonly ILogger logger;
    private readonly ConcurrentDictionary<IDocumentCommandTarget, int>[] pendingStripeInitializes;
    private readonly IDocumentCommandTarget?[] activeInitGateWaitTargets;
    private readonly TaskCompletionSource<Exception>?[] activeInitGateAbortSignals;

    /// <summary>
    /// Initializes a new instance of the <see cref="StripeExecutionGuard"/> class.
    /// </summary>
    /// <param name="stripeCount">The total number of worker stripes in the pool.</param>
    /// <param name="throwOnCrossStripeSynchronousWait">Whether cross-stripe or observer synchronous waits throw fail-fast.</param>
    /// <param name="maxCommandSpawnDepth">The maximum nested command spawn depth before diagnostics trigger.</param>
    /// <param name="throwOnMaxCommandSpawnDepthExceeded">Whether exceeding <paramref name="maxCommandSpawnDepth"/> throws fail-fast.</param>
    /// <param name="logger">The logger instance.</param>
    public StripeExecutionGuard(
        int stripeCount,
        bool throwOnCrossStripeSynchronousWait,
        int maxCommandSpawnDepth,
        bool throwOnMaxCommandSpawnDepthExceeded,
        ILogger logger)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(stripeCount);
        ArgumentNullException.ThrowIfNull(logger);

        this.StripeCount = stripeCount;
        this.ThrowOnCrossStripeSynchronousWait = throwOnCrossStripeSynchronousWait;
        this.MaxCommandSpawnDepth = maxCommandSpawnDepth > 0
            ? maxCommandSpawnDepth
            : DocumentCommandStripePool.DefaultMaxCommandSpawnDepth;
        this.ThrowOnMaxCommandSpawnDepthExceeded = throwOnMaxCommandSpawnDepthExceeded;
        this.logger = logger;

        this.pendingStripeInitializes = new ConcurrentDictionary<IDocumentCommandTarget, int>[stripeCount];
        this.activeInitGateWaitTargets = new IDocumentCommandTarget?[stripeCount];
        this.activeInitGateAbortSignals = new TaskCompletionSource<Exception>?[stripeCount];

        for (int i = 0; i < stripeCount; i++)
        {
            this.pendingStripeInitializes[i] = new ConcurrentDictionary<IDocumentCommandTarget, int>(ReferenceEqualityComparer.Instance);
        }
    }

    /// <summary>
    /// Gets the number of worker stripes guarded by this instance.
    /// </summary>
    public int StripeCount { get; }

    /// <summary>
    /// Gets a value indicating whether cross-stripe and observer synchronous waits throw an immediate <see cref="InvalidOperationException"/>.
    /// </summary>
    public bool ThrowOnCrossStripeSynchronousWait { get; }

    /// <summary>
    /// Gets the maximum allowed nested command cascade depth.
    /// </summary>
    public int MaxCommandSpawnDepth { get; }

    /// <summary>
    /// Gets a value indicating whether exceeding <see cref="MaxCommandSpawnDepth"/> throws an immediate <see cref="InvalidOperationException"/>.
    /// </summary>
    public bool ThrowOnMaxCommandSpawnDepthExceeded { get; }

    /// <summary>
    /// Gets the active execution frame for the current asynchronous control flow, or <see langword="null"/> if outside any stripe or observer scope.
    /// </summary>
    public StripeExecutionFrame? CurrentExecutionFrame => GetActiveExecutionHolder()?.Frame;

    /// <summary>
    /// Gets the zero-based worker stripe index of the current asynchronous control flow, or <c>-1</c> if not executing on a stripe worker.
    /// </summary>
    public int CurrentStripeIndex => CurrentExecutionFrame is { StripeIndex: >= 0 } frame
        ? frame.StripeIndex
        : -1;

    /// <summary>
    /// Gets a value indicating whether the current asynchronous control flow is executing on a stripe worker.
    /// </summary>
    public bool IsCurrentThreadStripeProcessor => CurrentStripeIndex >= 0;

    /// <summary>
    /// Enters a tracked stripe or inline command execution frame scope that marks itself exited and restores any parent frame on disposal.
    /// </summary>
    /// <param name="frame">The execution frame metadata to install.</param>
    /// <returns>A disposable <see cref="ExecutionFrameScope"/> that restores the previous frame.</returns>
    public ExecutionFrameScope EnterExecutionScope(in StripeExecutionFrame frame)
    {
        var previousHolder = GetActiveExecutionHolder();
        var currentHolder = new ExecutionFrameHolder(frame);
        CurrentExecutionFrameLocal.Value = currentHolder;
        return new ExecutionFrameScope(previousHolder, currentHolder);
    }

    /// <summary>
    /// Enters a tracked observer callback execution scope that sets <see cref="StripeExecutionFrame.IsInsideObserverCallback"/> to <see langword="true"/>.
    /// </summary>
    /// <param name="sourceTarget">The optional command target emitting the observer notification when invoked outside a stripe worker.</param>
    /// <returns>A disposable <see cref="ObserverCallbackScope"/> that restores the prior execution frame upon disposal.</returns>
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

    /// <summary>
    /// Determines whether the specified command should bypass external bounded queue backpressure to prevent priority inversion or cross-stripe deadlocks.
    /// </summary>
    /// <param name="command">The command being enqueued.</param>
    /// <param name="activeFrame">The caller's active stripe or observer execution frame, if any.</param>
    /// <returns><see langword="true"/> if capacity limits must be bypassed; otherwise, <see langword="false"/>.</returns>
    public bool ShouldBypassCapacityLimiter(PooledDocumentCommand command, StripeExecutionFrame? activeFrame)
    {
        ArgumentNullException.ThrowIfNull(command);

        return activeFrame is { StripeIndex: >= 0 } or { IsInsideObserverCallback: true }
            || command.EffectivePriority == CrdtCommandPriority.High
            || command.Type == DocumentCommandType.NotifyTopologyChanged
            || command.Type == DocumentCommandType.Demote
            || command.Type == DocumentCommandType.FlushBarrier;
    }

    /// <summary>
    /// Validates that an acknowledged command wait does not violate cross-stripe or observer re-entry barriers.
    /// </summary>
    /// <param name="activeFrame">The caller's active execution frame, if any.</param>
    /// <param name="targetStripeIndex">The target worker stripe index.</param>
    /// <param name="command">The child command being awaited.</param>
    /// <param name="target">The command target.</param>
    public void ValidateSynchronousWait(
        StripeExecutionFrame? activeFrame,
        int targetStripeIndex,
        PooledDocumentCommand command,
        IDocumentCommandTarget target)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(target);

        if (activeFrame is { StripeIndex: >= 0 } activeStripeFrame && activeStripeFrame.StripeIndex != targetStripeIndex)
        {
            HandleCrossStripeSynchronousWait(activeStripeFrame, targetStripeIndex, command, target);
        }
        else if (activeFrame is { IsInsideObserverCallback: true } observerFrame)
        {
            HandleObserverSynchronousReentryWait(observerFrame, targetStripeIndex, command, target);
        }
    }

    /// <summary>
    /// Validates that a cross-stripe scope flush barrier is not invoked from inside an active stripe worker or observer callback.
    /// </summary>
    /// <param name="scopeReplicaId">The composite replica identifier of the scope being flushed.</param>
    public void ValidateFlushBarrier(string scopeReplicaId)
    {
        ArgumentNullException.ThrowIfNull(scopeReplicaId);

        var activeFrame = CurrentExecutionFrame;
        if (activeFrame is { StripeIndex: >= 0 } || activeFrame is { IsInsideObserverCallback: true })
        {
            HandleCrossStripeFlushBarrierWait(activeFrame.Value, scopeReplicaId);
        }
    }

    /// <summary>
    /// Propagates parent execution lineage onto a spawned command and enforces <see cref="MaxCommandSpawnDepth"/>.
    /// </summary>
    /// <param name="activeFrame">The caller's active execution frame, if any.</param>
    /// <param name="targetStripeIndex">The destination stripe index.</param>
    /// <param name="command">The command being scheduled.</param>
    /// <param name="target">The command target.</param>
    public void PropagateAndValidateSpawnDepth(
        StripeExecutionFrame? activeFrame,
        int targetStripeIndex,
        PooledDocumentCommand command,
        IDocumentCommandTarget target)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(target);

        if (activeFrame is not ({ StripeIndex: >= 0 } or { IsInsideObserverCallback: true }))
        {
            command.ClearSpawnLineage();
            return;
        }

        var parentFrame = activeFrame.Value;
        var nextDepth = parentFrame.SpawnDepth + 1;
        command.RecordSpawnParent(parentFrame, nextDepth);

        if (nextDepth <= MaxCommandSpawnDepth)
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
            $"Maximum CRDT stripe command cascade spawn depth ({MaxCommandSpawnDepth}) exceeded at depth {nextDepth}. " +
            $"Potential runaway command loop detected. Lineage: {lineageChain}";

        logger.LogCritical("{RunawayCommandCascadeDiagnostic}", message);

        if (ThrowOnMaxCommandSpawnDepthExceeded)
        {
            throw new InvalidOperationException(message);
        }
    }

    /// <summary>
    /// Validates that an inline same-stripe wait on an uninitialized target will not deadlock behind unscheduled or queued stripe initialization.
    /// </summary>
    /// <param name="sameStripeFrame">The active same-stripe execution frame.</param>
    /// <param name="command">The child command being executed inline.</param>
    /// <param name="target">The uninitialized target.</param>
    public void ValidateSameStripeInlineInitializationGate(
        in StripeExecutionFrame sameStripeFrame,
        PooledDocumentCommand command,
        IDocumentCommandTarget target)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(target);

        if (!target.IsExternallyInitializing ||
            target.IsInitializationExpectedOnStripe ||
            HasPendingStripeInitialize(sameStripeFrame.StripeIndex, target))
        {
            HandleSameStripeInitializationGateDeadlock(sameStripeFrame, command, target);
        }
    }

    /// <summary>
    /// Records an upcoming <see cref="DocumentCommandType.Initialize"/> command on the target stripe and aborts any wedged initialization gate wait for that target.
    /// </summary>
    /// <param name="stripeIndex">The target worker stripe index.</param>
    /// <param name="target">The command target being initialized.</param>
    public void RegisterPendingInitialize(int stripeIndex, IDocumentCommandTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);

        IncrementPendingStripeInitialize(stripeIndex, target);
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

    /// <summary>
    /// Removes a tracked pending <see cref="DocumentCommandType.Initialize"/> registration once dequeued or cancelled prior to enqueue.
    /// </summary>
    /// <param name="stripeIndex">The target worker stripe index.</param>
    /// <param name="target">The command target.</param>
    public void UnregisterPendingInitialize(int stripeIndex, IDocumentCommandTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        DecrementPendingStripeInitialize(stripeIndex, target);
    }

    /// <summary>
    /// Waits on an uninitialized target's initialization gate from a worker stripe while monitoring for same-stripe queue initialization deadlocks.
    /// </summary>
    /// <param name="stripeIndex">The current worker stripe index.</param>
    /// <param name="commandType">The command type waiting on initialization.</param>
    /// <param name="target">The uninitialized command target.</param>
    /// <param name="documentId">The resolved document identifier for diagnostics.</param>
    /// <returns>A task that completes when the initialization gate opens or faults if a same-stripe deadlock is detected.</returns>
    public async Task WaitForWorkerInitializationGateAsync(
        int stripeIndex,
        DocumentCommandType commandType,
        IDocumentCommandTarget target,
        string documentId)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(documentId);

        if (target.IsInitializationExpectedOnStripe || HasPendingStripeInitialize(stripeIndex, target))
        {
            var deadlockMsg =
                $"Stripe initialization gate deadlock detected on stripe {stripeIndex}: Command={commandType} for uninitialized target " +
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
                    $"Stripe initialization gate deadlock detected on stripe {stripeIndex}: Command={commandType} for uninitialized target " +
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

    private static ExecutionFrameHolder? GetActiveExecutionHolder()
    {
        var holder = CurrentExecutionFrameLocal.Value;
        return holder is { IsExited: false } ? holder : null;
    }

    private static void RestoreObserverScope(object? previousObj, object? currentObj)
    {
        if (currentObj is ExecutionFrameHolder currentHolder)
        {
            currentHolder.MarkExited();
        }

        CurrentExecutionFrameLocal.Value = previousObj as ExecutionFrameHolder;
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

        if (ThrowOnCrossStripeSynchronousWait)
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

        if (ThrowOnCrossStripeSynchronousWait)
        {
            throw new InvalidOperationException(message);
        }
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

        if (ThrowOnCrossStripeSynchronousWait)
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

        if (ThrowOnCrossStripeSynchronousWait)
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

        if (ThrowOnCrossStripeSynchronousWait)
        {
            throw new InvalidOperationException(message);
        }

        logger.LogWarning("{CrossStripeFlushWarning}", message);
    }

    internal readonly record struct ExecutionFrameScope : IDisposable, IEquatable<ExecutionFrameScope>
    {
        private readonly ExecutionFrameHolder? previousHolder;
        private readonly ExecutionFrameHolder? currentHolder;

        internal ExecutionFrameScope(ExecutionFrameHolder? previousHolder, ExecutionFrameHolder currentHolder)
        {
            this.previousHolder = previousHolder;
            this.currentHolder = currentHolder;
        }

        public void Dispose()
        {
            currentHolder?.MarkExited();
            CurrentExecutionFrameLocal.Value = previousHolder;
        }

        public bool Equals(ExecutionFrameScope other) =>
            ReferenceEquals(previousHolder, other.previousHolder) &&
            ReferenceEquals(currentHolder, other.currentHolder);

        public override int GetHashCode() =>
            HashCode.Combine(previousHolder, currentHolder);
    }

    internal sealed class ExecutionFrameHolder(StripeExecutionFrame frame)
    {
        private int exited;

        public StripeExecutionFrame Frame { get; } = frame;

        public bool IsExited => Volatile.Read(ref exited) != 0;

        public void MarkExited() => Volatile.Write(ref exited, 1);
    }
}