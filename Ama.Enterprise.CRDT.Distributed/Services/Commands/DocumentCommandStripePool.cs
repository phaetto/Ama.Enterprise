namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System;
using System.Collections.Concurrent;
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

    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ILogger<DocumentCommandStripePool> logger;
    private readonly PriorityStripeQueue[] stripes;
    private readonly Task[] processingTasks;
    private readonly StripeExecutionGuard executionGuard;
    private readonly StripeWatchdogMonitor watchdogMonitor;
    private readonly ConcurrentQueue<PooledDocumentCommand> commandPool = new();
    private readonly CancellationTokenSource disposeCts = new();
    private readonly IDisposable documentTelemetryRegistration;
    private readonly IDisposable orchestratorTelemetryRegistration;
    private int poolCount;
    private int activeCommandCount;

    /// <inheritdoc />
    public int StripeCount { get; }

    /// <inheritdoc />
    public bool IsCurrentThreadStripeProcessor => executionGuard.IsCurrentThreadStripeProcessor;

    /// <inheritdoc />
    public StripeExecutionFrame? CurrentExecutionFrame => executionGuard.CurrentExecutionFrame;

    /// <inheritdoc />
    public int PendingCommandCount => GetTotalQueuedCount() + Volatile.Read(ref activeCommandCount);

    /// <summary>
    /// Gets a value indicating whether cross-stripe synchronous waits throw an immediate <see cref="InvalidOperationException"/>.
    /// </summary>
    public bool ThrowOnCrossStripeSynchronousWait => executionGuard.ThrowOnCrossStripeSynchronousWait;

    /// <summary>
    /// Gets the maximum allowed nested command cascade depth configured for this stripe pool.
    /// </summary>
    public int MaxCommandSpawnDepth => executionGuard.MaxCommandSpawnDepth;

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
        if (opts.CommandStripeCount.HasValue && opts.CommandStripeCount.Value <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "CommandStripeCount must be greater than zero.");
        }

        this.StripeCount = opts.CommandStripeCount ?? Math.Max(4, Environment.ProcessorCount * 2);
        this.stripes = new PriorityStripeQueue[this.StripeCount];
        this.processingTasks = new Task[this.StripeCount];
        this.executionGuard = new StripeExecutionGuard(
            this.StripeCount,
            opts.ThrowOnCrossStripeSynchronousWait,
            opts.MaxCommandSpawnDepth,
            opts.ThrowOnMaxCommandSpawnDepthExceeded,
            this.logger);

        var capacity = opts.ChannelCapacity;
        DetachedTaskRunner.RunWithSuppressedFlow(() =>
        {
            for (int i = 0; i < this.StripeCount; i++)
            {
                this.stripes[i] = new PriorityStripeQueue(capacity);
                var stripeIndex = i;
                this.processingTasks[i] = Task.Run(() => ProcessStripeChannelAsync(stripeIndex));
            }
        });

        this.watchdogMonitor = new StripeWatchdogMonitor(
            this.stripes,
            () => Volatile.Read(ref this.activeCommandCount),
            opts.EnableStripeWatchdog,
            opts.StripeWatchdogStallThresholdMilliseconds,
            this.logger);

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
        var currentStripe = executionGuard.CurrentStripeIndex;
        return currentStripe >= 0 && currentStripe == ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
    }

    /// <inheritdoc />
    public ObserverCallbackScope EnterObserverCallbackScope(IDocumentCommandTarget? sourceTarget = null)
    {
        return executionGuard.EnterObserverCallbackScope(sourceTarget);
    }

    /// <inheritdoc />
    public string CaptureStripeDiagnosticsDump()
    {
        return watchdogMonitor.CaptureDiagnosticsDump();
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
        var activeFrame = executionGuard.CurrentExecutionFrame;

        executionGuard.ValidateSynchronousWait(activeFrame, stripeIndex, command, target);
        executionGuard.PropagateAndValidateSpawnDepth(activeFrame, stripeIndex, command, target);

        var isOrchestratorCmd = IsOrchestratorCommand(command.Type);

        if (activeFrame is { StripeIndex: >= 0 } sameStripeFrame && sameStripeFrame.StripeIndex == stripeIndex)
        {
            if (!target.IsInitialized && command.Type != DocumentCommandType.Initialize)
            {
                executionGuard.ValidateSameStripeInlineInitializationGate(sameStripeFrame, command, target);
                await target.WaitForInitializationGateAsync().ConfigureAwait(false);
            }

            var inlineDocId = target.DocumentId;
            RecordCommandEnqueued(isOrchestratorCmd, inlineDocId);

            using var inlineScope = executionGuard.EnterExecutionScope(new StripeExecutionFrame(
                StripeIndex: stripeIndex,
                SpawnDepth: command.SpawnDepth,
                CommandType: command.Type,
                TargetDocumentId: inlineDocId,
                TargetShardId: target.ShardId,
                IsInsideObserverCallback: sameStripeFrame.IsInsideObserverCallback,
                ScopeReplicaId: target.ScopeReplicaId,
                ParentLineage: command.GetEffectiveParentLineage()));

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
            executionGuard.RegisterPendingInitialize(stripeIndex, target);
            trackedPendingInit = true;
        }

        command.PrepareExecution();
        var documentId = target.DocumentId;
        var bypassCapacity = executionGuard.ShouldBypassCapacityLimiter(command, activeFrame);

        try
        {
            await stripes[stripeIndex].WriteAsync(command, bypassCapacity, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            if (trackedPendingInit)
            {
                executionGuard.UnregisterPendingInitialize(stripeIndex, target);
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
        var activeFrame = executionGuard.CurrentExecutionFrame;

        executionGuard.PropagateAndValidateSpawnDepth(activeFrame, stripeIndex, command, target);

        var trackedPendingInit = false;
        if (command.Type == DocumentCommandType.Initialize)
        {
            executionGuard.RegisterPendingInitialize(stripeIndex, target);
            trackedPendingInit = true;
        }

        command.IsFireAndForget = true;
        command.CancellationToken = CancellationToken.None;

        var bypassCapacity = executionGuard.ShouldBypassCapacityLimiter(command, activeFrame);
        if (stripes[stripeIndex].TryWrite(command, bypassCapacity))
        {
            RecordCommandEnqueued(IsOrchestratorCommand(command.Type), target.DocumentId);
            return true;
        }

        if (trackedPendingInit)
        {
            executionGuard.UnregisterPendingInitialize(stripeIndex, target);
        }

        return false;
    }

    /// <inheritdoc />
    public async ValueTask EnqueueFireAndForgetAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        var target = command.Target ?? throw new InvalidOperationException("Command Target must be assigned before enqueuing.");

        var stripeIndex = ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
        var activeFrame = executionGuard.CurrentExecutionFrame;

        try
        {
            executionGuard.PropagateAndValidateSpawnDepth(activeFrame, stripeIndex, command, target);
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

            try
            {
                using var inlineScope = executionGuard.EnterExecutionScope(new StripeExecutionFrame(
                    StripeIndex: stripeIndex,
                    SpawnDepth: command.SpawnDepth,
                    CommandType: command.Type,
                    TargetDocumentId: inlineDocId,
                    TargetShardId: target.ShardId,
                    IsInsideObserverCallback: false,
                    ScopeReplicaId: target.ScopeReplicaId,
                    ParentLineage: command.GetEffectiveParentLineage()));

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
            }
            finally
            {
                ReturnCommand(command);
            }

            return;
        }

        var trackedPendingInit = false;
        if (command.Type == DocumentCommandType.Initialize)
        {
            try
            {
                executionGuard.RegisterPendingInitialize(stripeIndex, target);
                trackedPendingInit = true;
            }
            catch
            {
                ReturnCommand(command);
                throw;
            }
        }

        var documentId = target.DocumentId;
        command.IsFireAndForget = true;
        command.CancellationToken = CancellationToken.None;

        var bypassCapacity = executionGuard.ShouldBypassCapacityLimiter(command, activeFrame);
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
                executionGuard.UnregisterPendingInitialize(stripeIndex, target);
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

        executionGuard.ValidateFlushBarrier(scopeReplicaId);

        var currentStripe = executionGuard.CurrentStripeIndex;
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
        watchdogMonitor.Dispose();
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
        const uint fnvOffsetBasis = 2166136261u;
        const uint fnvPrime = 16777619u;

        uint hash = fnvOffsetBasis;

        if (!string.IsNullOrEmpty(scopeReplicaId))
        {
            for (int i = 0; i < scopeReplicaId.Length; i++)
            {
                char c = scopeReplicaId[i];
                hash ^= (byte)c;
                hash *= fnvPrime;
                hash ^= (byte)(c >> 8);
                hash *= fnvPrime;
            }
        }

        hash ^= 0xFFu;
        hash *= fnvPrime;

        if (!string.IsNullOrEmpty(shardId))
        {
            for (int i = 0; i < shardId.Length; i++)
            {
                char c = shardId[i];
                hash ^= (byte)c;
                hash *= fnvPrime;
                hash ^= (byte)(c >> 8);
                hash *= fnvPrime;
            }
        }

        hash ^= hash >> 15;
        hash *= 0x85EBCA77u;
        hash ^= hash >> 13;
        hash *= 0xC2B2AE3Du;
        hash ^= hash >> 16;

        return (int)(hash % (uint)StripeCount);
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
                        executionGuard.UnregisterPendingInitialize(stripeIndex, target);
                    }

                    var documentId = target?.DocumentId ?? cmd.DocumentId ?? string.Empty;
                    var isOrchestratorCmd = IsOrchestratorCommand(cmd.Type);

                    Interlocked.Increment(ref activeCommandCount);
                    try
                    {
                        watchdogMonitor.RecordCommandStarted(stripeIndex, cmd);
                        try
                        {
                            cmd.CancellationToken.ThrowIfCancellationRequested();

                            if (target is not null)
                            {
                                using var executionScope = executionGuard.EnterExecutionScope(new StripeExecutionFrame(
                                    StripeIndex: stripeIndex,
                                    SpawnDepth: cmd.SpawnDepth,
                                    CommandType: cmd.Type,
                                    TargetDocumentId: documentId,
                                    TargetShardId: target.ShardId,
                                    IsInsideObserverCallback: false,
                                    ScopeReplicaId: target.ScopeReplicaId,
                                    ParentLineage: cmd.GetEffectiveParentLineage()));

                                if (!target.IsInitialized && cmd.Type != DocumentCommandType.Initialize)
                                {
                                    await executionGuard.WaitForWorkerInitializationGateAsync(
                                        stripeIndex,
                                        cmd.Type,
                                        target,
                                        documentId).ConfigureAwait(false);
                                }

                                await target.ExecuteCommandInternalAsync(cmd).ConfigureAwait(false);
                            }
                        }
                        finally
                        {
                            watchdogMonitor.RecordCommandCompleted(stripeIndex);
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
}