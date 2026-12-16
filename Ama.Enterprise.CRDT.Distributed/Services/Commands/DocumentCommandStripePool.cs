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
    private const int MaxPoolSize = 32_768;
    private const int LowLaneFairnessQuota = 32;

    private static readonly AsyncLocal<int> CurrentStripeIndexPlusOne = new();

    private static int CurrentStripeIndex => CurrentStripeIndexPlusOne.Value - 1;

    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ILogger<DocumentCommandStripePool> logger;
    private readonly PriorityStripeQueue[] stripes;
    private readonly Task[] processingTasks;
    private readonly ConcurrentQueue<PooledDocumentCommand> commandPool = new();
    private readonly CancellationTokenSource disposeCts = new();
    private readonly IDisposable documentTelemetryRegistration;
    private readonly IDisposable orchestratorTelemetryRegistration;
    private int poolCount;
    private int activeCommandCount;

    /// <inheritdoc />
    public int StripeCount { get; }

    /// <inheritdoc />
    public bool IsCurrentThreadStripeProcessor => CurrentStripeIndex >= 0;

    /// <inheritdoc />
    public int PendingCommandCount => GetTotalQueuedCount() + Volatile.Read(ref activeCommandCount);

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

        this.StripeCount = Math.Max(4, Environment.ProcessorCount * 2);
        this.stripes = new PriorityStripeQueue[this.StripeCount];
        this.processingTasks = new Task[this.StripeCount];

        var capacity = options.Value.ChannelCapacity;
        for (int i = 0; i < this.StripeCount; i++)
        {
            this.stripes[i] = new PriorityStripeQueue(capacity);
            var stripeIndex = i;
            this.processingTasks[i] = Task.Run(() => ProcessStripeChannelAsync(stripeIndex));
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
    public async ValueTask EnqueueAndWaitAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        var target = command.Target ?? throw new InvalidOperationException("Command Target must be assigned before enqueuing.");

        if (!target.IsInitialized && command.Type != DocumentCommandType.Initialize)
        {
            await target.WaitForInitializationGateAsync().ConfigureAwait(false);
        }

        var stripeIndex = ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
        var isOrchestratorCmd = IsOrchestratorCommand(command.Type);

        if (CurrentStripeIndex == stripeIndex)
        {
            var inlineDocId = target.DocumentId;
            RecordCommandEnqueued(isOrchestratorCmd, inlineDocId);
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

        cancellationToken.ThrowIfCancellationRequested();
        command.CancellationToken.ThrowIfCancellationRequested();

        command.PrepareExecution();
        var documentId = target.DocumentId;

        try
        {
            await stripes[stripeIndex].WriteAsync(command, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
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

        command.IsFireAndForget = true;
        command.CancellationToken = CancellationToken.None;

        var stripeIndex = ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
        if (stripes[stripeIndex].TryWrite(command))
        {
            RecordCommandEnqueued(IsOrchestratorCommand(command.Type), target.DocumentId);
            return true;
        }

        return false;
    }

    /// <inheritdoc />
    public async ValueTask EnqueueFireAndForgetAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        var target = command.Target ?? throw new InvalidOperationException("Command Target must be assigned before enqueuing.");

        var stripeIndex = ComputeStripeIndex(target.ScopeReplicaId, target.ShardId);
        var isOrchestratorCmd = IsOrchestratorCommand(command.Type);

        if (CurrentStripeIndex == stripeIndex && (target.IsInitialized || command.Type == DocumentCommandType.Initialize))
        {
            var inlineDocId = target.DocumentId;
            RecordCommandEnqueued(isOrchestratorCmd, inlineDocId);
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
                ReturnCommand(command);
            }

            return;
        }

        var documentId = target.DocumentId;
        command.IsFireAndForget = true;
        command.CancellationToken = CancellationToken.None;

        var stripe = stripes[stripeIndex];
        if (stripe.TryWrite(command))
        {
            RecordCommandEnqueued(isOrchestratorCmd, documentId);
            return;
        }

        await stripe.WriteAsync(command, cancellationToken).ConfigureAwait(false);
        RecordCommandEnqueued(isOrchestratorCmd, documentId);
    }

    /// <inheritdoc />
    public async Task FlushScopeAsync(string scopeReplicaId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scopeReplicaId);

        if (disposeCts.IsCancellationRequested)
        {
            return;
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
            or DocumentCommandType.TrimJournal;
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
            if (stripe.TryWrite(cmd))
            {
                written = true;
            }
            else
            {
                await stripe.WriteAsync(cmd, cancellationToken).ConfigureAwait(false);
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
                    var documentId = target?.DocumentId ?? cmd.DocumentId ?? string.Empty;
                    var isOrchestratorCmd = IsOrchestratorCommand(cmd.Type);

                    Interlocked.Increment(ref activeCommandCount);
                    try
                    {
                        cmd.CancellationToken.ThrowIfCancellationRequested();

                        if (target is not null)
                        {
                            if (!target.IsInitialized && cmd.Type != DocumentCommandType.Initialize)
                            {
                                await target.WaitForInitializationGateAsync().ConfigureAwait(false);
                            }

                            CurrentStripeIndexPlusOne.Value = stripeIndex + 1;
                            try
                            {
                                await target.ExecuteCommandInternalAsync(cmd).ConfigureAwait(false);
                            }
                            finally
                            {
                                CurrentStripeIndexPlusOne.Value = 0;
                            }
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
    /// for a single worker stripe with fairness quota enforcement and optional bounded backpressure.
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

        public bool IsCompleted => isCompleted;

        public bool TryWrite(PooledDocumentCommand command)
        {
            if (isCompleted)
            {
                return false;
            }

            if (capacityLimiter != null && !capacityLimiter.Wait(0))
            {
                return false;
            }

            EnqueueToLane(command);
            return true;
        }

        public async ValueTask WriteAsync(PooledDocumentCommand command, CancellationToken cancellationToken)
        {
            if (isCompleted)
            {
                throw new InvalidOperationException("The command stripe queue has been completed.");
            }

            if (capacityLimiter != null)
            {
                await capacityLimiter.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            if (isCompleted)
            {
                capacityLimiter?.Release();
                throw new InvalidOperationException("The command stripe queue has been completed.");
            }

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

                OnCommandDequeued();
                return true;
            }

            // Starvation prevention: after 32 consecutive High/Normal commands while Low commands are waiting,
            // service 1 Low command if waiting, EXCEPT when the next Low command is a FlushBarrier.
            if (consecutiveHighOrNormalCount >= LowLaneFairnessQuota &&
                lowLane.TryPeek(out var peekedLow) &&
                peekedLow.Type != DocumentCommandType.FlushBarrier &&
                lowLane.TryDequeue(out command!))
            {
                consecutiveHighOrNormalCount = 0;
                OnCommandDequeued();
                return true;
            }

            if (normalLane.TryDequeue(out command!))
            {
                if (!lowLane.IsEmpty)
                {
                    consecutiveHighOrNormalCount++;
                }

                OnCommandDequeued();
                return true;
            }

            if (lowLane.TryDequeue(out command!))
            {
                consecutiveHighOrNormalCount = 0;
                OnCommandDequeued();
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

        private void OnCommandDequeued()
        {
            Interlocked.Decrement(ref queuedCount);
            capacityLimiter?.Release();
        }
    }
}