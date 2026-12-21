namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Represents a three-lane lock-free priority queue (<see cref="CrdtCommandPriority.High"/>, <see cref="CrdtCommandPriority.Normal"/>, <see cref="CrdtCommandPriority.Low"/>)
/// for a single worker stripe with fairness quota enforcement and external-only bounded backpressure.
/// </summary>
internal sealed class PriorityStripeQueue : IDisposable
{
    private const int LowLaneFairnessQuota = 32;

    private readonly ConcurrentQueue<PooledDocumentCommand> highLane = new();
    private readonly ConcurrentQueue<PooledDocumentCommand> normalLane = new();
    private readonly ConcurrentQueue<PooledDocumentCommand> lowLane = new();
    private readonly SemaphoreSlim? capacityLimiter;
    private readonly SemaphoreSlim itemSignal = new(0, int.MaxValue);
    private int queuedCount;
    private int signalState;
    private volatile bool isCompleted;

    /// <summary>
    /// Initializes a new instance of the <see cref="PriorityStripeQueue"/> class.
    /// </summary>
    /// <param name="capacity">The optional bounded capacity for external non-bypassed writes, or zero/negative for unbounded.</param>
    public PriorityStripeQueue(int capacity)
    {
        if (capacity > 0)
        {
            capacityLimiter = new SemaphoreSlim(capacity, capacity);
        }
    }

    /// <summary>
    /// Gets the total number of queued commands across all three priority lanes.
    /// </summary>
    public int Count => Math.Max(0, Volatile.Read(ref queuedCount));

    /// <summary>
    /// Gets the number of queued commands in the high-priority lane.
    /// </summary>
    public int HighCount => highLane.Count;

    /// <summary>
    /// Gets the number of queued commands in the normal-priority lane.
    /// </summary>
    public int NormalCount => normalLane.Count;

    /// <summary>
    /// Gets the number of queued commands in the low-priority lane.
    /// </summary>
    public int LowCount => lowLane.Count;

    /// <summary>
    /// Gets a value indicating whether the queue has been marked complete for writing.
    /// </summary>
    public bool IsCompleted => isCompleted;

    /// <summary>
    /// Attempts to enqueue a command synchronously without blocking on capacity permits.
    /// </summary>
    /// <param name="command">The command to enqueue.</param>
    /// <param name="bypassCapacity">Whether to bypass the bounded capacity semaphore.</param>
    /// <returns><see langword="true"/> if the command was enqueued; otherwise, <see langword="false"/>.</returns>
    public bool TryWrite(PooledDocumentCommand command, bool bypassCapacity)
    {
        ArgumentNullException.ThrowIfNull(command);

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

    /// <summary>
    /// Asynchronously waits for capacity (unless bypassed) and enqueues a command into its priority lane.
    /// </summary>
    /// <param name="command">The command to enqueue.</param>
    /// <param name="bypassCapacity">Whether to bypass the bounded capacity semaphore.</param>
    /// <param name="cancellationToken">A token to cancel waiting for capacity.</param>
    /// <returns>A value task representing the asynchronous write operation.</returns>
    public async ValueTask WriteAsync(PooledDocumentCommand command, bool bypassCapacity, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(command);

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

    /// <summary>
    /// Attempts to dequeue the next command according to priority ordering and low-lane fairness quotas.
    /// </summary>
    /// <param name="consecutiveHighOrNormalCount">Running count of consecutive high/normal dequeues while low-priority work is waiting.</param>
    /// <param name="command">When this method returns, contains the dequeued command if available.</param>
    /// <returns><see langword="true"/> if a command was dequeued; otherwise, <see langword="false"/>.</returns>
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

    /// <summary>
    /// Asynchronously waits until at least one command is available to read or the queue completes.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel waiting.</param>
    /// <returns><see langword="true"/> if items are available to read; <see langword="false"/> if the queue completed empty.</returns>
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

    /// <summary>
    /// Marks the queue complete so no further writes are accepted and wakes any waiting reader.
    /// </summary>
    public void Complete()
    {
        isCompleted = true;
        SignalReader();
    }

    /// <inheritdoc />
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