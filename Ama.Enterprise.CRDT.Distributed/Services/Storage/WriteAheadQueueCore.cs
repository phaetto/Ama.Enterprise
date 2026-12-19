namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;

/// <summary>
/// Shared capacity-bounded lock-free queue and asynchronous batch-signaling core used by
/// <see cref="InMemoryWriteAheadBuffer"/> and <see cref="DiskWriteAheadBuffer"/>.
/// </summary>
internal sealed class WriteAheadQueueCore : IDisposable
{
    private readonly ConcurrentQueue<JournaledOperation> queue = new();
    private readonly SemaphoreSlim capacitySemaphore;
    private readonly bool ownsCapacitySemaphore;
    private readonly Lock signalLock = new();
    private TaskCompletionSource<bool>? itemAvailableTcs;
    private int pendingCount;
    private volatile bool isCompleted;
    private int disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="WriteAheadQueueCore"/> class.
    /// </summary>
    /// <param name="capacity">The bounded queue capacity.</param>
    /// <param name="capacityLimiter">Optional host-scoped WAL capacity limiter; when omitted, an isolated semaphore is created.</param>
    public WriteAheadQueueCore(int capacity, CrdtWalCapacityLimiter? capacityLimiter = null)
    {
        var effectiveCapacity = capacity > 0 ? capacity : 10_000;
        if (capacityLimiter is not null)
        {
            this.capacitySemaphore = capacityLimiter.GetSemaphore(effectiveCapacity);
            this.ownsCapacitySemaphore = false;
        }
        else
        {
            this.capacitySemaphore = new SemaphoreSlim(effectiveCapacity, effectiveCapacity);
            this.ownsCapacitySemaphore = true;
        }
    }

    /// <summary>
    /// Gets the approximate number of un-drained operations currently waiting in the queue.
    /// </summary>
    public int PendingCount => Volatile.Read(ref this.pendingCount);

    /// <summary>
    /// Gets a value indicating whether this queue has been marked complete.
    /// </summary>
    public bool IsCompleted => this.isCompleted;

    /// <summary>
    /// Synchronously enqueues operations into the bounded queue and signals waiting readers.
    /// </summary>
    /// <param name="operations">The operations to enqueue.</param>
    public void Enqueue(IReadOnlyList<JournaledOperation> operations)
    {
        ArgumentNullException.ThrowIfNull(operations);
        if (operations.Count == 0 || this.isCompleted)
        {
            return;
        }

        for (int i = 0; i < operations.Count; i++)
        {
            if (this.isCompleted)
            {
                break;
            }

            this.capacitySemaphore.Wait();
            if (this.isCompleted)
            {
                this.capacitySemaphore.Release();
                break;
            }

            this.queue.Enqueue(operations[i]);
            if (Interlocked.Increment(ref this.pendingCount) == 1 || this.capacitySemaphore.CurrentCount == 0)
            {
                this.SignalItemAvailable();
            }
        }

        this.SignalItemAvailable();
    }

    /// <summary>
    /// Asynchronously enqueues operations into the bounded queue and signals waiting readers.
    /// </summary>
    /// <param name="operations">The operations to enqueue.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A value task representing the asynchronous enqueue operation.</returns>
    public async ValueTask EnqueueAsync(IReadOnlyList<JournaledOperation> operations, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(operations);
        if (operations.Count == 0 || this.isCompleted)
        {
            return;
        }

        for (int i = 0; i < operations.Count; i++)
        {
            if (this.isCompleted)
            {
                break;
            }

            await this.capacitySemaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
            if (this.isCompleted)
            {
                this.capacitySemaphore.Release();
                break;
            }

            this.queue.Enqueue(operations[i]);
            if (Interlocked.Increment(ref this.pendingCount) == 1 || this.capacitySemaphore.CurrentCount == 0)
            {
                this.SignalItemAvailable();
            }
        }

        this.SignalItemAvailable();
    }

    /// <summary>
    /// Reads the next batch of queued operations up to <paramref name="maxBatchSize"/>, waiting at most <paramref name="maxWaitTime"/>
    /// once at least one operation is available.
    /// </summary>
    /// <param name="maxBatchSize">The maximum number of operations to read.</param>
    /// <param name="maxWaitTime">The maximum duration to wait for the batch to fill after the first item arrives.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A read-only list of operations, or an empty list if the queue is completed and empty.</returns>
    public async ValueTask<IReadOnlyList<JournaledOperation>> ReadNextBatchAsync(
        int maxBatchSize,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default)
    {
        if (maxBatchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxBatchSize), "Max batch size must be greater than zero.");
        }

        if (!await this.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return Array.Empty<JournaledOperation>();
        }

        var batch = new List<JournaledOperation>(Math.Min(maxBatchSize, 64));
        this.DrainUpTo(batch, maxBatchSize);

        if (batch.Count >= maxBatchSize || maxWaitTime <= TimeSpan.Zero || this.isCompleted)
        {
            return batch;
        }

        var sw = Stopwatch.StartNew();
        while (batch.Count < maxBatchSize && !this.isCompleted)
        {
            var remaining = maxWaitTime - sw.Elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(remaining);

            try
            {
                if (!await this.WaitToReadAsync(timeoutCts.Token).ConfigureAwait(false))
                {
                    break;
                }

                this.DrainUpTo(batch, maxBatchSize);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                break;
            }
        }

        return batch;
    }

    /// <summary>
    /// Marks the queue as complete and wakes any waiting readers.
    /// </summary>
    public void Complete()
    {
        this.isCompleted = true;
        this.SignalItemAvailable();
    }

    /// <summary>
    /// Marks the queue complete, drains any remaining staged items, and releases their capacity permits.
    /// </summary>
    public void CompleteAndDrain()
    {
        this.Complete();

        int drained = 0;
        while (this.queue.TryDequeue(out _))
        {
            drained++;
        }

        if (drained > 0)
        {
            Interlocked.Add(ref this.pendingCount, -drained);
            try
            {
                this.capacitySemaphore.Release(drained);
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        this.CompleteAndDrain();

        if (this.ownsCapacitySemaphore)
        {
            this.capacitySemaphore.Dispose();
        }
    }

    private void DrainUpTo(List<JournaledOperation> batch, int maxBatchSize)
    {
        int dequeued = 0;
        while (batch.Count < maxBatchSize && this.queue.TryDequeue(out var item))
        {
            batch.Add(item);
            dequeued++;
        }

        if (dequeued > 0)
        {
            Interlocked.Add(ref this.pendingCount, -dequeued);
            this.capacitySemaphore.Release(dequeued);
        }
    }

    private ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken)
    {
        if (!this.queue.IsEmpty)
        {
            return new ValueTask<bool>(true);
        }

        if (this.isCompleted)
        {
            return new ValueTask<bool>(!this.queue.IsEmpty);
        }

        TaskCompletionSource<bool> tcs;
        lock (this.signalLock)
        {
            if (!this.queue.IsEmpty)
            {
                return new ValueTask<bool>(true);
            }

            if (this.isCompleted)
            {
                return new ValueTask<bool>(false);
            }

            this.itemAvailableTcs ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            tcs = this.itemAvailableTcs;
        }

        return this.WaitWithCancellationAsync(tcs, cancellationToken);
    }

    private async ValueTask<bool> WaitWithCancellationAsync(TaskCompletionSource<bool> tcs, CancellationToken cancellationToken)
    {
        await using var reg = cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false), tcs);
        await tcs.Task.ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        return !this.queue.IsEmpty;
    }

    private void SignalItemAvailable()
    {
        TaskCompletionSource<bool>? tcs = null;
        lock (this.signalLock)
        {
            if (this.itemAvailableTcs != null)
            {
                tcs = this.itemAvailableTcs;
                this.itemAvailableTcs = null;
            }
        }

        tcs?.TrySetResult(true);
    }
}