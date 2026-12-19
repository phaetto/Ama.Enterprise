namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.Options;

/// <summary>
/// An in-memory write-ahead buffer that stages <see cref="JournaledOperation"/> instances in a lock-free queue
/// with a host-scoped capacity semaphore for batched background flushing.
/// </summary>
public sealed class InMemoryWriteAheadBuffer : ICrdtWriteAheadBuffer
{
    private readonly WriteAheadQueueCore queueCore;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryWriteAheadBuffer"/> class.
    /// </summary>
    /// <param name="options">The distributed CRDT configuration options.</param>
    /// <param name="capacityLimiter">Optional host-scoped WAL capacity limiter; when omitted, an isolated semaphore is created for this buffer.</param>
    public InMemoryWriteAheadBuffer(
        IOptions<DistributedCrdtOptions> options,
        CrdtWalCapacityLimiter? capacityLimiter = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        this.queueCore = new WriteAheadQueueCore(options.Value.WalChannelCapacity, capacityLimiter);
    }

    /// <inheritdoc />
    public int PendingCount => this.queueCore.PendingCount;

    /// <inheritdoc />
    public void Enqueue(IReadOnlyList<JournaledOperation> operations)
    {
        this.queueCore.Enqueue(operations);
    }

    /// <inheritdoc />
    public ValueTask EnqueueAsync(IReadOnlyList<JournaledOperation> operations, CancellationToken cancellationToken = default)
    {
        return this.queueCore.EnqueueAsync(operations, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<JournaledOperation>> ReadNextBatchAsync(int maxBatchSize, TimeSpan maxWaitTime, CancellationToken cancellationToken = default)
    {
        return this.queueCore.ReadNextBatchAsync(maxBatchSize, maxWaitTime, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask AcknowledgeBatchAsync(IReadOnlyList<JournaledOperation> flushedOperations, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(flushedOperations);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask RecoverAsync(IDistributedCrdtStorage targetStorage, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(targetStorage);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public void Complete()
    {
        this.queueCore.Complete();
    }

    /// <inheritdoc />
    public void Dispose()
    {
        this.queueCore.Dispose();
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        this.Dispose();
        return ValueTask.CompletedTask;
    }
}