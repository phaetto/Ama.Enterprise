namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System;
using System.Collections.Concurrent;
using System.Threading;

/// <summary>
/// Per-host singleton service managing bounded write-ahead log (WAL) capacity semaphores for a single DI container,
/// isolating independent hosts and parallel test nodes without sharing process-global static semaphores.
/// </summary>
public sealed class CrdtWalCapacityLimiter : IDisposable
{
    private readonly ConcurrentDictionary<int, SemaphoreSlim> capacitySemaphores = new();
    private int disposed;

    /// <summary>
    /// Gets or creates a host-scoped <see cref="SemaphoreSlim"/> for the specified WAL channel capacity.
    /// </summary>
    /// <param name="capacity">The positive maximum number of uncommitted operations permitted across buffers sharing this capacity tier.</param>
    /// <returns>The host-scoped <see cref="SemaphoreSlim"/>.</returns>
    public SemaphoreSlim GetSemaphore(int capacity)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        if (capacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "WAL capacity must be greater than zero.");
        }

        return this.capacitySemaphores.GetOrAdd(capacity, static cap => new SemaphoreSlim(cap, cap));
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        foreach (var kvp in this.capacitySemaphores)
        {
            kvp.Value.Dispose();
        }

        this.capacitySemaphores.Clear();
    }
}