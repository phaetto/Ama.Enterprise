namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Threading;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Abstract base class for packed and serialized in-memory CRDT document buffers that manage
/// re-entrant locking, asynchronous mutation pinning, versioned deferred LRU cache eviction,
/// and reusable <see cref="ArrayPool{T}"/> byte buffer storage.
/// </summary>
/// <typeparam name="TState">The CRDT state model type.</typeparam>
public abstract class LruPooledDocumentBufferBase<TState> : ICrdtDocumentBuffer<TState>, ICrdtPackedBufferCacheable where TState : class, new()
{
    private readonly Lock bufferSyncRoot = new();
    private readonly ICrdtSerializer serializer;
    private readonly ICrdtPackedBufferLruCache? lruCache;
    private byte[]? rentedBuffer;
    private int bufferLength;
    private int lockDepth;
    private int pinCount;
    private long currentLruVersion;
    private long pendingEvictionVersion;
    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="LruPooledDocumentBufferBase{TState}"/> class.
    /// </summary>
    /// <param name="serializer">The CRDT serializer.</param>
    /// <param name="lruCache">Optional LRU cache used to keep hot unpacked state in memory.</param>
    protected LruPooledDocumentBufferBase(
        ICrdtSerializer serializer,
        ICrdtPackedBufferLruCache? lruCache = null)
    {
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.lruCache = lruCache is { Capacity: > 0 } ? lruCache : null;
    }

    /// <inheritdoc />
    public abstract CrdtDocumentResidencyMode Mode { get; }

    /// <inheritdoc />
    public bool IsPinned => Volatile.Read(ref pinCount) > 0;

    /// <summary>
    /// Gets the CRDT serializer used by this buffer.
    /// </summary>
    protected ICrdtSerializer Serializer => serializer;

    /// <summary>
    /// Gets the optional LRU cache managing hot unpacked state for this buffer, or <see langword="null"/> when disabled.
    /// </summary>
    protected ICrdtPackedBufferLruCache? LruCache => lruCache;

    /// <summary>
    /// Gets a value indicating whether this buffer has been disposed.
    /// </summary>
    protected bool IsDisposed => isDisposed;

    /// <summary>
    /// Gets the current active asynchronous mutation pin count.
    /// </summary>
    protected int PinCount => Volatile.Read(ref pinCount);

    /// <summary>
    /// Gets the underlying rented pooled byte buffer, or <see langword="null"/> if none is rented.
    /// </summary>
    protected byte[]? RentedBuffer => rentedBuffer;

    /// <summary>
    /// Gets the number of valid bytes currently stored inside <see cref="RentedBuffer"/>.
    /// </summary>
    protected int BufferLength => bufferLength;

    /// <inheritdoc />
    public void EnterLock()
    {
        bufferSyncRoot.Enter();
        lockDepth++;
    }

    /// <inheritdoc />
    public void ExitLock()
    {
        var checkPostExitEviction = false;
        try
        {
            if (--lockDepth == 0 && pinCount == 0)
            {
                DrainPendingEvictionUnderLock();
                checkPostExitEviction = true;
            }
        }
        finally
        {
            bufferSyncRoot.Exit();
        }

        if (checkPostExitEviction)
        {
            var postExitPending = Volatile.Read(ref pendingEvictionVersion);
            if (postExitPending > 0)
            {
                TryEvictFromLruCache(postExitPending);
            }
        }
    }

    /// <inheritdoc />
    public void Pin()
    {
        EnterLock();
        try
        {
            ThrowIfDisposed();
            Interlocked.Increment(ref pinCount);
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public void Unpin()
    {
        EnterLock();
        try
        {
            if (Interlocked.Decrement(ref pinCount) == 0 && lockDepth == 1)
            {
                DrainPendingEvictionUnderLock();
            }
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public abstract TState GetData();

    /// <inheritdoc />
    public abstract CrdtDocument<TState> UnpackFullDocument();

    /// <inheritdoc />
    public abstract void StoreFullDocument(CrdtDocument<TState> document);

    /// <inheritdoc />
    public abstract void StoreSerializedBytes(ReadOnlySpan<byte> serializedDocumentBytes);

    /// <inheritdoc />
    public abstract byte[] GetSerializedBytes();

    /// <inheritdoc />
    public abstract DocumentMemoryFootprintDto EstimateFootprint(
        ICrdtMemoryEstimator estimator,
        string documentId,
        string shardId,
        int debounceBufferCapacity,
        ShardVersionVectorMap shardDvv,
        IReadOnlyList<CrdtAotContext> aotContexts);

    /// <inheritdoc />
    public void OnLruVersionAssigned(long version)
    {
        Volatile.Write(ref currentLruVersion, version);
    }

    /// <inheritdoc />
    public void EvictUnpackedFromLruCache()
    {
        var version = Volatile.Read(ref currentLruVersion);
        if (version > 0)
        {
            TryEvictFromLruCache(version);
            return;
        }

        EnterLock();
        try
        {
            if (!isDisposed && pinCount == 0)
            {
                ExecuteEvictionUnderLock();
            }
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public void TryEvictFromLruCache(long expectedVersion)
    {
        if (expectedVersion <= 0 || Volatile.Read(ref currentLruVersion) != expectedVersion)
        {
            return;
        }

        if (TryEvictUnderNonBlockingLock(expectedVersion))
        {
            return;
        }

        SetPendingEvictionVersion(expectedVersion);

        TryEvictUnderNonBlockingLock(expectedVersion);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        byte[]? bufferToReturn;

        EnterLock();
        try
        {
            if (isDisposed)
            {
                return;
            }

            isDisposed = true;
            ResetLruTrackingUnderLock();
            ClearCachedStateOnDisposeUnderLock();
            bufferToReturn = rentedBuffer;
            rentedBuffer = null;
            bufferLength = 0;
        }
        finally
        {
            ExitLock();
        }

        if (bufferToReturn != null)
        {
            ArrayPool<byte>.Shared.Return(bufferToReturn);
        }
    }

    /// <summary>
    /// Throws an <see cref="ObjectDisposedException"/> if this buffer has been disposed.
    /// </summary>
    protected void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
    }

    /// <summary>
    /// Removes this buffer from the optional LRU cache and resets version tracking while holding the buffer lock.
    /// </summary>
    protected void ResetLruTrackingUnderLock()
    {
        lruCache?.Remove(this);
        Volatile.Write(ref currentLruVersion, 0);
        Interlocked.Exchange(ref pendingEvictionVersion, 0);
    }

    /// <summary>
    /// Copies <paramref name="source"/> into the reusable pooled byte buffer, growing it via <see cref="ArrayPool{T}.Shared"/> when required.
    /// </summary>
    /// <param name="source">The bytes to store.</param>
    protected void CopyIntoPooledBuffer(ReadOnlySpan<byte> source)
    {
        var requiredLength = source.Length;
        if (requiredLength == 0)
        {
            bufferLength = 0;
            return;
        }

        if (rentedBuffer == null || rentedBuffer.Length < requiredLength)
        {
            var previousBuffer = rentedBuffer;
            rentedBuffer = ArrayPool<byte>.Shared.Rent(requiredLength);
            if (previousBuffer != null)
            {
                ArrayPool<byte>.Shared.Return(previousBuffer);
            }
        }

        source.CopyTo(rentedBuffer);
        bufferLength = requiredLength;
    }

    /// <summary>
    /// Flushes dirty cached unpacked state back into the pooled byte buffer and clears the cached unpacked reference.
    /// Invoked while holding the buffer lock and after verifying the buffer is not disposed or pinned.
    /// </summary>
    protected abstract void EvictUnpackedCore();

    /// <summary>
    /// Clears subclass-specific cached unpacked references while holding the buffer lock during disposal.
    /// </summary>
    protected abstract void ClearCachedStateOnDisposeUnderLock();

    private bool TryEvictUnderNonBlockingLock(long expectedVersion)
    {
        if (!bufferSyncRoot.TryEnter())
        {
            return false;
        }

        try
        {
            if (isDisposed || Volatile.Read(ref currentLruVersion) != expectedVersion)
            {
                return true;
            }

            if (pinCount > 0)
            {
                SetPendingEvictionVersion(expectedVersion);
                return true;
            }

            Interlocked.Exchange(ref pendingEvictionVersion, 0);
            ExecuteEvictionUnderLock();
            return true;
        }
        finally
        {
            bufferSyncRoot.Exit();
        }
    }

    private void DrainPendingEvictionUnderLock()
    {
        var pending = Interlocked.Exchange(ref pendingEvictionVersion, 0);
        if (pending <= 0 || isDisposed)
        {
            return;
        }

        var currentVersion = Volatile.Read(ref currentLruVersion);
        if (currentVersion > 0 && currentVersion <= pending)
        {
            ExecuteEvictionUnderLock();
        }
    }

    private void ExecuteEvictionUnderLock()
    {
        Volatile.Write(ref currentLruVersion, 0);

        if (isDisposed)
        {
            return;
        }

        EvictUnpackedCore();
    }

    private void SetPendingEvictionVersion(long version)
    {
        while (true)
        {
            var current = Volatile.Read(ref pendingEvictionVersion);
            if (version <= current)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref pendingEvictionVersion, version, current) == current)
            {
                return;
            }
        }
    }
}