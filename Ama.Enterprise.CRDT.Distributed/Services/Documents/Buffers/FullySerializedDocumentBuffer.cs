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
/// In-memory document buffer that keeps the entire <see cref="CrdtDocument{TState}"/> serialized inside an in-place
/// reusable <see cref="ArrayPool{T}"/> byte buffer to minimize managed heap objects and eliminate checkpoint serialization overhead.
/// Supports optional O(1) LRU caching of the unpacked <see cref="CrdtDocument{TState}"/> for hot documents.
/// </summary>
/// <typeparam name="TState">The CRDT state model type.</typeparam>
public sealed class FullySerializedDocumentBuffer<TState> : ICrdtDocumentBuffer<TState>, ICrdtPackedBufferCacheable where TState : class, new()
{
    private readonly object bufferSyncRoot = new();
    private readonly ICrdtSerializer serializer;
    private readonly ICrdtPackedBufferLruCache? lruCache;
    private CrdtDocument<TState>? cachedDocument;
    private bool isByteBufferDirty;
    private byte[]? rentedDocumentBuffer;
    private int documentLength;
    private int lockDepth;
    private int pinCount;
    private long currentLruVersion;
    private long pendingEvictionVersion;
    private bool isDisposed;

    /// <inheritdoc />
    public CrdtDocumentResidencyMode Mode => CrdtDocumentResidencyMode.FullySerialized;

    /// <inheritdoc />
    public bool IsPinned => Volatile.Read(ref pinCount) > 0;

    /// <summary>
    /// Initializes a new instance of the <see cref="FullySerializedDocumentBuffer{TState}"/> class.
    /// </summary>
    /// <param name="initialDocument">The initial CRDT document to serialize into the pooled buffer.</param>
    /// <param name="serializer">The CRDT serializer.</param>
    /// <param name="lruCache">Optional LRU cache to keep hot unpacked documents in memory.</param>
    public FullySerializedDocumentBuffer(
        CrdtDocument<TState> initialDocument,
        ICrdtSerializer serializer,
        ICrdtPackedBufferLruCache? lruCache = null)
    {
        ArgumentNullException.ThrowIfNull(initialDocument.Data);
        ArgumentNullException.ThrowIfNull(initialDocument.Metadata);
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.lruCache = lruCache is { Capacity: > 0 } ? lruCache : null;

        var serialized = this.serializer.SerializeToBytes(initialDocument);
        CopyIntoPooledBuffer(serialized);
    }

    /// <inheritdoc />
    public void EnterLock()
    {
        Monitor.Enter(bufferSyncRoot);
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
            Monitor.Exit(bufferSyncRoot);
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
            ObjectDisposedException.ThrowIf(isDisposed, this);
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
    public TState GetData()
    {
        var fullDoc = UnpackFullDocument();
        return fullDoc.Data!;
    }

    /// <inheritdoc />
    public CrdtDocument<TState> UnpackFullDocument()
    {
        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

            CrdtDocument<TState> result;
            if (cachedDocument.HasValue)
            {
                result = cachedDocument.Value;
            }
            else
            {
                if (rentedDocumentBuffer == null || documentLength <= 0)
                {
                    throw new InvalidOperationException("The serialized document buffer is empty.");
                }

                var span = new ReadOnlySpan<byte>(rentedDocumentBuffer, 0, documentLength);
                result = serializer.DeserializeFromBytes<CrdtDocument<TState>>(span);

                if (lruCache != null)
                {
                    cachedDocument = result;
                    isByteBufferDirty = false;
                }
            }

            lruCache?.Touch(this);
            return result;
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public void StoreFullDocument(CrdtDocument<TState> document)
    {
        ArgumentNullException.ThrowIfNull(document.Data);
        ArgumentNullException.ThrowIfNull(document.Metadata);

        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

            if (lruCache != null)
            {
                cachedDocument = document;
                isByteBufferDirty = true;
                lruCache.Touch(this);
            }
            else
            {
                var serialized = serializer.SerializeToBytes(document);
                CopyIntoPooledBuffer(serialized);
            }
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public void StoreSerializedBytes(ReadOnlySpan<byte> serializedDocumentBytes)
    {
        if (serializedDocumentBytes.IsEmpty)
        {
            throw new ArgumentException("Serialized document bytes cannot be empty.", nameof(serializedDocumentBytes));
        }

        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            lruCache?.Remove(this);
            cachedDocument = null;
            isByteBufferDirty = false;
            Volatile.Write(ref currentLruVersion, 0);
            Interlocked.Exchange(ref pendingEvictionVersion, 0);
            CopyIntoPooledBuffer(serializedDocumentBytes);
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public byte[] GetSerializedBytes()
    {
        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

            if (cachedDocument.HasValue && (isByteBufferDirty || rentedDocumentBuffer == null || documentLength <= 0))
            {
                var serialized = serializer.SerializeToBytes(cachedDocument.Value);
                CopyIntoPooledBuffer(serialized);
                isByteBufferDirty = false;
            }

            if (rentedDocumentBuffer == null || documentLength <= 0)
            {
                return Array.Empty<byte>();
            }

            var copy = new byte[documentLength];
            Buffer.BlockCopy(rentedDocumentBuffer, 0, copy, 0, documentLength);
            return copy;
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public DocumentMemoryFootprintDto EstimateFootprint(
        ICrdtMemoryEstimator estimator,
        string documentId,
        string shardId,
        int debounceBufferCapacity,
        ShardVersionVectorMap shardDvv,
        IReadOnlyList<CrdtAotContext> aotContexts)
    {
        ArgumentNullException.ThrowIfNull(estimator);

        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

            if (cachedDocument.HasValue && Volatile.Read(ref pinCount) == 0)
            {
                var unpackedFootprint = estimator.EstimateDocumentFootprint(
                    cachedDocument.Value,
                    documentId,
                    shardId,
                    debounceBufferCapacity,
                    shardDvv,
                    aotContexts);

                if (rentedDocumentBuffer is { Length: > 0 })
                {
                    var bufferBytes = 24L + rentedDocumentBuffer.Length;
                    return unpackedFootprint with
                    {
                        WholeDocumentBytes = unpackedFootprint.WholeDocumentBytes + bufferBytes
                    };
                }

                return unpackedFootprint;
            }

            return estimator.EstimateFullySerializedDocumentFootprint(
                documentLength,
                documentId,
                shardId,
                debounceBufferCapacity,
                shardDvv,
                rentedDocumentBuffer?.Length ?? 0);
        }
        finally
        {
            ExitLock();
        }
    }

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
                EvictUnpackedCore();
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

        if (Monitor.TryEnter(bufferSyncRoot))
        {
            try
            {
                if (isDisposed || Volatile.Read(ref currentLruVersion) != expectedVersion)
                {
                    return;
                }

                if (pinCount > 0)
                {
                    SetPendingEvictionVersion(expectedVersion);
                    return;
                }

                Interlocked.Exchange(ref pendingEvictionVersion, 0);
                EvictUnpackedCore();
            }
            finally
            {
                Monitor.Exit(bufferSyncRoot);
            }

            return;
        }

        SetPendingEvictionVersion(expectedVersion);

        if (Monitor.TryEnter(bufferSyncRoot))
        {
            try
            {
                if (isDisposed || Volatile.Read(ref currentLruVersion) != expectedVersion)
                {
                    return;
                }

                if (pinCount > 0)
                {
                    SetPendingEvictionVersion(expectedVersion);
                    return;
                }

                Interlocked.Exchange(ref pendingEvictionVersion, 0);
                EvictUnpackedCore();
            }
            finally
            {
                Monitor.Exit(bufferSyncRoot);
            }
        }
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
            lruCache?.Remove(this);
            cachedDocument = null;
            isByteBufferDirty = false;
            Volatile.Write(ref currentLruVersion, 0);
            Interlocked.Exchange(ref pendingEvictionVersion, 0);
            bufferToReturn = rentedDocumentBuffer;
            rentedDocumentBuffer = null;
            documentLength = 0;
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
            EvictUnpackedCore();
        }
    }

    private void EvictUnpackedCore()
    {
        Volatile.Write(ref currentLruVersion, 0);

        if (isDisposed || !cachedDocument.HasValue)
        {
            return;
        }

        if (isByteBufferDirty || rentedDocumentBuffer == null || documentLength <= 0)
        {
            var serialized = serializer.SerializeToBytes(cachedDocument.Value);
            CopyIntoPooledBuffer(serialized);
            isByteBufferDirty = false;
        }

        cachedDocument = null;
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

    private void CopyIntoPooledBuffer(ReadOnlySpan<byte> source)
    {
        var requiredLength = source.Length;
        if (requiredLength == 0)
        {
            documentLength = 0;
            return;
        }

        if (rentedDocumentBuffer == null || rentedDocumentBuffer.Length < requiredLength)
        {
            var previousBuffer = rentedDocumentBuffer;
            rentedDocumentBuffer = ArrayPool<byte>.Shared.Rent(requiredLength);
            if (previousBuffer != null)
            {
                ArrayPool<byte>.Shared.Return(previousBuffer);
            }
        }

        source.CopyTo(rentedDocumentBuffer);
        documentLength = requiredLength;
    }
}