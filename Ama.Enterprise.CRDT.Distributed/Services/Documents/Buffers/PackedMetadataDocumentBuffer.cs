namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Threading;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// In-memory document buffer that keeps <typeparamref name="TState"/> materialized on the heap for O(1) data reads
/// while packing <see cref="CrdtMetadata"/> into an in-place reusable <see cref="ArrayPool{T}"/> byte buffer to minimize Gen-2 GC pressure.
/// Supports optional O(1) LRU caching of unpacked <see cref="CrdtMetadata"/> for hot documents.
/// </summary>
/// <typeparam name="TState">The CRDT state model type.</typeparam>
public sealed class PackedMetadataDocumentBuffer<TState> : ICrdtDocumentBuffer<TState>, ICrdtPackedBufferCacheable where TState : class, new()
{
    private readonly object bufferSyncRoot = new();
    private readonly ICrdtMetadataManager metadataManager;
    private readonly ICrdtSerializer serializer;
    private readonly ICrdtPackedBufferLruCache? lruCache;
    private TState data;
    private CrdtMetadata? cachedMetadata;
    private bool isMetadataByteBufferDirty;
    private byte[]? rentedMetadataBuffer;
    private int metadataLength;
    private int lockDepth;
    private int pinCount;
    private long currentLruVersion;
    private long pendingEvictionVersion;
    private bool isDisposed;

    /// <inheritdoc />
    public CrdtDocumentResidencyMode Mode => CrdtDocumentResidencyMode.PackedMetadata;

    /// <inheritdoc />
    public bool IsPinned => Volatile.Read(ref pinCount) > 0;

    /// <summary>
    /// Initializes a new instance of the <see cref="PackedMetadataDocumentBuffer{TState}"/> class.
    /// </summary>
    /// <param name="initialDocument">The initial CRDT document to pack.</param>
    /// <param name="metadataManager">The CRDT metadata manager used to pack and unpack metadata.</param>
    /// <param name="serializer">The CRDT serializer.</param>
    /// <param name="lruCache">Optional LRU cache to keep hot unpacked metadata in memory.</param>
    public PackedMetadataDocumentBuffer(
        CrdtDocument<TState> initialDocument,
        ICrdtMetadataManager metadataManager,
        ICrdtSerializer serializer,
        ICrdtPackedBufferLruCache? lruCache = null)
    {
        ArgumentNullException.ThrowIfNull(initialDocument.Data);
        ArgumentNullException.ThrowIfNull(initialDocument.Metadata);
        this.metadataManager = metadataManager ?? throw new ArgumentNullException(nameof(metadataManager));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.lruCache = lruCache is { Capacity: > 0 } ? lruCache : null;
        this.data = initialDocument.Data;
        PackAndCopyMetadata(initialDocument);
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
        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            return data;
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public CrdtDocument<TState> UnpackFullDocument()
    {
        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

            CrdtDocument<TState> result;
            if (cachedMetadata != null)
            {
                result = new CrdtDocument<TState>(data, cachedMetadata);
            }
            else
            {
                var metadataMemory = rentedMetadataBuffer != null && metadataLength > 0
                    ? new ReadOnlyMemory<byte>(rentedMetadataBuffer, 0, metadataLength)
                    : ReadOnlyMemory<byte>.Empty;

                var packed = new PackedCrdtDocument<TState>(data, metadataMemory);
                result = metadataManager.Unpack(packed);

                if (lruCache != null)
                {
                    cachedMetadata = result.Metadata;
                    isMetadataByteBufferDirty = false;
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
            data = document.Data;

            if (lruCache != null)
            {
                cachedMetadata = document.Metadata;
                isMetadataByteBufferDirty = true;
                lruCache.Touch(this);
            }
            else
            {
                PackAndCopyMetadata(document);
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

        var fullDoc = serializer.DeserializeFromBytes<CrdtDocument<TState>>(serializedDocumentBytes);
        ArgumentNullException.ThrowIfNull(fullDoc.Data);
        ArgumentNullException.ThrowIfNull(fullDoc.Metadata);

        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            lruCache?.Remove(this);
            data = fullDoc.Data;
            cachedMetadata = null;
            isMetadataByteBufferDirty = false;
            Volatile.Write(ref currentLruVersion, 0);
            Interlocked.Exchange(ref pendingEvictionVersion, 0);
            PackAndCopyMetadata(fullDoc);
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

            CrdtDocument<TState> fullDoc;
            if (cachedMetadata != null)
            {
                fullDoc = new CrdtDocument<TState>(data, cachedMetadata);
            }
            else
            {
                var metadataMemory = rentedMetadataBuffer != null && metadataLength > 0
                    ? new ReadOnlyMemory<byte>(rentedMetadataBuffer, 0, metadataLength)
                    : ReadOnlyMemory<byte>.Empty;

                var packed = new PackedCrdtDocument<TState>(data, metadataMemory);
                fullDoc = metadataManager.Unpack(packed);
            }

            return serializer.SerializeToBytes(fullDoc);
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

            if (Volatile.Read(ref pinCount) > 0)
            {
                var pinnedFootprint = estimator.EstimateFullySerializedDocumentFootprint(
                    metadataLength,
                    documentId,
                    shardId,
                    debounceBufferCapacity,
                    shardDvv,
                    rentedMetadataBuffer?.Length ?? 0);

                return pinnedFootprint with
                {
                    DataBytes = 0L,
                    MetadataBytes = pinnedFootprint.DataAndMetadataBytes
                };
            }

            if (cachedMetadata != null)
            {
                var doc = new CrdtDocument<TState>(data, cachedMetadata);
                var unpackedFootprint = estimator.EstimateDocumentFootprint(
                    doc,
                    documentId,
                    shardId,
                    debounceBufferCapacity,
                    shardDvv,
                    aotContexts);

                if (rentedMetadataBuffer is { Length: > 0 })
                {
                    var bufferBytes = 24L + rentedMetadataBuffer.Length;
                    return unpackedFootprint with
                    {
                        WholeDocumentBytes = unpackedFootprint.WholeDocumentBytes + bufferBytes
                    };
                }

                return unpackedFootprint;
            }

            return estimator.EstimatePackedMetadataDocumentFootprint(
                data,
                metadataLength,
                documentId,
                shardId,
                debounceBufferCapacity,
                shardDvv,
                aotContexts,
                rentedMetadataBuffer?.Length ?? 0);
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
            cachedMetadata = null;
            isMetadataByteBufferDirty = false;
            Volatile.Write(ref currentLruVersion, 0);
            Interlocked.Exchange(ref pendingEvictionVersion, 0);
            bufferToReturn = rentedMetadataBuffer;
            rentedMetadataBuffer = null;
            metadataLength = 0;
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

        if (isDisposed || cachedMetadata == null)
        {
            return;
        }

        if (isMetadataByteBufferDirty || rentedMetadataBuffer == null)
        {
            PackAndCopyMetadata(new CrdtDocument<TState>(data, cachedMetadata));
            isMetadataByteBufferDirty = false;
        }

        cachedMetadata = null;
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

    private void PackAndCopyMetadata(CrdtDocument<TState> document)
    {
        var packed = metadataManager.Pack(document);
        var span = packed.MetadataBytes.Span;
        var requiredLength = span.Length;

        if (requiredLength == 0)
        {
            metadataLength = 0;
            return;
        }

        if (rentedMetadataBuffer == null || rentedMetadataBuffer.Length < requiredLength)
        {
            var previousBuffer = rentedMetadataBuffer;
            rentedMetadataBuffer = ArrayPool<byte>.Shared.Rent(requiredLength);
            if (previousBuffer != null)
            {
                ArrayPool<byte>.Shared.Return(previousBuffer);
            }
        }

        span.CopyTo(rentedMetadataBuffer);
        metadataLength = requiredLength;
    }
}