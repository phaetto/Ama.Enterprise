namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Buffers;
using System.Collections.Generic;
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
    private bool isDisposed;

    /// <inheritdoc />
    public CrdtDocumentResidencyMode Mode => CrdtDocumentResidencyMode.PackedMetadata;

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
    public TState GetData()
    {
        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            return data;
        }
    }

    /// <inheritdoc />
    public CrdtDocument<TState> UnpackFullDocument()
    {
        CrdtDocument<TState> result;
        var shouldTouchLru = false;

        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

            if (cachedMetadata != null)
            {
                result = new CrdtDocument<TState>(data, cachedMetadata);
                shouldTouchLru = lruCache != null;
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
                    shouldTouchLru = true;
                }
            }
        }

        if (shouldTouchLru)
        {
            lruCache!.Touch(this);
        }

        return result;
    }

    /// <inheritdoc />
    public void StoreFullDocument(CrdtDocument<TState> document)
    {
        ArgumentNullException.ThrowIfNull(document.Data);
        ArgumentNullException.ThrowIfNull(document.Metadata);

        var shouldTouchLru = false;

        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            data = document.Data;

            if (lruCache != null)
            {
                cachedMetadata = document.Metadata;
                isMetadataByteBufferDirty = true;
                shouldTouchLru = true;
            }
            else
            {
                PackAndCopyMetadata(document);
            }
        }

        if (shouldTouchLru)
        {
            lruCache!.Touch(this);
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

        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            data = fullDoc.Data;
            cachedMetadata = null;
            isMetadataByteBufferDirty = false;
            PackAndCopyMetadata(fullDoc);
        }

        lruCache?.Remove(this);
    }

    /// <inheritdoc />
    public byte[] GetSerializedBytes()
    {
        CrdtDocument<TState> fullDoc;

        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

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
        }

        return serializer.SerializeToBytes(fullDoc);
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

        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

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
    }

    /// <inheritdoc />
    public void EvictUnpackedFromLruCache()
    {
        lock (bufferSyncRoot)
        {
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
    }

    /// <inheritdoc />
    public void Dispose()
    {
        byte[]? bufferToReturn;

        lock (bufferSyncRoot)
        {
            if (isDisposed)
            {
                return;
            }

            isDisposed = true;
            cachedMetadata = null;
            isMetadataByteBufferDirty = false;
            bufferToReturn = rentedMetadataBuffer;
            rentedMetadataBuffer = null;
            metadataLength = 0;
        }

        lruCache?.Remove(this);

        if (bufferToReturn != null)
        {
            ArrayPool<byte>.Shared.Return(bufferToReturn);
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