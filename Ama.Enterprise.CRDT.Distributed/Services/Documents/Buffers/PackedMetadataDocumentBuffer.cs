namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// In-memory document buffer that keeps <typeparamref name="TState"/> materialized on the heap for O(1) data reads
/// while packing <see cref="CrdtMetadata"/> into an in-place reusable <see cref="System.Buffers.ArrayPool{T}"/> byte buffer to minimize Gen-2 GC pressure.
/// Supports optional O(1) LRU caching of unpacked <see cref="CrdtMetadata"/> for hot documents.
/// </summary>
/// <typeparam name="TState">The CRDT state model type.</typeparam>
public sealed class PackedMetadataDocumentBuffer<TState> : LruPooledDocumentBufferBase<TState> where TState : class, new()
{
    private readonly ICrdtMetadataManager metadataManager;
    private TState data;
    private CrdtMetadata? cachedMetadata;
    private bool isMetadataByteBufferDirty;

    /// <inheritdoc />
    public override CrdtDocumentResidencyMode Mode => CrdtDocumentResidencyMode.PackedMetadata;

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
        : base(serializer, lruCache)
    {
        ArgumentNullException.ThrowIfNull(initialDocument.Data);
        ArgumentNullException.ThrowIfNull(initialDocument.Metadata);
        this.metadataManager = metadataManager ?? throw new ArgumentNullException(nameof(metadataManager));
        this.data = initialDocument.Data;
        PackAndCopyMetadata(initialDocument);
    }

    /// <inheritdoc />
    public override TState GetData()
    {
        EnterLock();
        try
        {
            ThrowIfDisposed();
            return data;
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public override CrdtDocument<TState> UnpackFullDocument()
    {
        EnterLock();
        try
        {
            ThrowIfDisposed();

            CrdtDocument<TState> result;
            if (cachedMetadata != null)
            {
                result = new CrdtDocument<TState>(data, cachedMetadata);
            }
            else
            {
                var metadataMemory = RentedBuffer != null && BufferLength > 0
                    ? new ReadOnlyMemory<byte>(RentedBuffer, 0, BufferLength)
                    : ReadOnlyMemory<byte>.Empty;

                var packed = new PackedCrdtDocument<TState>(data, metadataMemory);
                result = metadataManager.Unpack(packed);

                if (LruCache != null)
                {
                    cachedMetadata = result.Metadata;
                    isMetadataByteBufferDirty = false;
                }
            }

            LruCache?.Touch(this);
            return result;
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public override void StoreFullDocument(CrdtDocument<TState> document)
    {
        ArgumentNullException.ThrowIfNull(document.Data);
        ArgumentNullException.ThrowIfNull(document.Metadata);

        EnterLock();
        try
        {
            ThrowIfDisposed();
            data = document.Data;

            if (LruCache != null)
            {
                cachedMetadata = document.Metadata;
                isMetadataByteBufferDirty = true;
                LruCache.Touch(this);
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
    public override void StoreSerializedBytes(ReadOnlySpan<byte> serializedDocumentBytes)
    {
        if (serializedDocumentBytes.IsEmpty)
        {
            throw new ArgumentException("Serialized document bytes cannot be empty.", nameof(serializedDocumentBytes));
        }

        var fullDoc = Serializer.DeserializeFromBytes<CrdtDocument<TState>>(serializedDocumentBytes);
        ArgumentNullException.ThrowIfNull(fullDoc.Data);
        ArgumentNullException.ThrowIfNull(fullDoc.Metadata);

        EnterLock();
        try
        {
            ThrowIfDisposed();
            ResetLruTrackingUnderLock();
            data = fullDoc.Data;
            cachedMetadata = null;
            isMetadataByteBufferDirty = false;
            PackAndCopyMetadata(fullDoc);
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public override byte[] GetSerializedBytes()
    {
        EnterLock();
        try
        {
            ThrowIfDisposed();

            CrdtDocument<TState> fullDoc;
            if (cachedMetadata != null)
            {
                fullDoc = new CrdtDocument<TState>(data, cachedMetadata);
            }
            else
            {
                var metadataMemory = RentedBuffer != null && BufferLength > 0
                    ? new ReadOnlyMemory<byte>(RentedBuffer, 0, BufferLength)
                    : ReadOnlyMemory<byte>.Empty;

                var packed = new PackedCrdtDocument<TState>(data, metadataMemory);
                fullDoc = metadataManager.Unpack(packed);
            }

            return Serializer.SerializeToBytes(fullDoc);
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public override DocumentMemoryFootprintDto EstimateFootprint(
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
            ThrowIfDisposed();

            if (PinCount > 0)
            {
                var pinnedFootprint = estimator.EstimateFullySerializedDocumentFootprint(
                    BufferLength,
                    documentId,
                    shardId,
                    debounceBufferCapacity,
                    shardDvv,
                    RentedBuffer?.Length ?? 0);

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

                if (RentedBuffer is { Length: > 0 })
                {
                    var bufferBytes = 24L + RentedBuffer.Length;
                    return unpackedFootprint with
                    {
                        WholeDocumentBytes = unpackedFootprint.WholeDocumentBytes + bufferBytes
                    };
                }

                return unpackedFootprint;
            }

            return estimator.EstimatePackedMetadataDocumentFootprint(
                data,
                BufferLength,
                documentId,
                shardId,
                debounceBufferCapacity,
                shardDvv,
                aotContexts,
                RentedBuffer?.Length ?? 0);
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    protected override void EvictUnpackedCore()
    {
        if (cachedMetadata == null)
        {
            return;
        }

        if (isMetadataByteBufferDirty || RentedBuffer == null)
        {
            PackAndCopyMetadata(new CrdtDocument<TState>(data, cachedMetadata));
            isMetadataByteBufferDirty = false;
        }

        cachedMetadata = null;
    }

    /// <inheritdoc />
    protected override void ClearCachedStateOnDisposeUnderLock()
    {
        cachedMetadata = null;
        isMetadataByteBufferDirty = false;
    }

    private void PackAndCopyMetadata(CrdtDocument<TState> document)
    {
        var packed = metadataManager.Pack(document);
        CopyIntoPooledBuffer(packed.MetadataBytes.Span);
    }
}