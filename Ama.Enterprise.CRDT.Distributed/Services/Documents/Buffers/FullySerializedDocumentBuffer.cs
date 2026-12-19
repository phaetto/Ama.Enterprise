namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// In-memory document buffer that keeps the entire <see cref="CrdtDocument{TState}"/> serialized inside an in-place
/// reusable <see cref="System.Buffers.ArrayPool{T}"/> byte buffer to minimize managed heap objects and eliminate checkpoint serialization overhead.
/// Supports optional O(1) LRU caching of the unpacked <see cref="CrdtDocument{TState}"/> for hot documents.
/// </summary>
/// <typeparam name="TState">The CRDT state model type.</typeparam>
public sealed class FullySerializedDocumentBuffer<TState> : LruPooledDocumentBufferBase<TState> where TState : class, new()
{
    private CrdtDocument<TState>? cachedDocument;
    private bool isByteBufferDirty;

    /// <inheritdoc />
    public override CrdtDocumentResidencyMode Mode => CrdtDocumentResidencyMode.FullySerialized;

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
        : base(serializer, lruCache)
    {
        ArgumentNullException.ThrowIfNull(initialDocument.Data);
        ArgumentNullException.ThrowIfNull(initialDocument.Metadata);

        var serialized = Serializer.SerializeToBytes(initialDocument);
        CopyIntoPooledBuffer(serialized);
    }

    /// <inheritdoc />
    public override TState GetData()
    {
        var fullDoc = UnpackFullDocument();
        return fullDoc.Data!;
    }

    /// <inheritdoc />
    public override CrdtDocument<TState> UnpackFullDocument()
    {
        EnterLock();
        try
        {
            ThrowIfDisposed();

            CrdtDocument<TState> result;
            if (cachedDocument.HasValue)
            {
                result = cachedDocument.Value;
            }
            else
            {
                if (RentedBuffer == null || BufferLength <= 0)
                {
                    throw new InvalidOperationException("The serialized document buffer is empty.");
                }

                var span = new ReadOnlySpan<byte>(RentedBuffer, 0, BufferLength);
                result = Serializer.DeserializeFromBytes<CrdtDocument<TState>>(span);

                if (LruCache != null)
                {
                    cachedDocument = result;
                    isByteBufferDirty = false;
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

            if (LruCache != null)
            {
                cachedDocument = document;
                isByteBufferDirty = true;
                LruCache.Touch(this);
            }
            else
            {
                var serialized = Serializer.SerializeToBytes(document);
                CopyIntoPooledBuffer(serialized);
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

        EnterLock();
        try
        {
            ThrowIfDisposed();
            ResetLruTrackingUnderLock();
            cachedDocument = null;
            isByteBufferDirty = false;
            CopyIntoPooledBuffer(serializedDocumentBytes);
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

            if (cachedDocument.HasValue && (isByteBufferDirty || RentedBuffer == null || BufferLength <= 0))
            {
                var serialized = Serializer.SerializeToBytes(cachedDocument.Value);
                CopyIntoPooledBuffer(serialized);
                isByteBufferDirty = false;
            }

            if (RentedBuffer == null || BufferLength <= 0)
            {
                return Array.Empty<byte>();
            }

            var copy = new byte[BufferLength];
            Buffer.BlockCopy(RentedBuffer, 0, copy, 0, BufferLength);
            return copy;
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

            if (cachedDocument.HasValue && PinCount == 0)
            {
                var unpackedFootprint = estimator.EstimateDocumentFootprint(
                    cachedDocument.Value,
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

            return estimator.EstimateFullySerializedDocumentFootprint(
                BufferLength,
                documentId,
                shardId,
                debounceBufferCapacity,
                shardDvv,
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
        if (!cachedDocument.HasValue)
        {
            return;
        }

        if (isByteBufferDirty || RentedBuffer == null || BufferLength <= 0)
        {
            var serialized = Serializer.SerializeToBytes(cachedDocument.Value);
            CopyIntoPooledBuffer(serialized);
            isByteBufferDirty = false;
        }

        cachedDocument = null;
    }

    /// <inheritdoc />
    protected override void ClearCachedStateOnDisposeUnderLock()
    {
        cachedDocument = null;
        isByteBufferDirty = false;
    }
}