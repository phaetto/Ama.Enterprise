namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Buffers;
using System.Collections.Generic;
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
    private bool isDisposed;

    /// <inheritdoc />
    public CrdtDocumentResidencyMode Mode => CrdtDocumentResidencyMode.FullySerialized;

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
    public TState GetData()
    {
        var fullDoc = UnpackFullDocument();
        return fullDoc.Data!;
    }

    /// <inheritdoc />
    public CrdtDocument<TState> UnpackFullDocument()
    {
        CrdtDocument<TState> result;
        var shouldTouchLru = false;

        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);

            if (cachedDocument.HasValue)
            {
                result = cachedDocument.Value;
                shouldTouchLru = lruCache != null;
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

            if (lruCache != null)
            {
                cachedDocument = document;
                isByteBufferDirty = true;
                shouldTouchLru = true;
            }
            else
            {
                var serialized = serializer.SerializeToBytes(document);
                CopyIntoPooledBuffer(serialized);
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

        lock (bufferSyncRoot)
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            cachedDocument = null;
            isByteBufferDirty = false;
            CopyIntoPooledBuffer(serializedDocumentBytes);
        }

        lruCache?.Remove(this);
    }

    /// <inheritdoc />
    public byte[] GetSerializedBytes()
    {
        lock (bufferSyncRoot)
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

            if (cachedDocument.HasValue)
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
    }

    /// <inheritdoc />
    public void EvictUnpackedFromLruCache()
    {
        lock (bufferSyncRoot)
        {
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
            cachedDocument = null;
            isByteBufferDirty = false;
            bufferToReturn = rentedDocumentBuffer;
            rentedDocumentBuffer = null;
            documentLength = 0;
        }

        lruCache?.Remove(this);

        if (bufferToReturn != null)
        {
            ArrayPool<byte>.Shared.Return(bufferToReturn);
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