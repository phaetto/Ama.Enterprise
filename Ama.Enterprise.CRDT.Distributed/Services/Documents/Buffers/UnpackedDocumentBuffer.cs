namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Collections.Generic;
using System.Threading;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// In-memory document buffer that keeps the full <see cref="CrdtDocument{TState}"/> (both <typeparamref name="TState"/> and <see cref="CrdtMetadata"/>)
/// materialized on the managed heap for zero-serialization read and write hot paths.
/// </summary>
/// <typeparam name="TState">The CRDT state model type.</typeparam>
public sealed class UnpackedDocumentBuffer<TState> : ICrdtDocumentBuffer<TState> where TState : class, new()
{
    private readonly object bufferSyncRoot = new();
    private readonly ICrdtSerializer serializer;
    private CrdtDocument<TState> document;
    private int pinCount;
    private bool isDisposed;

    /// <inheritdoc />
    public CrdtDocumentResidencyMode Mode => CrdtDocumentResidencyMode.Unpacked;

    /// <inheritdoc />
    public bool IsPinned => Volatile.Read(ref pinCount) > 0;

    /// <summary>
    /// Initializes a new instance of the <see cref="UnpackedDocumentBuffer{TState}"/> class.
    /// </summary>
    /// <param name="initialDocument">The initial materialized CRDT document.</param>
    /// <param name="serializer">The CRDT serializer.</param>
    public UnpackedDocumentBuffer(CrdtDocument<TState> initialDocument, ICrdtSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(initialDocument.Data);
        ArgumentNullException.ThrowIfNull(initialDocument.Metadata);
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.document = initialDocument;
    }

    /// <inheritdoc />
    public void EnterLock()
    {
        Monitor.Enter(bufferSyncRoot);
    }

    /// <inheritdoc />
    public void ExitLock()
    {
        Monitor.Exit(bufferSyncRoot);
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
            Interlocked.Decrement(ref pinCount);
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
            return document.Data!;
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
            return document;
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
            this.document = document;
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

        var deserialized = serializer.DeserializeFromBytes<CrdtDocument<TState>>(serializedDocumentBytes);
        ArgumentNullException.ThrowIfNull(deserialized.Data);
        ArgumentNullException.ThrowIfNull(deserialized.Metadata);

        EnterLock();
        try
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            document = deserialized;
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
            return serializer.SerializeToBytes(document);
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
                return estimator.EstimateFullySerializedDocumentFootprint(
                    0,
                    documentId,
                    shardId,
                    debounceBufferCapacity,
                    shardDvv,
                    0);
            }

            return estimator.EstimateDocumentFootprint(
                document,
                documentId,
                shardId,
                debounceBufferCapacity,
                shardDvv,
                aotContexts);
        }
        finally
        {
            ExitLock();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        EnterLock();
        try
        {
            isDisposed = true;
        }
        finally
        {
            ExitLock();
        }
    }
}