namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Pluggable in-memory storage buffer for a single distributed CRDT document, abstracting whether the document
/// is kept fully materialized (<see cref="CrdtDocumentResidencyMode.Unpacked"/>), with packed metadata
/// (<see cref="CrdtDocumentResidencyMode.PackedMetadata"/>), or fully serialized (<see cref="CrdtDocumentResidencyMode.FullySerialized"/>).
/// </summary>
/// <typeparam name="TState">The POCO domain state type of the document.</typeparam>
/// <example>
/// <code>
/// buffer.EnterLock();
/// try
/// {
///     TState state = buffer.GetData();
/// }
/// finally
/// {
///     buffer.ExitLock();
/// }
/// </code>
/// </example>
public interface ICrdtDocumentBuffer<TState> : IDisposable where TState : class, new()
{
    /// <summary>
    /// Gets the active residency mode of this buffer.
    /// </summary>
    CrdtDocumentResidencyMode Mode { get; }

    /// <summary>
    /// Gets a value indicating whether the buffer's unpacked state is currently pinned across an asynchronous operation.
    /// </summary>
    bool IsPinned { get; }

    /// <summary>
    /// Acquires the re-entrant synchronization lock protecting this document buffer and any in-place unpacked mutations,
    /// deferring concurrent LRU cache evictions until the outermost lock scope exits.
    /// </summary>
    void EnterLock();

    /// <summary>
    /// Releases the synchronization lock acquired by <see cref="EnterLock"/> and executes any deferred LRU cache eviction
    /// once the outermost lock scope exits and the buffer is not pinned.
    /// </summary>
    void ExitLock();

    /// <summary>
    /// Pins the unpacked state of this buffer so background LRU cache evictions and opportunistic checkpoints
    /// do not serialize or clear the unpacked state while an asynchronous mutation is in progress.
    /// </summary>
    void Pin();

    /// <summary>
    /// Releases a pin previously acquired via <see cref="Pin"/> and flushes any deferred LRU eviction if no pins or outer locks remain.
    /// </summary>
    void Unpin();

    /// <summary>
    /// Reads the materialized domain data without unpacking CRDT metadata when supported by the residency mode.
    /// </summary>
    /// <returns>The domain state instance.</returns>
    TState GetData();

    /// <summary>
    /// Unpacks or deserializes the full <see cref="CrdtDocument{TState}"/> (data + metadata) for CRDT patch generation,
    /// patch application, state merging, or metadata compaction.
    /// </summary>
    /// <returns>The materialized <see cref="CrdtDocument{TState}"/>.</returns>
    CrdtDocument<TState> UnpackFullDocument();

    /// <summary>
    /// Stores an updated <see cref="CrdtDocument{TState}"/> back into the buffer, packing or serializing it in-place
    /// into pooled buffers according to <see cref="Mode"/>.
    /// </summary>
    /// <param name="document">The updated document.</param>
    void StoreFullDocument(CrdtDocument<TState> document);

    /// <summary>
    /// Hydrates the buffer directly from raw serialized <see cref="CrdtDocument{TState}"/> bytes loaded from storage or wire snapshots.
    /// </summary>
    /// <param name="serializedDocumentBytes">The serialized document payload.</param>
    void StoreSerializedBytes(ReadOnlySpan<byte> serializedDocumentBytes);

    /// <summary>
    /// Produces the serialized byte representation of the full <see cref="CrdtDocument{TState}"/> for checkpointing or snapshot transfer.
    /// </summary>
    /// <returns>A byte array containing the serialized <see cref="CrdtDocument{TState}"/>.</returns>
    byte[] GetSerializedBytes();

    /// <summary>
    /// Estimates the managed heap footprint of this buffer in its current in-memory form and its surrounding document wrapper structures
    /// without unpacking, deserializing, or altering LRU cache residency.
    /// </summary>
    /// <param name="estimator">The memory estimator service.</param>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="shardId">The shard identifier.</param>
    /// <param name="debounceBufferCapacity">The current capacity of the active-sync debounce buffer.</param>
    /// <param name="shardDvv">The local shard version vector map.</param>
    /// <param name="aotContexts">The registered AOT reflection contexts.</param>
    /// <returns>A <see cref="DocumentMemoryFootprintDto"/> detailing the memory usage.</returns>
    DocumentMemoryFootprintDto EstimateFootprint(
        ICrdtMemoryEstimator estimator,
        string documentId,
        string shardId,
        int debounceBufferCapacity,
        ShardVersionVectorMap shardDvv,
        IReadOnlyList<CrdtAotContext> aotContexts);
}