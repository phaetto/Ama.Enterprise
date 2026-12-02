namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Data structure representing the estimated in-memory footprint of a distributed CRDT document in its current residency form without serializing or unpacking.
/// </summary>
/// <param name="DataBytes">The estimated in-memory size in bytes of the CRDT document's user data graph (or serialized payload bytes when fully serialized).</param>
/// <param name="MetadataBytes">The estimated in-memory size in bytes of the CRDT document's causal metadata in its current unpacked or packed form.</param>
/// <param name="DataAndMetadataBytes">The estimated combined in-memory size in bytes of the CRDT document data and metadata in their current form.</param>
/// <param name="WholeDocumentBytes">The estimated in-memory size in bytes of the entire document manager instance, including pooled buffers, channels, pools, and telemetry.</param>
/// <param name="ShardVersionVectorBytes">The estimated in-memory size in bytes of the shard version vector map associated with this document's shard.</param>
public readonly record struct DocumentMemoryFootprintDto(
    long DataBytes,
    long MetadataBytes,
    long DataAndMetadataBytes,
    long WholeDocumentBytes,
    long ShardVersionVectorBytes) : IEquatable<DocumentMemoryFootprintDto>;