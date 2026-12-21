namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;

/// <summary>
/// Represents the result of loading a CRDT document from primary or seed read-only storage across shard fallback paths.
/// </summary>
/// <typeparam name="TState">The CRDT document state type.</typeparam>
/// <param name="RawStoredBytes">The serialized document checkpoint bytes when loaded in raw binary form.</param>
/// <param name="LocalStoredDoc">The deserialized local CRDT document when loaded in structured form.</param>
/// <param name="OrphanedDoc">An optional orphaned CRDT document discovered in storage that requires merging.</param>
/// <param name="LoadedFromMigratedShard">Indicates whether the payload was recovered from a previous shard mapping.</param>
/// <param name="LoadedFromSeedStorage">Indicates whether the payload was hydrated from read-only seed storage.</param>
internal readonly record struct DocumentStorageLoadResultDto<TState>(
    byte[]? RawStoredBytes,
    CrdtDocument<TState>? LocalStoredDoc,
    CrdtDocument<TState>? OrphanedDoc,
    bool LoadedFromMigratedShard,
    bool LoadedFromSeedStorage) : IEquatable<DocumentStorageLoadResultDto<TState>>
    where TState : class, new()
{
    /// <summary>
    /// Gets a value indicating whether any serialized, structured, or orphaned document payload was found.
    /// </summary>
    public bool HasPayload =>
        RawStoredBytes is { Length: > 0 } ||
        LocalStoredDoc is not null ||
        OrphanedDoc is not null;

    /// <inheritdoc />
    public bool Equals(DocumentStorageLoadResultDto<TState> other)
    {
        if (LoadedFromMigratedShard != other.LoadedFromMigratedShard ||
            LoadedFromSeedStorage != other.LoadedFromSeedStorage)
        {
            return false;
        }

        var bytesEqual = ReferenceEquals(RawStoredBytes, other.RawStoredBytes) ||
                         (RawStoredBytes is not null &&
                          other.RawStoredBytes is not null &&
                          RawStoredBytes.AsSpan().SequenceEqual(other.RawStoredBytes));

        if (!bytesEqual)
        {
            return false;
        }

        return EqualityComparer<CrdtDocument<TState>?>.Default.Equals(LocalStoredDoc, other.LocalStoredDoc) &&
               EqualityComparer<CrdtDocument<TState>?>.Default.Equals(OrphanedDoc, other.OrphanedDoc);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        if (RawStoredBytes is not null)
        {
            hash.AddBytes(RawStoredBytes);
        }

        hash.Add(LocalStoredDoc);
        hash.Add(OrphanedDoc);
        hash.Add(LoadedFromMigratedShard);
        hash.Add(LoadedFromSeedStorage);
        return hash.ToHashCode();
    }
}