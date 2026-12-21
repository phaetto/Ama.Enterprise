namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.Logging;

/// <summary>
/// Shared helper orchestrating 4-step composite-key, raw-document-key, migrated-shard, orphaned-document,
/// and read-only seed storage fallback lookups for <see cref="DistributedCrdtDocument{TState}"/> and <see cref="DocumentFactory{TState}"/>.
/// </summary>
/// <typeparam name="TState">The CRDT document state type.</typeparam>
internal static class DocumentStorageHydrator<TState> where TState : class, new()
{
    /// <summary>
    /// Formats the canonical storage document key for a document identifier and optional type alias.
    /// </summary>
    /// <param name="documentId">The raw document identifier.</param>
    /// <param name="typeAlias">The document type alias, if any.</param>
    /// <returns>The composite storage key, or <paramref name="documentId"/> for the system registry or untyped documents.</returns>
    public static string ResolveStorageDocumentKey(string documentId, string? typeAlias)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);

        if (string.Equals(documentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal) ||
            string.Equals(typeAlias, Constants.SystemRegistryDocumentId, StringComparison.Ordinal) ||
            string.IsNullOrWhiteSpace(typeAlias))
        {
            return documentId;
        }

        return CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
    }

    /// <summary>
    /// Loads a document from primary storage using composite/raw/any-shard fallbacks, falling back to
    /// <see cref="IDistributedCrdtStorage.SeedStorage"/> when the primary storage has no persisted payload.
    /// </summary>
    /// <param name="primaryStorage">The primary storage provider.</param>
    /// <param name="shardId">The current target shard identifier.</param>
    /// <param name="documentId">The raw document identifier.</param>
    /// <param name="typeAlias">The document type alias.</param>
    /// <param name="preferSerializedBytes">Indicates whether raw serialized checkpoint bytes should be queried prior to structured document loading.</param>
    /// <param name="logger">Optional logger for recording migrated-shard and seed hydration events.</param>
    /// <param name="cancellationToken">A token to cancel storage I/O.</param>
    /// <returns>A <see cref="DocumentStorageLoadResultDto{TState}"/> containing any discovered payload and provenance flags.</returns>
    public static async Task<DocumentStorageLoadResultDto<TState>> LoadWithSeedFallbackAsync(
        IDistributedCrdtStorage primaryStorage,
        string shardId,
        string documentId,
        string? typeAlias,
        bool preferSerializedBytes,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(primaryStorage);
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);

        var storageDocKey = ResolveStorageDocumentKey(documentId, typeAlias);
        var isMemoryStorage = primaryStorage.IsPureMemoryStorage();

        var loadedResult = await LoadFromReadOnlyStorageAsync(
            primaryStorage,
            shardId,
            documentId,
            typeAlias,
            storageDocKey,
            preferSerializedBytes,
            allowOrphanedLookup: !isMemoryStorage,
            logger,
            cancellationToken).ConfigureAwait(false);

        if (!loadedResult.HasPayload && primaryStorage.SeedStorage is not null)
        {
            var seedIsMemory = primaryStorage.SeedStorage is MemoryCrdtStorage;
            var seedResult = await LoadFromReadOnlyStorageAsync(
                primaryStorage.SeedStorage,
                shardId,
                documentId,
                typeAlias,
                storageDocKey,
                preferSerializedBytes,
                allowOrphanedLookup: !seedIsMemory,
                logger,
                cancellationToken).ConfigureAwait(false);

            if (seedResult.HasPayload)
            {
                logger?.LogInformation(
                    "Hydrated initial state for document {DocumentId} ({TypeAlias}) from read-only seed storage.",
                    documentId,
                    typeAlias);

                return seedResult with { LoadedFromSeedStorage = true };
            }
        }

        return loadedResult;
    }

    /// <summary>
    /// Loads a document from read-only storage using the 4-step composite/raw/any-shard lookup chain
    /// and returns its serialized byte payload without instantiating an active document container.
    /// </summary>
    /// <param name="sourceStorage">The read-only storage provider to query.</param>
    /// <param name="serializer">The CRDT serializer used if the storage provider only returns structured documents.</param>
    /// <param name="shardId">The target shard identifier.</param>
    /// <param name="documentId">The raw document identifier.</param>
    /// <param name="typeAlias">The document type alias.</param>
    /// <param name="cancellationToken">A token to cancel storage I/O.</param>
    /// <returns>The serialized document bytes, or an empty byte array if not found.</returns>
    public static async ValueTask<byte[]> TryLoadSerializedBytesAsync(
        IDistributedCrdtReadOnlyStorage sourceStorage,
        ICrdtSerializer serializer,
        string shardId,
        string documentId,
        string? typeAlias,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sourceStorage);
        ArgumentNullException.ThrowIfNull(serializer);

        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Array.Empty<byte>();
        }

        var storageDocKey = ResolveStorageDocumentKey(documentId, typeAlias);
        var result = await LoadFromReadOnlyStorageAsync(
            sourceStorage,
            shardId,
            documentId,
            typeAlias,
            storageDocKey,
            preferSerializedBytes: true,
            allowOrphanedLookup: false,
            logger: null,
            cancellationToken).ConfigureAwait(false);

        if (result.RawStoredBytes is { Length: > 0 })
        {
            return result.RawStoredBytes;
        }

        if (result.LocalStoredDoc is not null)
        {
            return serializer.SerializeToBytes(result.LocalStoredDoc.Value);
        }

        return Array.Empty<byte>();
    }

    /// <summary>
    /// Executes the 4-step composite-key, raw-key, and migrated-shard lookup chain against a specific read-only storage instance.
    /// </summary>
    internal static async Task<DocumentStorageLoadResultDto<TState>> LoadFromReadOnlyStorageAsync(
        IDistributedCrdtReadOnlyStorage sourceStorage,
        string shardId,
        string documentId,
        string? typeAlias,
        string storageDocKey,
        bool preferSerializedBytes,
        bool allowOrphanedLookup,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(sourceStorage);
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(storageDocKey);

        byte[]? rawStoredBytes = null;
        CrdtDocument<TState>? localStoredDoc = null;
        CrdtDocument<TState>? orphanedDoc = null;
        var loadedFromMigratedShard = false;
        var hasDistinctCompositeKey = !string.Equals(storageDocKey, documentId, StringComparison.Ordinal);

        if (preferSerializedBytes)
        {
            rawStoredBytes = await sourceStorage.LoadSerializedDocumentAsync(shardId, storageDocKey, cancellationToken).ConfigureAwait(false);
            if ((rawStoredBytes is null || rawStoredBytes.Length == 0) && hasDistinctCompositeKey)
            {
                rawStoredBytes = await sourceStorage.LoadSerializedDocumentAsync(shardId, documentId, cancellationToken).ConfigureAwait(false);
            }

            if (rawStoredBytes is null || rawStoredBytes.Length == 0)
            {
                rawStoredBytes = await sourceStorage.LoadSerializedDocumentFromAnyShardAsync(storageDocKey, cancellationToken).ConfigureAwait(false);
                if ((rawStoredBytes is null || rawStoredBytes.Length == 0) && hasDistinctCompositeKey)
                {
                    rawStoredBytes = await sourceStorage.LoadSerializedDocumentFromAnyShardAsync(documentId, cancellationToken).ConfigureAwait(false);
                }

                if (rawStoredBytes is { Length: > 0 })
                {
                    loadedFromMigratedShard = true;
                    logger?.LogInformation(
                        "Loaded serialized state for document {DocumentId} ({TypeAlias}) from a previous shard mapping into current shard {ShardId}.",
                        documentId,
                        typeAlias,
                        shardId);
                }
            }
        }

        if (rawStoredBytes is null || rawStoredBytes.Length == 0)
        {
            localStoredDoc = await sourceStorage.LoadDocumentAsync<TState>(shardId, storageDocKey, cancellationToken).ConfigureAwait(false);
            if (localStoredDoc is null && hasDistinctCompositeKey)
            {
                localStoredDoc = await sourceStorage.LoadDocumentAsync<TState>(shardId, documentId, cancellationToken).ConfigureAwait(false);
            }

            if (localStoredDoc is null)
            {
                localStoredDoc = await sourceStorage.LoadDocumentFromAnyShardAsync<TState>(storageDocKey, cancellationToken).ConfigureAwait(false);
                if (localStoredDoc is null && hasDistinctCompositeKey)
                {
                    localStoredDoc = await sourceStorage.LoadDocumentFromAnyShardAsync<TState>(documentId, cancellationToken).ConfigureAwait(false);
                }

                if (localStoredDoc is not null)
                {
                    loadedFromMigratedShard = true;
                    logger?.LogInformation(
                        "Loaded state for document {DocumentId} ({TypeAlias}) from a previous shard mapping into current shard {ShardId}.",
                        documentId,
                        typeAlias,
                        shardId);
                }
            }
        }

        if (allowOrphanedLookup)
        {
            orphanedDoc = await sourceStorage.LoadOrphanedDocumentAsync<TState>(shardId, storageDocKey, cancellationToken).ConfigureAwait(false);
            if (orphanedDoc is null && hasDistinctCompositeKey)
            {
                orphanedDoc = await sourceStorage.LoadOrphanedDocumentAsync<TState>(shardId, documentId, cancellationToken).ConfigureAwait(false);
            }
        }

        return new DocumentStorageLoadResultDto<TState>(
            rawStoredBytes,
            localStoredDoc,
            orphanedDoc,
            loadedFromMigratedShard,
            LoadedFromSeedStorage: false);
    }
}