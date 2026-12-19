namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Represents metadata about an active or tombstoned distributed CRDT document.
/// </summary>
public sealed record CrdtRegistryEntry : IEquatable<CrdtRegistryEntry>, IExtensibleDistributedPayload
{
    /// <summary>
    /// Gets the unique identifier of the target document.
    /// </summary>
    public string DocumentId { get; }

    /// <summary>
    /// Gets the type alias representing the model state to be dynamically instantiated.
    /// </summary>
    public string TypeAlias { get; }

    /// <summary>
    /// Gets a value indicating whether this document has been explicitly deleted/tombstoned by the cluster.
    /// </summary>
    public bool IsDeleted { get; init; }

    /// <summary>
    /// Formats a composite registry key combining the type alias and document identifier.
    /// </summary>
    /// <param name="typeAlias">The document type alias.</param>
    /// <param name="documentId">The document identifier.</param>
    /// <returns>The composite key string.</returns>
    public static string GetRegistryKey(string? typeAlias, string documentId)
    {
        return CompositeDocumentKey.Format(typeAlias, documentId);
    }

    /// <summary>
    /// Finds a matching <see cref="CrdtRegistryEntry"/> in the specified registry dictionary using composite-key,
    /// legacy raw-key, and fallback value-scan resolution.
    /// </summary>
    /// <param name="registryMap">The system registry documents dictionary.</param>
    /// <param name="documentId">The document identifier (or composite key) to search for.</param>
    /// <param name="typeAlias">Optional document type alias to narrow the lookup.</param>
    /// <param name="entry">When this method returns, contains the matching entry if found; otherwise, <see langword="null"/>.</param>
    /// <returns><see langword="true"/> if a matching entry was found; otherwise, <see langword="false"/>.</returns>
    public static bool TryFindEntry(
        IDictionary<string, CrdtRegistryEntry> registryMap,
        string documentId,
        string? typeAlias,
        out CrdtRegistryEntry? entry)
    {
        ArgumentNullException.ThrowIfNull(registryMap);
        if (string.IsNullOrWhiteSpace(documentId))
        {
            entry = null;
            return false;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = GetRegistryKey(typeAlias, documentId);
            if (registryMap.TryGetValue(compositeKey, out entry))
            {
                return true;
            }

            if (registryMap.TryGetValue(documentId, out var legacyEntry) &&
                string.Equals(legacyEntry.TypeAlias, typeAlias, StringComparison.Ordinal))
            {
                entry = legacyEntry;
                return true;
            }

            foreach (var candidate in registryMap.Values)
            {
                if (string.Equals(candidate.DocumentId, documentId, StringComparison.Ordinal) &&
                    string.Equals(candidate.TypeAlias, typeAlias, StringComparison.Ordinal))
                {
                    entry = candidate;
                    return true;
                }
            }

            entry = null;
            return false;
        }

        if (registryMap.TryGetValue(documentId, out entry))
        {
            return true;
        }

        CrdtRegistryEntry? deletedMatch = null;
        foreach (var candidate in registryMap.Values)
        {
            if (string.Equals(candidate.DocumentId, documentId, StringComparison.Ordinal))
            {
                if (!candidate.IsDeleted)
                {
                    entry = candidate;
                    return true;
                }

                deletedMatch ??= candidate;
            }
        }

        if (deletedMatch is not null)
        {
            entry = deletedMatch;
            return true;
        }

        entry = null;
        return false;
    }

    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }

    [JsonConstructor]
    public CrdtRegistryEntry(string documentId, string typeAlias, bool isDeleted)
    {
        ArgumentNullException.ThrowIfNull(documentId);
        ArgumentNullException.ThrowIfNull(typeAlias);

        DocumentId = CrdtStringPool.Shared.GetOrAdd(documentId);
        TypeAlias = CrdtStringPool.Shared.GetOrAdd(typeAlias);
        IsDeleted = isDeleted;
    }

    /// <inheritdoc />
    public bool Equals(CrdtRegistryEntry? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;
        
        return IsDeleted == other.IsDeleted && 
               string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal) && 
               string.Equals(TypeAlias, other.TypeAlias, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(DocumentId, TypeAlias, IsDeleted);
    }
}