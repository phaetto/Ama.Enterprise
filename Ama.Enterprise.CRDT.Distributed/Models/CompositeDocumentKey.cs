namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Concurrent;
using Ama.CRDT.Services.Pooling;

/// <summary>
/// Represents a parsed composite CRDT document key composed of an optional document type alias and a raw document identifier (<c>"{typeAlias}:{documentId}"</c>).
/// </summary>
public readonly record struct CompositeDocumentKey : IEquatable<CompositeDocumentKey>
{
    private const int MaxCachedCompositeKeys = 262_144;

    private static readonly ConcurrentDictionary<CompositeKeyLookup, string> FormattedKeyCache = new();
    private static readonly ConcurrentDictionary<string, CompositeKeyLookup> ParsedKeyCache = new(StringComparer.Ordinal);

    /// <summary>
    /// Gets the optional document type alias, or <see langword="null"/> if the key has no type alias prefix.
    /// </summary>
    public string? TypeAlias { get; }

    /// <summary>
    /// Gets the raw document identifier.
    /// </summary>
    public string DocumentId { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="CompositeDocumentKey"/> struct.
    /// </summary>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <param name="documentId">The raw document identifier.</param>
    public CompositeDocumentKey(string? typeAlias, string documentId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);
        TypeAlias = string.IsNullOrWhiteSpace(typeAlias) ? null : CrdtStringPool.Shared.GetOrAdd(typeAlias);
        DocumentId = CrdtStringPool.Shared.GetOrAdd(documentId);
    }

    /// <summary>
    /// Formats a composite document key string combining an optional type alias and document identifier
    /// using an O(1) allocation-free lookup cache when previously formatted.
    /// </summary>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <param name="documentId">The raw document identifier.</param>
    /// <returns>The pooled composite key string.</returns>
    public static string Format(string? typeAlias, string documentId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);

        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            return CrdtStringPool.Shared.GetOrAdd(documentId);
        }

        var lookup = new CompositeKeyLookup(typeAlias, documentId);
        if (FormattedKeyCache.TryGetValue(lookup, out var cachedComposite))
        {
            return cachedComposite;
        }

        var pooledAlias = CrdtStringPool.Shared.GetOrAdd(typeAlias);
        var pooledDocId = CrdtStringPool.Shared.GetOrAdd(documentId);
        var formatted = CrdtStringPool.Shared.GetOrAdd(string.Concat(pooledAlias, ":", pooledDocId));

        if (FormattedKeyCache.Count >= MaxCachedCompositeKeys)
        {
            FormattedKeyCache.Clear();
            ParsedKeyCache.Clear();
        }

        var pooledLookup = new CompositeKeyLookup(pooledAlias, pooledDocId);
        FormattedKeyCache.TryAdd(pooledLookup, formatted);
        if (!pooledAlias.Contains(':', StringComparison.Ordinal))
        {
            ParsedKeyCache.TryAdd(formatted, pooledLookup);
        }

        return formatted;
    }

    /// <summary>
    /// Parses a composite or raw document key into a <see cref="CompositeDocumentKey"/>.
    /// </summary>
    /// <param name="compositeOrRawKey">The composite (<c>"alias:docId"</c>) or raw document key.</param>
    /// <returns>The parsed <see cref="CompositeDocumentKey"/>.</returns>
    public static CompositeDocumentKey Parse(string compositeOrRawKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(compositeOrRawKey);
        Split(compositeOrRawKey, out var typeAlias, out var documentId);
        return new CompositeDocumentKey(typeAlias, documentId);
    }

    /// <summary>
    /// Splits a composite key (<c>"typeAlias:documentId"</c>) into its type alias and raw document identifier components.
    /// </summary>
    /// <param name="compositeKey">The composite or raw key string.</param>
    /// <param name="typeAlias">When this method returns, contains the type alias prefix if present; otherwise, <see langword="null"/>.</param>
    /// <param name="documentId">When this method returns, contains the raw document identifier.</param>
    public static void Split(string compositeKey, out string? typeAlias, out string documentId)
    {
        if (string.IsNullOrEmpty(compositeKey))
        {
            typeAlias = null;
            documentId = string.Empty;
            return;
        }

        if (ParsedKeyCache.TryGetValue(compositeKey, out var cachedParts))
        {
            typeAlias = cachedParts.TypeAlias;
            documentId = cachedParts.DocumentId;
            return;
        }

        var colonIdx = compositeKey.IndexOf(':', StringComparison.Ordinal);
        if (colonIdx > 0 && colonIdx < compositeKey.Length - 1)
        {
            typeAlias = compositeKey[..colonIdx];
            documentId = compositeKey[(colonIdx + 1)..];
            return;
        }

        typeAlias = null;
        documentId = compositeKey;
    }

    /// <summary>
    /// Extracts the raw document identifier from a composite key (<c>"typeAlias:documentId"</c>) or returns the original string if unprefixed.
    /// </summary>
    /// <param name="compositeOrRawKey">The composite or raw document identifier.</param>
    /// <returns>The raw document identifier.</returns>
    public static string ExtractRawDocumentId(string compositeOrRawKey)
    {
        if (string.IsNullOrEmpty(compositeOrRawKey))
        {
            return string.Empty;
        }

        if (ParsedKeyCache.TryGetValue(compositeOrRawKey, out var cachedParts))
        {
            return cachedParts.DocumentId;
        }

        var colonIdx = compositeOrRawKey.IndexOf(':', StringComparison.Ordinal);
        return colonIdx >= 0 && colonIdx < compositeOrRawKey.Length - 1
            ? compositeOrRawKey[(colonIdx + 1)..]
            : compositeOrRawKey;
    }

    /// <summary>
    /// Extracts the raw document identifier from a composite key when a known <paramref name="typeAliasPrefix"/> (e.g. <c>"alias:"</c>) is expected,
    /// falling back to splitting on the first colon.
    /// </summary>
    /// <param name="compositeKey">The composite key string.</param>
    /// <param name="typeAliasPrefix">The expected prefix including the trailing colon.</param>
    /// <returns>The extracted raw document identifier.</returns>
    public static string ExtractRawDocumentId(string compositeKey, string typeAliasPrefix)
    {
        if (string.IsNullOrEmpty(compositeKey))
        {
            return string.Empty;
        }

        if (ParsedKeyCache.TryGetValue(compositeKey, out var cachedParts) &&
            !string.IsNullOrEmpty(typeAliasPrefix) &&
            typeAliasPrefix.Length == cachedParts.TypeAlias.Length + 1 &&
            typeAliasPrefix[^1] == ':' &&
            typeAliasPrefix.StartsWith(cachedParts.TypeAlias, StringComparison.Ordinal))
        {
            return cachedParts.DocumentId;
        }

        if (!string.IsNullOrEmpty(typeAliasPrefix) && compositeKey.StartsWith(typeAliasPrefix, StringComparison.Ordinal))
        {
            return compositeKey[typeAliasPrefix.Length..];
        }

        return ExtractRawDocumentId(compositeKey);
    }

    /// <inheritdoc />
    public bool Equals(CompositeDocumentKey other)
    {
        return string.Equals(TypeAlias, other.TypeAlias, StringComparison.Ordinal) &&
               string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            TypeAlias is null ? 0 : StringComparer.Ordinal.GetHashCode(TypeAlias),
            DocumentId is null ? 0 : StringComparer.Ordinal.GetHashCode(DocumentId));
    }

    /// <inheritdoc />
    public override string ToString()
    {
        return string.IsNullOrEmpty(DocumentId)
            ? string.Empty
            : Format(TypeAlias, DocumentId);
    }

    private readonly record struct CompositeKeyLookup(string TypeAlias, string DocumentId) : IEquatable<CompositeKeyLookup>
    {
        public bool Equals(CompositeKeyLookup other)
        {
            return string.Equals(TypeAlias, other.TypeAlias, StringComparison.Ordinal) &&
                   string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal);
        }

        public override int GetHashCode()
        {
            return HashCode.Combine(
                StringComparer.Ordinal.GetHashCode(TypeAlias),
                StringComparer.Ordinal.GetHashCode(DocumentId));
        }
    }
}