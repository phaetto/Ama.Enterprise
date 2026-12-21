namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Immutable decorator for <see cref="IShardIdProvider"/> that isolates the system document registry
/// into its own dedicated shard (<c>system-document-registry</c>) while delegating all other
/// document types to the inner shard ID provider.
/// </summary>
public sealed class SystemRegistryShardIdProviderDecorator : IShardIdProvider
{
    private readonly IShardIdProvider inner;
    private readonly IDocumentIdProvider? documentIdProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="SystemRegistryShardIdProviderDecorator"/> class.
    /// </summary>
    /// <param name="inner">The underlying shard ID provider.</param>
    /// <param name="documentIdProvider">The optional document ID provider used to extract IDs from boxed <see cref="CrdtDocument{T}"/> instances.</param>
    public SystemRegistryShardIdProviderDecorator(IShardIdProvider inner, IDocumentIdProvider? documentIdProvider = null)
    {
        ArgumentNullException.ThrowIfNull(inner);

        this.inner = inner is SystemRegistryShardIdProviderDecorator existingDecorator
            ? existingDecorator.inner
            : inner;
        this.documentIdProvider = documentIdProvider;
    }

    /// <inheritdoc />
    public string GetShardId<T>(CrdtDocument<T> document) where T : class
    {
        if (typeof(T) == typeof(CrdtRegistryState) || document.Data is CrdtRegistryState)
        {
            return Constants.SystemRegistryDocumentId;
        }

        if (typeof(T) == typeof(object) && document.Data != null && document.Data.GetType() != typeof(object))
        {
            if (documentIdProvider != null)
            {
                try
                {
                    var docId = documentIdProvider.GetDocumentId(document.Data);
                    if (docId != null)
                    {
                        var typedShardId = inner.GetShardId(docId, document.Data.GetType());
                        if (!string.IsNullOrEmpty(typedShardId))
                        {
                            return typedShardId;
                        }
                    }
                }
                catch
                {
                    // Fallback to inner.GetShardId(document)
                }
            }
        }

        return inner.GetShardId(document);
    }

    /// <inheritdoc />
    public string GetShardId<T>(IComparable documentId) where T : class
    {
        ArgumentNullException.ThrowIfNull(documentId);

        if (typeof(T) == typeof(CrdtRegistryState) ||
            string.Equals(documentId.ToString(), Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
        {
            return Constants.SystemRegistryDocumentId;
        }

        return inner.GetShardId<T>(documentId);
    }

    /// <inheritdoc />
    public string GetShardId(IComparable documentId, Type documentType)
    {
        ArgumentNullException.ThrowIfNull(documentId);
        ArgumentNullException.ThrowIfNull(documentType);

        if (documentType == typeof(CrdtRegistryState) ||
            documentType == typeof(CrdtRegistryEntry) ||
            typeof(IDictionary<string, CrdtRegistryEntry>).IsAssignableFrom(documentType) ||
            typeof(IReadOnlyDictionary<string, CrdtRegistryEntry>).IsAssignableFrom(documentType) ||
            string.Equals(documentId.ToString(), Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
        {
            return Constants.SystemRegistryDocumentId;
        }

        return inner.GetShardId(documentId, documentType);
    }
}