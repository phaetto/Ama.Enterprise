namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Decorator for <see cref="IShardIdProvider"/> that isolates the system document registry
/// into its own dedicated shard (<c>system-document-registry</c>) while delegating all other
/// document types to the inner shard ID provider.
/// </summary>
public sealed class SystemRegistryShardIdProviderDecorator : IShardIdProvider
{
    private readonly ServiceDescriptor? innerDescriptor;
    private IShardIdProvider? inner;
    private IDocumentIdProvider? documentIdProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="SystemRegistryShardIdProviderDecorator"/> class.
    /// </summary>
    /// <param name="inner">The underlying shard ID provider.</param>
    public SystemRegistryShardIdProviderDecorator(IShardIdProvider inner)
    {
        this.inner = inner ?? throw new ArgumentNullException(nameof(inner));
    }

    internal SystemRegistryShardIdProviderDecorator(ServiceDescriptor innerDescriptor)
    {
        this.innerDescriptor = innerDescriptor ?? throw new ArgumentNullException(nameof(innerDescriptor));
    }

    [UnconditionalSuppressMessage("Trimming", "IL2067", Justification = "Target types are already registered in the DI container with preserved constructors.")]
    internal void EnsureInnerResolved(IServiceProvider serviceProvider)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        if (Volatile.Read(ref documentIdProvider) == null)
        {
            var resolvedDocIdProvider = serviceProvider.GetService<IDocumentIdProvider>();
            if (resolvedDocIdProvider != null)
            {
                Interlocked.CompareExchange(ref documentIdProvider, resolvedDocIdProvider, null);
            }
        }

        if (serviceProvider.GetService(typeof(IEnumerable<IShardIdProvider>)) is IEnumerable<IShardIdProvider> allProviders)
        {
            var seenSelf = false;
            IShardIdProvider? latestAfterSelf = null;
            IShardIdProvider? latestCustom = null;

            foreach (var candidate in allProviders)
            {
                if (ReferenceEquals(candidate, this))
                {
                    seenSelf = true;
                    latestAfterSelf = null;
                    continue;
                }

                if (seenSelf)
                {
                    latestAfterSelf = candidate;
                }
                else if (candidate is not SystemRegistryShardIdProviderDecorator)
                {
                    latestCustom = candidate;
                }
            }

            var overrideCandidate = seenSelf
                ? latestAfterSelf
                : (Volatile.Read(ref inner) == null ? latestCustom : null);

            if (overrideCandidate != null)
            {
                if (overrideCandidate is SystemRegistryShardIdProviderDecorator laterDecorator)
                {
                    laterDecorator.EnsureInnerResolved(serviceProvider);
                    overrideCandidate = laterDecorator.inner ?? laterDecorator;
                }

                Volatile.Write(ref inner, overrideCandidate);
                return;
            }
        }

        if (Volatile.Read(ref inner) != null || innerDescriptor == null)
        {
            return;
        }

        var resolved = innerDescriptor.ImplementationInstance as IShardIdProvider
            ?? (innerDescriptor.ImplementationFactory != null
                ? (IShardIdProvider)innerDescriptor.ImplementationFactory(serviceProvider)
                : (IShardIdProvider)ActivatorUtilities.CreateInstance(serviceProvider, innerDescriptor.ImplementationType!));

        if (resolved is SystemRegistryShardIdProviderDecorator nested)
        {
            nested.EnsureInnerResolved(serviceProvider);
            resolved = nested.inner ?? nested;
        }

        Interlocked.CompareExchange(ref inner, resolved, null);
    }

    /// <inheritdoc />
    public string GetShardId<T>(CrdtDocument<T> document) where T : class
    {
        if (typeof(T) == typeof(CrdtRegistryState) || document.Data is CrdtRegistryState)
        {
            return Constants.SystemRegistryDocumentId;
        }

        var innerProvider = GetResolvedInner();
        if (typeof(T) == typeof(object) && document.Data != null && document.Data.GetType() != typeof(object))
        {
            var docIdProvider = Volatile.Read(ref documentIdProvider);
            if (docIdProvider != null)
            {
                try
                {
                    var docId = docIdProvider.GetDocumentId(document.Data);
                    if (docId != null)
                    {
                        var typedShardId = innerProvider.GetShardId(docId, document.Data.GetType());
                        if (!string.IsNullOrEmpty(typedShardId))
                        {
                            return typedShardId;
                        }
                    }
                }
                catch
                {
                    // Fallback to innerProvider.GetShardId(document)
                }
            }
        }

        return innerProvider.GetShardId(document);
    }

    /// <inheritdoc />
    public string GetShardId<T>(IComparable documentId) where T : class
    {
        ArgumentNullException.ThrowIfNull(documentId);

        if (typeof(T) == typeof(CrdtRegistryState) || string.Equals(documentId.ToString(), Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
        {
            return Constants.SystemRegistryDocumentId;
        }

        return GetResolvedInner().GetShardId<T>(documentId);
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

        return GetResolvedInner().GetShardId(documentId, documentType);
    }

    private IShardIdProvider GetResolvedInner()
    {
        return Volatile.Read(ref inner)
            ?? throw new InvalidOperationException("The inner IShardIdProvider has not been resolved yet.");
    }
}