namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Immutable decorator for <see cref="IDocumentIdProvider"/> that handles <see cref="CrdtRegistryState"/>
/// document ID resolution and instantiation while delegating all other document types to the inner provider.
/// </summary>
public sealed class SystemRegistryDocumentIdProviderDecorator : IDocumentIdProvider
{
    private readonly IDocumentIdProvider inner;

    /// <summary>
    /// Initializes a new instance of the <see cref="SystemRegistryDocumentIdProviderDecorator"/> class.
    /// </summary>
    /// <param name="inner">The underlying document ID provider.</param>
    public SystemRegistryDocumentIdProviderDecorator(IDocumentIdProvider inner)
    {
        ArgumentNullException.ThrowIfNull(inner);

        this.inner = inner is SystemRegistryDocumentIdProviderDecorator existingDecorator
            ? existingDecorator.inner
            : inner;
    }

    /// <inheritdoc />
    public IComparable GetDocumentId<T>(T? obj)
    {
        if (obj is null)
        {
            throw new ArgumentNullException(nameof(obj));
        }

        if (obj is CrdtRegistryState registryState)
        {
            return string.IsNullOrWhiteSpace(registryState.Id)
                ? Constants.SystemRegistryDocumentId
                : registryState.Id;
        }

        return inner.GetDocumentId(obj);
    }

    /// <inheritdoc />
    public void SetDocumentId<T>(T obj, IComparable id)
    {
        if (obj is null)
        {
            throw new ArgumentNullException(nameof(obj));
        }

        ArgumentNullException.ThrowIfNull(id);

        if (obj is CrdtRegistryState registryState)
        {
            registryState.Id = id.ToString() ?? Constants.SystemRegistryDocumentId;
            return;
        }

        inner.SetDocumentId(obj, id);
    }

    /// <inheritdoc />
    public T CreateDocumentWithId<T>(IComparable id)
    {
        ArgumentNullException.ThrowIfNull(id);

        if (typeof(T) == typeof(CrdtRegistryState))
        {
            var state = new CrdtRegistryState
            {
                Id = id.ToString() ?? Constants.SystemRegistryDocumentId
            };
            return (T)(object)state;
        }

        return inner.CreateDocumentWithId<T>(id);
    }
}