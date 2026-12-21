namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Threading;
using Ama.CRDT.Services.Providers;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Scoped service provider wrapper that decorates the active <see cref="IShardIdProvider"/> and
/// <see cref="IDocumentIdProvider"/> instances once per scope regardless of registration order.
/// </summary>
public sealed class SystemRegistryServiceProvider : IServiceProvider, IKeyedServiceProvider, IServiceProviderIsService, IServiceProviderIsKeyedService
{
    private readonly IServiceProvider inner;
    private readonly Lock syncRoot = new();
    private IShardIdProvider? decoratedShardIdProvider;
    private IDocumentIdProvider? decoratedDocumentIdProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="SystemRegistryServiceProvider"/> class.
    /// </summary>
    /// <param name="inner">The underlying scoped service provider.</param>
    public SystemRegistryServiceProvider(IServiceProvider inner)
    {
        ArgumentNullException.ThrowIfNull(inner);

        this.inner = inner is SystemRegistryServiceProvider existingWrapper
            ? existingWrapper.inner
            : inner;
    }

    /// <inheritdoc />
    public object? GetService(Type serviceType)
    {
        ArgumentNullException.ThrowIfNull(serviceType);

        if (serviceType == typeof(SystemRegistryServiceProvider) ||
            serviceType == typeof(IServiceProvider) ||
            serviceType == typeof(IKeyedServiceProvider) ||
            serviceType == typeof(IServiceProviderIsService) ||
            serviceType == typeof(IServiceProviderIsKeyedService))
        {
            return this;
        }

        if (serviceType == typeof(IShardIdProvider))
        {
            return ResolveShardIdProvider();
        }

        if (serviceType == typeof(IDocumentIdProvider))
        {
            return ResolveDocumentIdProvider();
        }

        return inner.GetService(serviceType);
    }

    /// <inheritdoc />
    public object? GetKeyedService(Type serviceType, object? serviceKey)
    {
        ArgumentNullException.ThrowIfNull(serviceType);

        if (serviceKey is null || ReferenceEquals(serviceKey, KeyedService.AnyKey))
        {
            if (serviceType == typeof(IShardIdProvider) || serviceType == typeof(IDocumentIdProvider))
            {
                return GetService(serviceType);
            }
        }

        if (inner is IKeyedServiceProvider keyedServiceProvider)
        {
            return keyedServiceProvider.GetKeyedService(serviceType, serviceKey);
        }

        throw new InvalidOperationException("This service provider does not support keyed services.");
    }

    /// <inheritdoc />
    public object GetRequiredKeyedService(Type serviceType, object? serviceKey)
    {
        ArgumentNullException.ThrowIfNull(serviceType);

        if (serviceKey is null || ReferenceEquals(serviceKey, KeyedService.AnyKey))
        {
            if (serviceType == typeof(IShardIdProvider) || serviceType == typeof(IDocumentIdProvider))
            {
                return GetService(serviceType)
                    ?? throw new InvalidOperationException($"No service for type '{serviceType}' has been registered.");
            }
        }

        if (inner is IKeyedServiceProvider keyedServiceProvider)
        {
            return keyedServiceProvider.GetRequiredKeyedService(serviceType, serviceKey);
        }

        throw new InvalidOperationException("This service provider does not support keyed services.");
    }

    /// <inheritdoc />
    public bool IsService(Type serviceType)
    {
        ArgumentNullException.ThrowIfNull(serviceType);

        if (serviceType == typeof(SystemRegistryServiceProvider))
        {
            return true;
        }

        if (inner is IServiceProviderIsService isService)
        {
            return isService.IsService(serviceType);
        }

        return false;
    }

    /// <inheritdoc />
    public bool IsKeyedService(Type serviceType, object? serviceKey)
    {
        ArgumentNullException.ThrowIfNull(serviceType);

        if (inner is IServiceProviderIsKeyedService isKeyedService)
        {
            return isKeyedService.IsKeyedService(serviceType, serviceKey);
        }

        return false;
    }

    internal static SystemRegistryServiceProvider ResolveOrWrap(IServiceProvider serviceProvider)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        return serviceProvider as SystemRegistryServiceProvider
            ?? serviceProvider.GetService<SystemRegistryServiceProvider>()
            ?? new SystemRegistryServiceProvider(serviceProvider);
    }

    private IDocumentIdProvider? ResolveDocumentIdProvider()
    {
        var cached = Volatile.Read(ref decoratedDocumentIdProvider);
        if (cached != null)
        {
            return cached;
        }

        lock (syncRoot)
        {
            if (decoratedDocumentIdProvider != null)
            {
                return decoratedDocumentIdProvider;
            }

            if (inner.GetService(typeof(IDocumentIdProvider)) is not IDocumentIdProvider resolved)
            {
                return null;
            }

            decoratedDocumentIdProvider = resolved as SystemRegistryDocumentIdProviderDecorator
                ?? new SystemRegistryDocumentIdProviderDecorator(resolved);
            return decoratedDocumentIdProvider;
        }
    }

    private IShardIdProvider? ResolveShardIdProvider()
    {
        var cached = Volatile.Read(ref decoratedShardIdProvider);
        if (cached != null)
        {
            return cached;
        }

        var docIdProvider = ResolveDocumentIdProvider();

        lock (syncRoot)
        {
            if (decoratedShardIdProvider != null)
            {
                return decoratedShardIdProvider;
            }

            if (inner.GetService(typeof(IShardIdProvider)) is not IShardIdProvider resolved)
            {
                return null;
            }

            decoratedShardIdProvider = resolved as SystemRegistryShardIdProviderDecorator
                ?? new SystemRegistryShardIdProviderDecorator(resolved, docIdProvider);
            return decoratedShardIdProvider;
        }
    }
}