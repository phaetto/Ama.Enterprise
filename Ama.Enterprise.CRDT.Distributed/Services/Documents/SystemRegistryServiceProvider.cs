namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Generic;
using Ama.CRDT.Services.Providers;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Service provider wrapper that decorates <see cref="IShardIdProvider"/> and <see cref="IDocumentIdProvider"/>
/// with <see cref="SystemRegistryShardIdProviderDecorator"/> and <see cref="SystemRegistryDocumentIdProviderDecorator"/>
/// even if custom providers were registered in the <see cref="Microsoft.Extensions.DependencyInjection.IServiceCollection"/>
/// after <c>AddDistributedCrdtCore()</c>.
/// </summary>
public sealed class SystemRegistryServiceProvider : IServiceProvider, IKeyedServiceProvider, IServiceProviderIsService, IServiceProviderIsKeyedService
{
    private readonly IServiceProvider inner;
    private IShardIdProvider? decoratedShardIdProvider;
    private IDocumentIdProvider? decoratedDocumentIdProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="SystemRegistryServiceProvider"/> class.
    /// </summary>
    /// <param name="inner">The underlying service provider.</param>
    public SystemRegistryServiceProvider(IServiceProvider inner)
    {
        this.inner = inner ?? throw new ArgumentNullException(nameof(inner));
    }

    /// <inheritdoc />
    public object? GetService(Type serviceType)
    {
        if (serviceType == typeof(IServiceProvider) ||
            serviceType == typeof(IKeyedServiceProvider) ||
            serviceType == typeof(IServiceProviderIsService) ||
            serviceType == typeof(IServiceProviderIsKeyedService))
        {
            return this;
        }

        if (serviceType == typeof(IShardIdProvider))
        {
            if (decoratedShardIdProvider != null)
            {
                return decoratedShardIdProvider;
            }

            IShardIdProvider? resolved = null;
            if (inner.GetService(typeof(IEnumerable<IShardIdProvider>)) is IEnumerable<IShardIdProvider> allProviders)
            {
                foreach (var candidate in allProviders)
                {
                    if (candidate is not SystemRegistryShardIdProviderDecorator)
                    {
                        resolved = candidate;
                    }
                    else
                    {
                        resolved ??= candidate;
                    }
                }
            }

            resolved ??= inner.GetService(typeof(IShardIdProvider)) as IShardIdProvider;
            if (resolved == null)
            {
                return null;
            }

            if (resolved is SystemRegistryShardIdProviderDecorator existingShardDecorator)
            {
                existingShardDecorator.EnsureInnerResolved(inner);
                decoratedShardIdProvider = existingShardDecorator;
            }
            else
            {
                decoratedShardIdProvider = new SystemRegistryShardIdProviderDecorator(resolved);
            }

            return decoratedShardIdProvider;
        }

        if (serviceType == typeof(IDocumentIdProvider))
        {
            if (decoratedDocumentIdProvider != null)
            {
                return decoratedDocumentIdProvider;
            }

            IDocumentIdProvider? resolved = null;
            if (inner.GetService(typeof(IEnumerable<IDocumentIdProvider>)) is IEnumerable<IDocumentIdProvider> allProviders)
            {
                foreach (var candidate in allProviders)
                {
                    if (candidate is not SystemRegistryDocumentIdProviderDecorator)
                    {
                        resolved = candidate;
                    }
                    else
                    {
                        resolved ??= candidate;
                    }
                }
            }

            resolved ??= inner.GetService(typeof(IDocumentIdProvider)) as IDocumentIdProvider;
            if (resolved == null)
            {
                return null;
            }

            if (resolved is SystemRegistryDocumentIdProviderDecorator existingDocDecorator)
            {
                existingDocDecorator.EnsureInnerResolved(inner);
                decoratedDocumentIdProvider = existingDocDecorator;
            }
            else
            {
                decoratedDocumentIdProvider = new SystemRegistryDocumentIdProviderDecorator(resolved);
            }

            return decoratedDocumentIdProvider;
        }

        return inner.GetService(serviceType);
    }

    /// <inheritdoc />
    public object? GetKeyedService(Type serviceType, object? serviceKey)
    {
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

        throw new InvalidOperationException("This service provider doesn't support keyed services.");
    }

    /// <inheritdoc />
    public object GetRequiredKeyedService(Type serviceType, object? serviceKey)
    {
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

        throw new InvalidOperationException("This service provider doesn't support keyed services.");
    }

    /// <inheritdoc />
    public bool IsService(Type serviceType)
    {
        if (inner is IServiceProviderIsService isService)
        {
            return isService.IsService(serviceType);
        }

        return false;
    }

    /// <inheritdoc />
    public bool IsKeyedService(Type serviceType, object? serviceKey)
    {
        if (inner is IServiceProviderIsKeyedService isKeyedService)
        {
            return isKeyedService.IsKeyedService(serviceType, serviceKey);
        }

        return false;
    }
}