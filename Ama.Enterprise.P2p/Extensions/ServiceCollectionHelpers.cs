namespace Ama.Enterprise.P2p.Extensions;

using System;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Helper methods for replacing keyed service registrations in P2P mesh dependency injection pipelines.
/// </summary>
public static class ServiceCollectionHelpers
{
    /// <summary>
    /// Removes all existing keyed service registrations for <typeparamref name="TService"/> matching <paramref name="serviceKey"/>
    /// and registers a replacement keyed singleton factory.
    /// </summary>
    /// <typeparam name="TService">The service contract type to replace.</typeparam>
    /// <param name="services">The service collection to modify.</param>
    /// <param name="serviceKey">The mesh or service key identifying the keyed registration.</param>
    /// <param name="implementationFactory">The factory delegate used to create the singleton instance.</param>
    /// <returns>The modified <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown if any argument is <see langword="null"/>.</exception>
    public static IServiceCollection ReplaceKeyedSingleton<TService>(
        this IServiceCollection services,
        object serviceKey,
        Func<IServiceProvider, object?, TService> implementationFactory)
        where TService : class
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(serviceKey);
        ArgumentNullException.ThrowIfNull(implementationFactory);

        for (var i = services.Count - 1; i >= 0; i--)
        {
            var descriptor = services[i];
            if (descriptor.ServiceType == typeof(TService) &&
                descriptor.IsKeyedService &&
                Equals(descriptor.ServiceKey, serviceKey))
            {
                services.RemoveAt(i);
            }
        }

        services.AddKeyedSingleton(serviceKey, implementationFactory);
        return services;
    }
}