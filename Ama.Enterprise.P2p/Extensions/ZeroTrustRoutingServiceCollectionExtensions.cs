namespace Ama.Enterprise.P2p.Extensions;

using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Provides dependency injection extension methods to configure zero-trust routing rules for the P2P mesh.
/// </summary>
/// <example>
/// <code>
/// builder.Services.AddP2pMesh("EnterpriseMesh")
///     .EnableZeroTrustRouting()
///     .AddRoutingPolicy&lt;AdminOnlyRoutingPolicy&gt;();
/// </code>
/// </example>
public static class ZeroTrustRoutingServiceCollectionExtensions
{
    /// <summary>
    /// Enables zero-trust routing for the mesh. This wraps the standard message dispatchers and routers with policy-enforcing decorators.
    /// </summary>
    /// <param name="builder">The dependency injection builder for the P2P mesh.</param>
    /// <returns>The modified mesh builder to allow method chaining.</returns>
    public static IP2pMeshBuilder EnableZeroTrustRouting(this IP2pMeshBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(builder.Services);

        if (string.IsNullOrWhiteSpace(builder.MeshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(builder));
        }

        var meshId = CrdtStringPool.Shared.GetOrAdd(builder.MeshId);
        var services = builder.Services;

        var tracker = P2pMeshRegistrationTracker.GetOrCreate(services);
        if (!tracker.TryRegister(meshId, "ZeroTrustRouting"))
        {
            return builder;
        }

        SessionAuthenticationServiceCollectionExtensions.TryAddDefaultPeerSessionRegistry(services);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<SessionAuthenticatorOptions>, SessionAuthenticatorOptionsValidator>());

        if (services.Any(s => s.ServiceType == typeof(ITransportRouter) && s.IsKeyedService && Equals(s.ServiceKey, meshId)))
        {
            services.ReplaceKeyedSingleton<ITransportRouter>(meshId, (sp, key) =>
            {
                var inner = sp.GetRequiredKeyedService<TransportRouter>(key);
                return new PolicyEnforcingTransportRouter(
                    CrdtStringPool.Shared.GetOrAdd((string)key!),
                    inner,
                    sp.GetKeyedServices<IMeshRoutingPolicy>(key),
                    sp.GetRequiredService<IPeerRegistry>(),
                    sp.GetRequiredService<IPeerSessionRegistry>(),
                    sp.GetRequiredService<IOptionsMonitor<SessionAuthenticatorOptions>>(),
                    sp.GetRequiredService<ILogger<PolicyEnforcingTransportRouter>>());
            });
        }

        if (services.Any(s => s.ServiceType == typeof(IApplicationPayloadDispatcher) && s.IsKeyedService && Equals(s.ServiceKey, meshId)))
        {
            services.ReplaceKeyedSingleton<IApplicationPayloadDispatcher>(meshId, (sp, key) =>
            {
                var inner = new ApplicationPayloadDispatcher(
                    sp.GetKeyedServices<IApplicationPayloadHandler>(key),
                    sp.GetRequiredService<ILogger<ApplicationPayloadDispatcher>>());

                return new PolicyEnforcingPayloadDispatcher(
                    CrdtStringPool.Shared.GetOrAdd((string)key!),
                    inner,
                    sp.GetKeyedServices<IMeshRoutingPolicy>(key),
                    sp.GetRequiredService<IPeerSessionRegistry>(),
                    sp.GetRequiredService<IOptionsMonitor<SessionAuthenticatorOptions>>(),
                    sp.GetRequiredService<ILogger<PolicyEnforcingPayloadDispatcher>>());
            });
        }

        return builder;
    }

    /// <summary>
    /// Adds a specific routing policy evaluator to the decentralized mesh.
    /// </summary>
    /// <typeparam name="TPolicy">The type of the routing policy to add.</typeparam>
    /// <param name="builder">The dependency injection builder for the P2P mesh.</param>
    /// <returns>The modified mesh builder to allow method chaining.</returns>
    public static IP2pMeshBuilder AddRoutingPolicy<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TPolicy>(this IP2pMeshBuilder builder)
        where TPolicy : class, IMeshRoutingPolicy
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(builder.Services);

        if (string.IsNullOrWhiteSpace(builder.MeshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(builder));
        }

        builder.Services.AddKeyedSingleton<IMeshRoutingPolicy, TPolicy>(CrdtStringPool.Shared.GetOrAdd(builder.MeshId));

        return builder;
    }
}