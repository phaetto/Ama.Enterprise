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
/// Provides dependency injection extension methods to configure token-based session authentication in the P2P mesh.
/// </summary>
/// <example>
/// <code>
/// builder.Services.AddP2pMesh("EnterpriseMesh")
///     .AddSessionAuthentication&lt;CustomJwtValidator&gt;(options =&gt; 
///     {
///         options.RequireSignedTokens = true;
///     });
/// </code>
/// </example>
public static class SessionAuthenticationServiceCollectionExtensions
{
    /// <summary>
    /// Configures the mesh to use token-based authentication (such as JWTs) instead of mutual TLS certificates.
    /// </summary>
    /// <typeparam name="TValidator">The token validator implementation to use for resolving credentials.</typeparam>
    /// <param name="builder">The dependency injection builder for the P2P mesh.</param>
    /// <param name="configureOptions">An optional action to configure session behaviors.</param>
    /// <returns>The modified mesh builder to allow method chaining.</returns>
    public static IP2pMeshBuilder AddSessionAuthentication<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TValidator>(
        this IP2pMeshBuilder builder, 
        Action<SessionAuthenticatorOptions>? configureOptions = null)
        where TValidator : class, ISessionTokenValidator
    {
        ArgumentNullException.ThrowIfNull(builder);

        var meshId = CrdtStringPool.Shared.GetOrAdd(builder.MeshId);
        var tracker = P2pMeshRegistrationTracker.GetOrCreate(builder.Services);
        if (!tracker.TryRegister(meshId, configureOptions))
        {
            return builder;
        }

        if (configureOptions is null)
        {
            builder.Services.Configure<SessionAuthenticatorOptions>(meshId, _ => { });
        }
        else
        {
            builder.Services.Configure(meshId, configureOptions);
        }

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<SessionAuthenticatorOptions>, SessionAuthenticatorOptionsValidator>());
        TryAddDefaultPeerSessionRegistry(builder.Services);
        builder.Services.TryAddKeyedSingleton<ISessionTokenValidator, TValidator>(meshId);

        builder.Services.ReplaceKeyedSingleton<IPeerAuthenticator>(meshId, (sp, key) =>
            new SessionPeerAuthenticator(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredKeyedService<ISessionTokenValidator>(key),
                sp.GetRequiredService<IPeerSessionRegistry>(),
                sp.GetRequiredService<ILogger<SessionPeerAuthenticator>>()));

        return builder;
    }

    internal static void TryAddDefaultPeerSessionRegistry(IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (services.Any(s => s.ServiceType == typeof(IPeerSessionRegistry)))
        {
            return;
        }

        services.TryAddSingleton<InMemoryPeerSessionRegistry>();
        services.AddSingleton<IPeerSessionRegistry>(sp => sp.GetRequiredService<InMemoryPeerSessionRegistry>());
        services.AddSingleton<IPeerTopologyObserver>(sp => sp.GetRequiredService<InMemoryPeerSessionRegistry>());
    }
}