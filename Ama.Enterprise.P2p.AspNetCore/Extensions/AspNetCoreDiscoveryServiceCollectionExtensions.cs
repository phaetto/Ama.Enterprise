namespace Ama.Enterprise.P2p.AspNetCore.Extensions;

using System;
using System.Net.Http;
using System.Diagnostics.Metrics;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.Licensing.Services;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Ama.Enterprise.P2p.AspNetCore.Services.Discovery;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Extension methods for registering ASP.NET Core peer discovery and handshake services on a P2P mesh.
/// </summary>
public static class AspNetCoreDiscoveryServiceCollectionExtensions
{
    /// <summary>
    /// Registers the ASP.NET Core peer handshaker for the current P2P mesh.
    /// </summary>
    /// <param name="builder">The P2P mesh builder to configure.</param>
    /// <param name="configureOptions">A delegate used to configure <see cref="AspNetCoreHandshakeOptions"/>.</param>
    /// <returns>The same <see cref="IP2pMeshBuilder"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="builder"/> or <paramref name="configureOptions"/> is <see langword="null"/>.</exception>
    public static IP2pMeshBuilder AddAspNetCorePeerHandshake(
        this IP2pMeshBuilder builder,
        Action<AspNetCoreHandshakeOptions> configureOptions)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configureOptions);

        var tracker = P2pMeshRegistrationTracker.GetOrCreate(builder.Services);
        if (!tracker.TryRegister(builder.MeshId + "_AspNetCoreHandshaker", configureOptions))
        {
            return builder;
        }

        builder.Services.Configure(builder.MeshId, configureOptions);

        ServiceCollectionExtensions.TryAddAspNetCoreSerialization(builder.Services);

        builder.Services.AddHttpClient($"{builder.MeshId}_P2pAspNetCoreHandshaker")
            .ConfigurePrimaryHttpMessageHandler(sp =>
            {
                var handler = new HttpClientHandler();
                var optionsMonitor = sp.GetRequiredService<IOptionsMonitor<AspNetCoreHandshakeOptions>>();
                var options = optionsMonitor.Get(builder.MeshId);
                
                if (options.IgnoreOutboundSslErrors)
                {
                    handler.ServerCertificateCustomValidationCallback = HttpClientHandler.DangerousAcceptAnyServerCertificateValidator;
                }
                
                return handler;
            });

        builder.Services.AddKeyedSingleton<IPeerHandshaker>(builder.MeshId, (sp, key) =>
            new AspNetCorePeerHandshaker(
                (string)key!,
                sp.GetRequiredService<IOptionsMonitor<AspNetCoreHandshakeOptions>>(),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                sp.GetRequiredKeyedService<PeerEndpoint>(key),
                sp.GetRequiredService<IHttpClientFactory>(),
                sp.GetRequiredService<ICrdtSerializer>(),
                sp.GetRequiredService<ILogger<AspNetCorePeerHandshaker>>(),
                sp.GetRequiredKeyedService<IPeerAuthenticator>(key),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredKeyedService<IFailureDetector>(key),
                sp.GetService<IMeterFactory>(),
                sp.GetService<ICertificateLoader>()));

        return builder;
    }

    /// <summary>
    /// Registers the ASP.NET Core HTTP polling peer discovery service for the current P2P mesh.
    /// </summary>
    /// <param name="builder">The P2P mesh builder to configure.</param>
    /// <param name="configureOptions">A delegate used to configure <see cref="AspNetCoreDiscoveryOptions"/>.</param>
    /// <returns>The same <see cref="IP2pMeshBuilder"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="builder"/> or <paramref name="configureOptions"/> is <see langword="null"/>.</exception>
    public static IP2pMeshBuilder AddAspNetCorePeerDiscovery(
        this IP2pMeshBuilder builder,
        Action<AspNetCoreDiscoveryOptions> configureOptions)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configureOptions);

        var tracker = P2pMeshRegistrationTracker.GetOrCreate(builder.Services);
        if (!tracker.TryRegister(builder.MeshId + "_AspNetCoreDiscovery", configureOptions))
        {
            return builder;
        }

        builder.Services.Configure(builder.MeshId, configureOptions);

        ServiceCollectionExtensions.TryAddAspNetCoreSerialization(builder.Services);

        builder.Services.AddHttpClient($"{builder.MeshId}_P2pAspNetCoreDiscovery")
            .ConfigurePrimaryHttpMessageHandler(sp =>
            {
                var handler = new HttpClientHandler();
                var optionsMonitor = sp.GetRequiredService<IOptionsMonitor<AspNetCoreDiscoveryOptions>>();
                var options = optionsMonitor.Get(builder.MeshId);
                
                if (options.IgnoreOutboundSslErrors)
                {
                    handler.ServerCertificateCustomValidationCallback = HttpClientHandler.DangerousAcceptAnyServerCertificateValidator;
                }
                
                return handler;
            });

        builder.Services.AddKeyedSingleton<IPeerDiscovery>(builder.MeshId, (sp, key) =>
            new AspNetCorePeerDiscovery(
                (string)key!,
                sp.GetRequiredService<IOptionsMonitor<AspNetCoreDiscoveryOptions>>(),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                sp.GetRequiredKeyedService<PeerEndpoint>(key),
                sp.GetRequiredService<IHttpClientFactory>(),
                sp.GetRequiredService<ICrdtSerializer>(),
                sp.GetRequiredKeyedService<IPeerAuthenticator>(key),
                sp.GetRequiredKeyedService<IFailureDetector>(key),
                sp.GetRequiredService<ILogger<AspNetCorePeerDiscovery>>(),
                sp.GetService<IMeterFactory>(),
                sp.GetService<ICertificateLoader>(),
                sp.GetRequiredService<IPeerRegistry>()));

        return builder;
    }
}