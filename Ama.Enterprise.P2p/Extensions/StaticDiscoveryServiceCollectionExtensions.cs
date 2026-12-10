namespace Ama.Enterprise.P2p.Extensions;

using System;
using System.Diagnostics.Metrics;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Discovery;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Extension methods for registering protocol-agnostic static peer discovery components tied to a specific mesh profile.
/// </summary>
public static class StaticDiscoveryServiceCollectionExtensions
{
    /// <summary>
    /// Registers static peer discovery services and options under the current mesh context.
    /// This extension requires the mesh to register a valid <see cref="IPeerHandshaker"/> Keyed service implementation to operate.
    /// </summary>
    /// <param name="builder">The mesh builder instance.</param>
    /// <param name="configureOptions">An action to configure the static peer discovery options.</param>
    /// <returns>The updated mesh builder.</returns>
    /// <exception cref="ArgumentNullException">Thrown if any argument is null.</exception>
    public static IP2pMeshBuilder AddStaticPeerDiscovery(
        this IP2pMeshBuilder builder,
        Action<StaticPeerDiscoveryOptions> configureOptions)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configureOptions);

        var meshId = CrdtStringPool.Shared.GetOrAdd(builder.MeshId);
        var tracker = P2pMeshRegistrationTracker.GetOrCreate(builder.Services);
        if (!tracker.TryRegister(meshId, configureOptions))
        {
            return builder;
        }

        builder.Services.Configure(meshId, configureOptions);

        builder.Services.AddKeyedSingleton<IPeerDiscovery>(meshId, (sp, key) =>
            new StaticPeerDiscovery(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IOptionsMonitor<StaticPeerDiscoveryOptions>>(),
                sp.GetRequiredKeyedService<IPeerHandshakeCoordinator>(key),
                sp.GetRequiredService<ILogger<StaticPeerDiscovery>>(),
                sp.GetService<IMeterFactory>()));

        return builder;
    }
}