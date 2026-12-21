namespace Ama.Enterprise.P2p.Extensions;

using System;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Algorithms;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Provides extension methods for registering generic Gossip algorithm components.
/// </summary>
public static class GossipNetworkServiceCollectionExtensions
{
    /// <summary>
    /// Registers the specific Gossip network protocol orchestrators for the current mesh.
    /// </summary>
    public static IP2pMeshBuilder AddGossipNetwork(
        this IP2pMeshBuilder builder, 
        Action<GossipOptions>? configureOptions = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(builder.Services);

        if (string.IsNullOrWhiteSpace(builder.MeshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(builder));
        }

        var meshId = CrdtStringPool.Shared.GetOrAdd(builder.MeshId);
        var tracker = P2pMeshRegistrationTracker.GetOrCreate(builder.Services);
        if (!tracker.TryRegister(meshId, configureOptions))
        {
            return builder;
        }

        if (configureOptions is null)
        {
            builder.Services.Configure<GossipOptions>(meshId, _ => { });
        }
        else
        {
            builder.Services.Configure(meshId, configureOptions);
        }

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<GossipOptions>, GossipOptionsValidator>());
        builder.Services.TryAddKeyedSingleton<IP2pAlgorithm>(meshId, (sp, key) =>
            new GossipAlgorithm(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp,
                sp.GetRequiredService<IOptionsMonitor<GossipOptions>>(),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                sp.GetRequiredService<ILogger<GossipAlgorithm>>()));

        return builder;
    }
}