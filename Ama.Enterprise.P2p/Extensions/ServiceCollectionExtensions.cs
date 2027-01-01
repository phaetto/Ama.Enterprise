namespace Ama.Enterprise.P2p.Extensions;

using System;
using System.Linq;
using System.Text.Json.Serialization.Metadata;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.Licensing.Extensions;
using Ama.Enterprise.P2p.Models;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Provides extension methods for registering generic P2P meshes.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Initiates the registration of a new P2P mesh network profile under the given identifier.
    /// </summary>
    public static IP2pMeshBuilder AddP2pMesh(
        this IServiceCollection services, 
        string meshId, 
        Action<P2pNodeOptions>? configureNodeOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        meshId = CrdtStringPool.Shared.GetOrAdd(meshId);

        var tracker = P2pMeshRegistrationTracker.GetOrCreate(services);
        if (!tracker.TryRegister(meshId, configureNodeOptions))
        {
            return new P2pMeshBuilder(services, meshId);
        }

        if (configureNodeOptions is null)
        {
            services.Configure<P2pNodeOptions>(meshId, _ => { });
        }
        else
        {
            services.Configure(meshId, configureNodeOptions);
        }

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<P2pNodeOptions>, P2pNodeOptionsValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<FailureDetectorOptions>, FailureDetectorOptionsValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<WireEncoderOptions>, WireEncoderOptionsValidator>());

        services.AddAmaEnterpriseLicense();

        if (!services.Any(s => s.ServiceType == typeof(P2pHostedService) || s.ImplementationType == typeof(P2pHostedService)))
        {
            services.AddSingleton<P2pHostedService>();
            services.AddSingleton<Microsoft.Extensions.Hosting.IHostedService>(sp => sp.GetRequiredService<P2pHostedService>());
        }

        if (!services.Any(s => s.ImplementationType == typeof(DirectMessageSender)))
        {
            services.TryAddSingleton<IDirectMessageSender, DirectMessageSender>();
        }

        if (!services.Any(s => s.ImplementationType == typeof(P2pRpcCorrelator)))
        {
            services.TryAddSingleton<IP2pRpcCorrelator, P2pRpcCorrelator>();
        }

        var crdtKey = CrdtStringPool.Shared.GetOrAdd("Ama.CRDT");
        if (!services.Any(s => s.ServiceType == typeof(IJsonTypeInfoResolver) && s.ServiceKey as string == crdtKey && s.ImplementationInstance == P2pJsonSerializerContext.Default))
        {
            services.AddKeyedSingleton<IJsonTypeInfoResolver>(crdtKey, P2pJsonSerializerContext.Default);
        }

        services.TryAddSingleton<IPeerRegistry>(sp =>
            new InMemoryPeerRegistry(
                sp,
                sp.GetRequiredService<ILogger<InMemoryPeerRegistry>>(),
                sp.GetService<ICrdtStringPool>()));

        services.TryAddKeyedSingleton<IMeshWireEncoder>(meshId, (sp, key) =>
            new MeshWireEncoder(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IOptionsMonitor<WireEncoderOptions>>(),
                sp.GetRequiredService<ICrdtSerializer>(),
                sp.GetRequiredService<ILogger<MeshWireEncoder>>()));

        services.AddKeyedSingleton<IInboundMessageQueue<IMeshMessage>>(meshId, (sp, key) =>
            new InboundMessageQueue<IMeshMessage>());

        services.AddKeyedSingleton<IPeerAuthenticator>(meshId, (sp, key) =>
            new PassThroughPeerAuthenticator(
                CrdtStringPool.Shared.GetOrAdd((string)key!), 
                sp.GetRequiredService<ILogger<PassThroughPeerAuthenticator>>()));

        services.AddKeyedSingleton<IPeerSelector>(meshId, (sp, key) =>
            new RandomPeerSelector(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredService<ILogger<RandomPeerSelector>>()));

        services.AddKeyedSingleton<IFailureDetector>(meshId, (sp, key) =>
            new TimeBasedFailureDetector(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IOptionsMonitor<FailureDetectorOptions>>(),
                sp.GetRequiredService<ILogger<TimeBasedFailureDetector>>(),
                sp.GetService<System.Diagnostics.Metrics.IMeterFactory>(),
                sp.GetService<TimeProvider>()));

        services.TryAddKeyedSingleton<IPeerHealthReporter>(meshId, (sp, key) =>
            new PeerHealthReporter(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredKeyedService<IFailureDetector>(key),
                sp.GetRequiredService<ILogger<PeerHealthReporter>>()));
        
        services.TryAddKeyedSingleton<IPeerHandshakeCoordinator>(meshId, (sp, key) =>
            new PeerHandshakeCoordinator(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                () => sp.GetRequiredKeyedService<PeerEndpoint>(key),
                () => sp.GetRequiredKeyedService<IPeerHandshaker>(key),
                sp.GetRequiredKeyedService<IPeerAuthenticator>(key),
                sp.GetRequiredKeyedService<IFailureDetector>(key),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredService<ILogger<PeerHandshakeCoordinator>>()));

        services.AddKeyedSingleton(meshId, (sp, key) =>
            new TransportRouter(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                () => sp.GetKeyedServices<ITransport>(key).ToArray(),
                sp.GetService<System.Diagnostics.Metrics.IMeterFactory>()));

        services.AddSingleton<IPeerTopologyObserver>(sp =>
            sp.GetRequiredKeyedService<TransportRouter>(meshId));

        services.AddKeyedSingleton<ITransportRouter>(meshId, (sp, key) =>
            sp.GetRequiredKeyedService<TransportRouter>(key));

        services.AddKeyedSingleton<IApplicationPayloadDispatcher>(meshId, (sp, key) =>
            new ApplicationPayloadDispatcher(
                sp.GetKeyedServices<IApplicationPayloadHandler>(key),
                sp.GetRequiredService<ILogger<ApplicationPayloadDispatcher>>()));

        services.TryAddKeyedSingleton<IPeerHealthMonitor>(meshId, (sp, key) =>
            new PeerHealthMonitor(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredKeyedService<IFailureDetector>(key),
                sp.GetRequiredKeyedService<IPeerHealthReporter>(key),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                sp.GetRequiredService<ILogger<PeerHealthMonitor>>(),
                sp.GetService<IOptionsMonitor<FailureDetectorOptions>>(),
                sp.GetKeyedService<ITransportRouter>(key),
                sp.GetKeyedService<TransportRouter>(key)));

        services.AddSingleton<IPeerTopologyObserver>(sp =>
            sp.GetRequiredKeyedService<IPeerHealthMonitor>(meshId));

        services.TryAddKeyedSingleton<IPeerDiscoveryScheduler>(meshId, (sp, key) =>
            new PeerDiscoveryScheduler(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                sp.GetRequiredService<ILogger<PeerDiscoveryScheduler>>(),
                sp.GetKeyedService<IPeerDiscovery>(key)));

        services.AddSingleton<IPeerTopologyObserver>(sp =>
            sp.GetRequiredKeyedService<IPeerDiscoveryScheduler>(meshId));

        services.TryAddKeyedSingleton<IGracefulGoodbyeBroadcaster>(meshId, (sp, key) =>
            new GracefulGoodbyeBroadcaster(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                sp.GetRequiredService<ILogger<GracefulGoodbyeBroadcaster>>(),
                sp.GetKeyedService<ITransportRouter>(key)));

        services.TryAddKeyedSingleton<IInboundMessagePipeline>(meshId, (sp, key) =>
            new InboundMessagePipeline(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredKeyedService<IPeerHealthReporter>(key),
                sp.GetRequiredKeyedService<IPeerHealthMonitor>(key),
                sp.GetRequiredKeyedService<IApplicationPayloadDispatcher>(key),
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                sp.GetRequiredService<ILogger<InboundMessagePipeline>>(),
                sp.GetKeyedService<IInboundMessageQueue<IMeshMessage>>(key),
                sp.GetKeyedServices<ITransportListener>(key),
                sp.GetKeyedService<IP2pAlgorithm>(key) ?? sp.GetService<IP2pAlgorithm>()));

        services.AddSingleton(new P2pMeshMetadata(meshId));

        return new P2pMeshBuilder(services, meshId);
    }

    /// <summary>
    /// Configures the failure detector options explicitly allocating custom limits like HeartbeatInterval decoupled from overarching protocol constraints.
    /// </summary>
    public static IP2pMeshBuilder ConfigureFailureDetector(
        this IP2pMeshBuilder builder, 
        Action<FailureDetectorOptions> configureOptions)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configureOptions);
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

        builder.Services.Configure(meshId, configureOptions);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<FailureDetectorOptions>, FailureDetectorOptionsValidator>());

        return builder;
    }
}