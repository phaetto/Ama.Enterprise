namespace Ama.Enterprise.P2p.Extensions;

using System;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Transports;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Provides extension methods for registering UDP datagram transports on a P2P mesh.
/// </summary>
public static class UdpTransportServiceCollectionExtensions
{
    /// <summary>
    /// Registers the UDP transport, listener, and endpoint for the current P2P mesh.
    /// </summary>
    /// <param name="builder">The P2P mesh builder.</param>
    /// <param name="configureOptions">An optional delegate to configure <see cref="UdpTransportOptions"/>.</param>
    /// <returns>The P2P mesh builder for chaining.</returns>
    public static IP2pMeshBuilder AddUdpTransport(
        this IP2pMeshBuilder builder,
        Action<UdpTransportOptions>? configureOptions = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(builder.Services);

        var meshId = CrdtStringPool.Shared.GetOrAdd(builder.MeshId);
        var tracker = P2pMeshRegistrationTracker.GetOrCreate(builder.Services);
        if (!tracker.TryRegister(meshId, configureOptions))
        {
            return builder;
        }

        if (configureOptions is null)
        {
            builder.Services.Configure<UdpTransportOptions>(meshId, _ => { });
        }
        else
        {
            builder.Services.Configure(meshId, configureOptions);
        }

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<UdpTransportOptions>, UdpTransportOptionsValidator>());

        builder.Services.AddKeyedTransient<PeerEndpoint>(meshId, (sp, key) =>
        {
            var options = sp.GetRequiredService<IOptionsMonitor<UdpTransportOptions>>().Get((string)key!);
            var host = string.Equals(options.ListenHost, "+", StringComparison.OrdinalIgnoreCase)
                ? "localhost"
                : options.ListenHost;
            var port = options.ListenPort > 0
                ? options.ListenPort
                : (sp.GetKeyedService<UdpTransportListener>(key)?.LocalPort ?? 0);

            return new UdpPeerEndpoint(CrdtStringPool.Shared.GetOrAdd(host), port);
        });

        builder.Services.AddKeyedSingleton<ITransport>(meshId, (sp, key) =>
            new UdpTransport(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredKeyedService<IMeshWireEncoder>(key),
                sp.GetRequiredService<ILogger<UdpTransport>>(),
                sp.GetService<System.Diagnostics.Metrics.IMeterFactory>(),
                sp.GetRequiredService<IOptionsMonitor<UdpTransportOptions>>()));

        builder.Services.AddKeyedSingleton<UdpTransportListener>(meshId, (sp, key) =>
            new UdpTransportListener(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IOptionsMonitor<UdpTransportOptions>>(),
                sp.GetRequiredKeyedService<IMeshWireEncoder>(key),
                sp.GetRequiredService<ILogger<UdpTransportListener>>(),
                sp.GetService<System.Diagnostics.Metrics.IMeterFactory>()));

        builder.Services.AddKeyedSingleton<ITransportListener>(meshId, (sp, key) =>
            sp.GetRequiredKeyedService<UdpTransportListener>(key));

        return builder;
    }
}