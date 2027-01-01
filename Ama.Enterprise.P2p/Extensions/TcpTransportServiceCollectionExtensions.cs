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
/// Provides extension methods for registering TCP transports on a P2P mesh.
/// </summary>
public static class TcpTransportServiceCollectionExtensions
{
    /// <summary>
    /// Registers the TCP transport, listener, and endpoint for the current P2P mesh.
    /// </summary>
    /// <param name="builder">The P2P mesh builder.</param>
    /// <param name="configureOptions">An optional delegate to configure <see cref="TcpTransportOptions"/>.</param>
    /// <returns>The P2P mesh builder for chaining.</returns>
    public static IP2pMeshBuilder AddTcpTransport(
        this IP2pMeshBuilder builder,
        Action<TcpTransportOptions>? configureOptions = null)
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
            builder.Services.Configure<TcpTransportOptions>(meshId, _ => { });
        }
        else
        {
            builder.Services.Configure(meshId, configureOptions);
        }

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<TcpTransportOptions>, TcpTransportOptionsValidator>());

        builder.Services.AddKeyedTransient<PeerEndpoint>(meshId, (sp, key) =>
        {
            var options = sp.GetRequiredService<IOptionsMonitor<TcpTransportOptions>>().Get((string)key!);
            var host = string.Equals(options.ListenHost, "+", StringComparison.OrdinalIgnoreCase)
                ? "localhost"
                : options.ListenHost;
            var port = options.ListenPort > 0
                ? options.ListenPort
                : (sp.GetKeyedService<TcpTransportListener>(key)?.LocalPort ?? 0);

            return new TcpPeerEndpoint(CrdtStringPool.Shared.GetOrAdd(host), port);
        });

        builder.Services.AddKeyedSingleton<ITransport>(meshId, (sp, key) =>
        {
            var transport = new TcpTransport(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredKeyedService<IMeshWireEncoder>(key),
                sp.GetRequiredService<ILogger<TcpTransport>>(),
                sp.GetService<System.Diagnostics.Metrics.IMeterFactory>(),
                sp.GetRequiredService<IOptionsMonitor<TcpTransportOptions>>());

            sp.GetKeyedService<TransportRouter>(key)?.TrackActiveTransport(transport);
            return transport;
        });

        builder.Services.AddKeyedSingleton<TcpTransportListener>(meshId, (sp, key) =>
            new TcpTransportListener(
                CrdtStringPool.Shared.GetOrAdd((string)key!),
                sp.GetRequiredService<IOptionsMonitor<TcpTransportOptions>>(),
                sp.GetRequiredKeyedService<IMeshWireEncoder>(key),
                sp.GetRequiredService<ILogger<TcpTransportListener>>(),
                sp.GetService<System.Diagnostics.Metrics.IMeterFactory>()));

        builder.Services.AddKeyedSingleton<ITransportListener>(meshId, (sp, key) =>
            sp.GetRequiredKeyedService<TcpTransportListener>(key));

        return builder;
    }
}