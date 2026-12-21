namespace Ama.Enterprise.P2p.Services;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

/// <summary>
/// Thin lifecycle orchestrator that starts and stops all configured keyed P2P mesh subsystems across the host lifecycle.
/// </summary>
public sealed class P2pHostedService(
    IServiceProvider serviceProvider,
    IEnumerable<P2pMeshMetadata> meshes,
    ILogger<P2pHostedService> logger,
    IP2pAlgorithm? p2pProtocol = null) : IHostedService
{
    private readonly IServiceProvider serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
    private readonly IEnumerable<P2pMeshMetadata> meshes = meshes ?? throw new ArgumentNullException(nameof(meshes));
    private readonly ILogger<P2pHostedService> logger = logger ?? throw new ArgumentNullException(nameof(logger));
    private readonly IP2pAlgorithm? p2pProtocol = p2pProtocol;

    private readonly ConcurrentDictionary<string, MeshRuntime> activeMeshes = new(StringComparer.Ordinal);

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var startedAlgorithms = new HashSet<IP2pAlgorithm>(ReferenceEqualityComparer.Instance);

        foreach (var mesh in meshes)
        {
            logger.LogInformation("Orchestrating startup for P2P mesh network: {MeshId}", mesh.MeshId);

            var meshAlgorithm = serviceProvider.GetKeyedService<IP2pAlgorithm>(mesh.MeshId) ?? p2pProtocol;
            if (meshAlgorithm is null)
            {
                logger.LogWarning("[{MeshId}] No IP2pAlgorithm is registered for this mesh. Inbound application payloads will be dispatched directly.", mesh.MeshId);
            }
            else if (startedAlgorithms.Add(meshAlgorithm))
            {
                await meshAlgorithm.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            var healthMonitor = serviceProvider.GetRequiredKeyedService<IPeerHealthMonitor>(mesh.MeshId);
            var inboundPipeline = serviceProvider.GetRequiredKeyedService<IInboundMessagePipeline>(mesh.MeshId);
            var discoveryScheduler = serviceProvider.GetRequiredKeyedService<IPeerDiscoveryScheduler>(mesh.MeshId);
            var goodbyeBroadcaster = serviceProvider.GetRequiredKeyedService<IGracefulGoodbyeBroadcaster>(mesh.MeshId);
            var handshaker = serviceProvider.GetKeyedService<IPeerHandshaker>(mesh.MeshId);

            var runtime = new MeshRuntime(
                mesh.MeshId,
                healthMonitor,
                inboundPipeline,
                discoveryScheduler,
                goodbyeBroadcaster,
                handshaker,
                meshAlgorithm);

            activeMeshes[mesh.MeshId] = runtime;

            await healthMonitor.StartAsync(cancellationToken).ConfigureAwait(false);
            await inboundPipeline.StartAsync(cancellationToken).ConfigureAwait(false);

            if (handshaker is not null)
            {
                await handshaker.StartListeningAsync(cancellationToken).ConfigureAwait(false);
            }

            await discoveryScheduler.StartAsync(cancellationToken).ConfigureAwait(false);
        }

        if (p2pProtocol is not null && startedAlgorithms.Add(p2pProtocol))
        {
            await p2pProtocol.StartAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var stoppedAlgorithms = new HashSet<IP2pAlgorithm>(ReferenceEqualityComparer.Instance);
        foreach (var runtime in activeMeshes.Values)
        {
            if (runtime.Algorithm is not null && stoppedAlgorithms.Add(runtime.Algorithm))
            {
                await runtime.Algorithm.StopAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        if (p2pProtocol is not null && stoppedAlgorithms.Add(p2pProtocol))
        {
            await p2pProtocol.StopAsync(cancellationToken).ConfigureAwait(false);
        }

        foreach (var runtime in activeMeshes.Values)
        {
            await runtime.InboundPipeline.StopProcessingAsync(cancellationToken).ConfigureAwait(false);
            await runtime.HealthMonitor.StopAsync(cancellationToken).ConfigureAwait(false);
            await runtime.DiscoveryScheduler.StopPollingAsync(cancellationToken).ConfigureAwait(false);
        }

        foreach (var runtime in activeMeshes.Values)
        {
            await runtime.GoodbyeBroadcaster.BroadcastGoodbyeAsync(cancellationToken).ConfigureAwait(false);
        }

        foreach (var mesh in meshes)
        {
            logger.LogInformation("Orchestrating shutdown for P2P mesh network: {MeshId}", mesh.MeshId);

            if (activeMeshes.TryRemove(mesh.MeshId, out var runtime))
            {
                await StopMeshListenersAsync(runtime, cancellationToken).ConfigureAwait(false);
            }
        }

        foreach (var remaining in activeMeshes.Values)
        {
            await StopMeshListenersAsync(remaining, cancellationToken).ConfigureAwait(false);
        }

        activeMeshes.Clear();
    }

    private static async Task StopMeshListenersAsync(MeshRuntime runtime, CancellationToken cancellationToken)
    {
        await runtime.DiscoveryScheduler.StopAsync(cancellationToken).ConfigureAwait(false);

        if (runtime.Handshaker is not null)
        {
            await runtime.Handshaker.StopListeningAsync(cancellationToken).ConfigureAwait(false);
        }

        await runtime.InboundPipeline.StopAsync(cancellationToken).ConfigureAwait(false);
    }

    private readonly record struct MeshRuntime(
        string MeshId,
        IPeerHealthMonitor HealthMonitor,
        IInboundMessagePipeline InboundPipeline,
        IPeerDiscoveryScheduler DiscoveryScheduler,
        IGracefulGoodbyeBroadcaster GoodbyeBroadcaster,
        IPeerHandshaker? Handshaker,
        IP2pAlgorithm? Algorithm);
}