namespace Ama.Enterprise.P2p.Services.Algorithms;

using System;
using System.Collections.Generic;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Orchestrates the rumor-mongering Gossip protocol algorithm across one or more configured meshes.
/// </summary>
public sealed class GossipAlgorithm : GossipAlgorithmBase<GossipMeshState<byte>, byte>
{
    private readonly IOptionsMonitor<GossipOptions> gossipOptionsMonitor;

    /// <summary>
    /// Initializes a new instance of the <see cref="GossipAlgorithm"/> class scoped to a single mesh identifier.
    /// </summary>
    public GossipAlgorithm(
        string meshId,
        IServiceProvider serviceProvider,
        IOptionsMonitor<GossipOptions> gossipOptionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<GossipAlgorithm> logger)
        : this(
            serviceProvider,
            [new P2pMeshMetadata(ValidateMeshId(meshId))],
            gossipOptionsMonitor,
            nodeOptionsMonitor,
            logger)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="GossipAlgorithm"/> class.
    /// </summary>
    public GossipAlgorithm(
        IServiceProvider serviceProvider,
        IEnumerable<P2pMeshMetadata> meshes,
        IOptionsMonitor<GossipOptions> gossipOptionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<GossipAlgorithm> logger)
        : base(
            serviceProvider,
            meshes,
            nodeOptionsMonitor,
            logger,
            meterName: "Ama.Enterprise.P2p.Gossip",
            metricPrefix: "p2p.gossip",
            protocolDisplayName: "Gossip Protocol")
    {
        this.gossipOptionsMonitor = gossipOptionsMonitor ?? throw new ArgumentNullException(nameof(gossipOptionsMonitor));
    }

    /// <inheritdoc />
    protected override GossipMeshState<byte> CreateMeshState(string meshId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        return new GossipMeshState<byte>(
            ServiceProvider.GetRequiredKeyedService<ITransportRouter>(meshId),
            ServiceProvider.GetRequiredKeyedService<IPeerSelector>(meshId),
            ServiceProvider.GetRequiredKeyedService<IApplicationPayloadDispatcher>(meshId),
            ServiceProvider.GetKeyedService<IPeerHealthReporter>(meshId),
            ServiceProvider.GetService<TimeProvider>());
    }

    /// <inheritdoc />
    protected override GossipRuntimeOptions GetRuntimeOptions(string meshId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        var options = gossipOptionsMonitor.Get(meshId);
        return new GossipRuntimeOptions(
            options.GossipInterval,
            options.Fanout,
            options.DefaultTimeToLive,
            options.SeenMessageRetention,
            options.MaxSeenMessages,
            options.MaxOutboundQueueSize);
    }

    /// <inheritdoc />
    protected override byte CreateCacheValue(GossipMessage message) => 0;
}