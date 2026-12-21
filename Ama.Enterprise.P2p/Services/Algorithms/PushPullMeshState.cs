namespace Ama.Enterprise.P2p.Services.Algorithms;

using System;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Services.Core;

/// <summary>
/// Extends <see cref="GossipMeshState{TCacheValue}"/> with peer registry access and background digest loop tracking for Push-Pull gossip.
/// </summary>
public sealed class PushPullMeshState : GossipMeshState<GossipMessage>
{
    /// <summary>
    /// Initializes a new instance of the <see cref="PushPullMeshState"/> class.
    /// </summary>
    /// <param name="transportRouter">The outbound transport router for the mesh.</param>
    /// <param name="peerSelector">The peer selector providing fanout and digest targets.</param>
    /// <param name="dispatcher">The application payload dispatcher for inbound and local payloads.</param>
    /// <param name="peerRegistry">The peer registry used to resolve sender endpoints for pull requests and direct fulfillments.</param>
    /// <param name="healthReporter">An optional peer health reporter tracking send successes and failures.</param>
    /// <param name="timeProvider">An optional monotonic time provider for cache TTL tracking.</param>
    public PushPullMeshState(
        ITransportRouter transportRouter,
        IPeerSelector peerSelector,
        IApplicationPayloadDispatcher dispatcher,
        IPeerRegistry peerRegistry,
        IPeerHealthReporter? healthReporter,
        TimeProvider? timeProvider = null)
        : base(transportRouter, peerSelector, dispatcher, healthReporter, timeProvider)
    {
        ArgumentNullException.ThrowIfNull(peerRegistry);
        PeerRegistry = peerRegistry;
    }

    /// <summary>
    /// Gets the peer registry used to resolve direct peer endpoints.
    /// </summary>
    public IPeerRegistry PeerRegistry { get; }

    /// <summary>
    /// Gets or sets the background push-pull anti-entropy digest loop task.
    /// </summary>
    public Task? PushPullLoopTask { get; set; }
}