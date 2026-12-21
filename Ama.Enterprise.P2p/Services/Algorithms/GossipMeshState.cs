namespace Ama.Enterprise.P2p.Services.Algorithms;

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Services.Core;

/// <summary>
/// Holds the per-mesh runtime dependencies, outbound message queue, bounded deduplication/message cache, and background loop state for gossip algorithms.
/// </summary>
/// <typeparam name="TCacheValue">The value type stored per message identifier in the bounded TTL cache.</typeparam>
public class GossipMeshState<TCacheValue> : IDisposable
{
    /// <summary>
    /// Initializes a new instance of the <see cref="GossipMeshState{TCacheValue}"/> class.
    /// </summary>
    /// <param name="transportRouter">The outbound transport router for the mesh.</param>
    /// <param name="peerSelector">The peer selector providing fanout targets.</param>
    /// <param name="dispatcher">The application payload dispatcher for inbound and local payloads.</param>
    /// <param name="healthReporter">An optional peer health reporter tracking send successes and failures.</param>
    /// <param name="timeProvider">An optional monotonic time provider for cache TTL tracking.</param>
    public GossipMeshState(
        ITransportRouter transportRouter,
        IPeerSelector peerSelector,
        IApplicationPayloadDispatcher dispatcher,
        IPeerHealthReporter? healthReporter,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(transportRouter);
        ArgumentNullException.ThrowIfNull(peerSelector);
        ArgumentNullException.ThrowIfNull(dispatcher);

        TransportRouter = transportRouter;
        PeerSelector = peerSelector;
        Dispatcher = dispatcher;
        HealthReporter = healthReporter;
        MessageCache = new BoundedTtlCache<Guid, TCacheValue>(timeProvider: timeProvider);
    }

    /// <summary>
    /// Gets the outbound transport router for the mesh.
    /// </summary>
    public ITransportRouter TransportRouter { get; }

    /// <summary>
    /// Gets the peer selector used during rumor-mongering rounds.
    /// </summary>
    public IPeerSelector PeerSelector { get; }

    /// <summary>
    /// Gets the local application payload dispatcher.
    /// </summary>
    public IApplicationPayloadDispatcher Dispatcher { get; }

    /// <summary>
    /// Gets the optional peer health reporter for the mesh.
    /// </summary>
    public IPeerHealthReporter? HealthReporter { get; }

    /// <summary>
    /// Gets the bounded TTL cache used for message deduplication and optional fulfillment caching.
    /// </summary>
    public BoundedTtlCache<Guid, TCacheValue> MessageCache { get; }

    /// <summary>
    /// Gets the bounded outbound rumor-mongering message queue.
    /// </summary>
    public ConcurrentQueue<GossipMessage> MessageQueue { get; } = new();

    /// <summary>
    /// Gets or sets the cancellation token source controlling the mesh background loops.
    /// </summary>
    public CancellationTokenSource? LoopCts { get; set; }

    /// <summary>
    /// Gets or sets the background rumor-mongering loop task.
    /// </summary>
    public Task? BackgroundLoopTask { get; set; }

    /// <inheritdoc />
    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Releases managed resources associated with the mesh state.
    /// </summary>
    /// <param name="disposing"><see langword="true"/> when called from <see cref="Dispose()"/>.</param>
    protected virtual void Dispose(bool disposing)
    {
        if (!disposing)
        {
            return;
        }

        var cts = Interlocked.Exchange(ref fieldLoopCts, null);
        if (cts is not null)
        {
            if (!cts.IsCancellationRequested)
            {
                cts.Cancel();
            }

            cts.Dispose();
        }

        MessageCache.Clear();
        while (MessageQueue.TryDequeue(out _))
        {
        }
    }

    private CancellationTokenSource? fieldLoopCts;

    internal void AttachLoopCts(CancellationTokenSource cts)
    {
        LoopCts = cts;
        Volatile.Write(ref fieldLoopCts, cts);
    }
}