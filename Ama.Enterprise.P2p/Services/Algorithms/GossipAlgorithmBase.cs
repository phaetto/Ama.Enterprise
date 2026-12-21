namespace Ama.Enterprise.P2p.Services.Algorithms;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Base orchestrator consolidating rumor-mongering ticks, bounded outbound queue management,
/// broadcast distribution, peer health reporting, and bounded TTL message caching across gossip protocols.
/// </summary>
/// <typeparam name="TMeshState">The per-mesh state type inheriting from <see cref="GossipMeshState{TCacheValue}"/>.</typeparam>
/// <typeparam name="TCacheValue">The value type stored per message identifier in the bounded TTL cache.</typeparam>
public abstract class GossipAlgorithmBase<TMeshState, TCacheValue> : IP2pAlgorithm, IDisposable
    where TMeshState : GossipMeshState<TCacheValue>
{
    private readonly IEnumerable<P2pMeshMetadata> meshes;
    private readonly string protocolDisplayName;
    private readonly bool ownsMeter;
    private int isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="GossipAlgorithmBase{TMeshState, TCacheValue}"/> class.
    /// </summary>
    /// <param name="serviceProvider">The root or mesh service provider.</param>
    /// <param name="meshes">The collection of mesh metadata definitions managed by this instance.</param>
    /// <param name="nodeOptionsMonitor">The monitor providing per-mesh local node configuration.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="meterName">The OpenTelemetry meter name.</param>
    /// <param name="metricPrefix">The OpenTelemetry instrument prefix (for example, <c>p2p.gossip</c>).</param>
    /// <param name="protocolDisplayName">The human-readable protocol name used in log messages.</param>
    protected GossipAlgorithmBase(
        IServiceProvider serviceProvider,
        IEnumerable<P2pMeshMetadata> meshes,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger logger,
        string meterName,
        string metricPrefix,
        string protocolDisplayName)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        ArgumentNullException.ThrowIfNull(meshes);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentException.ThrowIfNullOrWhiteSpace(meterName);
        ArgumentException.ThrowIfNullOrWhiteSpace(metricPrefix);
        ArgumentException.ThrowIfNullOrWhiteSpace(protocolDisplayName);

        ServiceProvider = serviceProvider;
        this.meshes = meshes;
        NodeOptionsMonitor = nodeOptionsMonitor;
        Logger = logger;
        this.protocolDisplayName = protocolDisplayName;

        var meterFactory = serviceProvider.GetService<IMeterFactory>();
        ownsMeter = meterFactory is null;
        Meter = meterFactory?.Create(meterName) ?? new Meter(meterName);

        MessagesSentCounter = Meter.CreateCounter<long>(
            $"{metricPrefix}.messages_sent",
            "messages",
            $"Total messages dispatched through {protocolDisplayName}");

        MessagesReceivedCounter = Meter.CreateCounter<long>(
            $"{metricPrefix}.messages_received",
            "messages",
            $"Total inbound messages received by {protocolDisplayName}");

        PayloadBytesHistogram = Meter.CreateHistogram<long>(
            $"{metricPrefix}.payload_bytes",
            "bytes",
            "Size of outbound payload in bytes");

        Meter.CreateObservableGauge(
            $"{metricPrefix}.queue_size",
            () => ActiveMeshes.Select(kvp => new Measurement<int>(
                kvp.Value.MessageQueue.Count,
                new KeyValuePair<string, object?>("mesh_id", kvp.Key))),
            "messages",
            "Current depth of the outbound network queue");
    }

    /// <summary>
    /// Gets the service provider used to resolve per-mesh keyed dependencies.
    /// </summary>
    protected IServiceProvider ServiceProvider { get; }

    /// <summary>
    /// Gets the options monitor providing per-mesh node settings.
    /// </summary>
    protected IOptionsMonitor<P2pNodeOptions> NodeOptionsMonitor { get; }

    /// <summary>
    /// Gets the logger instance.
    /// </summary>
    protected ILogger Logger { get; }

    /// <summary>
    /// Gets the meter used to register protocol telemetry instruments.
    /// </summary>
    protected Meter Meter { get; }

    /// <summary>
    /// Gets the counter tracking outbound gossip messages sent.
    /// </summary>
    protected Counter<long> MessagesSentCounter { get; }

    /// <summary>
    /// Gets the counter tracking inbound gossip messages received.
    /// </summary>
    protected Counter<long> MessagesReceivedCounter { get; }

    /// <summary>
    /// Gets the histogram tracking outbound broadcast payload sizes in bytes.
    /// </summary>
    protected Histogram<long> PayloadBytesHistogram { get; }

    /// <summary>
    /// Gets the dictionary of currently active mesh runtime states keyed by mesh identifier.
    /// </summary>
    protected ConcurrentDictionary<string, TMeshState> ActiveMeshes { get; } = new(StringComparer.Ordinal);

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        foreach (var mesh in meshes)
        {
            var meshId = mesh.MeshId;
            if (ActiveMeshes.ContainsKey(meshId))
            {
                continue;
            }

            var nodeOptions = NodeOptionsMonitor.Get(meshId);
            Logger.LogInformation("[{MeshId}] Starting {ProtocolName} for node {NodeId}...", meshId, protocolDisplayName, nodeOptions.LocalPeerId);

            var state = CreateMeshState(meshId);
            var loopCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            state.AttachLoopCts(loopCts);
            state.BackgroundLoopTask = Task.Run(() => GossipLoopAsync(meshId, state, loopCts.Token), loopCts.Token);
            OnMeshStarted(meshId, state, loopCts.Token);

            if (!ActiveMeshes.TryAdd(meshId, state))
            {
                state.Dispose();
                continue;
            }

            Logger.LogInformation("[{MeshId}] {ProtocolName} algorithm orchestrator started.", meshId, protocolDisplayName);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var meshIds = ActiveMeshes.Keys.ToList();
        var stopTasks = new List<Task>(meshIds.Count);

        foreach (var meshId in meshIds)
        {
            if (ActiveMeshes.TryRemove(meshId, out var state))
            {
                Logger.LogInformation("[{MeshId}] Stopping {ProtocolName} algorithm orchestrator...", meshId, protocolDisplayName);

                stopTasks.Add(Task.Run(async () =>
                {
                    if (state.LoopCts is not null)
                    {
                        await state.LoopCts.CancelAsync().ConfigureAwait(false);
                    }

                    if (state.BackgroundLoopTask is not null)
                    {
                        try
                        {
                            await state.BackgroundLoopTask.ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                        }
                    }

                    await OnMeshStoppingAsync(meshId, state).ConfigureAwait(false);

                    state.Dispose();

                    Logger.LogInformation("[{MeshId}] {ProtocolName} orchestrator stopped.", meshId, protocolDisplayName);
                }, cancellationToken));
            }
        }

        await Task.WhenAll(stopTasks).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task BroadcastAsync(ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        if (payload.IsEmpty)
        {
            throw new ArgumentException("Payload cannot be empty.", nameof(payload));
        }

        if (ActiveMeshes.IsEmpty)
        {
            return Task.CompletedTask;
        }

        var dispatchTasks = new List<Task>(ActiveMeshes.Count);

        foreach (var kvp in ActiveMeshes)
        {
            var meshId = kvp.Key;
            var state = kvp.Value;
            var runtimeOptions = GetRuntimeOptions(meshId);
            var nodeOptions = NodeOptionsMonitor.Get(meshId);

            var message = new GossipMessage(
                meshId,
                Constants.ProtocolVersion,
                Guid.NewGuid(),
                new PeerId(nodeOptions.LocalPeerId),
                runtimeOptions.DefaultTimeToLive,
                GossipMessageType.Broadcast,
                null,
                payload);

            TagList broadcastTags = default;
            broadcastTags.Add("mesh_id", meshId);
            broadcastTags.Add("message_type", "broadcast");
            MessagesSentCounter.Add(1, in broadcastTags);
            PayloadBytesHistogram.Record(payload.Length, in broadcastTags);

            Logger.LogDebug(
                "[{MeshId}] Wrapping payload and broadcasting newly mapped envelope {MessageId} locally from {NodeId}.",
                meshId,
                message.MessageId,
                nodeOptions.LocalPeerId);

            state.MessageCache.TryAdd(message.MessageId, CreateCacheValue(message), runtimeOptions.MaxCachedItems);
            EnqueueOutboundMessage(state, message, runtimeOptions.MaxOutboundQueueSize);

            dispatchTasks.Add(state.Dispatcher.DispatchAsync(message.MeshId, message.SenderId, message.Payload, cancellationToken));
        }

        return Task.WhenAll(dispatchTasks);
    }

    /// <inheritdoc />
    public async Task ProcessMessageAsync(IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (!ActiveMeshes.TryGetValue(message.MeshId, out var state) || message is not GossipMessage gossipMsg)
        {
            return;
        }

        if (gossipMsg.MessageType is GossipMessageType.Heartbeat or GossipMessageType.Goodbye)
        {
            return;
        }

        RecordInboundMessageReceived(gossipMsg);

        if (await TryHandleControlMessageAsync(gossipMsg.MeshId, state, gossipMsg, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        var runtimeOptions = GetRuntimeOptions(gossipMsg.MeshId);
        if (!state.MessageCache.TryAdd(gossipMsg.MessageId, CreateCacheValue(gossipMsg), runtimeOptions.MaxCachedItems))
        {
            return;
        }

        Logger.LogDebug(
            "[{MeshId}] Evaluating incoming mapped payload {MessageId} from {SenderId}. TTL: {Ttl}",
            gossipMsg.MeshId,
            gossipMsg.MessageId,
            gossipMsg.SenderId.Value,
            gossipMsg.TimeToLive);

        try
        {
            if (state.LoopCts is not null)
            {
                await state.Dispatcher.DispatchAsync(gossipMsg.MeshId, gossipMsg.SenderId, gossipMsg.Payload, state.LoopCts.Token).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            Logger.LogError(ex, "[{MeshId}] Error pushing generic unwrapped payload into localized domain {MessageId}.", gossipMsg.MeshId, gossipMsg.MessageId);
        }

        if (gossipMsg.TimeToLive > 1)
        {
            var forwardedMessage = gossipMsg with { TimeToLive = gossipMsg.TimeToLive - 1 };
            EnqueueOutboundMessage(state, forwardedMessage, runtimeOptions.MaxOutboundQueueSize);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Creates the per-mesh state container for the specified <paramref name="meshId"/>.
    /// </summary>
    /// <param name="meshId">The target mesh identifier.</param>
    /// <returns>A newly initialized mesh state instance.</returns>
    protected abstract TMeshState CreateMeshState(string meshId);

    /// <summary>
    /// Retrieves the normalized runtime gossip parameters for the specified <paramref name="meshId"/>.
    /// </summary>
    /// <param name="meshId">The target mesh identifier.</param>
    /// <returns>The current <see cref="GossipRuntimeOptions"/> for the mesh.</returns>
    protected abstract GossipRuntimeOptions GetRuntimeOptions(string meshId);

    /// <summary>
    /// Creates the value stored inside the bounded TTL cache for a newly observed <see cref="GossipMessage"/>.
    /// </summary>
    /// <param name="message">The gossip message being cached.</param>
    /// <returns>The value to store alongside the message identifier.</returns>
    protected abstract TCacheValue CreateCacheValue(GossipMessage message);

    /// <summary>
    /// Invoked when a mesh starts its background operations, allowing derived classes to launch auxiliary loops.
    /// </summary>
    /// <param name="meshId">The mesh identifier.</param>
    /// <param name="state">The mesh state container.</param>
    /// <param name="loopToken">The cancellation token bound to the mesh lifecycle.</param>
    protected virtual void OnMeshStarted(string meshId, TMeshState state, CancellationToken loopToken)
    {
    }

    /// <summary>
    /// Invoked when a mesh is stopping after its primary gossip loop has completed, allowing derived classes to await auxiliary loops.
    /// </summary>
    /// <param name="meshId">The mesh identifier.</param>
    /// <param name="state">The mesh state container.</param>
    /// <returns>A task representing the asynchronous shutdown hook.</returns>
    protected virtual Task OnMeshStoppingAsync(string meshId, TMeshState state) => Task.CompletedTask;

    /// <summary>
    /// Records inbound message receipt telemetry for a non-heartbeat gossip frame.
    /// </summary>
    /// <param name="message">The received gossip message.</param>
    protected virtual void RecordInboundMessageReceived(GossipMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        MessagesReceivedCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", message.MeshId));
    }

    /// <summary>
    /// Allows derived protocols to intercept and handle control messages (such as digests or pull requests) before standard broadcast processing.
    /// </summary>
    /// <param name="meshId">The mesh identifier.</param>
    /// <param name="state">The mesh state container.</param>
    /// <param name="message">The incoming gossip message.</param>
    /// <param name="cancellationToken">A cancellation token for the operation.</param>
    /// <returns><see langword="true"/> if the message was handled as a control message; otherwise, <see langword="false"/>.</returns>
    protected virtual ValueTask<bool> TryHandleControlMessageAsync(
        string meshId,
        TMeshState state,
        GossipMessage message,
        CancellationToken cancellationToken) => ValueTask.FromResult(false);

    /// <summary>
    /// Sends a gossip message to a target peer via the mesh transport router and updates the peer health reporter.
    /// </summary>
    /// <param name="meshId">The mesh identifier.</param>
    /// <param name="state">The mesh state container.</param>
    /// <param name="peer">The destination peer node.</param>
    /// <param name="message">The gossip message to transmit.</param>
    /// <param name="cancellationToken">A cancellation token for the send operation.</param>
    /// <returns><see langword="true"/> if the message was transmitted without error; otherwise, <see langword="false"/>.</returns>
    protected async ValueTask<bool> TrySendToPeerAsync(
        string meshId,
        TMeshState state,
        PeerNode peer,
        GossipMessage message,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(message);

        if (peer.Endpoint is null)
        {
            return false;
        }

        try
        {
            await state.TransportRouter.SendAsync(peer.Endpoint, message, cancellationToken).ConfigureAwait(false);
            if (state.HealthReporter is not null)
            {
                await state.HealthReporter.ReportSendSuccessAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
            }

            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex)
        {
            Logger.LogWarning(
                ex,
                "[{MeshId}] Failed to send algorithm envelope {MessageId} ({MessageType}) to peer {PeerId}.",
                meshId,
                message.MessageId,
                message.MessageType,
                peer.Id.Value);

            if (state.HealthReporter is not null)
            {
                await state.HealthReporter.ReportSendFailureAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
            }

            return false;
        }
    }

    /// <summary>
    /// Enqueues an outbound gossip message while enforcing the configured maximum queue capacity by dropping oldest queued items.
    /// </summary>
    /// <param name="state">The mesh state container.</param>
    /// <param name="message">The message to enqueue.</param>
    /// <param name="maxQueueSize">The maximum allowed outbound queue depth.</param>
    protected static void EnqueueOutboundMessage(TMeshState state, GossipMessage message, int maxQueueSize)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(message);

        if (maxQueueSize > 0)
        {
            while (state.MessageQueue.Count >= maxQueueSize && state.MessageQueue.TryDequeue(out _))
            {
            }
        }

        state.MessageQueue.Enqueue(message);
    }

    /// <summary>
    /// Validates and pools a mesh identifier string.
    /// </summary>
    /// <param name="meshId">The mesh identifier to validate.</param>
    /// <returns>The pooled mesh identifier string.</returns>
    protected static string ValidateMeshId(string meshId)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        return CrdtStringPool.Shared.GetOrAdd(meshId);
    }

    /// <summary>
    /// Releases managed resources owned by the algorithm instance.
    /// </summary>
    /// <param name="disposing"><see langword="true"/> when called from <see cref="Dispose()"/>.</param>
    protected virtual void Dispose(bool disposing)
    {
        if (!disposing || Interlocked.Exchange(ref isDisposed, 1) != 0)
        {
            return;
        }

        foreach (var state in ActiveMeshes.Values)
        {
            state.Dispose();
        }

        ActiveMeshes.Clear();
        if (ownsMeter)
        {
            Meter.Dispose();
        }
    }

    private async Task GossipLoopAsync(string meshId, TMeshState state, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var options = GetRuntimeOptions(meshId);
                await Task.Delay(options.GossipInterval, cancellationToken).ConfigureAwait(false);

                await PerformGossipTickAsync(meshId, state, options, cancellationToken).ConfigureAwait(false);
                state.MessageCache.PruneExpired(options.CacheRetention);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "[{MeshId}] An error occurred during the algorithm network gossip tick.", meshId);
            }
        }
    }

    private async Task PerformGossipTickAsync(
        string meshId,
        TMeshState state,
        GossipRuntimeOptions options,
        CancellationToken cancellationToken)
    {
        if (state.MessageQueue.IsEmpty)
        {
            return;
        }

        var selectedPeers = await state.PeerSelector.GetPeersAsync(options.Fanout, cancellationToken).ConfigureAwait(false);
        var peers = selectedPeers as IReadOnlyList<PeerNode> ?? selectedPeers.ToList();
        if (peers.Count == 0)
        {
            while (state.MessageQueue.TryDequeue(out _))
            {
            }

            return;
        }

        var messagesToForward = new List<GossipMessage>();
        while (state.MessageQueue.TryDequeue(out var msg))
        {
            messagesToForward.Add(msg);
        }

        if (messagesToForward.Count == 0)
        {
            return;
        }

        var sendTasks = new List<Task>(peers.Count);

        foreach (var peer in peers)
        {
            var currentPeer = peer;

            sendTasks.Add(Task.Run(async () =>
            {
                TagList forwardTags = default;
                forwardTags.Add("mesh_id", meshId);
                forwardTags.Add("message_type", "forward");

                foreach (var currentMessage in messagesToForward)
                {
                    if (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }

                    MessagesSentCounter.Add(1, in forwardTags);
                    var sent = await TrySendToPeerAsync(meshId, state, currentPeer, currentMessage, cancellationToken).ConfigureAwait(false);
                    if (!sent)
                    {
                        break;
                    }
                }
            }, cancellationToken));
        }

        await Task.WhenAll(sendTasks).ConfigureAwait(false);
    }
}