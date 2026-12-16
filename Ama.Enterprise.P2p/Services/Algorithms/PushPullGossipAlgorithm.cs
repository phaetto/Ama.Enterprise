namespace Ama.Enterprise.P2p.Services.Algorithms;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Orchestrates the Push-Pull Gossip protocol algorithm across multiple meshes.
/// Supports deterministic anti-entropy through explicitly targeted push digest and pull request mechanics.
/// </summary>
/// <remarks>
/// Initializes a new instance of the <see cref="PushPullGossipAlgorithm"/> class.
/// </remarks>
public sealed class PushPullGossipAlgorithm : IP2pAlgorithm, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly IEnumerable<P2pMeshMetadata> meshes;
    private readonly IOptionsMonitor<PushPullGossipOptions> pushPullOptionsMonitor;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly ILogger<PushPullGossipAlgorithm> logger;

    private readonly ConcurrentDictionary<string, ProtocolState> activeMeshes = new();

    private readonly Meter meter;
    private readonly Counter<long> messagesSentCounter;
    private readonly Counter<long> messagesReceivedCounter;
    private readonly Counter<long> digestsSentCounter;
    private readonly Counter<long> pullRequestsSentCounter;
    private readonly Counter<long> directFulfillmentsCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    public PushPullGossipAlgorithm(
        IServiceProvider serviceProvider,
        IEnumerable<P2pMeshMetadata> meshes,
        IOptionsMonitor<PushPullGossipOptions> pushPullOptionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<PushPullGossipAlgorithm> logger)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.meshes = meshes ?? throw new ArgumentNullException(nameof(meshes));
        this.pushPullOptionsMonitor = pushPullOptionsMonitor ?? throw new ArgumentNullException(nameof(pushPullOptionsMonitor));
        this.nodeOptionsMonitor = nodeOptionsMonitor ?? throw new ArgumentNullException(nameof(nodeOptionsMonitor));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        var meterFactory = serviceProvider.GetService<IMeterFactory>();
        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.PushPullGossip") 
            ?? new Meter("Ama.Enterprise.P2p.PushPullGossip");

        this.messagesSentCounter = this.meter.CreateCounter<long>(
            "p2p.pushpull.messages_sent", 
            "messages", 
            "Total messages dispatched through push-pull gossip");
            
        this.messagesReceivedCounter = this.meter.CreateCounter<long>(
            "p2p.pushpull.messages_received", 
            "messages", 
            "Total inbound messages received by push-pull gossip");
            
        this.digestsSentCounter = this.meter.CreateCounter<long>(
            "p2p.pushpull.digests_sent", 
            "digests", 
            "Total periodic digest structures explicitly dispatched");
            
        this.pullRequestsSentCounter = this.meter.CreateCounter<long>(
            "p2p.pushpull.pull_requests_sent", 
            "requests", 
            "Total explicit pull requests targeting missing payloads");
            
        this.directFulfillmentsCounter = this.meter.CreateCounter<long>(
            "p2p.pushpull.direct_fulfillments", 
            "messages", 
            "Total missing explicit payloads fulfilled point-to-point");
            
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.pushpull.payload_bytes", 
            "bytes", 
            "Size of outbound payload in bytes");

        this.meter.CreateObservableGauge(
            "p2p.pushpull.queue_size", 
            () => activeMeshes.Select(kvp => new Measurement<int>(
                kvp.Value.MessageQueue.Count, 
                new KeyValuePair<string, object?>("mesh_id", kvp.Key))), 
            "messages", 
            "Current depth of the outbound network queue");

        this.meter.CreateObservableGauge(
            "p2p.pushpull.cache_size", 
            () => activeMeshes.Select(kvp => new Measurement<int>(
                kvp.Value.MessageCache.Count, 
                new KeyValuePair<string, object?>("mesh_id", kvp.Key))), 
            "messages", 
            "Current count of temporarily cached messages available for fulfillment");
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        foreach (var mesh in meshes)
        {
            var meshId = mesh.MeshId;
            if (activeMeshes.ContainsKey(meshId))
            {
                continue;
            }

            var nodeOptions = nodeOptionsMonitor.Get(meshId);
            logger.LogInformation("[{MeshId}] Starting Push-Pull Gossip Protocol for node {NodeId}...", meshId, nodeOptions.LocalPeerId);

            var state = new ProtocolState(
                serviceProvider.GetRequiredKeyedService<ITransportRouter>(meshId),
                serviceProvider.GetRequiredKeyedService<IPeerSelector>(meshId),
                serviceProvider.GetRequiredKeyedService<IApplicationPayloadDispatcher>(meshId),
                serviceProvider.GetRequiredService<IPeerRegistry>(),
                serviceProvider.GetKeyedService<IFailureDetector>(meshId)
            );

            state.LoopCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            state.BackgroundLoopTask = Task.Run(() => GossipLoopAsync(meshId, state, state.LoopCts.Token), state.LoopCts.Token);
            state.PushPullLoopTask = Task.Run(() => PushPullLoopAsync(meshId, state, state.LoopCts.Token), state.LoopCts.Token);

            activeMeshes.TryAdd(meshId, state);

            logger.LogInformation("[{MeshId}] Push-Pull Gossip Protocol algorithm orchestrator started.", meshId);
        }
        
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var stopTasks = new List<Task>();
        var meshIds = activeMeshes.Keys.ToList();

        foreach (var meshId in meshIds)
        {
            if (activeMeshes.TryRemove(meshId, out var state))
            {
                logger.LogInformation("[{MeshId}] Stopping Push-Pull Gossip Protocol algorithm orchestrator...", meshId);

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
                        catch (OperationCanceledException) { }
                    }

                    if (state.PushPullLoopTask is not null)
                    {
                        try
                        {
                            await state.PushPullLoopTask.ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) { }
                    }

                    state.Dispose();

                    logger.LogInformation("[{MeshId}] Push-Pull Gossip Protocol orchestrator stopped.", meshId);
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

        if (activeMeshes.IsEmpty)
        {
            return Task.CompletedTask;
        }

        var dispatchTasks = new List<Task>();

        foreach (var kvp in activeMeshes)
        {
            var meshId = kvp.Key;
            var state = kvp.Value;
            var options = pushPullOptionsMonitor.Get(meshId);
            var nodeOptions = nodeOptionsMonitor.Get(meshId);

            var message = new GossipMessage(
                meshId,
                Constants.ProtocolVersion,
                Guid.NewGuid(),
                new PeerId(nodeOptions.LocalPeerId),
                options.DefaultTimeToLive,
                GossipMessageType.Broadcast,
                null,
                payload);

            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId), new("message_type", "broadcast") };
            messagesSentCounter.Add(1, tags);
            payloadBytesHistogram.Record(payload.Length, tags);

            logger.LogDebug("[{MeshId}] Wrapping payload and broadcasting newly mapped envelope {MessageId} locally from {NodeId}.", meshId, message.MessageId, nodeOptions.LocalPeerId);

            TryCacheMessage(state, message, options);
            EnqueueOutboundMessage(state, message, options.MaxOutboundQueueSize);

            dispatchTasks.Add(state.Dispatcher.DispatchAsync(message.MeshId, message.SenderId, message.Payload, cancellationToken));
        }

        return Task.WhenAll(dispatchTasks);
    }

    /// <inheritdoc />
    public async Task ProcessMessageAsync(IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (activeMeshes.TryGetValue(message.MeshId, out var state) && message is GossipMessage gossipMsg)
        {
            if (gossipMsg.MessageType is GossipMessageType.Heartbeat or GossipMessageType.Goodbye)
            {
                return;
            }

            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", gossipMsg.MeshId), new("message_type", gossipMsg.MessageType.ToString()) };
            messagesReceivedCounter.Add(1, tags);

            if (gossipMsg.MessageType == GossipMessageType.Digest)
            {
                await HandleDigestAsync(gossipMsg.MeshId, state, gossipMsg).ConfigureAwait(false);
                return;
            }

            if (gossipMsg.MessageType == GossipMessageType.PullRequest)
            {
                await HandlePullRequestAsync(gossipMsg.MeshId, state, gossipMsg).ConfigureAwait(false);
                return;
            }

            logger.LogDebug("[{MeshId}] Analyzing mapped P2P algorithm payload {MessageId} from {SenderId}. TTL: {Ttl}", gossipMsg.MeshId, gossipMsg.MessageId, gossipMsg.SenderId.Value, gossipMsg.TimeToLive);

            var options = pushPullOptionsMonitor.Get(gossipMsg.MeshId);
            if (!TryCacheMessage(state, gossipMsg, options))
            {
                return;
            }

            try
            {
                if (state.LoopCts is not null)
                {
                    await state.Dispatcher.DispatchAsync(gossipMsg.MeshId, gossipMsg.SenderId, gossipMsg.Payload, state.LoopCts.Token).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] Error pushing generic unwrapped payload into localized domain {MessageId}.", gossipMsg.MeshId, gossipMsg.MessageId);
            }

            if (gossipMsg.TimeToLive > 1)
            {
                var forwardedMessage = gossipMsg with { TimeToLive = gossipMsg.TimeToLive - 1 };
                EnqueueOutboundMessage(state, forwardedMessage, options.MaxOutboundQueueSize);
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        foreach (var state in activeMeshes.Values)
        {
            state.Dispose();
        }

        activeMeshes.Clear();
        meter.Dispose();
    }

    private async Task GossipLoopAsync(string meshId, ProtocolState state, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var options = pushPullOptionsMonitor.Get(meshId);
                await Task.Delay(options.GossipInterval, cancellationToken).ConfigureAwait(false);

                await PerformGossipTickAsync(meshId, state, options, cancellationToken).ConfigureAwait(false);
                
                CleanupMessageCache(state, options);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] An error occurred during the algorithm network gossip tick.", meshId);
            }
        }
    }

    private async Task PushPullLoopAsync(string meshId, ProtocolState state, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var options = pushPullOptionsMonitor.Get(meshId);
                if (!options.EnablePushPull)
                {
                    await Task.Delay(options.PushPullDisabledDelay, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                await Task.Delay(options.PushPullInterval, cancellationToken).ConfigureAwait(false);

                await PerformPushPullTickAsync(meshId, state, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] An error occurred during the push-pull digest tick.", meshId);
            }
        }
    }

    private async Task PerformGossipTickAsync(string meshId, ProtocolState state, PushPullGossipOptions options, CancellationToken cancellationToken)
    {
        if (state.MessageQueue.IsEmpty) return;

        var peers = (await state.PeerSelector.GetPeersAsync(options.Fanout, cancellationToken).ConfigureAwait(false)).ToList();
        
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

        if (messagesToForward.Count == 0) return;

        var sendTasks = new List<Task>(peers.Count);
        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId), new("message_type", "forward") };

        foreach (var peer in peers)
        {
            var currentPeer = peer;

            sendTasks.Add(Task.Run(async () =>
            {
                foreach (var currentMessage in messagesToForward)
                {
                    if (cancellationToken.IsCancellationRequested) break;

                    try
                    {
                        messagesSentCounter.Add(1, tags);
                        await state.TransportRouter.SendAsync(currentPeer.Endpoint, currentMessage, cancellationToken).ConfigureAwait(false);
                        if (state.FailureDetector is not null)
                        {
                            await state.FailureDetector.RecordSendSuccessAsync(currentPeer.Id, CancellationToken.None).ConfigureAwait(false);
                        }
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        logger.LogWarning(ex, "[{MeshId}] Failed to send algorithm envelope {MessageId} to peer {PeerId}.", meshId, currentMessage.MessageId, currentPeer.Id.Value);
                        await ReportPeerSendFailureAsync(meshId, state, currentPeer).ConfigureAwait(false);
                        break;
                    }
                }
            }, cancellationToken));
        }

        await Task.WhenAll(sendTasks).ConfigureAwait(false);
    }

    private async Task PerformPushPullTickAsync(string meshId, ProtocolState state, CancellationToken cancellationToken)
    {
        var options = pushPullOptionsMonitor.Get(meshId);
        var peers = (await state.PeerSelector.GetPeersAsync(1, cancellationToken).ConfigureAwait(false)).ToList();
        
        if (peers.Count == 0) return;

        var targetPeer = peers[0];
        var recentIds = state.MessageCache.Keys.Take(options.MaxDigestSize).ToArray();
        
        if (recentIds.Length == 0) return;

        var nodeOptions = nodeOptionsMonitor.Get(meshId);

        var digestMessage = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(nodeOptions.LocalPeerId),
            1,
            GossipMessageType.Digest,
            recentIds,
            ReadOnlyMemory<byte>.Empty
        );

        try
        {
            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
            digestsSentCounter.Add(1, tags);
            await state.TransportRouter.SendAsync(targetPeer.Endpoint, digestMessage, cancellationToken).ConfigureAwait(false);
            if (state.FailureDetector is not null)
            {
                await state.FailureDetector.RecordSendSuccessAsync(targetPeer.Id, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "[{MeshId}] Failed to send push-pull digest to peer {PeerId}.", meshId, targetPeer.Id.Value);
            await ReportPeerSendFailureAsync(meshId, state, targetPeer).ConfigureAwait(false);
        }
    }

    private async Task HandleDigestAsync(string meshId, ProtocolState state, GossipMessage message)
    {
        if (message.DigestIds is null || message.DigestIds.Length == 0) return;

        var missingIds = new List<Guid>();
        foreach (var id in message.DigestIds)
        {
            if (!state.MessageCache.ContainsKey(id))
            {
                missingIds.Add(id);
            }
        }

        if (missingIds.Count > 0)
        {
            var nodeOptions = nodeOptionsMonitor.Get(meshId);
            var pullRequest = new GossipMessage(
                meshId,
                Constants.ProtocolVersion,
                Guid.NewGuid(),
                new PeerId(nodeOptions.LocalPeerId),
                1,
                GossipMessageType.PullRequest,
                missingIds.ToArray(),
                ReadOnlyMemory<byte>.Empty
            );

            var peers = await state.PeerRegistry.GetAllPeersAsync(meshId, CancellationToken.None).ConfigureAwait(false);
            var peerMatches = peers.Where(p => p.Id.Equals(message.SenderId)).ToList();
            
            if (peerMatches.Count == 0 || peerMatches[0].Endpoint is null)
            {
                logger.LogWarning("[{MeshId}] Received digest from unknown peer {PeerId}. Cannot send pull request.", meshId, message.SenderId.Value);
                return;
            }

            var peer = peerMatches[0];
            logger.LogDebug("[{MeshId}] Requesting {Count} missing payloads via PullRequest from {PeerId}.", meshId, missingIds.Count, message.SenderId.Value);
            
            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
            pullRequestsSentCounter.Add(1, tags);

            try
            {
                await state.TransportRouter.SendAsync(peer.Endpoint, pullRequest, CancellationToken.None).ConfigureAwait(false);
                if (state.FailureDetector is not null)
                {
                    await state.FailureDetector.RecordSendSuccessAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "[{MeshId}] Failed to send PullRequest to peer {PeerId}.", meshId, peer.Id.Value);
                await ReportPeerSendFailureAsync(meshId, state, peer).ConfigureAwait(false);
            }
        }
    }

    private async Task HandlePullRequestAsync(string meshId, ProtocolState state, GossipMessage message)
    {
        if (message.DigestIds is null || message.DigestIds.Length == 0) return;

        var peers = await state.PeerRegistry.GetAllPeersAsync(meshId, CancellationToken.None).ConfigureAwait(false);
        var peerMatches = peers.Where(p => p.Id.Equals(message.SenderId)).ToList();

        if (peerMatches.Count == 0 || peerMatches[0].Endpoint is null)
        {
            logger.LogWarning("[{MeshId}] Received pull request from unknown peer {PeerId}.", meshId, message.SenderId.Value);
            return;
        }

        var peer = peerMatches[0];
        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };

        foreach (var requestedId in message.DigestIds)
        {
            if (state.MessageCache.TryGetValue(requestedId, out var cached))
            {
                try
                {
                    logger.LogDebug("[{MeshId}] Fulfilling PullRequest by sending payload {MessageId} directly to {PeerId}.", meshId, cached.Message.MessageId, message.SenderId.Value);
                    
                    var directMessage = cached.Message with { TimeToLive = 1 };
                    directFulfillmentsCounter.Add(1, tags);
                    
                    await state.TransportRouter.SendAsync(peer.Endpoint, directMessage, CancellationToken.None).ConfigureAwait(false);
                    if (state.FailureDetector is not null)
                    {
                        await state.FailureDetector.RecordSendSuccessAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
                    }
                }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "[{MeshId}] Failed to fulfill pull request for message {MessageId} to peer {PeerId}.", meshId, cached.Message.MessageId, message.SenderId.Value);
                    await ReportPeerSendFailureAsync(meshId, state, peer).ConfigureAwait(false);
                    break;
                }
            }
        }
    }

    private async Task ReportPeerSendFailureAsync(string meshId, ProtocolState state, PeerNode peer)
    {
        if (state.FailureDetector is null)
        {
            return;
        }

        try
        {
            var status = await state.FailureDetector.RecordSendFailureAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
            if (status == PeerStatus.Dead)
            {
                if (state.FailureDetector is TimeBasedFailureDetector timeBasedDetector)
                {
                    timeBasedDetector.ForgetPeer(peer.Id);
                }

                logger.LogInformation("[{MeshId}] Peer {PeerId} confirmed Dead by failure detector after push-pull send failures. Removing from registry.", meshId, peer.Id.Value);
                await state.PeerRegistry.RemovePeerAsync(meshId, peer.Id, CancellationToken.None).ConfigureAwait(false);
            }
            else if (status == PeerStatus.Suspect)
            {
                if (state.PeerRegistry is InMemoryPeerRegistry inMemoryRegistry)
                {
                    await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, peer.Id, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await state.PeerRegistry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
            }
        }
        catch (Exception reportEx)
        {
            logger.LogDebug(reportEx, "[{MeshId}] Failed to report push-pull send failure for peer {PeerId}.", meshId, peer.Id.Value);
        }
    }

    private static void EnqueueOutboundMessage(ProtocolState state, GossipMessage message, int maxQueueSize)
    {
        if (maxQueueSize > 0)
        {
            while (state.MessageQueue.Count >= maxQueueSize && state.MessageQueue.TryDequeue(out _))
            {
            }
        }

        state.MessageQueue.Enqueue(message);
    }

    private static bool TryCacheMessage(ProtocolState state, GossipMessage message, PushPullGossipOptions options)
    {
        if (state.MessageCache.ContainsKey(message.MessageId))
        {
            return false;
        }

        var maxCached = options.MaxCachedMessages;
        if (maxCached > 0)
        {
            while (state.MessageCache.Count >= maxCached && state.CachedMessageOrder.TryDequeue(out var oldestId))
            {
                state.MessageCache.TryRemove(oldestId, out _);
            }
        }

        if (state.MessageCache.TryAdd(message.MessageId, new CachedGossipMessage(message, DateTimeOffset.UtcNow)))
        {
            state.CachedMessageOrder.Enqueue(message.MessageId);
            return true;
        }

        return false;
    }

    private static void CleanupMessageCache(ProtocolState state, PushPullGossipOptions options)
    {
        var retention = options.MessageCacheRetention > TimeSpan.Zero
            ? options.MessageCacheRetention
            : TimeSpan.FromSeconds(30);
        var threshold = DateTimeOffset.UtcNow - retention;

        while (state.CachedMessageOrder.TryPeek(out var oldestId))
        {
            if (!state.MessageCache.TryGetValue(oldestId, out var cached))
            {
                state.CachedMessageOrder.TryDequeue(out _);
                continue;
            }

            if (cached.ReceivedAt < threshold)
            {
                state.CachedMessageOrder.TryDequeue(out _);
                state.MessageCache.TryRemove(oldestId, out _);
            }
            else
            {
                break;
            }
        }
    }

    private readonly record struct CachedGossipMessage(GossipMessage Message, DateTimeOffset ReceivedAt);

    private sealed class ProtocolState : IDisposable
    {
        public ITransportRouter TransportRouter { get; }
        public IPeerSelector PeerSelector { get; }
        public IApplicationPayloadDispatcher Dispatcher { get; }
        public IPeerRegistry PeerRegistry { get; }
        public IFailureDetector? FailureDetector { get; }

        public ConcurrentDictionary<Guid, CachedGossipMessage> MessageCache { get; } = new();
        public ConcurrentQueue<Guid> CachedMessageOrder { get; } = new();
        public ConcurrentQueue<GossipMessage> MessageQueue { get; } = new();

        public CancellationTokenSource? LoopCts { get; set; }
        public Task? BackgroundLoopTask { get; set; }
        public Task? PushPullLoopTask { get; set; }

        public ProtocolState(
            ITransportRouter transportRouter,
            IPeerSelector peerSelector,
            IApplicationPayloadDispatcher dispatcher,
            IPeerRegistry peerRegistry,
            IFailureDetector? failureDetector)
        {
            TransportRouter = transportRouter;
            PeerSelector = peerSelector;
            Dispatcher = dispatcher;
            PeerRegistry = peerRegistry;
            FailureDetector = failureDetector;
        }

        public void Dispose()
        {
            if (LoopCts is not null)
            {
                if (!LoopCts.IsCancellationRequested)
                {
                    LoopCts.Cancel();
                }

                LoopCts.Dispose();
            }
        }
    }
}