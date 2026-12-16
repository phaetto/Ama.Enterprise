namespace Ama.Enterprise.P2p.Services;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// An orchestrating background service that boots all configured Keyed P2P meshes across the application lifecycle.
/// Orchestrates discovery loops, immediate discovery wake-ups on peer departures, active lightweight heartbeats, graceful goodbye broadcasts, and health checks.
/// </summary>
public sealed class P2pHostedService(
    IServiceProvider serviceProvider,
    IEnumerable<P2pMeshMetadata> meshes,
    IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
    ILogger<P2pHostedService> logger,
    IP2pAlgorithm? p2pProtocol = null) : IHostedService, IPeerTopologyObserver
{
    private static readonly FailureDetectorOptions DefaultFailureDetectorOptions = new();

    private readonly IServiceProvider serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
    private readonly IEnumerable<P2pMeshMetadata> meshes = meshes ?? throw new ArgumentNullException(nameof(meshes));
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor = nodeOptionsMonitor ?? throw new ArgumentNullException(nameof(nodeOptionsMonitor));
    private readonly ILogger<P2pHostedService> logger = logger ?? throw new ArgumentNullException(nameof(logger));
    private readonly IP2pAlgorithm? p2pProtocol = p2pProtocol;

    private readonly ConcurrentDictionary<string, Task> inboundProcessors = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, MeshState> activeMeshes = new(StringComparer.Ordinal);

    private const int CacheSize = 131072;
    private const int CacheMask = CacheSize - 1;
    private readonly long[] seenMessagesCache = new long[CacheSize];

    private CancellationTokenSource? processCts;

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        processCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        foreach (var mesh in meshes)
        {
            logger.LogInformation("Orchestrating startup for P2P mesh network: {MeshId}", mesh.MeshId);

            var state = new MeshState(
                mesh.MeshId,
                serviceProvider.GetRequiredKeyedService<IApplicationPayloadDispatcher>(mesh.MeshId),
                serviceProvider.GetRequiredKeyedService<IFailureDetector>(mesh.MeshId),
                serviceProvider.GetRequiredService<IPeerRegistry>(),
                serviceProvider.GetKeyedService<ITransportRouter>(mesh.MeshId),
                serviceProvider.GetKeyedService<TransportRouter>(mesh.MeshId));

            state.LoopCts = CancellationTokenSource.CreateLinkedTokenSource(processCts.Token);
            state.HealthCheckLoopTask = Task.Run(() => HealthCheckLoopAsync(mesh.MeshId, state, state.LoopCts.Token), state.LoopCts.Token);

            if (state.FailureDetector is TimeBasedFailureDetector && state.Router is not null)
            {
                state.HeartbeatLoopTask = Task.Run(() => HeartbeatLoopAsync(mesh.MeshId, state, state.LoopCts.Token), state.LoopCts.Token);
            }

            activeMeshes.TryAdd(mesh.MeshId, state);

            var targetQueue = serviceProvider.GetKeyedService<IInboundMessageQueue<IMeshMessage>>(mesh.MeshId);
            if (targetQueue is not null)
            {
                var processorTask = Task.Run(() => ProcessInboundQueueAsync(mesh.MeshId, state, targetQueue, processCts.Token), processCts.Token);
                inboundProcessors.TryAdd(mesh.MeshId, processorTask);
            }

            var listeners = serviceProvider.GetKeyedServices<ITransportListener>(mesh.MeshId);
            foreach (var listener in listeners)
            {
                await listener.StartListeningAsync(async msg =>
                {
                    var incomingVersion = new Version(0, 0, 0);
                    if (!string.IsNullOrWhiteSpace(msg.ProtocolVersion) && Version.TryParse(msg.ProtocolVersion, out var parsedVersion))
                    {
                        incomingVersion = parsedVersion;
                    }

                    var localVersion = Version.Parse(Constants.ProtocolVersion);
                    if (incomingVersion.Major != localVersion.Major)
                    {
                        logger.LogWarning("[{MeshId}] Rejected incoming protocol message due to major version mismatch. Local: {LocalVersion}, Incoming: {IncomingVersion}", mesh.MeshId, localVersion, incomingVersion);
                        throw new NotSupportedException($"Protocol major version mismatch. Local: {localVersion.Major}, Incoming: {incomingVersion.Major}");
                    }

                    if (!string.Equals(msg.MeshId, mesh.MeshId, StringComparison.Ordinal))
                    {
                        logger.LogWarning("[{ExpectedMeshId}] Listener received message isolated for a different mesh {ActualMeshId}.", mesh.MeshId, msg.MeshId);
                        return;
                    }

                    if (targetQueue is not null)
                    {
                        await targetQueue.WriteAsync(msg, default).ConfigureAwait(false);
                    }
                    else
                    {
                        logger.LogWarning("[{MeshId}] Received generic message but no inbound queue is configured.", mesh.MeshId);
                    }
                }, cancellationToken).ConfigureAwait(false);
            }

            var handshaker = serviceProvider.GetKeyedService<IPeerHandshaker>(mesh.MeshId);
            if (handshaker is not null)
            {
                await handshaker.StartListeningAsync(cancellationToken).ConfigureAwait(false);
            }

            var discovery = serviceProvider.GetKeyedService<IPeerDiscovery>(mesh.MeshId);
            if (discovery is not null)
            {
                await discovery.StartListeningAsync(cancellationToken).ConfigureAwait(false);
                state.DiscoveryLoopTask = Task.Run(() => DiscoveryLoopAsync(mesh.MeshId, state, discovery, state.LoopCts.Token), state.LoopCts.Token);
            }
        }

        if (p2pProtocol is null)
        {
            logger.LogWarning("No IP2pProtocol is registered. The overarching P2P protocol will not be started.");
        }
        else
        {
            await p2pProtocol.StartAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (processCts is not null)
        {
            await processCts.CancelAsync().ConfigureAwait(false);
        }

        if (p2pProtocol is not null)
        {
            await p2pProtocol.StopAsync(cancellationToken).ConfigureAwait(false);
        }

        var tasksToAwait = new List<Task>(inboundProcessors.Values);
        foreach (var state in activeMeshes.Values)
        {
            if (state.HealthCheckLoopTask is not null)
            {
                tasksToAwait.Add(state.HealthCheckLoopTask);
            }

            if (state.HeartbeatLoopTask is not null)
            {
                tasksToAwait.Add(state.HeartbeatLoopTask);
            }

            if (state.DiscoveryLoopTask is not null)
            {
                tasksToAwait.Add(state.DiscoveryLoopTask);
            }
        }

        foreach (var task in tasksToAwait)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "An error occurred while awaiting generic background processor shutdown.");
            }
        }

        await BroadcastGoodbyeToAllMeshesAsync().ConfigureAwait(false);

        foreach (var state in activeMeshes.Values)
        {
            state.Dispose();
        }

        activeMeshes.Clear();
        inboundProcessors.Clear();

        foreach (var mesh in meshes)
        {
            logger.LogInformation("Orchestrating shutdown for P2P mesh network: {MeshId}", mesh.MeshId);

            var discovery = serviceProvider.GetKeyedService<IPeerDiscovery>(mesh.MeshId);
            if (discovery is not null)
            {
                await discovery.StopListeningAsync(cancellationToken).ConfigureAwait(false);
            }

            var handshaker = serviceProvider.GetKeyedService<IPeerHandshaker>(mesh.MeshId);
            if (handshaker is not null)
            {
                await handshaker.StopListeningAsync(cancellationToken).ConfigureAwait(false);
            }

            var listeners = serviceProvider.GetKeyedServices<ITransportListener>(mesh.MeshId);
            foreach (var listener in listeners)
            {
                await listener.StopListeningAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        if (processCts is not null)
        {
            processCts.Dispose();
            processCts = null;
        }
    }

    /// <inheritdoc />
    public Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(meshId) && activeMeshes.TryGetValue(meshId, out var state))
        {
            if (state.FailureDetector is TimeBasedFailureDetector timeBasedDetector)
            {
                timeBasedDetector.ForgetPeer(peerId);
            }

            state.LastHeartbeatSentTimestamps.TryRemove(peerId, out _);
            state.SignalDiscoveryWakeUp();
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(meshId) &&
            newStatus == PeerStatus.Dead &&
            activeMeshes.TryGetValue(meshId, out var state))
        {
            if (state.FailureDetector is TimeBasedFailureDetector timeBasedDetector)
            {
                timeBasedDetector.ForgetPeer(peerId);
            }

            state.LastHeartbeatSentTimestamps.TryRemove(peerId, out _);
            state.SignalDiscoveryWakeUp();
        }

        return Task.CompletedTask;
    }

    private async Task ProcessInboundQueueAsync(string meshId, MeshState state, IInboundMessageQueue<IMeshMessage> targetQueue, CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var message in targetQueue.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                await HandleIncomingMessageAsync(meshId, state, message, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] An error occurred while orchestrating the generic inbound message queue.", meshId);
        }
    }

    private async Task HandleIncomingMessageAsync(string meshId, MeshState state, IMeshMessage message, CancellationToken cancellationToken)
    {
        var messageId = message.MessageId;
        var hash = Unsafe.As<Guid, long>(ref messageId);
        var index = (int)(hash & CacheMask);
        var existingHash = Volatile.Read(ref seenMessagesCache[index]);
        if (existingHash == hash)
        {
            logger.LogDebug("[{MeshId}] Suppressed duplicate generic message {MessageId}.", meshId, messageId);
            return;
        }

        Volatile.Write(ref seenMessagesCache[index], hash);

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        if (message.SenderId.Value == nodeOptions.LocalPeerId)
        {
            logger.LogDebug("[{MeshId}] Received our own message {MessageId} echoed back. Dropping.", meshId, message.MessageId);
            return;
        }

        if (message is GossipMessage { MessageType: GossipMessageType.Goodbye })
        {
            logger.LogInformation("[{MeshId}] Received graceful goodbye notification from peer {PeerId}. Removing from registry.", meshId, message.SenderId.Value);
            if (state.FailureDetector is TimeBasedFailureDetector timeBasedDetector)
            {
                timeBasedDetector.ForgetPeer(message.SenderId);
            }

            state.LastHeartbeatSentTimestamps.TryRemove(message.SenderId, out _);
            await state.PeerRegistry.RemovePeerAsync(meshId, message.SenderId, CancellationToken.None).ConfigureAwait(false);
            return;
        }

        try
        {
            await state.FailureDetector.RecordHeartbeatAsync(message.SenderId, cancellationToken).ConfigureAwait(false);
            if (state.PeerRegistry is InMemoryPeerRegistry inMemoryRegistry)
            {
                await inMemoryRegistry.TryRecoverSuspectPeerAsync(meshId, message.SenderId, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "[{MeshId}] Failed to record heartbeat for peer {PeerId}.", meshId, message.SenderId.Value);
        }

        if (message is GossipMessage { MessageType: GossipMessageType.Heartbeat })
        {
            logger.LogTrace("[{MeshId}] Processed lightweight heartbeat frame from peer {PeerId}.", meshId, message.SenderId.Value);
            return;
        }

        if (p2pProtocol is not null)
        {
            await p2pProtocol.ProcessMessageAsync(message, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await state.Dispatcher.DispatchAsync(meshId, message.SenderId, message.Payload, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task HealthCheckLoopAsync(string meshId, MeshState state, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var options = nodeOptionsMonitor.Get(meshId);
                await Task.Delay(options.HealthCheckInterval, cancellationToken).ConfigureAwait(false);

                var peers = await state.PeerRegistry.GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
                foreach (var peer in peers)
                {
                    var health = await state.FailureDetector.EvaluatePeerHealthAsync(peer.Id, cancellationToken).ConfigureAwait(false);

                    if (health == PeerStatus.Dead)
                    {
                        logger.LogInformation("[{MeshId}] Peer {PeerId} marked as Dead by failure detector. Removing from registry.", meshId, peer.Id.Value);
                        if (state.FailureDetector is TimeBasedFailureDetector timeBasedDetector)
                        {
                            timeBasedDetector.ForgetPeer(peer.Id);
                        }

                        await state.PeerRegistry.RemovePeerAsync(meshId, peer.Id, cancellationToken).ConfigureAwait(false);
                    }
                    else if (health == PeerStatus.Suspect)
                    {
                        if (state.PeerRegistry is InMemoryPeerRegistry inMemoryRegistry)
                        {
                            await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, peer.Id, PeerStatus.Suspect, cancellationToken).ConfigureAwait(false);
                        }
                        else
                        {
                            await state.PeerRegistry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Suspect, cancellationToken).ConfigureAwait(false);
                        }
                    }
                    else
                    {
                        if (state.PeerRegistry is InMemoryPeerRegistry inMemoryRegistry)
                        {
                            await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, peer.Id, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                        }
                        else
                        {
                            await state.PeerRegistry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] An error occurred during the algorithm health check tick.", meshId);
            }
        }
    }

    private async Task HeartbeatLoopAsync(string meshId, MeshState state, CancellationToken cancellationToken)
    {
        var failureDetectorOptionsMonitor = serviceProvider.GetService<IOptionsMonitor<FailureDetectorOptions>>();

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var detectorOptions = GetFailureDetectorOptions(failureDetectorOptionsMonitor, meshId);
                await Task.Delay(detectorOptions.HeartbeatInterval, cancellationToken).ConfigureAwait(false);

                if (!detectorOptions.EnableActiveHeartbeats || state.Router is null)
                {
                    continue;
                }

                await SendIdleHeartbeatsAsync(meshId, state, detectorOptions.HeartbeatInterval, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] An error occurred during the lightweight peer heartbeat tick.", meshId);
            }
        }
    }

    private async Task SendIdleHeartbeatsAsync(string meshId, MeshState state, TimeSpan heartbeatInterval, CancellationToken cancellationToken)
    {
        var router = state.Router;
        if (router is null)
        {
            return;
        }

        var peers = await state.PeerRegistry.GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var idleThreshold = TimeSpan.FromTicks(Math.Max(1L, (long)(heartbeatInterval.Ticks * 0.8)));
        var nowTimestamp = Stopwatch.GetTimestamp();
        List<Task>? sendTasks = null;

        foreach (var peer in peers)
        {
            if (peer.Endpoint is null || peer.Id.Value == Guid.Empty || peer.Id.Value == nodeOptions.LocalPeerId)
            {
                continue;
            }

            if (state.ConcreteRouter is not null &&
                state.ConcreteRouter.TryGetLastOutboundTimestamp(peer.Endpoint, out var lastOutboundTs) &&
                Stopwatch.GetElapsedTime(lastOutboundTs, nowTimestamp) < idleThreshold)
            {
                continue;
            }

            if (state.ConcreteRouter is null &&
                state.LastHeartbeatSentTimestamps.TryGetValue(peer.Id, out var lastHbTs) &&
                Stopwatch.GetElapsedTime(lastHbTs, nowTimestamp) < idleThreshold)
            {
                continue;
            }

            var targetPeer = peer;
            var heartbeatMessage = new GossipMessage(
                meshId,
                Constants.ProtocolVersion,
                Guid.NewGuid(),
                new PeerId(nodeOptions.LocalPeerId),
                1,
                GossipMessageType.Heartbeat,
                null,
                ReadOnlyMemory<byte>.Empty);

            sendTasks ??= new List<Task>();
            sendTasks.Add(SendHeartbeatIsolatedAsync(meshId, state, router, targetPeer, heartbeatMessage, cancellationToken));
        }

        if (sendTasks is not null)
        {
            await Task.WhenAll(sendTasks).ConfigureAwait(false);
        }
    }

    private async Task SendHeartbeatIsolatedAsync(
        string meshId,
        MeshState state,
        ITransportRouter router,
        PeerNode targetPeer,
        GossipMessage heartbeatMessage,
        CancellationToken cancellationToken)
    {
        try
        {
            await router.SendAsync(targetPeer.Endpoint, heartbeatMessage, cancellationToken).ConfigureAwait(false);
            state.LastHeartbeatSentTimestamps[targetPeer.Id] = Stopwatch.GetTimestamp();
            await state.FailureDetector.RecordSendSuccessAsync(targetPeer.Id, CancellationToken.None).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "[{MeshId}] Lightweight heartbeat delivery to peer {PeerId} failed.", meshId, targetPeer.Id.Value);
            await ReportPeerSendFailureAsync(meshId, state, targetPeer).ConfigureAwait(false);
        }
    }

    private async Task ReportPeerSendFailureAsync(string meshId, MeshState state, PeerNode targetPeer)
    {
        try
        {
            var status = await state.FailureDetector.RecordSendFailureAsync(targetPeer.Id, CancellationToken.None).ConfigureAwait(false);
            if (status == PeerStatus.Dead)
            {
                if (state.FailureDetector is TimeBasedFailureDetector timeBasedDetector)
                {
                    timeBasedDetector.ForgetPeer(targetPeer.Id);
                }

                logger.LogInformation("[{MeshId}] Peer {PeerId} confirmed Dead by failure detector after heartbeat send failures. Removing from registry.", meshId, targetPeer.Id.Value);
                await state.PeerRegistry.RemovePeerAsync(meshId, targetPeer.Id, CancellationToken.None).ConfigureAwait(false);
            }
            else if (status == PeerStatus.Suspect)
            {
                if (state.PeerRegistry is InMemoryPeerRegistry inMemoryRegistry)
                {
                    await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, targetPeer.Id, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await state.PeerRegistry.AddOrUpdatePeerAsync(meshId, targetPeer, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
            }
        }
        catch (Exception reportEx)
        {
            logger.LogDebug(reportEx, "[{MeshId}] Failed to report heartbeat send failure for peer {PeerId}.", meshId, targetPeer.Id.Value);
        }
    }

    private async Task BroadcastGoodbyeToAllMeshesAsync()
    {
        var peerRegistry = serviceProvider.GetService<IPeerRegistry>();
        if (peerRegistry is null)
        {
            return;
        }

        foreach (var mesh in meshes)
        {
            var meshId = mesh.MeshId;
            var nodeOptions = nodeOptionsMonitor.Get(meshId);
            if (!nodeOptions.EnableGracefulGoodbye)
            {
                continue;
            }

            var router = serviceProvider.GetKeyedService<ITransportRouter>(meshId);
            if (router is null)
            {
                continue;
            }

            try
            {
                var peers = await peerRegistry.GetAllPeersAsync(meshId, CancellationToken.None).ConfigureAwait(false);
                var timeout = nodeOptions.GoodbyeTimeout > TimeSpan.Zero
                    ? nodeOptions.GoodbyeTimeout
                    : TimeSpan.FromMilliseconds(500);

                using var goodbyeCts = new CancellationTokenSource(timeout);
                List<Task>? sendTasks = null;

                foreach (var peer in peers)
                {
                    if (peer.Endpoint is null || peer.Id.Value == Guid.Empty || peer.Id.Value == nodeOptions.LocalPeerId)
                    {
                        continue;
                    }

                    var goodbyeMessage = new GossipMessage(
                        meshId,
                        Constants.ProtocolVersion,
                        Guid.NewGuid(),
                        new PeerId(nodeOptions.LocalPeerId),
                        1,
                        GossipMessageType.Goodbye,
                        null,
                        ReadOnlyMemory<byte>.Empty);

                    sendTasks ??= new List<Task>();
                    sendTasks.Add(SendGoodbyeIsolatedAsync(meshId, router, peer, goodbyeMessage, timeout, goodbyeCts.Token));
                }

                if (sendTasks is not null)
                {
                    await Task.WhenAll(sendTasks).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                logger.LogDebug(ex, "[{MeshId}] Best-effort graceful goodbye broadcast encountered an error during shutdown.", meshId);
            }
        }
    }

    private async Task SendGoodbyeIsolatedAsync(
        string meshId,
        ITransportRouter router,
        PeerNode targetPeer,
        GossipMessage goodbyeMessage,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        try
        {
            await router.SendAsync(targetPeer.Endpoint, goodbyeMessage, cancellationToken).WaitAsync(timeout, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Best-effort goodbye to peer {PeerId} did not complete.", meshId, targetPeer.Id.Value);
        }
    }

    private async Task DiscoveryLoopAsync(string meshId, MeshState state, IPeerDiscovery discovery, CancellationToken cancellationToken)
    {
        try
        {
            var options = nodeOptionsMonitor.Get(meshId);
            await Task.Delay(options.InitialDiscoveryDelay, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        var currentInterval = discovery.DiscoveryInterval;

        while (!cancellationToken.IsCancellationRequested)
        {
            var baseInterval = discovery.DiscoveryInterval;
            if (state.ConsumeDiscoveryWakeUp())
            {
                currentInterval = baseInterval;
            }

            try
            {
                var discoveredPeers = await discovery.DiscoverPeersAsync(cancellationToken).ConfigureAwait(false);

                foreach (var peer in discoveredPeers)
                {
                    await state.PeerRegistry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                }

                var options = nodeOptionsMonitor.Get(meshId);
                var activePeers = await state.PeerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                var activeCount = activePeers.Count();

                if (activeCount < options.MinActivePeers)
                {
                    currentInterval = baseInterval;
                }
                else if (activeCount >= options.MaxActivePeers)
                {
                    currentInterval = TimeSpan.FromMilliseconds(Math.Min(currentInterval.TotalMilliseconds * 2, options.MaxDiscoveryInterval.TotalMilliseconds));
                }
                else
                {
                    currentInterval = TimeSpan.FromMilliseconds(Math.Min(currentInterval.TotalMilliseconds * 1.5, options.MaxDiscoveryInterval.TotalMilliseconds));
                }

                if (currentInterval < baseInterval)
                {
                    currentInterval = baseInterval;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] Unexpected error in central peer discovery polling loop.", meshId);
            }

            if (cancellationToken.IsCancellationRequested)
            {
                break;
            }

            if (!state.TryBeginDiscoveryDelay(cancellationToken, out var delayCts))
            {
                currentInterval = baseInterval;
                continue;
            }

            try
            {
                await Task.Delay(currentInterval, delayCts!.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                state.ConsumeDiscoveryWakeUp();
                currentInterval = baseInterval;
            }
            catch (OperationCanceledException)
            {
                break;
            }
            finally
            {
                state.EndDiscoveryDelay(delayCts);
            }
        }
    }

    private static FailureDetectorOptions GetFailureDetectorOptions(
        IOptionsMonitor<FailureDetectorOptions>? monitor,
        string meshId)
    {
        var opts = monitor?.Get(meshId);
        if (opts is null || opts.HeartbeatInterval <= TimeSpan.Zero)
        {
            return DefaultFailureDetectorOptions;
        }

        return opts;
    }

    private sealed class MeshState : IDisposable
    {
        private readonly Lock discoveryWakeLock = new();
        private CancellationTokenSource? discoveryDelayCts;
        private bool discoveryWakeRequested;

        public string MeshId { get; }
        public IApplicationPayloadDispatcher Dispatcher { get; }
        public IFailureDetector FailureDetector { get; }
        public IPeerRegistry PeerRegistry { get; }
        public ITransportRouter? Router { get; }
        public TransportRouter? ConcreteRouter { get; }
        public ConcurrentDictionary<PeerId, long> LastHeartbeatSentTimestamps { get; } = new();

        public Task? HealthCheckLoopTask { get; set; }
        public Task? HeartbeatLoopTask { get; set; }
        public Task? DiscoveryLoopTask { get; set; }
        public CancellationTokenSource? LoopCts { get; set; }

        public MeshState(
            string meshId,
            IApplicationPayloadDispatcher dispatcher,
            IFailureDetector failureDetector,
            IPeerRegistry peerRegistry,
            ITransportRouter? router,
            TransportRouter? concreteRouter)
        {
            MeshId = meshId;
            Dispatcher = dispatcher;
            FailureDetector = failureDetector;
            PeerRegistry = peerRegistry;
            Router = router;
            ConcreteRouter = concreteRouter;
        }

        public void SignalDiscoveryWakeUp()
        {
            CancellationTokenSource? ctsToCancel;
            lock (discoveryWakeLock)
            {
                discoveryWakeRequested = true;
                ctsToCancel = discoveryDelayCts;
                discoveryDelayCts = null;
            }

            if (ctsToCancel is not null)
            {
                try
                {
                    ctsToCancel.Cancel();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }

        public bool ConsumeDiscoveryWakeUp()
        {
            lock (discoveryWakeLock)
            {
                if (!discoveryWakeRequested)
                {
                    return false;
                }

                discoveryWakeRequested = false;
                return true;
            }
        }

        public bool TryBeginDiscoveryDelay(CancellationToken loopToken, out CancellationTokenSource? delayCts)
        {
            lock (discoveryWakeLock)
            {
                if (discoveryWakeRequested)
                {
                    discoveryWakeRequested = false;
                    delayCts = null;
                    return false;
                }

                delayCts = CancellationTokenSource.CreateLinkedTokenSource(loopToken);
                discoveryDelayCts = delayCts;
                return true;
            }
        }

        public void EndDiscoveryDelay(CancellationTokenSource? delayCts)
        {
            if (delayCts is null)
            {
                return;
            }

            lock (discoveryWakeLock)
            {
                if (ReferenceEquals(discoveryDelayCts, delayCts))
                {
                    discoveryDelayCts = null;
                }
            }

            try
            {
                delayCts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        public void Dispose()
        {
            SignalDiscoveryWakeUp();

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