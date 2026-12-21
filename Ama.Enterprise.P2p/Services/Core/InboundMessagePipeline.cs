namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Keyed per-mesh inbound pipeline connecting transport listeners to the bounded inbound queue, control-frame handlers, and mesh protocol.
/// </summary>
public sealed class InboundMessagePipeline : IInboundMessagePipeline
{
    private readonly string meshId;
    private readonly IPeerRegistry peerRegistry;
    private readonly IPeerHealthReporter healthReporter;
    private readonly IPeerHealthMonitor healthMonitor;
    private readonly IApplicationPayloadDispatcher dispatcher;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly ILogger<InboundMessagePipeline> logger;
    private readonly IInboundMessageQueue<IMeshMessage>? inboundQueue;
    private readonly IReadOnlyList<ITransportListener> listeners;
    private readonly IP2pAlgorithm? algorithm;

    private readonly Lock lifecycleLock = new();

    private CancellationTokenSource? pipelineCts;
    private Task? processorTask;
    private bool listenersStarted;

    /// <summary>
    /// Initializes a new instance of the <see cref="InboundMessagePipeline"/> class.
    /// </summary>
    /// <param name="meshId">The target mesh identifier.</param>
    /// <param name="peerRegistry">The shared peer registry.</param>
    /// <param name="healthReporter">The mesh peer health reporter.</param>
    /// <param name="healthMonitor">The mesh peer health monitor.</param>
    /// <param name="dispatcher">The mesh application payload dispatcher.</param>
    /// <param name="nodeOptionsMonitor">The monitor providing per-mesh node configuration.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="inboundQueue">An optional bounded inbound message queue for the mesh.</param>
    /// <param name="listeners">An optional collection of inbound transport listeners for the mesh.</param>
    /// <param name="algorithm">An optional P2P distribution algorithm configured for the mesh.</param>
    public InboundMessagePipeline(
        string meshId,
        IPeerRegistry peerRegistry,
        IPeerHealthReporter healthReporter,
        IPeerHealthMonitor healthMonitor,
        IApplicationPayloadDispatcher dispatcher,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<InboundMessagePipeline> logger,
        IInboundMessageQueue<IMeshMessage>? inboundQueue = null,
        IEnumerable<ITransportListener>? listeners = null,
        IP2pAlgorithm? algorithm = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(healthReporter);
        ArgumentNullException.ThrowIfNull(healthMonitor);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.peerRegistry = peerRegistry;
        this.healthReporter = healthReporter;
        this.healthMonitor = healthMonitor;
        this.dispatcher = dispatcher;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.logger = logger;
        this.inboundQueue = inboundQueue;
        this.listeners = listeners is null
            ? Array.Empty<ITransportListener>()
            : listeners as IReadOnlyList<ITransportListener> ?? listeners.ToArray();
        this.algorithm = algorithm;
    }

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        CancellationToken pipelineToken;

        lock (lifecycleLock)
        {
            if (pipelineCts is not null)
            {
                return;
            }

            pipelineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            pipelineToken = pipelineCts.Token;
            listenersStarted = true;

            if (inboundQueue is not null)
            {
                processorTask = Task.Run(() => ProcessInboundQueueAsync(inboundQueue, pipelineToken), pipelineToken);
            }
        }

        for (int i = 0; i < listeners.Count; i++)
        {
            await listeners[i].StartListeningAsync(
                msg => OnTransportMessageReceivedAsync(msg, pipelineToken),
                cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task StopProcessingAsync(CancellationToken cancellationToken)
    {
        CancellationTokenSource? ctsToStop;
        Task? activeProcessorTask;

        lock (lifecycleLock)
        {
            ctsToStop = pipelineCts;
            activeProcessorTask = processorTask;
            pipelineCts = null;
            processorTask = null;
        }

        if (ctsToStop is not null)
        {
            await ctsToStop.CancelAsync().ConfigureAwait(false);
        }

        if (activeProcessorTask is not null)
        {
            try
            {
                await activeProcessorTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] An error occurred while awaiting inbound message pipeline shutdown.", meshId);
            }
        }

        ctsToStop?.Dispose();
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await StopProcessingAsync(cancellationToken).ConfigureAwait(false);

        bool shouldStopListeners;
        lock (lifecycleLock)
        {
            shouldStopListeners = listenersStarted;
            listenersStarted = false;
        }

        if (shouldStopListeners)
        {
            for (int i = 0; i < listeners.Count; i++)
            {
                await listeners[i].StopListeningAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async Task ProcessMessageAsync(IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        if (message.SenderId.Value == nodeOptions.LocalPeerId)
        {
            logger.LogDebug("[{MeshId}] Received our own message {MessageId} echoed back. Dropping.", meshId, message.MessageId);
            return;
        }

        if (message is GossipMessage { MessageType: GossipMessageType.Goodbye })
        {
            logger.LogInformation("[{MeshId}] Received graceful goodbye notification from peer {PeerId}. Removing from registry.", meshId, message.SenderId.Value);
            if (message.SenderId.Value != Guid.Empty)
            {
                healthMonitor.ForgetPeer(message.SenderId);
                await peerRegistry.RemovePeerAsync(meshId, message.SenderId, CancellationToken.None).ConfigureAwait(false);
            }

            return;
        }

        if (message.SenderId.Value != Guid.Empty)
        {
            try
            {
                await healthReporter.RecordInboundHeartbeatAsync(message.SenderId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "[{MeshId}] Failed to record heartbeat for peer {PeerId}.", meshId, message.SenderId.Value);
            }
        }

        if (message is GossipMessage { MessageType: GossipMessageType.Heartbeat })
        {
            logger.LogTrace("[{MeshId}] Processed lightweight heartbeat frame from peer {PeerId}.", meshId, message.SenderId.Value);
            return;
        }

        if (algorithm is not null)
        {
            await algorithm.ProcessMessageAsync(message, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await dispatcher.DispatchAsync(meshId, message.SenderId, message.Payload, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        CancellationTokenSource? ctsToDispose;
        lock (lifecycleLock)
        {
            ctsToDispose = pipelineCts;
            pipelineCts = null;
            processorTask = null;
            listenersStarted = false;
        }

        if (ctsToDispose is not null)
        {
            if (!ctsToDispose.IsCancellationRequested)
            {
                ctsToDispose.Cancel();
            }

            ctsToDispose.Dispose();
        }
    }

    private async Task OnTransportMessageReceivedAsync(IMeshMessage message, CancellationToken pipelineToken)
    {
        if (!InboundPayloadValidator.IsValid(message, meshId, logger, "InboundListener"))
        {
            return;
        }

        if (inboundQueue is not null)
        {
            await inboundQueue.WriteAsync(message, pipelineToken).ConfigureAwait(false);
        }
        else
        {
            logger.LogWarning("[{MeshId}] Received message but no inbound queue is configured.", meshId);
        }
    }

    private async Task ProcessInboundQueueAsync(IInboundMessageQueue<IMeshMessage> targetQueue, CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var message in targetQueue.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                await ProcessMessageAsync(message, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] An error occurred while consuming the inbound message queue.", meshId);
        }
    }
}