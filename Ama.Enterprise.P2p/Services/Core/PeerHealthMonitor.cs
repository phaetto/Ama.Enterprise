namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Keyed per-mesh health monitor that evaluates periodic peer health and transmits lightweight keepalive heartbeats on idle links.
/// </summary>
public sealed class PeerHealthMonitor : IPeerHealthMonitor
{
    private static readonly FailureDetectorOptions DefaultFailureDetectorOptions = new();

    private readonly string meshId;
    private readonly IPeerRegistry peerRegistry;
    private readonly IFailureDetector failureDetector;
    private readonly IPeerHealthReporter healthReporter;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly ILogger<PeerHealthMonitor> logger;
    private readonly IOptionsMonitor<FailureDetectorOptions>? failureDetectorOptionsMonitor;
    private readonly ITransportRouter? router;
    private readonly TransportRouter? concreteRouter;

    private readonly ConcurrentDictionary<PeerId, long> lastHeartbeatSentTimestamps = new();
    private readonly Lock lifecycleLock = new();

    private CancellationTokenSource? loopCts;
    private Task? healthCheckLoopTask;
    private Task? heartbeatLoopTask;

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerHealthMonitor"/> class.
    /// </summary>
    /// <param name="meshId">The target mesh identifier.</param>
    /// <param name="peerRegistry">The shared peer registry.</param>
    /// <param name="failureDetector">The mesh failure detector.</param>
    /// <param name="healthReporter">The mesh peer health reporter.</param>
    /// <param name="nodeOptionsMonitor">The monitor providing per-mesh node configuration.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="failureDetectorOptionsMonitor">An optional monitor providing failure detector options.</param>
    /// <param name="router">An optional outbound transport router used to send active heartbeats.</param>
    /// <param name="concreteRouter">An optional concrete transport router used to inspect recent outbound timestamps.</param>
    public PeerHealthMonitor(
        string meshId,
        IPeerRegistry peerRegistry,
        IFailureDetector failureDetector,
        IPeerHealthReporter healthReporter,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<PeerHealthMonitor> logger,
        IOptionsMonitor<FailureDetectorOptions>? failureDetectorOptionsMonitor = null,
        ITransportRouter? router = null,
        TransportRouter? concreteRouter = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(failureDetector);
        ArgumentNullException.ThrowIfNull(healthReporter);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.peerRegistry = peerRegistry;
        this.failureDetector = failureDetector;
        this.healthReporter = healthReporter;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.logger = logger;
        this.failureDetectorOptionsMonitor = failureDetectorOptionsMonitor;
        this.router = router;
        this.concreteRouter = concreteRouter;
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        lock (lifecycleLock)
        {
            if (loopCts is not null)
            {
                return Task.CompletedTask;
            }

            loopCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var loopToken = loopCts.Token;

            healthCheckLoopTask = Task.Run(() => HealthCheckLoopAsync(loopToken), loopToken);

            if (failureDetector is TimeBasedFailureDetector && router is not null)
            {
                heartbeatLoopTask = Task.Run(() => HeartbeatLoopAsync(loopToken), loopToken);
            }
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        CancellationTokenSource? ctsToStop;
        Task? healthTask;
        Task? heartbeatTask;

        lock (lifecycleLock)
        {
            ctsToStop = loopCts;
            healthTask = healthCheckLoopTask;
            heartbeatTask = heartbeatLoopTask;

            loopCts = null;
            healthCheckLoopTask = null;
            heartbeatLoopTask = null;
        }

        if (ctsToStop is not null)
        {
            await ctsToStop.CancelAsync().ConfigureAwait(false);
        }

        await AwaitLoopTaskSafelyAsync(healthTask).ConfigureAwait(false);
        await AwaitLoopTaskSafelyAsync(heartbeatTask).ConfigureAwait(false);

        ctsToStop?.Dispose();
    }

    /// <inheritdoc />
    public void ForgetPeer(PeerId peerId)
    {
        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        healthReporter.ForgetPeer(peerId);
        lastHeartbeatSentTimestamps.TryRemove(peerId, out _);
    }

    /// <inheritdoc />
    public Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (string.Equals(this.meshId, meshId, StringComparison.Ordinal) && peerId.Value != Guid.Empty)
        {
            ForgetPeer(peerId);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (string.Equals(this.meshId, meshId, StringComparison.Ordinal) &&
            peerId.Value != Guid.Empty &&
            newStatus == PeerStatus.Dead)
        {
            ForgetPeer(peerId);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        CancellationTokenSource? ctsToDispose;
        lock (lifecycleLock)
        {
            ctsToDispose = loopCts;
            loopCts = null;
            healthCheckLoopTask = null;
            heartbeatLoopTask = null;
        }

        if (ctsToDispose is not null)
        {
            if (!ctsToDispose.IsCancellationRequested)
            {
                ctsToDispose.Cancel();
            }

            ctsToDispose.Dispose();
        }

        lastHeartbeatSentTimestamps.Clear();
    }

    private async Task HealthCheckLoopAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var options = nodeOptionsMonitor.Get(meshId);
                await Task.Delay(options.HealthCheckInterval, cancellationToken).ConfigureAwait(false);

                var peers = await peerRegistry.GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
                foreach (var peer in peers)
                {
                    if (peer.Id.Value == Guid.Empty)
                    {
                        continue;
                    }

                    await healthReporter.EvaluatePeerHealthAsync(peer.Id, cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] An error occurred during the peer health check tick.", meshId);
            }
        }
    }

    private async Task HeartbeatLoopAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var detectorOptions = GetFailureDetectorOptions(failureDetectorOptionsMonitor, meshId);
                await Task.Delay(detectorOptions.HeartbeatInterval, cancellationToken).ConfigureAwait(false);

                if (!detectorOptions.EnableActiveHeartbeats || router is null)
                {
                    continue;
                }

                await SendIdleHeartbeatsAsync(detectorOptions.HeartbeatInterval, cancellationToken).ConfigureAwait(false);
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

    private async Task SendIdleHeartbeatsAsync(TimeSpan heartbeatInterval, CancellationToken cancellationToken)
    {
        var activeRouter = router;
        if (activeRouter is null)
        {
            return;
        }

        var peers = await peerRegistry.GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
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

            var hasRecentOutbound =
                (concreteRouter is not null &&
                 concreteRouter.TryGetLastOutboundTimestamp(peer.Endpoint, out var lastOutboundTs) &&
                 Stopwatch.GetElapsedTime(lastOutboundTs, nowTimestamp) < idleThreshold) ||
                (lastHeartbeatSentTimestamps.TryGetValue(peer.Id, out var lastHbTs) &&
                 Stopwatch.GetElapsedTime(lastHbTs, nowTimestamp) < idleThreshold);

            if (hasRecentOutbound)
            {
                continue;
            }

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
            sendTasks.Add(SendHeartbeatIsolatedAsync(activeRouter, peer, heartbeatMessage, cancellationToken));
        }

        if (sendTasks is not null)
        {
            await Task.WhenAll(sendTasks).ConfigureAwait(false);
        }
    }

    private async Task SendHeartbeatIsolatedAsync(
        ITransportRouter activeRouter,
        PeerNode targetPeer,
        GossipMessage heartbeatMessage,
        CancellationToken cancellationToken)
    {
        try
        {
            await activeRouter.SendAsync(targetPeer.Endpoint, heartbeatMessage, cancellationToken).ConfigureAwait(false);
            lastHeartbeatSentTimestamps[targetPeer.Id] = Stopwatch.GetTimestamp();
            await healthReporter.ReportSendSuccessAsync(targetPeer.Id, CancellationToken.None).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "[{MeshId}] Lightweight heartbeat delivery to peer {PeerId} failed.", meshId, targetPeer.Id.Value);
            await healthReporter.ReportSendFailureAsync(targetPeer.Id, CancellationToken.None).ConfigureAwait(false);
        }
    }

    private async Task AwaitLoopTaskSafelyAsync(Task? loopTask)
    {
        if (loopTask is null)
        {
            return;
        }

        try
        {
            await loopTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] An error occurred while awaiting peer health monitor shutdown.", meshId);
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
}