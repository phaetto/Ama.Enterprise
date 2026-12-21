namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Keyed per-mesh discovery scheduler implementing adaptive exponential backoff and immediate wake-up signaling on peer loss.
/// </summary>
public sealed class PeerDiscoveryScheduler : IPeerDiscoveryScheduler
{
    private readonly string meshId;
    private readonly IPeerRegistry peerRegistry;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly ILogger<PeerDiscoveryScheduler> logger;
    private readonly IPeerDiscovery? discovery;

    private readonly Lock lifecycleLock = new();
    private readonly Lock discoveryWakeLock = new();

    private CancellationTokenSource? loopCts;
    private CancellationTokenSource? discoveryDelayCts;
    private Task? discoveryLoopTask;
    private bool discoveryWakeRequested;
    private bool listenerStarted;

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerDiscoveryScheduler"/> class.
    /// </summary>
    /// <param name="meshId">The target mesh identifier.</param>
    /// <param name="peerRegistry">The shared peer registry.</param>
    /// <param name="nodeOptionsMonitor">The monitor providing per-mesh node configuration.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="discovery">An optional discovery provider configured for the mesh.</param>
    public PeerDiscoveryScheduler(
        string meshId,
        IPeerRegistry peerRegistry,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<PeerDiscoveryScheduler> logger,
        IPeerDiscovery? discovery = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.peerRegistry = peerRegistry;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.logger = logger;
        this.discovery = discovery;
    }

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (discovery is null)
        {
            return;
        }

        lock (lifecycleLock)
        {
            if (loopCts is not null)
            {
                return;
            }
        }

        await discovery.StartListeningAsync(cancellationToken).ConfigureAwait(false);

        lock (lifecycleLock)
        {
            listenerStarted = true;
            loopCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var loopToken = loopCts.Token;
            discoveryLoopTask = Task.Run(() => DiscoveryLoopAsync(discovery, loopToken), loopToken);
        }
    }

    /// <inheritdoc />
    public async Task StopPollingAsync(CancellationToken cancellationToken)
    {
        CancellationTokenSource? ctsToStop;
        Task? loopTask;

        lock (lifecycleLock)
        {
            ctsToStop = loopCts;
            loopTask = discoveryLoopTask;
            loopCts = null;
            discoveryLoopTask = null;
        }

        SignalWakeUp();

        if (ctsToStop is not null)
        {
            await ctsToStop.CancelAsync().ConfigureAwait(false);
        }

        if (loopTask is not null)
        {
            try
            {
                await loopTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] An error occurred while awaiting peer discovery scheduler shutdown.", meshId);
            }
        }

        ctsToStop?.Dispose();
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await StopPollingAsync(cancellationToken).ConfigureAwait(false);

        bool shouldStopListener;
        lock (lifecycleLock)
        {
            shouldStopListener = listenerStarted;
            listenerStarted = false;
        }

        if (shouldStopListener && discovery is not null)
        {
            await discovery.StopListeningAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public void SignalWakeUp()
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
            SignalWakeUp();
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
            SignalWakeUp();
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        SignalWakeUp();

        CancellationTokenSource? ctsToDispose;
        lock (lifecycleLock)
        {
            ctsToDispose = loopCts;
            loopCts = null;
            discoveryLoopTask = null;
            listenerStarted = false;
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

    private async Task DiscoveryLoopAsync(IPeerDiscovery activeDiscovery, CancellationToken cancellationToken)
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

        var currentInterval = activeDiscovery.DiscoveryInterval;

        while (!cancellationToken.IsCancellationRequested)
        {
            var baseInterval = activeDiscovery.DiscoveryInterval;
            if (ConsumeDiscoveryWakeUp())
            {
                currentInterval = baseInterval;
            }

            try
            {
                var discoveredPeers = await activeDiscovery.DiscoverPeersAsync(cancellationToken).ConfigureAwait(false);

                foreach (var peer in discoveredPeers)
                {
                    await peerRegistry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                }

                var options = nodeOptionsMonitor.Get(meshId);
                var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                var activeCount = activePeers is ICollection<PeerNode> collection ? collection.Count : activePeers.Count();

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

            if (!TryBeginDiscoveryDelay(cancellationToken, out var delayCts))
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
                ConsumeDiscoveryWakeUp();
                currentInterval = baseInterval;
            }
            catch (OperationCanceledException)
            {
                break;
            }
            finally
            {
                EndDiscoveryDelay(delayCts);
            }
        }
    }

    private bool ConsumeDiscoveryWakeUp()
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

    private bool TryBeginDiscoveryDelay(CancellationToken loopToken, out CancellationTokenSource? delayCts)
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

    private void EndDiscoveryDelay(CancellationTokenSource? delayCts)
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
}