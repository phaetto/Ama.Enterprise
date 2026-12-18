namespace Ama.Enterprise.CRDT.Distributed.Services.P2p;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Observes network connections and triggers anti-entropy synchronization across meshes.
/// </summary>
public sealed class CrdtTopologyObserver : IPeerTopologyObserver, IDisposable
{
    private const long MaxStabilizationDeferralMultiplier = 5L;

    private readonly string meshId;
    private readonly string replicaId;
    private readonly DistributedCrdtScopeManager scopeManager;
    private readonly IServiceProvider serviceProvider;
    private readonly ILogger<CrdtTopologyObserver> logger;
    private IPeerRegistry? peerRegistry;

    private readonly ConcurrentDictionary<Guid, PendingStabilizationPeer> pendingPeers = new();
    private readonly ConcurrentDictionary<Guid, byte> deferredSuspectPeers = new();
    private readonly Lock stabilizationLock = new();
    private CancellationTokenSource? stabilizationCts;
    private readonly CancellationTokenSource disposeCts = new();
    private int disposed;

    private readonly Meter meter;
    private readonly Counter<long> peersJoinedCounter;
    private readonly Counter<long> peersDepartedCounter;

    private readonly record struct PendingStabilizationPeer(PeerId PeerId, long FirstQueuedAtTicks);

    public CrdtTopologyObserver(
        string meshId,
        string replicaId,
        DistributedCrdtScopeManager scopeManager,
        IServiceProvider serviceProvider,
        ILogger<CrdtTopologyObserver> logger,
        IMeterFactory? meterFactory = null)
    {
        this.meshId = meshId ?? throw new ArgumentNullException(nameof(meshId));
        this.replicaId = replicaId ?? throw new ArgumentNullException(nameof(replicaId));
        this.scopeManager = scopeManager ?? throw new ArgumentNullException(nameof(scopeManager));
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.CrdtTopologyObserver") ?? new Meter("Ama.Enterprise.CRDT.Distributed.CrdtTopologyObserver");
        this.peersJoinedCounter = this.meter.CreateCounter<long>("crdt.topology.peers_joined", "peers", "Total peer connections");
        this.peersDepartedCounter = this.meter.CreateCounter<long>("crdt.topology.peers_departed", "peers", "Total peers departed");
    }

    /// <inheritdoc />
    public async Task OnPeerJoinedAsync(string eventMeshId, PeerNode node, CancellationToken cancellationToken)
    {
        if (!string.Equals(meshId, eventMeshId, StringComparison.Ordinal))
        {
            return;
        }

        peersJoinedCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", eventMeshId));

        if (node.Id.Value == Guid.Empty || Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        deferredSuspectPeers.TryRemove(node.Id.Value, out _);
        await SyncPeerOnJoinOrRecoveryAsync(eventMeshId, node.Id, onlyIfUnmapped: false, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task OnPeerDepartedAsync(string eventMeshId, PeerId peerId, CancellationToken cancellationToken)
    {
        if (!string.Equals(meshId, eventMeshId, StringComparison.Ordinal))
        {
            return Task.CompletedTask;
        }

        if (peerId.Value != Guid.Empty)
        {
            pendingPeers.TryRemove(peerId.Value, out _);
            deferredSuspectPeers.TryRemove(peerId.Value, out _);

            var stringId = peerId.Value.ToString();
            logger.LogInformation("[{MeshId}] Peer {PeerId} departed. Preserving localized replica {ReplicaId} CRDT states.", eventMeshId, stringId, replicaId);

            var scopes = GetManagedScopes();
            for (int i = 0; i < scopes.Count; i++)
            {
                scopes[i].ClusterTracker.RemovePeerByNetworkId(stringId);
                scopes[i].ServiceProvider.GetService<ICrdtAntiEntropyCoordinator>()?.ClearPeerIdentityAnnouncement(peerId);
                scopes[i].ServiceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyPeerTopologyChanged();
            }

            peersDepartedCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", eventMeshId));
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task OnPeerStatusChangedAsync(string eventMeshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        if (!string.Equals(meshId, eventMeshId, StringComparison.Ordinal) || peerId.Value == Guid.Empty)
        {
            return;
        }

        if (newStatus == PeerStatus.Dead)
        {
            pendingPeers.TryRemove(peerId.Value, out _);
            deferredSuspectPeers.TryRemove(peerId.Value, out _);

            var stringId = peerId.Value.ToString();
            logger.LogInformation("[{MeshId}] Peer {PeerId} marked as Dead targeting localized replica {ReplicaId}.", eventMeshId, stringId, replicaId);

            var scopes = GetManagedScopes();
            for (int i = 0; i < scopes.Count; i++)
            {
                scopes[i].ClusterTracker.RemovePeerByNetworkId(stringId);
                scopes[i].ServiceProvider.GetService<ICrdtAntiEntropyCoordinator>()?.ClearPeerIdentityAnnouncement(peerId);
                scopes[i].ServiceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.NotifyPeerTopologyChanged();
            }

            peersDepartedCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", eventMeshId));
            return;
        }

        if (newStatus == PeerStatus.Suspect)
        {
            if (pendingPeers.TryRemove(peerId.Value, out _))
            {
                deferredSuspectPeers[peerId.Value] = 1;
            }

            logger.LogDebug(
                "[{MeshId}] Peer {PeerId} marked as Suspect for localized replica {ReplicaId}. Retaining tracked state while awaiting recovery or failure confirmation.",
                eventMeshId,
                peerId.Value,
                replicaId);
            return;
        }

        if (newStatus == PeerStatus.Active && Volatile.Read(ref disposed) == 0)
        {
            var wasDeferredWhileSuspect = deferredSuspectPeers.TryRemove(peerId.Value, out _);
            await SyncPeerOnJoinOrRecoveryAsync(
                eventMeshId,
                peerId,
                onlyIfUnmapped: !wasDeferredWhileSuspect,
                cancellationToken).ConfigureAwait(false);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        CancellationTokenSource? ctsToCancel;
        lock (stabilizationLock)
        {
            ctsToCancel = stabilizationCts;
            stabilizationCts = null;
        }

        try
        {
            ctsToCancel?.Cancel();
            ctsToCancel?.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        try
        {
            disposeCts.Cancel();
            disposeCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        meter.Dispose();
    }

    private async Task SyncPeerOnJoinOrRecoveryAsync(
        string eventMeshId,
        PeerId peerId,
        bool onlyIfUnmapped,
        CancellationToken cancellationToken)
    {
        try
        {
            var scopes = GetManagedScopes();
            var shouldScheduleStabilizedSync = false;
            var stabilizationDelayMs = 500;
            var peerIdStr = peerId.Value.ToString();

            for (int i = 0; i < scopes.Count; i++)
            {
                var scope = scopes[i];
                if (onlyIfUnmapped && !string.IsNullOrWhiteSpace(scope.ClusterTracker.GetReplicaIdByPeerId(peerIdStr)))
                {
                    continue;
                }

                var logicalScopeId = !string.IsNullOrWhiteSpace(scope.ScopeId) ? scope.ScopeId : scope.ReplicaId;
                if (!await CanSyncScopeWithPeerAsync(scope, logicalScopeId, peerIdStr, eventMeshId, cancellationToken).ConfigureAwait(false))
                {
                    continue;
                }

                var options = scope.ServiceProvider.GetService<IOptions<DistributedCrdtOptions>>()?.Value;
                var enableSharding = options?.EnableSharding ?? false;
                var scopeDelayMs = options?.TopologyStabilizationDelayMilliseconds ?? 500;

                if (!enableSharding || scopeDelayMs <= 0)
                {
                    logger.LogInformation(
                        "[{MeshId}] Connected to peer {PeerId}. Sending immediate metadata-only topology announcement for replica scope {ReplicaId}.",
                        eventMeshId,
                        peerId,
                        scope.ReplicaId);
                    await scope.Orchestrator.DispatchTopologyAnnouncementAsync(peerId, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    stabilizationDelayMs = scopeDelayMs;
                    shouldScheduleStabilizedSync = true;

                    logger.LogDebug(
                        "[{MeshId}] Connected to peer {PeerId} in sharded mode. Sending immediate topology announcement for replica scope {ReplicaId} and scheduling stabilized ring/DVV sync in {DelayMs}ms.",
                        eventMeshId,
                        peerId,
                        scope.ReplicaId,
                        scopeDelayMs);

                    await scope.Orchestrator.DispatchTopologyAnnouncementAsync(peerId, cancellationToken).ConfigureAwait(false);
                }
            }

            if (shouldScheduleStabilizedSync && stabilizationDelayMs > 0)
            {
                pendingPeers.TryAdd(peerId.Value, new PendingStabilizationPeer(peerId, Environment.TickCount64));
                ScheduleStabilizedDataSync(stabilizationDelayMs);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Failed to dispatch state sync upon connecting to peer {PeerId}.", eventMeshId, peerId);
        }
    }

    private void ScheduleStabilizedDataSync(int delayMs)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        CancellationTokenSource? previousCts;
        CancellationTokenSource currentCts;

        lock (stabilizationLock)
        {
            if (Volatile.Read(ref disposed) != 0)
            {
                return;
            }

            previousCts = stabilizationCts;
            currentCts = CancellationTokenSource.CreateLinkedTokenSource(disposeCts.Token);
            stabilizationCts = currentCts;
        }

        try
        {
            previousCts?.Cancel();
            previousCts?.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        StartDetachedStabilizedDataSync(delayMs, currentCts);
    }

    private void RescheduleStabilizedDataSyncIfCurrent(int delayMs, CancellationTokenSource completedCts)
    {
        if (Volatile.Read(ref disposed) != 0 || pendingPeers.IsEmpty)
        {
            return;
        }

        CancellationTokenSource? nextCts = null;
        lock (stabilizationLock)
        {
            if (Volatile.Read(ref disposed) != 0 || pendingPeers.IsEmpty)
            {
                return;
            }

            if (!ReferenceEquals(stabilizationCts, completedCts))
            {
                return;
            }

            nextCts = CancellationTokenSource.CreateLinkedTokenSource(disposeCts.Token);
            stabilizationCts = nextCts;
        }

        try
        {
            completedCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        StartDetachedStabilizedDataSync(delayMs, nextCts);
    }

    private void StartDetachedStabilizedDataSync(int delayMs, CancellationTokenSource cts)
    {
        var restoreFlow = false;
        try
        {
            if (!ExecutionContext.IsFlowSuppressed())
            {
                ExecutionContext.SuppressFlow();
                restoreFlow = true;
            }

            _ = ExecuteStabilizedDataSyncAsync(delayMs, cts);
        }
        finally
        {
            if (restoreFlow)
            {
                ExecutionContext.RestoreFlow();
            }
        }
    }

    private async Task ExecuteStabilizedDataSyncAsync(int delayMs, CancellationTokenSource currentCts)
    {
        List<PendingStabilizationPeer>? drainedPeers = null;
        HashSet<Guid>? completedPeers = null;

        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(delayMs), currentCts.Token).ConfigureAwait(false);

            drainedPeers = new List<PendingStabilizationPeer>();
            foreach (var kvp in pendingPeers)
            {
                if (pendingPeers.TryRemove(kvp.Key, out var pendingEntry))
                {
                    drainedPeers.Add(pendingEntry);
                }
            }

            if (drainedPeers.Count == 0)
            {
                return;
            }

            var deferredPeers = new Dictionary<Guid, PendingStabilizationPeer>();
            completedPeers = new HashSet<Guid>();
            var maxDeferralWindowMs = Math.Max((long)delayMs, delayMs * MaxStabilizationDeferralMultiplier);
            var scopes = GetManagedScopes();

            for (int s = 0; s < scopes.Count; s++)
            {
                var scope = scopes[s];
                var logicalScopeId = !string.IsNullOrWhiteSpace(scope.ScopeId) ? scope.ScopeId : scope.ReplicaId;
                var expectedPeersToSync = new List<PendingStabilizationPeer>(drainedPeers.Count);

                for (int i = 0; i < drainedPeers.Count; i++)
                {
                    var candidatePeer = drainedPeers[i];
                    if (await CanSyncScopeWithPeerAsync(scope, logicalScopeId, candidatePeer.PeerId.Value.ToString(), meshId, currentCts.Token).ConfigureAwait(false))
                    {
                        expectedPeersToSync.Add(candidatePeer);
                    }
                }

                if (expectedPeersToSync.Count == 0)
                {
                    continue;
                }

                var inboundQueue = serviceProvider.GetKeyedService<IInboundMessageQueue<IMeshMessage>>(meshId);
                var commandPipeline = scope.ServiceProvider.GetService<IDocumentCommandPipeline>();
                var versionVectorManager = scope.ServiceProvider.GetService<IShardVersionVectorManager>();
                var options = scope.ServiceProvider.GetService<IOptions<DistributedCrdtOptions>>()?.Value;
                var snapshotActivityWindowMs = Math.Max(2000L, (options?.AntiEntropyStartupIntervalSeconds ?? 2) * 1500L);

                var hasInFlightBacklog =
                    (inboundQueue is { PendingCount: > 0 }) ||
                    (commandPipeline is { PendingCommandCount: > 0 }) ||
                    (versionVectorManager != null && versionVectorManager.TryGetActiveSnapshotReceptionState(snapshotActivityWindowMs, out _));

                var readyPeersForScope = new List<PendingStabilizationPeer>(expectedPeersToSync.Count);
                if (hasInFlightBacklog)
                {
                    var nowTicks = Environment.TickCount64;
                    for (int i = 0; i < expectedPeersToSync.Count; i++)
                    {
                        var entry = expectedPeersToSync[i];
                        if ((nowTicks - entry.FirstQueuedAtTicks) < maxDeferralWindowMs)
                        {
                            deferredPeers[entry.PeerId.Value] = entry;
                        }
                        else
                        {
                            readyPeersForScope.Add(entry);
                        }
                    }

                    if (readyPeersForScope.Count == 0)
                    {
                        logger.LogDebug(
                            "[{MeshId}] Deferring stabilized shard DVV state sync for replica {ReplicaId} ({DeferredCount} peer(s) re-queued) because inbound queues or snapshot reception are currently active.",
                            meshId,
                            scope.ReplicaId,
                            expectedPeersToSync.Count);
                        continue;
                    }

                    logger.LogDebug(
                        "[{MeshId}] Max stabilization deferral window ({MaxDeferralMs}ms) reached for {PeerCount} peer(s) on replica {ReplicaId}. Proceeding with full shard DVV state sync.",
                        meshId,
                        maxDeferralWindowMs,
                        readyPeersForScope.Count,
                        scope.ReplicaId);
                }
                else
                {
                    readyPeersForScope.AddRange(expectedPeersToSync);
                }

                await scope.Orchestrator.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, currentCts.Token).ConfigureAwait(false);

                logger.LogInformation(
                    "[{MeshId}] Topology stabilization window ({DelayMs}ms) elapsed with {PeerCount} joined peer(s). Refreshing post-rebalance local shard DVV announcements and triggering single-peer sync for replica {ReplicaId}.",
                    meshId,
                    delayMs,
                    readyPeersForScope.Count,
                    scope.ReplicaId);

                for (int i = 0; i < readyPeersForScope.Count; i++)
                {
                    currentCts.Token.ThrowIfCancellationRequested();
                    var readyEntry = readyPeersForScope[i];
                    await scope.Orchestrator.DispatchTopologyAnnouncementAsync(readyEntry.PeerId, currentCts.Token).ConfigureAwait(false);
                    if (!deferredPeers.ContainsKey(readyEntry.PeerId.Value))
                    {
                        completedPeers.Add(readyEntry.PeerId.Value);
                    }
                }

                await scope.Orchestrator.DispatchAntiEntropyStateAsync(currentCts.Token).ConfigureAwait(false);
            }

            if (deferredPeers.Count > 0 && Volatile.Read(ref disposed) == 0)
            {
                var activePeerSet = await GetActiveMeshPeerSetAsync().ConfigureAwait(false);
                var requeuedAny = false;
                foreach (var kvp in deferredPeers)
                {
                    if (activePeerSet == null || activePeerSet.Contains(kvp.Key))
                    {
                        pendingPeers.TryAdd(kvp.Key, kvp.Value);
                        requeuedAny = true;
                    }
                }

                if (requeuedAny)
                {
                    RescheduleStabilizedDataSyncIfCurrent(delayMs, currentCts);
                }
            }
        }
        catch (OperationCanceledException)
        {
            if (drainedPeers is { Count: > 0 } && Volatile.Read(ref disposed) == 0)
            {
                var activePeerSet = await GetActiveMeshPeerSetAsync().ConfigureAwait(false);
                for (int i = 0; i < drainedPeers.Count; i++)
                {
                    var entry = drainedPeers[i];
                    if ((completedPeers == null || !completedPeers.Contains(entry.PeerId.Value)) &&
                        (activePeerSet == null || activePeerSet.Contains(entry.PeerId.Value)))
                    {
                        pendingPeers.TryAdd(entry.PeerId.Value, entry);
                    }
                }
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Failed to execute stabilized data shard sync for replica {ReplicaId}.", meshId, replicaId);
        }
    }

    private async ValueTask<HashSet<Guid>?> GetActiveMeshPeerSetAsync()
    {
        var registry = peerRegistry ??= serviceProvider.GetService<IPeerRegistry>();
        if (registry == null)
        {
            return null;
        }

        try
        {
            var activePeers = await registry.GetPeersByStatusAsync(meshId, PeerStatus.Active, CancellationToken.None).ConfigureAwait(false);
            var activeSet = new HashSet<Guid>();
            foreach (var peer in activePeers)
            {
                activeSet.Add(peer.Id.Value);
            }

            return activeSet;
        }
        catch
        {
            return null;
        }
    }

    private List<IDistributedCrdtScope> GetManagedScopes()
    {
        var activeScopes = scopeManager.GetActiveScopes();
        var matching = new List<IDistributedCrdtScope>();
        for (int i = 0; i < activeScopes.Count; i++)
        {
            var s = activeScopes[i];
            if (string.Equals(s.ReplicaId, replicaId, StringComparison.Ordinal) ||
                string.Equals(s.HostReplicaId, replicaId, StringComparison.Ordinal) ||
                string.Equals(s.ScopeId, replicaId, StringComparison.Ordinal))
            {
                matching.Add(s);
            }
        }

        if (matching.Count == 0)
        {
            matching.Add(scopeManager.GetOrCreateScope(replicaId));
        }

        return matching;
    }

    private static async ValueTask<bool> CanSyncScopeWithPeerAsync(
        IDistributedCrdtScope scope,
        string logicalScopeId,
        string peerNetworkId,
        string meshId,
        CancellationToken cancellationToken)
    {
        var topologyProvider = scope.ServiceProvider.GetRequiredService<IScopeTopologyProvider>();
        var ctx = new ScopeAccessContext(logicalScopeId, peerNetworkId, meshId, "CrdtSync");
        if (await topologyProvider.CanReplicateScopeToPeerAsync(ctx, cancellationToken).ConfigureAwait(false))
        {
            return true;
        }

        return await topologyProvider.CanAcceptScopeFromPeerAsync(ctx, cancellationToken).ConfigureAwait(false);
    }
}