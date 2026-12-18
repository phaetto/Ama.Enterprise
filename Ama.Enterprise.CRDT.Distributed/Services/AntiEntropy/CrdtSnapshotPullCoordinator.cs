namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Serialization;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default scoped implementation of <see cref="ICrdtSnapshotPullCoordinator"/> executing two-stage ordered bootstrap
/// and paged shard snapshot pulls with single-source leases, load-balanced peer selection, and automatic failover.
/// </summary>
public sealed class CrdtSnapshotPullCoordinator : ICrdtSnapshotPullCoordinator, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly ReplicaContext replicaContext;
    private readonly IClusterStateTracker clusterStateTracker;
    private readonly IShardDistributionManager distributionManager;
    private readonly IShardVersionVectorManager versionVectorManager;
    private readonly IVersionVectorSyncService syncService;
    private readonly IDistributedCrdtStorage storage;
    private readonly ICrdtSerializer serializer;
    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ICrdtStringPool stringPool;
    private readonly ILogger<CrdtSnapshotPullCoordinator> logger;
    private readonly DistributedCrdtOptions options;

    private readonly SemaphoreSlim pullConcurrencySemaphore;
    private readonly ConcurrentDictionary<string, ShardPullLeaseState> activeShardLeases = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> activePeerLeaseCounts = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> pendingAdvisoryShards = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> recentlyPromotedShards = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> departingPeerReplicas = new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<string> queuedStage2Shards = new();
    private readonly ConcurrentDictionary<long, Task> activeBackgroundTasks = new();
    private readonly CancellationTokenSource disposeCts = new();

    private ICrdtShutdownCoordinator? shutdownCoordinator;
    private int shutdownCoordinatorResolved;
    private ICrdtDocumentOrchestrator? lastKnownOrchestrator;
    private long nextTaskId;
    private int evaluationLoopRunning;
    private int evaluationRequested;
    private int activeWorkerCount;
    private int registryBootstrapActive;
    private int disposed;

    public CrdtSnapshotPullCoordinator(
        IServiceProvider serviceProvider,
        ReplicaContext replicaContext,
        IClusterStateTracker clusterStateTracker,
        IShardDistributionManager distributionManager,
        IShardVersionVectorManager versionVectorManager,
        IVersionVectorSyncService syncService,
        IDistributedCrdtStorage storage,
        ICrdtSerializer serializer,
        IDistributedCrdtTelemetry telemetry,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtSnapshotPullCoordinator> logger,
        ICrdtStringPool? stringPool = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.clusterStateTracker = clusterStateTracker ?? throw new ArgumentNullException(nameof(clusterStateTracker));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.versionVectorManager = versionVectorManager ?? throw new ArgumentNullException(nameof(versionVectorManager));
        this.syncService = syncService ?? throw new ArgumentNullException(nameof(syncService));
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.options = options.Value;
        this.pullConcurrencySemaphore = new SemaphoreSlim(
            Math.Max(1, this.options.MaxConcurrentSnapshotPulls),
            Math.Max(1, this.options.MaxConcurrentSnapshotPulls));
    }

    /// <inheritdoc />
    public bool IsRegistryBootstrapInProgress => Volatile.Read(ref registryBootstrapActive) != 0;

    /// <inheritdoc />
    public int ActivePullLeaseCount
    {
        get
        {
            PruneExpiredLeases();
            return activeShardLeases.Count;
        }
    }

    /// <inheritdoc />
    public int EstimatedRemainingPullItems
    {
        get
        {
            var nowTicks = Environment.TickCount64;
            var total = 0;
            foreach (var kvp in activeShardLeases)
            {
                if (nowTicks < kvp.Value.LeaseExpiresAtTicks)
                {
                    total += Math.Max(1, kvp.Value.RemainingEstimatedItems);
                }
            }

            return total;
        }
    }

    /// <inheritdoc />
    public bool HasActivePullLease(string shardId)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            return false;
        }

        if (!activeShardLeases.TryGetValue(shardId, out var lease))
        {
            return false;
        }

        if (Environment.TickCount64 < lease.LeaseExpiresAtTicks)
        {
            return true;
        }

        if (!lease.IsExecuting)
        {
            activeShardLeases.TryRemove(new KeyValuePair<string, ShardPullLeaseState>(shardId, lease));
        }

        return lease.IsExecuting;
    }

    /// <inheritdoc />
    public void NotifyTopologyAnnouncementReceived(
        ICrdtDocumentOrchestrator orchestrator,
        string peerReplicaId,
        ShardVersionVectorMap? announcedState,
        ShardVersionVectorMap? availableHandoffState = null,
        bool isDepartingNode = false)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        if (!string.IsNullOrWhiteSpace(peerReplicaId) && isDepartingNode)
        {
            departingPeerReplicas[stringPool.GetOrAdd(peerReplicaId)] = 1;
            RecordAdvisoryShards(announcedState);
            RecordAdvisoryShards(availableHandoffState);
            TriggerBackgroundPullEvaluation(orchestrator);
            return;
        }

        if (availableHandoffState is { Count: > 0 })
        {
            RecordAdvisoryShards(availableHandoffState);
        }

        if ((announcedState == null || announcedState.Count == 0) &&
            (availableHandoffState == null || availableHandoffState.Count == 0))
        {
            return;
        }

        TriggerBackgroundPullEvaluation(orchestrator);
    }

    /// <inheritdoc />
    public void RecordAdvisoryAndTriggerPull(
        ICrdtDocumentOrchestrator orchestrator,
        string peerReplicaId,
        ShardVersionVectorMap? advisoryState,
        ShardVersionVectorMap? availableHandoffState = null,
        bool isDepartingNode = false)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        if (!string.IsNullOrWhiteSpace(peerReplicaId) && isDepartingNode)
        {
            departingPeerReplicas[stringPool.GetOrAdd(peerReplicaId)] = 1;
        }

        RecordAdvisoryShards(advisoryState);
        RecordAdvisoryShards(availableHandoffState);
        TriggerBackgroundPullEvaluation(orchestrator);
    }

    /// <inheritdoc />
    public void NotifyLocalShardsPromoted(
        ICrdtDocumentOrchestrator orchestrator,
        IEnumerable<string> shardIds)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(shardIds);

        if (IsShuttingDown())
        {
            return;
        }

        var trackedPeers = clusterStateTracker.GetTrackedPeerStates();
        var hasAnyConnectedPeer = false;
        for (int i = 0; i < trackedPeers.Count; i++)
        {
            var peer = trackedPeers[i];
            if (!string.IsNullOrWhiteSpace(peer.ReplicaId) &&
                !string.Equals(peer.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal) &&
                !string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId))
            {
                hasAnyConnectedPeer = true;
                break;
            }
        }

        if (!hasAnyConnectedPeer)
        {
            return;
        }

        var registryShardId = orchestrator.Registry?.ShardId ?? Constants.SystemRegistryDocumentId;
        var recordedAny = false;

        foreach (var rawShardId in shardIds)
        {
            if (string.IsNullOrWhiteSpace(rawShardId) ||
                string.Equals(rawShardId, registryShardId, StringComparison.Ordinal))
            {
                continue;
            }

            var pooledShardId = stringPool.GetOrAdd(rawShardId);
            recentlyPromotedShards[pooledShardId] = 1;
            if (IsShardBehindAnyTrackedPeer(pooledShardId, preloadedLocalDvv: null, trackedPeers))
            {
                pendingAdvisoryShards[pooledShardId] = 1;
                recordedAny = true;
            }
        }

        if (recordedAny)
        {
            TriggerBackgroundPullEvaluation(orchestrator);
        }
    }

    /// <inheritdoc />
    public void NotifyPeerTopologyChanged()
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        foreach (var kvp in activeShardLeases)
        {
            var lease = kvp.Value;
            var assignedReplica = lease.AssignedPeerReplicaId;
            if (string.IsNullOrWhiteSpace(assignedReplica))
            {
                continue;
            }

            var activePeerId = clusterStateTracker.GetPeerIdByReplicaId(assignedReplica);
            if (string.IsNullOrWhiteSpace(activePeerId) || clusterStateTracker.IsReplicaTombstoned(assignedReplica))
            {
                lease.CancelCurrentAttempt();
            }
        }
    }

    /// <inheritdoc />
    public void TriggerBackgroundPullEvaluation(ICrdtDocumentOrchestrator orchestrator)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        if (IsShuttingDown())
        {
            return;
        }

        Volatile.Write(ref lastKnownOrchestrator, orchestrator);
        Interlocked.Exchange(ref evaluationRequested, 1);

        if (Interlocked.CompareExchange(ref evaluationLoopRunning, 1, 0) == 0)
        {
            TrackBackgroundTask(() => RunEvaluationLoopAsync(disposeCts.Token));
        }
    }

    /// <inheritdoc />
    public async Task<bool> PullShardAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string shardId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        if (string.IsNullOrWhiteSpace(shardId))
        {
            throw new ArgumentException("Shard ID cannot be null or empty.", nameof(shardId));
        }

        if (Volatile.Read(ref disposed) != 0)
        {
            return false;
        }

        Volatile.Write(ref lastKnownOrchestrator, orchestrator);
        shardId = stringPool.GetOrAdd(shardId);

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, disposeCts.Token);
        var ct = linkedCts.Token;

        var lease = new ShardPullLeaseState(shardId, ComputeNewLeaseExpirationTicks(isQueued: true));
        if (!activeShardLeases.TryAdd(shardId, lease))
        {
            if (activeShardLeases.TryGetValue(shardId, out var existingLease))
            {
                EnsureStage2WorkersStarted();
                var completedResult = await existingLease.CompletionTcs.Task.WaitAsync(ct).ConfigureAwait(false);
                return completedResult || !IsShardBehindAnyTrackedPeer(shardId);
            }

            return !IsShardBehindAnyTrackedPeer(shardId);
        }

        var pulledResult = false;
        try
        {
            await pullConcurrencySemaphore.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                lease.IsExecuting = true;
                lease.LeaseExpiresAtTicks = ComputeNewLeaseExpirationTicks(isQueued: false);
                pulledResult = await ExecuteSingleShardPullWithFailoverAsync(orchestrator, shardId, lease, ct).ConfigureAwait(false);
                return pulledResult;
            }
            finally
            {
                pullConcurrencySemaphore.Release();
            }
        }
        finally
        {
            lease.IsExecuting = false;
            activeShardLeases.TryRemove(new KeyValuePair<string, ShardPullLeaseState>(shardId, lease));
            lease.CompletionTcs.TrySetResult(pulledResult);
        }
    }

    /// <inheritdoc />
    public async Task WaitForPendingPullsAsync(CancellationToken cancellationToken = default)
    {
        while (!cancellationToken.IsCancellationRequested && Volatile.Read(ref disposed) == 0)
        {
            var snapshot = new List<Task>(activeBackgroundTasks.Count);
            foreach (var kvp in activeBackgroundTasks)
            {
                snapshot.Add(kvp.Value);
            }

            if (snapshot.Count == 0 &&
                Volatile.Read(ref evaluationLoopRunning) == 0 &&
                Volatile.Read(ref activeWorkerCount) == 0)
            {
                return;
            }

            if (snapshot.Count > 0)
            {
                await Task.WhenAll(snapshot).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await Task.Yield();
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        try
        {
            disposeCts.Cancel();
            disposeCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        activeShardLeases.Clear();
        activePeerLeaseCounts.Clear();
        pendingAdvisoryShards.Clear();
        recentlyPromotedShards.Clear();
        departingPeerReplicas.Clear();
        pullConcurrencySemaphore.Dispose();
    }

    private bool IsShuttingDown()
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return true;
        }

        var coordinator = Volatile.Read(ref shutdownCoordinator);
        if (coordinator == null && Volatile.Read(ref shutdownCoordinatorResolved) == 0)
        {
            try
            {
                coordinator = serviceProvider.GetService<ICrdtShutdownCoordinator>();
            }
            catch (ObjectDisposedException)
            {
                return true;
            }

            Volatile.Write(ref shutdownCoordinator, coordinator);
            Volatile.Write(ref shutdownCoordinatorResolved, 1);
        }

        return coordinator?.IsShuttingDown ?? false;
    }

    private void RecordAdvisoryShards(ShardVersionVectorMap? state)
    {
        if (state == null || state.Count == 0)
        {
            return;
        }

        foreach (var kvp in state)
        {
            if (!string.IsNullOrWhiteSpace(kvp.Key) && !IsVersionVectorEmpty(kvp.Value))
            {
                pendingAdvisoryShards[stringPool.GetOrAdd(kvp.Key)] = 1;
            }
        }
    }

    private void TrackBackgroundTask(Func<Task> taskFactory)
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        var id = Interlocked.Increment(ref nextTaskId);
        var task = Task.Run(async () =>
        {
            try
            {
                await taskFactory().ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                logger.LogDebug(ex, "[{ReplicaId}] Background snapshot pull task faulted.", replicaContext.ReplicaId);
            }
            finally
            {
                activeBackgroundTasks.TryRemove(id, out _);
            }
        });

        if (Volatile.Read(ref disposed) == 0 && !task.IsCompleted)
        {
            activeBackgroundTasks[id] = task;
            if (task.IsCompleted)
            {
                activeBackgroundTasks.TryRemove(id, out _);
            }
        }
    }

    private async Task RunEvaluationLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            var consecutiveBacklogDeferrals = 0;

            while (!cancellationToken.IsCancellationRequested && Volatile.Read(ref disposed) == 0)
            {
                if (Interlocked.Exchange(ref evaluationRequested, 0) == 0)
                {
                    break;
                }

                if (HasHeavyInboundNetworkBacklog() && consecutiveBacklogDeferrals < 4)
                {
                    consecutiveBacklogDeferrals++;
                    Interlocked.Exchange(ref evaluationRequested, 1);
                    var retryDelayMs = Math.Max(1, Math.Min(options.RpcRetryDelayMilliseconds > 0 ? options.RpcRetryDelayMilliseconds : options.SnapshotPullTimeoutMilliseconds, 50));
                    await Task.Delay(TimeSpan.FromMilliseconds(retryDelayMs), cancellationToken).ConfigureAwait(false);
                    continue;
                }

                consecutiveBacklogDeferrals = 0;

                var orchestrator = Volatile.Read(ref lastKnownOrchestrator);
                if (orchestrator == null || orchestrator.InitializationStage != OrchestratorInitializationStage.Initialized)
                {
                    break;
                }

                var directSender = serviceProvider.GetService<IDirectMessageSender>();
                var rpcCorrelator = serviceProvider.GetService<IP2pRpcCorrelator>();
                if (directSender == null || rpcCorrelator == null)
                {
                    break;
                }

                var trackedPeersSnapshot = clusterStateTracker.GetTrackedPeerStates();
                if (trackedPeersSnapshot.Count == 0)
                {
                    break;
                }

                // Stage 1: Registry Bootstrap Pull (at most 1 active peer, blocks Stage 2 until catalog is reconciled)
                var registryDoc = orchestrator.Registry;
                if (registryDoc != null)
                {
                    var registryShardId = registryDoc.ShardId;
                    if (ShouldPullShard(registryShardId, isRegistryShard: true, trackedPeersSnapshot))
                    {
                        var regLease = new ShardPullLeaseState(registryShardId, ComputeNewLeaseExpirationTicks(isQueued: true));
                        if (activeShardLeases.TryAdd(registryShardId, regLease))
                        {
                            var regPulled = false;
                            Interlocked.Exchange(ref registryBootstrapActive, 1);
                            try
                            {
                                await pullConcurrencySemaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
                                try
                                {
                                    regLease.IsExecuting = true;
                                    regLease.LeaseExpiresAtTicks = ComputeNewLeaseExpirationTicks(isQueued: false);
                                    regPulled = await ExecuteSingleShardPullWithFailoverAsync(orchestrator, registryShardId, regLease, cancellationToken).ConfigureAwait(false);
                                }
                                finally
                                {
                                    pullConcurrencySemaphore.Release();
                                }
                            }
                            finally
                            {
                                regLease.IsExecuting = false;
                                Interlocked.Exchange(ref registryBootstrapActive, 0);
                                activeShardLeases.TryRemove(new KeyValuePair<string, ShardPullLeaseState>(registryShardId, regLease));
                                regLease.CompletionTcs.TrySetResult(regPulled);
                            }

                            trackedPeersSnapshot = clusterStateTracker.GetTrackedPeerStates();
                        }
                        else
                        {
                            // Another worker is already bootstrapping the registry; Stage 2 will be triggered upon its completion.
                            continue;
                        }
                    }
                }

                // Stage 2: Bounded Local Data Shard Pulls
                var candidateLocalShards = await DiscoverStage2PullShardsAsync(orchestrator, trackedPeersSnapshot, cancellationToken).ConfigureAwait(false);
                var enqueuedCount = 0;

                for (int i = 0; i < candidateLocalShards.Count; i++)
                {
                    var shardId = candidateLocalShards[i];
                    var shardLease = new ShardPullLeaseState(shardId, ComputeNewLeaseExpirationTicks(isQueued: true));
                    if (activeShardLeases.TryAdd(shardId, shardLease))
                    {
                        queuedStage2Shards.Enqueue(shardId);
                        enqueuedCount++;
                    }
                }

                if (enqueuedCount > 0 || !queuedStage2Shards.IsEmpty)
                {
                    EnsureStage2WorkersStarted();
                }
            }
        }
        finally
        {
            Interlocked.Exchange(ref evaluationLoopRunning, 0);
            if (Volatile.Read(ref evaluationRequested) != 0 &&
                Volatile.Read(ref disposed) == 0 &&
                Interlocked.CompareExchange(ref evaluationLoopRunning, 1, 0) == 0)
            {
                TrackBackgroundTask(() => RunEvaluationLoopAsync(disposeCts.Token));
            }
        }
    }

    private void EnsureStage2WorkersStarted()
    {
        var maxWorkers = Math.Max(1, options.MaxConcurrentSnapshotPulls);
        while (!queuedStage2Shards.IsEmpty && Volatile.Read(ref disposed) == 0)
        {
            var current = Volatile.Read(ref activeWorkerCount);
            if (current >= maxWorkers)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref activeWorkerCount, current + 1, current) == current)
            {
                TrackBackgroundTask(() => RunStage2WorkerLoopAsync(disposeCts.Token));
            }
        }
    }

    private async Task RunStage2WorkerLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested &&
                   Volatile.Read(ref disposed) == 0 &&
                   queuedStage2Shards.TryDequeue(out var shardId))
            {
                if (!activeShardLeases.TryGetValue(shardId, out var lease))
                {
                    continue;
                }

                var orchestrator = Volatile.Read(ref lastKnownOrchestrator);
                if (orchestrator == null)
                {
                    activeShardLeases.TryRemove(new KeyValuePair<string, ShardPullLeaseState>(shardId, lease));
                    lease.CompletionTcs.TrySetResult(false);
                    continue;
                }

                var pulled = false;
                try
                {
                    await pullConcurrencySemaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
                    try
                    {
                        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
                        {
                            pendingAdvisoryShards.TryRemove(shardId, out _);
                            recentlyPromotedShards.TryRemove(shardId, out _);
                            continue;
                        }

                        var trackedPeers = clusterStateTracker.GetTrackedPeerStates();
                        if (!IsShardBehindAnyTrackedPeer(shardId, preloadedLocalDvv: null, trackedPeers))
                        {
                            pendingAdvisoryShards.TryRemove(shardId, out _);
                            if (AnyTrackedPeerReportsShard(shardId, trackedPeers))
                            {
                                recentlyPromotedShards.TryRemove(shardId, out _);
                            }

                            pulled = true;
                            continue;
                        }

                        lease.IsExecuting = true;
                        lease.LeaseExpiresAtTicks = ComputeNewLeaseExpirationTicks(isQueued: false);
                        pulled = await ExecuteSingleShardPullWithFailoverAsync(orchestrator, shardId, lease, cancellationToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        pullConcurrencySemaphore.Release();
                    }
                }
                finally
                {
                    lease.IsExecuting = false;
                    activeShardLeases.TryRemove(new KeyValuePair<string, ShardPullLeaseState>(shardId, lease));
                    lease.CompletionTcs.TrySetResult(pulled);
                }
            }
        }
        finally
        {
            Interlocked.Decrement(ref activeWorkerCount);
            if (!queuedStage2Shards.IsEmpty && Volatile.Read(ref disposed) == 0)
            {
                EnsureStage2WorkersStarted();
            }
        }
    }

    private async ValueTask<List<string>> DiscoverStage2PullShardsAsync(
        ICrdtDocumentOrchestrator orchestrator,
        IReadOnlyList<TrackedClusterPeerStateDto> trackedPeers,
        CancellationToken cancellationToken)
    {
        var registryShardId = orchestrator.Registry?.ShardId ?? Constants.SystemRegistryDocumentId;
        var candidateSet = new HashSet<string>(StringComparer.Ordinal);

        foreach (var advisoryShardId in pendingAdvisoryShards.Keys)
        {
            if (!string.Equals(advisoryShardId, registryShardId, StringComparison.Ordinal))
            {
                candidateSet.Add(advisoryShardId);
            }
        }

        foreach (var promotedShardId in recentlyPromotedShards.Keys)
        {
            if (!string.Equals(promotedShardId, registryShardId, StringComparison.Ordinal))
            {
                candidateSet.Add(promotedShardId);
            }
        }

        var knownLocalShardIds = versionVectorManager.GetShardIds();
        for (int i = 0; i < knownLocalShardIds.Count; i++)
        {
            var shardId = knownLocalShardIds[i];
            if (!string.Equals(shardId, registryShardId, StringComparison.Ordinal))
            {
                candidateSet.Add(shardId);
            }
        }

        if (orchestrator is CrdtDocumentOrchestrator concreteOrchestrator)
        {
            foreach (var doc in concreteOrchestrator.EnumerateActiveDocuments())
            {
                if (!string.Equals(doc.ShardId, registryShardId, StringComparison.Ordinal))
                {
                    candidateSet.Add(doc.ShardId);
                }
            }
        }
        else
        {
            var activeDocs = orchestrator.GetActiveDocuments();
            for (int i = 0; i < activeDocs.Count; i++)
            {
                var doc = activeDocs[i];
                if (!string.Equals(doc.ShardId, registryShardId, StringComparison.Ordinal))
                {
                    candidateSet.Add(doc.ShardId);
                }
            }
        }

        if (orchestrator.Registry != null)
        {
            var registryData = orchestrator.Registry.ReadData();
            if (registryData?.Documents is { Count: > 0 })
            {
                foreach (var entry in registryData.Documents.Values)
                {
                    if (entry == null || entry.IsDeleted)
                    {
                        continue;
                    }

                    var resolvedShardId = await orchestrator.TryGetShardIdAsync(entry.DocumentId, entry.TypeAlias, cancellationToken).ConfigureAwait(false);
                    if (!string.IsNullOrWhiteSpace(resolvedShardId) &&
                        !string.Equals(resolvedShardId, registryShardId, StringComparison.Ordinal))
                    {
                        candidateSet.Add(stringPool.GetOrAdd(resolvedShardId));
                    }
                }
            }
        }

        for (int i = 0; i < trackedPeers.Count; i++)
        {
            var peerState = trackedPeers[i].State;
            if (peerState == null)
            {
                continue;
            }

            foreach (var remoteShardId in peerState.Keys)
            {
                if (!string.IsNullOrWhiteSpace(remoteShardId) &&
                    !string.Equals(remoteShardId, registryShardId, StringComparison.Ordinal))
                {
                    candidateSet.Add(stringPool.GetOrAdd(remoteShardId));
                }
            }
        }

        var result = new List<string>();
        foreach (var shardId in candidateSet)
        {
            if (HasActivePullLease(shardId))
            {
                continue;
            }

            if (!ShouldPullShard(shardId, isRegistryShard: false, trackedPeers))
            {
                pendingAdvisoryShards.TryRemove(shardId, out _);
                if (AnyTrackedPeerReportsShard(shardId, trackedPeers))
                {
                    recentlyPromotedShards.TryRemove(shardId, out _);
                }

                continue;
            }

            if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
            {
                pendingAdvisoryShards.TryRemove(shardId, out _);
                recentlyPromotedShards.TryRemove(shardId, out _);
                continue;
            }

            result.Add(shardId);
        }

        return result;
    }

    private bool ShouldPullShard(
        string shardId,
        bool isRegistryShard,
        IReadOnlyList<TrackedClusterPeerStateDto>? preloadedTrackedPeers = null)
    {
        var hasAdvisory = pendingAdvisoryShards.ContainsKey(shardId);
        var isRecentlyPromoted = !isRegistryShard && recentlyPromotedShards.ContainsKey(shardId);
        var localSnap = versionVectorManager.GetShardSnapshot(shardId);
        localSnap.TryGetValue(shardId, out var localDvv);
        var isLocalEmpty = localDvv == null || IsVersionVectorEmpty(localDvv);

        if (!hasAdvisory && !isRecentlyPromoted && !isLocalEmpty)
        {
            return false;
        }

        if (isRegistryShard && !hasAdvisory && !isLocalEmpty)
        {
            return false;
        }

        return IsShardBehindAnyTrackedPeer(shardId, localDvv, preloadedTrackedPeers);
    }

    private bool AnyTrackedPeerReportsShard(
        string shardId,
        IReadOnlyList<TrackedClusterPeerStateDto>? preloadedTrackedPeers = null)
    {
        var trackedPeers = preloadedTrackedPeers ?? clusterStateTracker.GetTrackedPeerStates();
        for (int i = 0; i < trackedPeers.Count; i++)
        {
            var peer = trackedPeers[i];
            if (!string.IsNullOrWhiteSpace(peer.ReplicaId) &&
                !string.Equals(peer.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal) &&
                !string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) &&
                peer.State != null &&
                peer.State.ContainsKey(shardId))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsShardBehindAnyTrackedPeer(
        string shardId,
        DottedVersionVector? preloadedLocalDvv = null,
        IReadOnlyList<TrackedClusterPeerStateDto>? preloadedTrackedPeers = null)
    {
        var localDvv = preloadedLocalDvv;
        if (localDvv == null)
        {
            var localSnap = versionVectorManager.GetShardSnapshot(shardId);
            localSnap.TryGetValue(shardId, out localDvv);
        }

        localDvv ??= new DottedVersionVector();
        var trackedPeers = preloadedTrackedPeers ?? clusterStateTracker.GetTrackedPeerStates();
        for (int i = 0; i < trackedPeers.Count; i++)
        {
            var peer = trackedPeers[i];
            if (string.IsNullOrWhiteSpace(peer.ReplicaId) ||
                string.Equals(peer.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal) ||
                string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) ||
                peer.State == null ||
                !peer.State.TryGetValue(shardId, out var peerDvv))
            {
                continue;
            }

            if (IsLocalDvvBehindRemote(localDvv, peer.ReplicaId, peerDvv, shardId))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsLocalDvvBehindRemote(
        DottedVersionVector localDvv,
        string peerReplicaId,
        DottedVersionVector peerDvv,
        string shardId)
    {
        if (IsVersionVectorEmpty(peerDvv))
        {
            return false;
        }

        var req = syncService.CalculateRequirement(
            replicaContext.ReplicaId,
            localDvv,
            peerReplicaId,
            peerDvv,
            shardId);
        if (req.IsBehind)
        {
            return true;
        }

        // Cold-start or amnesia recovery where the remote peer holds causal history for our own replica ID while our local shard DVV is empty.
        return IsVersionVectorEmpty(localDvv) && !IsVersionVectorEmpty(peerDvv);
    }

    private async Task<bool> ExecuteSingleShardPullWithFailoverAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string shardId,
        ShardPullLeaseState lease,
        CancellationToken cancellationToken)
    {
        var directSender = serviceProvider.GetService<IDirectMessageSender>();
        var rpcCorrelator = serviceProvider.GetService<IP2pRpcCorrelator>();
        if (directSender == null || rpcCorrelator == null)
        {
            return false;
        }

        var triedReplicas = new HashSet<string>(StringComparer.Ordinal);
        var isRegistryShard = orchestrator.Registry != null &&
                              string.Equals(shardId, orchestrator.Registry.ShardId, StringComparison.Ordinal);

        while (!cancellationToken.IsCancellationRequested && Volatile.Read(ref disposed) == 0)
        {
            var candidateOpt = await SelectBestSourcePeerAsync(shardId, triedReplicas, cancellationToken).ConfigureAwait(false);
            if (candidateOpt == null)
            {
                return !IsShardBehindAnyTrackedPeer(shardId);
            }

            var candidate = candidateOpt.Value;
            triedReplicas.Add(candidate.ReplicaId);
            IncrementPeerLeaseCount(candidate.ReplicaId);
            lease.AssignedPeerReplicaId = candidate.ReplicaId;

            using var peerAttemptCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            lease.SetCurrentAttemptCts(peerAttemptCts);

            try
            {
                if (string.IsNullOrWhiteSpace(clusterStateTracker.GetPeerIdByReplicaId(candidate.ReplicaId)))
                {
                    peerAttemptCts.Cancel();
                }

                var pulled = await PullAllPagesFromPeerAsync(
                    orchestrator,
                    directSender,
                    rpcCorrelator,
                    shardId,
                    isRegistryShard,
                    candidate,
                    lease,
                    peerAttemptCts.Token).ConfigureAwait(false);

                if (pulled)
                {
                    pendingAdvisoryShards.TryRemove(shardId, out _);
                    recentlyPromotedShards.TryRemove(shardId, out _);
                    return true;
                }

                telemetry.RecordSnapshotPullFailover(shardId, candidate.ReplicaId);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                telemetry.RecordSnapshotPullFailover(shardId, candidate.ReplicaId);
                logger.LogDebug(
                    ex,
                    "[{ReplicaId}] Snapshot pull for shard '{ShardId}' from replica '{PeerReplicaId}' failed; failing over to next eligible peer.",
                    replicaContext.ReplicaId,
                    shardId,
                    candidate.ReplicaId);
            }
            finally
            {
                lease.SetCurrentAttemptCts(null);
                lease.AssignedPeerReplicaId = null;
                DecrementPeerLeaseCount(candidate.ReplicaId);
            }
        }

        return false;
    }

    private async Task<bool> PullAllPagesFromPeerAsync(
        ICrdtDocumentOrchestrator orchestrator,
        IDirectMessageSender directSender,
        IP2pRpcCorrelator rpcCorrelator,
        string shardId,
        bool isRegistryShard,
        PullPeerCandidateDto candidate,
        ShardPullLeaseState lease,
        CancellationToken cancellationToken)
    {
        var pageCursor = 0;
        var pageSize = Math.Max(1, options.SnapshotPullPageSize);
        var maxPayloadBytes = Math.Max(1024, options.SnapshotPullMaxResponseBytes);
        var timeout = TimeSpan.FromMilliseconds(Math.Max(100, options.SnapshotPullTimeoutMilliseconds));
        var wireScopeId = GetWireScopeId();

        IList<string>? pinnedShardDocIds = null;
        var mergedCompositeKeys = new HashSet<string>(StringComparer.Ordinal);
        ShardVersionVectorMap? conservativeShardState = null;

        while (!cancellationToken.IsCancellationRequested)
        {
            lease.LeaseExpiresAtTicks = ComputeNewLeaseExpirationTicks(isQueued: false);

            var correlationId = Guid.NewGuid();
            var pullReq = new CrdtSnapshotPullRequestDto
            {
                CorrelationId = correlationId,
                RequesterReplicaId = replicaContext.ReplicaId,
                ShardId = shardId,
                DocumentIds = pinnedShardDocIds,
                PageCursor = pageCursor,
                MaxDocuments = pageSize,
                MaxPayloadBytes = maxPayloadBytes,
                IncludeStoredDemotedDocuments = true
            };

            var reqPayload = serializer.SerializeToBytes(pullReq);
            var reqWrapper = new CrdtMessageWrapper(
                shardId,
                "CrdtSnapshotPullReq",
                reqPayload,
                replicaContext.ReplicaId,
                ScopeId: wireScopeId);
            var reqBytes = serializer.SerializeToBytes(reqWrapper);

            var waitTask = rpcCorrelator.RegisterRequestAsync<CrdtSnapshotPullResponseDto>(correlationId, timeout, cancellationToken);
            telemetry.RecordSnapshotPullRequestSent(shardId);
            await directSender.SendDirectAsync(candidate.PeerId, reqBytes, cancellationToken).ConfigureAwait(false);

            var response = await waitTask.ConfigureAwait(false);
            if (response == null || response.Status != CrdtSnapshotPullStatus.Ok)
            {
                return false;
            }

            if (response.ConsistentShardState is { Count: > 0 })
            {
                clusterStateTracker.UpdatePeerState(
                    candidate.ReplicaId,
                    candidate.PeerId.Value.ToString(),
                    response.ConsistentShardState);

                conservativeShardState = conservativeShardState == null
                    ? CloneShardMap(response.ConsistentShardState)
                    : IntersectShardStateFloor(conservativeShardState, response.ConsistentShardState, shardId);
            }

            if (pinnedShardDocIds == null && response.ShardDocumentIds is { Count: > 0 })
            {
                pinnedShardDocIds = new List<string>(response.ShardDocumentIds);
            }

            var effectiveBatchDocIds = (pinnedShardDocIds as IReadOnlyList<string>)
                ?? (response.ShardDocumentIds as IReadOnlyList<string>);

            var effectiveState = response.ConsistentShardState ?? conservativeShardState ?? new ShardVersionVectorMap();
            var docs = response.Documents;
            long pageBytes = 0;

            if (docs is { Count: > 0 })
            {
                for (int i = 0; i < docs.Count; i++)
                {
                    var pulledDoc = docs[i];
                    if (pulledDoc == null || string.IsNullOrWhiteSpace(pulledDoc.DocumentId) || pulledDoc.SnapshotData == null)
                    {
                        continue;
                    }

                    pageBytes += pulledDoc.SnapshotData.Length;
                    var mergedKey = await MergePulledDocumentSnapshotAsync(
                        orchestrator,
                        shardId,
                        isRegistryShard,
                        pulledDoc,
                        effectiveState,
                        effectiveBatchDocIds,
                        cancellationToken).ConfigureAwait(false);

                    if (!string.IsNullOrEmpty(mergedKey))
                    {
                        mergedCompositeKeys.Add(mergedKey);
                    }
                }
            }

            telemetry.RecordSnapshotPullPageMerged(shardId, docs?.Count ?? 0, pageBytes);

            if (response.NextPageCursor.HasValue && response.NextPageCursor.Value > pageCursor)
            {
                pageCursor = response.NextPageCursor.Value;
                var totalExpected = pinnedShardDocIds?.Count ?? pageCursor + 1;
                lease.RemainingEstimatedItems = Math.Max(1, totalExpected - pageCursor);
                continue;
            }

            // Final page reached: always advance the shard DVV to the conservative floor across all pulled pages
            // so multi-page pulls never leave the shard DVV empty if activity timeouts elapsed mid-pagination.
            if (pinnedShardDocIds is { Count: > 1 } &&
                mergedCompositeKeys.Count > 0 &&
                mergedCompositeKeys.Count < pinnedShardDocIds.Count &&
                conservativeShardState != null)
            {
                for (int i = 0; i < pinnedShardDocIds.Count; i++)
                {
                    var expectedKey = pinnedShardDocIds[i];
                    if (!mergedCompositeKeys.Contains(expectedKey))
                    {
                        versionVectorManager.RecordDocumentSnapshotMerge(
                            shardId,
                            expectedKey,
                            conservativeShardState,
                            (IReadOnlyList<string>)pinnedShardDocIds);
                    }
                }
            }

            if (conservativeShardState != null && conservativeShardState.ContainsKey(shardId))
            {
                versionVectorManager.MergeShardState(shardId, conservativeShardState);
            }

            lease.RemainingEstimatedItems = 0;
            return true;
        }

        return false;
    }

    private async Task<string> MergePulledDocumentSnapshotAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string shardId,
        bool isRegistryShard,
        CrdtPulledDocumentSnapshotDto pulledDoc,
        ShardVersionVectorMap consistentShardState,
        IReadOnlyList<string>? expectedShardDocIds,
        CancellationToken cancellationToken)
    {
        if (isRegistryShard || string.Equals(pulledDoc.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
        {
            var registryDoc = orchestrator.Registry;
            if (registryDoc is DistributedCrdtDocument<CrdtRegistryState> concreteRegistryDoc &&
                orchestrator is CrdtDocumentOrchestrator concreteOrchestrator)
            {
                await concreteRegistryDoc.MergeSnapshotWithTriggerModeAsync(
                    pulledDoc.SnapshotData,
                    consistentShardState,
                    expectedShardDocIds ?? [registryDoc.DocumentId],
                    IntentDeliveryMode.Acknowledged,
                    RegistryObserverTriggerMode.SuppressAll,
                    cancellationToken).ConfigureAwait(false);

                await concreteOrchestrator.ReconcileRegistryCatalogAsync(
                    IntentDeliveryMode.Acknowledged,
                    cancellationToken).ConfigureAwait(false);
            }
            else if (registryDoc != null)
            {
                await registryDoc.MergeSnapshotAsync(
                    pulledDoc.SnapshotData,
                    consistentShardState,
                    expectedShardDocIds ?? [registryDoc.DocumentId],
                    IntentDeliveryMode.Acknowledged,
                    cancellationToken).ConfigureAwait(false);

                await orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, cancellationToken).ConfigureAwait(false);
            }

            return Constants.SystemRegistryDocumentId;
        }

        var compositeDocId = string.IsNullOrWhiteSpace(pulledDoc.TypeAlias)
            ? pulledDoc.DocumentId
            : CrdtRegistryEntry.GetRegistryKey(pulledDoc.TypeAlias, pulledDoc.DocumentId);

        var targetDoc = await orchestrator.ResolveOrPromoteLocalDocumentAsync(
            pulledDoc.DocumentId,
            pulledDoc.TypeAlias,
            cancellationToken).ConfigureAwait(false);

        if (targetDoc != null)
        {
            var actualKey = string.IsNullOrWhiteSpace(targetDoc.TypeAlias)
                ? targetDoc.DocumentId
                : CrdtRegistryEntry.GetRegistryKey(targetDoc.TypeAlias, targetDoc.DocumentId);

            await targetDoc.MergeSnapshotAsync(
                pulledDoc.SnapshotData,
                consistentShardState,
                expectedShardDocIds ?? [actualKey],
                IntentDeliveryMode.Acknowledged,
                cancellationToken).ConfigureAwait(false);

            return actualKey;
        }

        if (pulledDoc.SnapshotData.Length > 0)
        {
            await storage.SaveSerializedDocumentAsync<object>(
                shardId,
                compositeDocId,
                pulledDoc.SnapshotData,
                cancellationToken).ConfigureAwait(false);
        }

        versionVectorManager.RecordDocumentSnapshotMerge(
            shardId,
            compositeDocId,
            consistentShardState,
            expectedShardDocIds ?? [compositeDocId]);

        return compositeDocId;
    }

    private async ValueTask<PullPeerCandidateDto?> SelectBestSourcePeerAsync(
        string shardId,
        HashSet<string> triedReplicas,
        CancellationToken cancellationToken)
    {
        var localSnap = versionVectorManager.GetShardSnapshot(shardId);
        localSnap.TryGetValue(shardId, out var localDvv);
        localDvv ??= new DottedVersionVector();

        var activeMeshPeerSet = await TryGetActiveMeshPeerSetAsync(cancellationToken).ConfigureAwait(false);
        var topologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        var logicalScopeId = GetLogicalScopeId();

        var trackedPeers = clusterStateTracker.GetTrackedPeerStates();
        if (trackedPeers.Count == 0)
        {
            return null;
        }

        var startOffset = Random.Shared.Next(trackedPeers.Count);
        PullPeerCandidateDto? bestCandidate = null;

        for (int idx = 0; idx < trackedPeers.Count; idx++)
        {
            var peer = trackedPeers[(idx + startOffset) % trackedPeers.Count];
            if (string.IsNullOrWhiteSpace(peer.ReplicaId) ||
                string.Equals(peer.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal) ||
                triedReplicas.Contains(peer.ReplicaId) ||
                clusterStateTracker.IsReplicaTombstoned(peer.ReplicaId))
            {
                continue;
            }

            if (string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) ||
                !Guid.TryParse(peer.ActiveNetworkPeerId, out var peerGuid) ||
                peerGuid == Guid.Empty)
            {
                continue;
            }

            if (activeMeshPeerSet != null && !activeMeshPeerSet.Contains(peerGuid))
            {
                continue;
            }

            if (peer.State == null || !peer.State.TryGetValue(shardId, out var peerShardDvv))
            {
                continue;
            }

            if (!IsLocalDvvBehindRemote(localDvv, peer.ReplicaId, peerShardDvv, shardId))
            {
                continue;
            }

            if (topologyProvider != null)
            {
                var accessCtx = new ScopeAccessContext(logicalScopeId, peer.ActiveNetworkPeerId, null, "CrdtSnapshot");
                var canAccept = await topologyProvider.CanAcceptScopeFromPeerAsync(accessCtx, cancellationToken).ConfigureAwait(false);
                if (!canAccept)
                {
                    continue;
                }
            }

            var isDeparting = departingPeerReplicas.ContainsKey(peer.ReplicaId);
            activePeerLeaseCounts.TryGetValue(peer.ReplicaId, out var activeLeases);
            var versionScore = ComputeDvvMagnitude(peerShardDvv);

            var candidate = new PullPeerCandidateDto(
                peer.ReplicaId,
                new PeerId(peerGuid),
                isDeparting,
                Math.Max(0, activeLeases),
                versionScore);

            if (bestCandidate == null || IsBetterPeerCandidate(candidate, bestCandidate.Value))
            {
                bestCandidate = candidate;
            }
        }

        return bestCandidate;
    }

    private static bool IsBetterPeerCandidate(PullPeerCandidateDto candidate, PullPeerCandidateDto currentBest)
    {
        if (candidate.IsDeparting != currentBest.IsDeparting)
        {
            return candidate.IsDeparting;
        }

        if (candidate.ActiveLeaseCount != currentBest.ActiveLeaseCount)
        {
            return candidate.ActiveLeaseCount < currentBest.ActiveLeaseCount;
        }

        return candidate.VersionMagnitude > currentBest.VersionMagnitude;
    }

    private static long ComputeDvvMagnitude(DottedVersionVector dvv)
    {
        long sum = 0;
        if (dvv.Versions != null)
        {
            foreach (var v in dvv.Versions.Values)
            {
                if (v > 0)
                {
                    sum += v;
                }
            }
        }

        if (dvv.Dots != null)
        {
            foreach (var dots in dvv.Dots.Values)
            {
                if (dots != null)
                {
                    sum += dots.Count;
                }
            }
        }

        return sum;
    }

    private async ValueTask<HashSet<Guid>?> TryGetActiveMeshPeerSetAsync(CancellationToken cancellationToken)
    {
        var peerRegistry = serviceProvider.GetService<IPeerRegistry>();
        if (peerRegistry == null)
        {
            return null;
        }

        var boundMeshIds = GetBoundMeshIds();
        if (boundMeshIds.Count == 0)
        {
            return null;
        }

        var hasAnyRegisteredPeer = false;
        var activePeersSet = new HashSet<Guid>();

        foreach (var meshId in boundMeshIds)
        {
            var allPeers = await peerRegistry.GetAllPeersAsync(meshId, cancellationToken).ConfigureAwait(false);
            if (allPeers.Any())
            {
                hasAnyRegisteredPeer = true;
            }

            var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
            foreach (var activePeer in activePeers)
            {
                activePeersSet.Add(activePeer.Id.Value);
            }
        }

        return hasAnyRegisteredPeer ? activePeersSet : null;
    }

    private bool HasHeavyInboundNetworkBacklog()
    {
        try
        {
            var backlogThreshold = options.AntiEntropyBusyQueueThreshold > 0
                ? options.AntiEntropyBusyQueueThreshold
                : 100;
            var totalPending = 0;
            var boundMeshIds = GetBoundMeshIds();
            foreach (var meshId in boundMeshIds)
            {
                var inboundQueue = serviceProvider.GetKeyedService<IInboundMessageQueue<IMeshMessage>>(meshId);
                if (inboundQueue is not null)
                {
                    totalPending += inboundQueue.PendingCount;
                    if (totalPending >= backlogThreshold)
                    {
                        return true;
                    }
                }
            }
        }
        catch
        {
        }

        return false;
    }

    private HashSet<string> GetBoundMeshIds()
    {
        var meshIds = new HashSet<string>(StringComparer.Ordinal);
        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        var hostReplicaId = scopeContext?.HostReplicaId;
        var localReplicaId = replicaContext.ReplicaId;

        foreach (var registration in serviceProvider.GetServices<DistributedCrdtP2pRegistration>())
        {
            if ((string.Equals(registration.ReplicaId, localReplicaId, StringComparison.Ordinal) ||
                 (!string.IsNullOrWhiteSpace(hostReplicaId) && string.Equals(registration.ReplicaId, hostReplicaId, StringComparison.Ordinal))) &&
                !string.IsNullOrWhiteSpace(registration.MeshId))
            {
                meshIds.Add(registration.MeshId);
            }
        }

        if (meshIds.Count == 0)
        {
            foreach (var mesh in serviceProvider.GetServices<P2pMeshMetadata>())
            {
                if (!string.IsNullOrWhiteSpace(mesh.MeshId))
                {
                    meshIds.Add(mesh.MeshId);
                }
            }
        }

        return meshIds;
    }

    private string GetLogicalScopeId()
    {
        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        return !string.IsNullOrWhiteSpace(scopeContext?.ScopeId) ? scopeContext.ScopeId : replicaContext.ReplicaId;
    }

    private string? GetWireScopeId()
    {
        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        if (scopeContext != null &&
            !string.IsNullOrWhiteSpace(scopeContext.ScopeId) &&
            !string.Equals(scopeContext.ScopeId, scopeContext.HostReplicaId, StringComparison.Ordinal))
        {
            return scopeContext.ScopeId;
        }

        return null;
    }

    private long ComputeNewLeaseExpirationTicks(bool isQueued)
    {
        var timeoutMs = Math.Max(1_000L, options.SnapshotPullTimeoutMilliseconds);
        var windowMs = isQueued ? Math.Max(15_000L, timeoutMs * 4L) : Math.Max(5_000L, timeoutMs * 2L);
        return Environment.TickCount64 + windowMs;
    }

        private void PruneExpiredLeases()
        {
            var nowTicks = Environment.TickCount64;
            foreach (var kvp in activeShardLeases)
            {
                if (!kvp.Value.IsExecuting && nowTicks >= kvp.Value.LeaseExpiresAtTicks)
                {
                    if (activeShardLeases.TryRemove(kvp))
                    {
                        kvp.Value.CompletionTcs.TrySetResult(false);
                    }
                }
            }
        }

    private void IncrementPeerLeaseCount(string peerReplicaId)
    {
        activePeerLeaseCounts.AddOrUpdate(peerReplicaId, 1, static (_, current) => current + 1);
    }

    private void DecrementPeerLeaseCount(string peerReplicaId)
    {
        while (activePeerLeaseCounts.TryGetValue(peerReplicaId, out var current))
        {
            if (current <= 1)
            {
                if (activePeerLeaseCounts.TryRemove(new KeyValuePair<string, int>(peerReplicaId, current)))
                {
                    return;
                }
            }
            else if (activePeerLeaseCounts.TryUpdate(peerReplicaId, current - 1, current))
            {
                return;
            }
        }
    }

    private static bool IsVersionVectorEmpty(DottedVersionVector dvv)
    {
        if (dvv.Versions != null)
        {
            foreach (var v in dvv.Versions.Values)
            {
                if (v > 0)
                {
                    return false;
                }
            }
        }

        if (dvv.Dots != null)
        {
            foreach (var dots in dvv.Dots.Values)
            {
                if (dots != null && dots.Count > 0)
                {
                    return false;
                }
            }
        }

        return true;
    }

    private static ShardVersionVectorMap CloneShardMap(ShardVersionVectorMap source)
    {
        var copy = new ShardVersionVectorMap();
        foreach (var kvp in source)
        {
            var versions = kvp.Value.Versions != null
                ? new Dictionary<string, long>(kvp.Value.Versions, StringComparer.Ordinal)
                : new Dictionary<string, long>(StringComparer.Ordinal);

            var dots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
            if (kvp.Value.Dots != null)
            {
                foreach (var dotKvp in kvp.Value.Dots)
                {
                    if (dotKvp.Value is { Count: > 0 })
                    {
                        dots[dotKvp.Key] = new HashSet<long>(dotKvp.Value);
                    }
                }
            }

            copy[kvp.Key] = new DottedVersionVector(versions, dots);
        }

        return copy;
    }

    private static ShardVersionVectorMap IntersectShardStateFloor(
        ShardVersionVectorMap previousFloor,
        ShardVersionVectorMap currentPageState,
        string shardId)
    {
        if (!previousFloor.TryGetValue(shardId, out var prevDvv) ||
            !currentPageState.TryGetValue(shardId, out var currDvv))
        {
            return previousFloor;
        }

        var minVersions = new Dictionary<string, long>(StringComparer.Ordinal);
        if (prevDvv.Versions != null && currDvv.Versions != null)
        {
            foreach (var kvp in prevDvv.Versions)
            {
                if (kvp.Value > 0 && currDvv.Versions.TryGetValue(kvp.Key, out var currVal) && currVal > 0)
                {
                    minVersions[kvp.Key] = Math.Min(kvp.Value, currVal);
                }
            }
        }

        var minDots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
        if (prevDvv.Dots != null)
        {
            foreach (var dotKvp in prevDvv.Dots)
            {
                if (dotKvp.Value == null || dotKvp.Value.Count == 0)
                {
                    continue;
                }

                var floorVer = minVersions.TryGetValue(dotKvp.Key, out var fv) ? fv : 0L;
                var currContiguous = currDvv.Versions != null && currDvv.Versions.TryGetValue(dotKvp.Key, out var cv) ? cv : 0L;
                ISet<long>? currReplicaDots = null;
                currDvv.Dots?.TryGetValue(dotKvp.Key, out currReplicaDots);

                HashSet<long>? common = null;
                foreach (var dot in dotKvp.Value)
                {
                    if (dot > floorVer && (dot <= currContiguous || (currReplicaDots != null && currReplicaDots.Contains(dot))))
                    {
                        common ??= new HashSet<long>();
                        common.Add(dot);
                    }
                }

                if (common is { Count: > 0 })
                {
                    minDots[dotKvp.Key] = common;
                }
            }
        }

        previousFloor[shardId] = new DottedVersionVector(minVersions, minDots);
        return previousFloor;
    }

    private readonly record struct PullPeerCandidateDto(
        string ReplicaId,
        PeerId PeerId,
        bool IsDeparting,
        int ActiveLeaseCount,
        long VersionMagnitude);

    private sealed class ShardPullLeaseState
    {
        private readonly Lock attemptLock = new();
        private CancellationTokenSource? currentAttemptCts;
        private string? assignedPeerReplicaId;
        private long leaseExpiresAtTicks;
        private int remainingEstimatedItems;
        private int isExecuting;

        public ShardPullLeaseState(string shardId, long initialExpirationTicks)
        {
            ShardId = shardId;
            Volatile.Write(ref leaseExpiresAtTicks, initialExpirationTicks);
            Volatile.Write(ref remainingEstimatedItems, 1);
        }

        public string ShardId { get; }

        public TaskCompletionSource<bool> CompletionTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public string? AssignedPeerReplicaId
        {
            get => Volatile.Read(ref assignedPeerReplicaId);
            set => Volatile.Write(ref assignedPeerReplicaId, value);
        }

        public long LeaseExpiresAtTicks
        {
            get => Volatile.Read(ref leaseExpiresAtTicks);
            set => Volatile.Write(ref leaseExpiresAtTicks, value);
        }

        public int RemainingEstimatedItems
        {
            get => Volatile.Read(ref remainingEstimatedItems);
            set => Volatile.Write(ref remainingEstimatedItems, value);
        }

        public bool IsExecuting
        {
            get => Volatile.Read(ref isExecuting) != 0;
            set => Volatile.Write(ref isExecuting, value ? 1 : 0);
        }

        public void SetCurrentAttemptCts(CancellationTokenSource? cts)
        {
            lock (attemptLock)
            {
                currentAttemptCts = cts;
            }
        }

        public void CancelCurrentAttempt()
        {
            CancellationTokenSource? cts;
            lock (attemptLock)
            {
                cts = currentAttemptCts;
            }

            if (cts != null)
            {
                try
                {
                    cts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }
    }
}