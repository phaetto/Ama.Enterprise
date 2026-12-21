namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Serialization;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="ICrdtAntiEntropyCoordinator"/> managing anti-entropy scheduling, shard concurrency locks, and snapshot dispatches.
/// </summary>
public sealed class CrdtAntiEntropyCoordinator : ICrdtAntiEntropyCoordinator
{
    private const long TopologyAnnouncementEchoSuppressionWindowMs = 1500L;

    private readonly IServiceProvider serviceProvider;
    private readonly IShardDistributionManager distributionManager;
    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ICrdtStringPool stringPool;
    private readonly ILogger<CrdtAntiEntropyCoordinator> logger;
    private readonly DistributedCrdtOptions options;
    private readonly ReplicaContext? replicaContext;
    private readonly IShardVersionVectorManager? versionVectorManager;
    private readonly IDocumentCommandPipeline? commandPipeline;
    private readonly IClusterStateTracker? clusterStateTracker;
    private readonly ICrdtSerializer? serializer;
    private readonly IScopeMeshResolver scopeMeshResolver;
    private readonly IDemotedShardHandoffRegistry? handoffRegistry;
    private readonly IShardCatalogIndex? shardCatalogIndex;
    private readonly IDistributedCrdtStorage? storage;
    private readonly IVersionVectorSyncService? syncService;
    private readonly IDirectMessageSender? directSender;
    private readonly IPeerRegistry? peerRegistry;
    private ICrdtSnapshotPullCoordinator? snapshotPullCoordinator;
    private int snapshotPullCoordinatorResolved;
    private IInboundMessageQueue<IMeshMessage>[]? cachedInboundQueues;
    private readonly ConcurrentDictionary<string, byte> activeAntiEntropyShards = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<PeerId, long> lastOutboundIdentityTicks = new();
    private int activeAntiEntropyCount;

    public CrdtAntiEntropyCoordinator(
        IServiceProvider serviceProvider,
        IShardDistributionManager distributionManager,
        IDistributedCrdtTelemetry telemetry,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtAntiEntropyCoordinator> logger,
        ICrdtStringPool? stringPool = null,
        ReplicaContext? replicaContext = null,
        IShardVersionVectorManager? versionVectorManager = null,
        IDocumentCommandPipeline? commandPipeline = null,
        IClusterStateTracker? clusterStateTracker = null,
        ICrdtSerializer? serializer = null,
        IScopeMeshResolver? scopeMeshResolver = null,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        IShardCatalogIndex? shardCatalogIndex = null,
        IDistributedCrdtStorage? storage = null,
        IVersionVectorSyncService? syncService = null,
        ICrdtSnapshotPullCoordinator? snapshotPullCoordinator = null,
        IDirectMessageSender? directSender = null,
        IPeerRegistry? peerRegistry = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.options = options.Value;
        this.replicaContext = replicaContext ?? this.serviceProvider.GetService<ReplicaContext>();
        this.versionVectorManager = versionVectorManager ?? this.serviceProvider.GetService<IShardVersionVectorManager>();
        this.commandPipeline = commandPipeline ?? this.serviceProvider.GetService<IDocumentCommandPipeline>();
        this.clusterStateTracker = clusterStateTracker ?? this.serviceProvider.GetService<IClusterStateTracker>();
        this.serializer = serializer ?? this.serviceProvider.GetService<ICrdtSerializer>();
        this.scopeMeshResolver = scopeMeshResolver
            ?? this.serviceProvider.GetService<IScopeMeshResolver>()
            ?? new ScopeMeshResolver(this.serviceProvider, this.replicaContext);
        this.handoffRegistry = handoffRegistry ?? this.serviceProvider.GetService<IDemotedShardHandoffRegistry>();
        this.shardCatalogIndex = shardCatalogIndex ?? this.serviceProvider.GetService<IShardCatalogIndex>();
        this.storage = storage ?? this.serviceProvider.GetService<IDistributedCrdtStorage>();
        this.syncService = syncService ?? this.serviceProvider.GetService<IVersionVectorSyncService>();
        this.directSender = directSender ?? this.serviceProvider.GetService<IDirectMessageSender>();
        this.peerRegistry = peerRegistry ?? this.serviceProvider.GetService<IPeerRegistry>();

        if (snapshotPullCoordinator is not null)
        {
            this.snapshotPullCoordinator = snapshotPullCoordinator;
            this.snapshotPullCoordinatorResolved = 1;
        }
    }

    /// <inheritdoc />
    public bool IsAntiEntropyBusy =>
        Volatile.Read(ref activeAntiEntropyCount) > 0 ||
        !activeAntiEntropyShards.IsEmpty ||
        (ResolveSnapshotPullCoordinator()?.ActivePullLeaseCount > 0);

    /// <inheritdoc />
    public async Task<CrdtAntiEntropyWorkLoadDto> EvaluateAndDispatchAntiEntropyStateAsync(
        ICrdtDocumentOrchestrator orchestrator,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        var pullCoordinator = ResolveSnapshotPullCoordinator();

        var inboundNetworkDepth = GetPendingInboundNetworkQueueDepth();
        var queueDepth = GetScopePendingCommandCount(orchestrator, commandPipeline) + inboundNetworkDepth;
        var busyThreshold = options.AntiEntropyBusyQueueThreshold;
        var isPipelineOverloaded = (busyThreshold > 0 && queueDepth >= busyThreshold) || inboundNetworkDepth > 0;
        if (!isPipelineOverloaded)
        {
            pullCoordinator?.TriggerBackgroundPullEvaluation(orchestrator);
        }

        var activePullLeases = pullCoordinator?.ActivePullLeaseCount ?? 0;
        var remainingPullItems = pullCoordinator?.EstimatedRemainingPullItems ?? 0;
        var isRegistryPullInProgress = pullCoordinator?.IsRegistryBootstrapInProgress ?? false;

        var localShards = await GetLocalAntiEntropyShardsAsync(orchestrator, versionVectorManager, cancellationToken).ConfigureAwait(false);
        var snapshotActivityWindowMs = Math.Max(2000L, options.AntiEntropyStartupIntervalSeconds * 1500L);
        var totalRemainingSnapshotDocs = remainingPullItems;
        var availableShards = new HashSet<string>(StringComparer.Ordinal);

        foreach (var shardId in localShards)
        {
            var isShardReceivingSnapshots = pullCoordinator != null && pullCoordinator.HasActivePullLease(shardId);
            if (versionVectorManager != null &&
                versionVectorManager.TryGetShardSnapshotReceptionState(shardId, snapshotActivityWindowMs, out var shardRemainingDocs))
            {
                isShardReceivingSnapshots = true;
                totalRemainingSnapshotDocs += shardRemainingDocs;
            }

            if (!isShardReceivingSnapshots && !activeAntiEntropyShards.ContainsKey(shardId))
            {
                availableShards.Add(shardId);
            }
        }

        if (versionVectorManager != null &&
            versionVectorManager.TryGetActiveSnapshotReceptionState(snapshotActivityWindowMs, out var globalRemainingDocs) &&
            globalRemainingDocs > totalRemainingSnapshotDocs)
        {
            totalRemainingSnapshotDocs = globalRemainingDocs;
        }

        var isGlobalLockHeld = Volatile.Read(ref activeAntiEntropyCount) > 0 || isRegistryPullInProgress;
        var hasAvailableShards = localShards.Count == 0
            ? (!isGlobalLockHeld && totalRemainingSnapshotDocs == 0 && activePullLeases == 0)
            : (availableShards.Count > 0 && !isGlobalLockHeld);

        var isAlreadyWorking = isPipelineOverloaded || !hasAvailableShards;

        var estimatedDelta = await EstimatePendingAntiEntropyItemsAsync(cancellationToken).ConfigureAwait(false);
        if (totalRemainingSnapshotDocs > estimatedDelta)
        {
            estimatedDelta = totalRemainingSnapshotDocs;
        }

        if (isAlreadyWorking)
        {
            logger.LogDebug(
                "Skipping anti-entropy state dispatch because all local shards or queues are currently busy (QueueDepth: {QueueDepth}, InboundNetworkDepth: {InboundNetworkDepth}, BusyShards: {BusyShardCount}/{TotalShardCount}, ActivePullLeases: {ActivePullLeases}, RemainingSnapshotDocs: {RemainingSnapshotDocs}, EstimatedPendingItems: {EstimatedItems}).",
                queueDepth,
                inboundNetworkDepth,
                localShards.Count - availableShards.Count,
                localShards.Count,
                activePullLeases,
                totalRemainingSnapshotDocs,
                estimatedDelta);

            return new CrdtAntiEntropyWorkLoadDto(
                isBusy: true,
                pendingQueueDepth: Math.Max(queueDepth, totalRemainingSnapshotDocs),
                estimatedPendingSyncItems: estimatedDelta,
                activeSnapshotPullLeases: activePullLeases,
                remainingSnapshotPullItems: remainingPullItems);
        }

        if (!await HasAnyActiveExpectedPeersAsync(cancellationToken).ConfigureAwait(false))
        {
            return new CrdtAntiEntropyWorkLoadDto(
                isBusy: false,
                pendingQueueDepth: Math.Max(queueDepth, totalRemainingSnapshotDocs),
                estimatedPendingSyncItems: estimatedDelta,
                activeSnapshotPullLeases: activePullLeases,
                remainingSnapshotPullItems: remainingPullItems);
        }

        var acquiredShards = new List<string>(availableShards.Count);
        foreach (var shardId in availableShards)
        {
            if (activeAntiEntropyShards.TryAdd(shardId, 1))
            {
                acquiredShards.Add(shardId);
            }
        }

        if (localShards.Count > 0 && acquiredShards.Count == 0)
        {
            return new CrdtAntiEntropyWorkLoadDto(
                isBusy: true,
                pendingQueueDepth: Math.Max(queueDepth, totalRemainingSnapshotDocs),
                estimatedPendingSyncItems: estimatedDelta,
                activeSnapshotPullLeases: pullCoordinator?.ActivePullLeaseCount ?? activePullLeases,
                remainingSnapshotPullItems: pullCoordinator?.EstimatedRemainingPullItems ?? remainingPullItems);
        }

        try
        {
            var shardsFilter = acquiredShards.Count > 0 ? new HashSet<string>(acquiredShards, StringComparer.Ordinal) : null;
            await DispatchAntiEntropyStateCoreAsync(orchestrator, shardsFilter, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            for (int i = 0; i < acquiredShards.Count; i++)
            {
                activeAntiEntropyShards.TryRemove(acquiredShards[i], out _);
            }
        }

        var postQueueDepth = GetScopePendingCommandCount(orchestrator, commandPipeline) + GetPendingInboundNetworkQueueDepth();
        return new CrdtAntiEntropyWorkLoadDto(
            isBusy: false,
            pendingQueueDepth: Math.Max(queueDepth, postQueueDepth),
            estimatedPendingSyncItems: estimatedDelta,
            activeSnapshotPullLeases: pullCoordinator?.ActivePullLeaseCount ?? 0,
            remainingSnapshotPullItems: pullCoordinator?.EstimatedRemainingPullItems ?? 0);
    }

    /// <inheritdoc />
    public Task DispatchAntiEntropyStateAsync(
        ICrdtDocumentOrchestrator orchestrator,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        return DispatchAntiEntropyStateCoreAsync(orchestrator, null, cancellationToken);
    }

    /// <inheritdoc />
    public Task DispatchAntiEntropyStateAsync(
        ICrdtDocumentOrchestrator orchestrator,
        PeerId targetPeerId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        return DispatchAntiEntropyStateAsync(orchestrator, targetPeerId, null, cancellationToken);
    }

    /// <inheritdoc />
    public async Task DispatchTopologyAnnouncementAsync(
        ICrdtDocumentOrchestrator orchestrator,
        PeerId targetPeerId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        if (targetPeerId.Value == Guid.Empty) return;

        try
        {
            var localReplicaContext = GetRequiredReplicaContext();
            var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(localReplicaContext.ReplicaId);
            if (!await scopeMeshResolver.CanCommunicateScopeWithPeerAsync(logicalScopeId, targetPeerId.Value.ToString(), null, "CrdtSync", cancellationToken).ConfigureAwait(false))
            {
                return;
            }

            var vvm = GetRequiredVersionVectorManager();
            var sender = GetRequiredDirectSender();
            var crdtSerializer = GetRequiredSerializer();

            var announcementShards = await GetLocalAntiEntropyShardsAsync(orchestrator, vvm, cancellationToken).ConfigureAwait(false);
            if (orchestrator.Registry != null)
            {
                vvm.EnsureShardRegistered(orchestrator.Registry.ShardId);
                announcementShards.Add(orchestrator.Registry.ShardId);
            }

            var announcedState = announcementShards.Count > 0
                ? await vvm.GetShardsSnapshotAsync(announcementShards, cancellationToken).ConfigureAwait(false)
                : new ShardVersionVectorMap();

            var handoffState = GetNonOverlappingHandoffState(announcedState);

            var isTargetUnmapped = clusterStateTracker != null &&
                string.IsNullOrWhiteSpace(clusterStateTracker.GetReplicaIdByPeerId(targetPeerId.Value.ToString()));

            var syncMsg = new CrdtStateSyncMessage(
                localReplicaContext.ReplicaId,
                announcedState,
                IsTopologyAnnouncementOnly: true,
                RequestIdentityReply: isTargetUnmapped,
                AvailableHandoffState: handoffState);
            var payload = crdtSerializer.SerializeToBytes(syncMsg);

            var wrapper = new CrdtMessageWrapper(
                "Cluster",
                "CrdtSync",
                payload,
                localReplicaContext.ReplicaId,
                ScopeId: scopeMeshResolver.GetWireScopeId());
            var finalBytes = crdtSerializer.SerializeToBytes(wrapper);

            RecordOutboundIdentityAnnouncement(targetPeerId);
            await sender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);

            telemetry.RecordOrchestratorAntiEntropySync(localReplicaContext.ReplicaId);
            logger.LogTrace("Sent topology announcement and registry state sync to peer {PeerId}.", targetPeerId.Value);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to dispatch topology announcement to peer {PeerId}.", targetPeerId.Value);
        }
    }

    /// <inheritdoc />
    public async Task ProvideSnapshotAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string documentId,
        string? typeAlias,
        string targetReplicaId,
        PeerId targetPeerId,
        IReadOnlyList<string>? shardDocumentIds = null,
        ShardVersionVectorMap? consistentGlobalState = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));

        documentId = stringPool.GetOrAdd(documentId);
        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            typeAlias = stringPool.GetOrAdd(typeAlias);
        }

        var localReplicaContext = GetRequiredReplicaContext();
        var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(localReplicaContext.ReplicaId);
        var isExpected = await scopeMeshResolver.CanReplicateScopeToPeerAsync(logicalScopeId, targetPeerId.Value.ToString(), null, "CrdtSnapshot", cancellationToken).ConfigureAwait(false);
        if (!isExpected)
        {
            logger.LogWarning("Rejected snapshot request for document {DocumentId} from excluded peer {PeerId}.", documentId, targetPeerId.Value);
            return;
        }

        if (!await IsPeerConnectedInBoundMeshesAsync(localReplicaContext.ReplicaId, targetPeerId, cancellationToken).ConfigureAwait(false))
        {
            logger.LogWarning("Rejected snapshot request for document {DocumentId} from peer {PeerId} not connected in replica {ReplicaId} bound meshes.", documentId, targetPeerId.Value, localReplicaContext.ReplicaId);
            return;
        }

        IDistributedCrdtDocument? targetDoc = null;
        if (orchestrator is CrdtDocumentOrchestrator concreteOrchestrator)
        {
            targetDoc = concreteOrchestrator.TryGetActiveOrDemotingDocument(documentId, typeAlias);
        }
        else
        {
            foreach (var doc in orchestrator.EnumerateActiveDocuments())
            {
                if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal) &&
                    (string.IsNullOrWhiteSpace(typeAlias) ||
                     string.Equals(doc.TypeAlias, typeAlias, StringComparison.Ordinal) ||
                     string.Equals(documentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal)))
                {
                    targetDoc = doc;
                    break;
                }
            }
        }

        try
        {
            byte[] snapshotData;
            ShardVersionVectorMap globalState;
            string? documentTypeAlias = typeAlias;

            if (targetDoc != null)
            {
                var snapshotResult = await targetDoc.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
                snapshotData = snapshotResult.SnapshotData;
                globalState = consistentGlobalState ?? snapshotResult.GlobalState;
                if (string.IsNullOrWhiteSpace(documentTypeAlias))
                {
                    documentTypeAlias = targetDoc.TypeAlias;
                }
            }
            else
            {
                snapshotData = await orchestrator.TryLoadStoredDocumentSnapshotBytesAsync(documentId, typeAlias, cancellationToken).ConfigureAwait(false);
                var shardId = await orchestrator.TryGetShardIdAsync(documentId, typeAlias, cancellationToken).ConfigureAwait(false);

                if (snapshotData.Length == 0 && !string.IsNullOrWhiteSpace(shardId) && await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
                {
                    targetDoc = await orchestrator.ResolveOrPromoteLocalDocumentAsync(documentId, typeAlias, cancellationToken).ConfigureAwait(false);
                    if (targetDoc != null)
                    {
                        var snapshotResult = await targetDoc.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
                        snapshotData = snapshotResult.SnapshotData;
                        globalState = consistentGlobalState ?? snapshotResult.GlobalState;
                        if (string.IsNullOrWhiteSpace(documentTypeAlias))
                        {
                            documentTypeAlias = targetDoc.TypeAlias;
                        }
                    }
                    else
                    {
                        globalState = consistentGlobalState ?? new ShardVersionVectorMap();
                    }
                }
                else
                {
                    var vvm = GetRequiredVersionVectorManager();
                    globalState = consistentGlobalState ?? (!string.IsNullOrWhiteSpace(shardId)
                        ? vvm.GetShardSnapshot(shardId)
                        : new ShardVersionVectorMap());
                }

                if (snapshotData.Length == 0)
                {
                    logger.LogWarning("Requested snapshot for unknown document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
                    return;
                }
            }

            var sender = GetRequiredDirectSender();
            var crdtSerializer = GetRequiredSerializer();

            IList<string>? batchDocIds = shardDocumentIds != null
                ? (shardDocumentIds as IList<string> ?? new List<string>(shardDocumentIds))
                : null;

            var resMsg = new CrdtSnapshotMessage(localReplicaContext.ReplicaId, snapshotData, globalState, batchDocIds);
            var payload = crdtSerializer.SerializeToBytes(resMsg);

            if (string.IsNullOrWhiteSpace(documentTypeAlias) &&
                orchestrator.Registry != null &&
                !string.Equals(documentId, orchestrator.Registry.DocumentId, StringComparison.Ordinal))
            {
                var registryDoc = await orchestrator.Registry.GetDocumentAsync(cancellationToken).ConfigureAwait(false);
                if (registryDoc.Data.Documents.TryGetValue(documentId, out var entry) && entry != null)
                {
                    documentTypeAlias = entry.TypeAlias;
                }
                else
                {
                    foreach (var candidate in registryDoc.Data.Documents.Values)
                    {
                        if (string.Equals(candidate.DocumentId, documentId, StringComparison.Ordinal))
                        {
                            documentTypeAlias = candidate.TypeAlias;
                            break;
                        }
                    }
                }
            }

            var wrapper = new CrdtMessageWrapper(
                documentId,
                "CrdtSnapshot",
                payload,
                localReplicaContext.ReplicaId,
                documentTypeAlias,
                scopeMeshResolver.GetWireScopeId());
            var finalBytes = crdtSerializer.SerializeToBytes(wrapper);

            RecordOutboundIdentityAnnouncement(targetPeerId);
            await sender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);

            telemetry.RecordOrchestratorSnapshotDispatched(documentId, finalBytes.Length);
            logger.LogInformation("Sent full snapshot of document {DocumentId} ({TypeAlias}) to peer {PeerId}.", documentId, documentTypeAlias, targetPeerId.Value);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to send snapshot for document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
        }
    }

    /// <inheritdoc />
    public IDisposable? TryAcquireAntiEntropyWorkScope(int orchestratorPendingCommandCount)
    {
        var queueDepth = Math.Max(orchestratorPendingCommandCount, commandPipeline?.PendingCommandCount ?? 0) + GetPendingInboundNetworkQueueDepth();
        var busyThreshold = options.AntiEntropyBusyQueueThreshold;
        if (busyThreshold > 0 && queueDepth >= busyThreshold)
        {
            return null;
        }

        if (Interlocked.CompareExchange(ref activeAntiEntropyCount, 1, 0) != 0 || !activeAntiEntropyShards.IsEmpty)
        {
            return null;
        }

        return new AntiEntropyWorkScope(this);
    }

    /// <inheritdoc />
    public IDisposable? TryAcquireAntiEntropyWorkScope(string shardId, int orchestratorPendingCommandCount)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            return TryAcquireAntiEntropyWorkScope(orchestratorPendingCommandCount);
        }

        var queueDepth = Math.Max(orchestratorPendingCommandCount, commandPipeline?.PendingCommandCount ?? 0) + GetPendingInboundNetworkQueueDepth();
        var busyThreshold = options.AntiEntropyBusyQueueThreshold;
        if (busyThreshold > 0 && queueDepth >= busyThreshold)
        {
            return null;
        }

        if (Volatile.Read(ref activeAntiEntropyCount) > 0)
        {
            return null;
        }

        shardId = stringPool.GetOrAdd(shardId);
        if (!activeAntiEntropyShards.TryAdd(shardId, 1))
        {
            return null;
        }

        if (Volatile.Read(ref activeAntiEntropyCount) > 0)
        {
            activeAntiEntropyShards.TryRemove(shardId, out _);
            return null;
        }

        return new ShardAntiEntropyWorkScope(this, shardId);
    }

    /// <inheritdoc />
    public void RecordOutboundIdentityAnnouncement(PeerId targetPeerId)
    {
        if (targetPeerId.Value == Guid.Empty)
        {
            return;
        }

        lastOutboundIdentityTicks[targetPeerId] = Environment.TickCount64;
    }

    /// <inheritdoc />
    public bool TryClaimTopologyAnnouncementReply(PeerId senderPeerId, bool isIncomingTopologyAnnouncement)
    {
        return TryClaimTopologyAnnouncementReply(senderPeerId, isIncomingTopologyAnnouncement, bypassEchoSuppression: false);
    }

    /// <inheritdoc />
    public bool TryClaimTopologyAnnouncementReply(PeerId senderPeerId, bool isIncomingTopologyAnnouncement, bool bypassEchoSuppression)
    {
        if (senderPeerId.Value == Guid.Empty)
        {
            return false;
        }

        var nowTicks = Environment.TickCount64;
        if (!bypassEchoSuppression &&
            lastOutboundIdentityTicks.TryGetValue(senderPeerId, out var lastSentTicks) &&
            (nowTicks - lastSentTicks) < TopologyAnnouncementEchoSuppressionWindowMs)
        {
            return false;
        }

        lastOutboundIdentityTicks[senderPeerId] = nowTicks;
        return true;
    }

    /// <inheritdoc />
    public void ClearPeerIdentityAnnouncement(PeerId peerId)
    {
        if (peerId.Value == Guid.Empty)
        {
            return;
        }

        lastOutboundIdentityTicks.TryRemove(peerId, out _);
    }

    /// <inheritdoc />
    public async Task DispatchDepartingNodeHandoffAsync(
        ICrdtDocumentOrchestrator orchestrator,
        TimeSpan pullGraceWindow,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        try
        {
            if (peerRegistry == null || directSender == null)
            {
                return;
            }

            var localReplicaContext = GetRequiredReplicaContext();
            var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(localReplicaContext.ReplicaId);
            var vvm = GetRequiredVersionVectorManager();
            var crdtSerializer = GetRequiredSerializer();
            var boundMeshIds = scopeMeshResolver.GetBoundMeshIds(localReplicaContext.ReplicaId);

            var activeAuthorizedPeers = new List<PeerId>();
            var seenPeerGuids = new HashSet<Guid>();

            foreach (var meshId in boundMeshIds)
            {
                var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                foreach (var peer in activePeers)
                {
                    if (!seenPeerGuids.Add(peer.Id.Value))
                    {
                        continue;
                    }

                    if (await scopeMeshResolver.CanCommunicateScopeWithPeerAsync(logicalScopeId, peer.Id.Value.ToString(), null, "CrdtSync", cancellationToken).ConfigureAwait(false))
                    {
                        activeAuthorizedPeers.Add(peer.Id);
                    }
                }
            }

            if (activeAuthorizedPeers.Count == 0)
            {
                return;
            }

            if (orchestrator.Registry != null)
            {
                vvm.EnsureShardRegistered(orchestrator.Registry.ShardId);
            }

            var departingActiveState = await vvm.GetFullSnapshotAsync(cancellationToken).ConfigureAwait(false);
            if (orchestrator.Registry != null)
            {
                CrdtCheckpointService.MergeRegistryVersionVector(orchestrator.Registry, departingActiveState);
            }

            var handoffState = GetNonOverlappingHandoffState(departingActiveState);

            var departingAdvisoryMsg = new CrdtStateSyncMessage(
                ReplicaId: localReplicaContext.ReplicaId,
                State: departingActiveState,
                IsTopologyAnnouncementOnly: false,
                IsPartialShardSelection: false,
                RequestIdentityReply: false,
                IsAdvisoryReply: true,
                AvailableHandoffState: handoffState,
                IsDepartingNode: true);
            var payload = crdtSerializer.SerializeToBytes(departingAdvisoryMsg);

            var wrapper = new CrdtMessageWrapper(
                "Cluster",
                "CrdtSync",
                payload,
                localReplicaContext.ReplicaId,
                ScopeId: scopeMeshResolver.GetWireScopeId());
            var finalBytes = crdtSerializer.SerializeToBytes(wrapper);

            for (int i = 0; i < activeAuthorizedPeers.Count; i++)
            {
                var targetPeerId = activeAuthorizedPeers[i];
                RecordOutboundIdentityAnnouncement(targetPeerId);
                await directSender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);
                telemetry.RecordOrchestratorAntiEntropySync(localReplicaContext.ReplicaId);
            }

            if (storage == null || !storage.IsPureMemoryStorage() || clusterStateTracker == null || syncService == null)
            {
                return;
            }

            var mappedSurvivingPeers = GetMappedActivePeers(clusterStateTracker, localReplicaContext.ReplicaId, seenPeerGuids);
            if (mappedSurvivingPeers.Count == 0)
            {
                return;
            }

            var combinedShardsToVerify = CombineDepartingShards(departingActiveState, handoffState);
            if (combinedShardsToVerify.Count == 0)
            {
                return;
            }

            var unpulledSingleCopyShards = FindUnpulledSingleCopyShards(
                combinedShardsToVerify,
                localReplicaContext.ReplicaId,
                clusterStateTracker,
                seenPeerGuids,
                syncService);

            if (unpulledSingleCopyShards.Count == 0)
            {
                return;
            }

            if (pullGraceWindow > TimeSpan.Zero)
            {
                var pollDelay = TimeSpan.FromMilliseconds(Math.Max(1, Math.Min(options.RpcRetryDelayMilliseconds > 0 ? options.RpcRetryDelayMilliseconds : 25, 50)));
                var startTimestamp = Stopwatch.GetTimestamp();

                while (Stopwatch.GetElapsedTime(startTimestamp) < pullGraceWindow && !cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(pollDelay, cancellationToken).ConfigureAwait(false);

                    unpulledSingleCopyShards = FindUnpulledSingleCopyShards(
                        combinedShardsToVerify,
                        localReplicaContext.ReplicaId,
                        clusterStateTracker,
                        seenPeerGuids,
                        syncService);

                    if (unpulledSingleCopyShards.Count == 0)
                    {
                        return;
                    }
                }
            }

            if (unpulledSingleCopyShards.Count == 0)
            {
                return;
            }

            mappedSurvivingPeers = GetMappedActivePeers(clusterStateTracker, localReplicaContext.ReplicaId, seenPeerGuids);
            if (mappedSurvivingPeers.Count == 0)
            {
                return;
            }

            await ExecuteLastResortSingleTargetEphemeralHandoffAsync(
                orchestrator,
                unpulledSingleCopyShards,
                combinedShardsToVerify,
                mappedSurvivingPeers,
                localReplicaContext.ReplicaId,
                logicalScopeId,
                cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to complete departing node handoff advisory.");
        }
    }

    private async Task DispatchAntiEntropyStateCoreAsync(
        ICrdtDocumentOrchestrator orchestrator,
        IReadOnlySet<string>? allowedShards,
        CancellationToken cancellationToken = default)
    {
        try
        {
            if (peerRegistry == null)
            {
                return;
            }

            var localReplicaContext = GetRequiredReplicaContext();
            var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(localReplicaContext.ReplicaId);
            var boundMeshIds = scopeMeshResolver.GetBoundMeshIds(localReplicaContext.ReplicaId);

            var validPeers = new List<PeerId>();
            List<PeerId>? unmappedPeers = null;
            var seenPeerIds = new HashSet<Guid>();

            foreach (var meshId in boundMeshIds)
            {
                var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
                foreach (var peer in activePeers)
                {
                    if (!seenPeerIds.Add(peer.Id.Value))
                    {
                        continue;
                    }

                    var networkIdStr = peer.Id.Value.ToString();
                    var isExpected = await scopeMeshResolver.CanCommunicateScopeWithPeerAsync(logicalScopeId, networkIdStr, null, "CrdtSync", cancellationToken).ConfigureAwait(false);
                    if (isExpected)
                    {
                        if (clusterStateTracker != null && string.IsNullOrWhiteSpace(clusterStateTracker.GetReplicaIdByPeerId(networkIdStr)))
                        {
                            unmappedPeers ??= new List<PeerId>();
                            unmappedPeers.Add(peer.Id);
                        }
                        else
                        {
                            validPeers.Add(peer.Id);
                        }
                    }
                }
            }

            if (unmappedPeers is { Count: > 0 })
            {
                for (int i = 0; i < unmappedPeers.Count; i++)
                {
                    if (options.EnableSharding)
                    {
                        await DispatchTopologyAnnouncementAsync(orchestrator, unmappedPeers[i], cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        await DispatchAntiEntropyStateAsync(orchestrator, unmappedPeers[i], allowedShards, cancellationToken).ConfigureAwait(false);
                    }
                }
            }

            if (validPeers.Count == 0)
            {
                return;
            }

            var targetPeerId = validPeers[Random.Shared.Next(validPeers.Count)];
            await DispatchAntiEntropyStateAsync(orchestrator, targetPeerId, allowedShards, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to dispatch state sync to peer.");
        }
    }

    private async Task DispatchAntiEntropyStateAsync(
        ICrdtDocumentOrchestrator orchestrator,
        PeerId targetPeerId,
        IReadOnlySet<string>? allowedShards,
        CancellationToken cancellationToken = default)
    {
        if (targetPeerId.Value == Guid.Empty) return;

        try
        {
            var localReplicaContext = GetRequiredReplicaContext();
            var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(localReplicaContext.ReplicaId);
            var isExpected = await scopeMeshResolver.CanCommunicateScopeWithPeerAsync(logicalScopeId, targetPeerId.Value.ToString(), null, "CrdtSync", cancellationToken).ConfigureAwait(false);
            if (!isExpected)
            {
                return;
            }

            var vvm = GetRequiredVersionVectorManager();
            var sender = GetRequiredDirectSender();
            var crdtSerializer = GetRequiredSerializer();

            HashSet<string> localShards;
            var isPartialSelection = false;
            if (allowedShards != null)
            {
                localShards = new HashSet<string>(allowedShards, StringComparer.Ordinal);
                var allLocalShards = await GetLocalAntiEntropyShardsAsync(orchestrator, vvm, cancellationToken).ConfigureAwait(false);
                isPartialSelection = localShards.Count < allLocalShards.Count;
            }
            else
            {
                localShards = await GetLocalAntiEntropyShardsAsync(orchestrator, vvm, cancellationToken).ConfigureAwait(false);
            }

            var globalState = await vvm.GetShardsSnapshotAsync(localShards, cancellationToken).ConfigureAwait(false);
            var handoffState = GetNonOverlappingHandoffState(globalState);

            var isTargetUnmapped = clusterStateTracker != null &&
                string.IsNullOrWhiteSpace(clusterStateTracker.GetReplicaIdByPeerId(targetPeerId.Value.ToString()));

            var syncMsg = new CrdtStateSyncMessage(
                localReplicaContext.ReplicaId,
                globalState,
                IsTopologyAnnouncementOnly: false,
                IsPartialShardSelection: isPartialSelection,
                RequestIdentityReply: isTargetUnmapped,
                AvailableHandoffState: handoffState);
            var payload = crdtSerializer.SerializeToBytes(syncMsg);

            var wrapper = new CrdtMessageWrapper(
                "Cluster",
                "CrdtSync",
                payload,
                localReplicaContext.ReplicaId,
                ScopeId: scopeMeshResolver.GetWireScopeId());
            var finalBytes = crdtSerializer.SerializeToBytes(wrapper);

            RecordOutboundIdentityAnnouncement(targetPeerId);
            await sender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);

            telemetry.RecordOrchestratorAntiEntropySync(localReplicaContext.ReplicaId);
            logger.LogTrace("Sent full state sync to peer {PeerId}.", targetPeerId.Value);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to dispatch state sync to peer {PeerId}.", targetPeerId.Value);
        }
    }

    private int GetPendingInboundNetworkQueueDepth()
    {
        try
        {
            var queues = GetBoundInboundQueues();
            var total = 0;
            for (int i = 0; i < queues.Length; i++)
            {
                total += queues[i].PendingCount;
            }

            return total;
        }
        catch (ObjectDisposedException)
        {
            return 0;
        }
    }

    private async ValueTask<bool> IsPeerConnectedInBoundMeshesAsync(string localReplicaId, PeerId targetPeerId, CancellationToken cancellationToken)
    {
        if (peerRegistry == null)
        {
            return true;
        }

        var boundMeshIds = scopeMeshResolver.GetBoundMeshIds(localReplicaId);
        if (boundMeshIds.Count == 0)
        {
            return true;
        }

        var hasAnyRegisteredPeers = false;
        foreach (var meshId in boundMeshIds)
        {
            var peers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
            foreach (var peer in peers)
            {
                hasAnyRegisteredPeers = true;
                if (peer.Id.Value == targetPeerId.Value)
                {
                    return true;
                }
            }
        }

        return !hasAnyRegisteredPeers;
    }

    private async ValueTask<bool> HasAnyActiveExpectedPeersAsync(CancellationToken cancellationToken)
    {
        if (peerRegistry == null)
        {
            return false;
        }

        var localReplicaContext = GetRequiredReplicaContext();
        var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(localReplicaContext.ReplicaId);
        var boundMeshIds = scopeMeshResolver.GetBoundMeshIds(localReplicaContext.ReplicaId);

        foreach (var meshId in boundMeshIds)
        {
            var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
            foreach (var peer in activePeers)
            {
                if (await scopeMeshResolver.CanCommunicateScopeWithPeerAsync(logicalScopeId, peer.Id.Value.ToString(), null, "CrdtSync", cancellationToken).ConfigureAwait(false))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private async ValueTask<HashSet<string>> GetLocalAntiEntropyShardsAsync(
        ICrdtDocumentOrchestrator orchestrator,
        IShardVersionVectorManager? versionVectorManager,
        CancellationToken cancellationToken)
    {
        var activeShardIds = new HashSet<string>(StringComparer.Ordinal);
        if (orchestrator.Registry != null)
        {
            activeShardIds.Add(orchestrator.Registry.ShardId);
        }

        if (versionVectorManager == null)
        {
            foreach (var doc in orchestrator.EnumerateActiveDocuments(includeRegistry: false))
            {
                activeShardIds.Add(doc.ShardId);
            }
        }

        IReadOnlySet<string> knownShardIds = versionVectorManager != null
            ? versionVectorManager.EnsureShardsRegisteredAndGetAll(activeShardIds)
            : activeShardIds;

        var localShards = new HashSet<string>(StringComparer.Ordinal);
        if (orchestrator.Registry != null)
        {
            localShards.Add(orchestrator.Registry.ShardId);
        }

        foreach (var shardId in knownShardIds)
        {
            if (await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
            {
                localShards.Add(shardId);
            }
        }

        return localShards;
    }

    private async ValueTask<long> EstimatePendingAntiEntropyItemsAsync(CancellationToken cancellationToken)
    {
        try
        {
            var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(replicaContext?.ReplicaId);
            if (versionVectorManager == null || clusterStateTracker == null)
            {
                return 0;
            }

            var localState = await versionVectorManager.GetFullSnapshotAsync(cancellationToken).ConfigureAwait(false);
            if (localState.Count == 0)
            {
                return 0;
            }

            var filteredStates = new List<ShardVersionVectorMap>();
            foreach (var replicaId in clusterStateTracker.GetActiveReplicaIds())
            {
                var peerNetworkId = clusterStateTracker.GetPeerIdByReplicaId(replicaId);
                if (!string.IsNullOrWhiteSpace(peerNetworkId))
                {
                    var isExpected = await scopeMeshResolver.CanReplicateScopeToPeerAsync(logicalScopeId, peerNetworkId, null, "CrdtSync", cancellationToken).ConfigureAwait(false);
                    if (!isExpected)
                    {
                        continue;
                    }
                }

                var state = clusterStateTracker.TryGetPeerState(replicaId);
                if (state != null)
                {
                    filteredStates.Add(state);
                }
            }

            IReadOnlyList<ShardVersionVectorMap> peerStates = filteredStates;

            if (peerStates.Count == 0)
            {
                return 0;
            }

            long maxEstimatedGap = 0;

            for (int i = 0; i < peerStates.Count; i++)
            {
                var peerState = peerStates[i];
                long peerGap = 0;

                foreach (var localShardKvp in localState)
                {
                    var shardId = localShardKvp.Key;
                    var localDvv = localShardKvp.Value;
                    peerState.TryGetValue(shardId, out var peerDvv);

                    if (localDvv.Versions != null)
                    {
                        foreach (var verKvp in localDvv.Versions)
                        {
                            long peerVer = 0;
                            if (peerDvv?.Versions != null)
                            {
                                peerDvv.Versions.TryGetValue(verKvp.Key, out peerVer);
                            }

                            if (verKvp.Value != peerVer)
                            {
                                peerGap += Math.Abs(verKvp.Value - peerVer);
                            }
                        }
                    }

                    if (peerDvv?.Versions != null)
                    {
                        foreach (var peerVerKvp in peerDvv.Versions)
                        {
                            if (localDvv.Versions == null || !localDvv.Versions.ContainsKey(peerVerKvp.Key))
                            {
                                peerGap += Math.Max(0, peerVerKvp.Value);
                            }
                        }
                    }
                }

                if (peerGap > maxEstimatedGap)
                {
                    maxEstimatedGap = peerGap;
                }
            }

            return maxEstimatedGap;
        }
        catch (ObjectDisposedException)
        {
            return 0;
        }
    }

    private ShardVersionVectorMap? GetNonOverlappingHandoffState(ShardVersionVectorMap activeState)
    {
        if (handoffRegistry == null)
        {
            return null;
        }

        var snapshot = handoffRegistry.GetAvailableHandoffStateSnapshot();
        if (snapshot.Count == 0)
        {
            return null;
        }

        foreach (var activeShardId in activeState.Keys)
        {
            snapshot.Remove(activeShardId);
        }

        return snapshot.Count > 0 ? snapshot : null;
    }

    private static List<MappedSurvivingPeerDto> GetMappedActivePeers(
        IClusterStateTracker clusterTracker,
        string localReplicaId,
        HashSet<Guid> activeMeshPeerGuids)
    {
        var result = new List<MappedSurvivingPeerDto>();
        var tracked = clusterTracker.GetTrackedPeerStates();

        for (int i = 0; i < tracked.Count; i++)
        {
            var peer = tracked[i];
            if (string.IsNullOrWhiteSpace(peer.ReplicaId) ||
                string.Equals(peer.ReplicaId, localReplicaId, StringComparison.Ordinal) ||
                clusterTracker.IsReplicaTombstoned(peer.ReplicaId) ||
                string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) ||
                !Guid.TryParse(peer.ActiveNetworkPeerId, out var peerGuid) ||
                !activeMeshPeerGuids.Contains(peerGuid))
            {
                continue;
            }

            result.Add(new MappedSurvivingPeerDto(peer.ReplicaId, new PeerId(peerGuid)));
        }

        result.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.ReplicaId, right.ReplicaId));
        return result;
    }

    private static ShardVersionVectorMap CombineDepartingShards(
        ShardVersionVectorMap activeState,
        ShardVersionVectorMap? handoffState)
    {
        var combined = new ShardVersionVectorMap();
        foreach (var kvp in activeState)
        {
            if (!kvp.Value.IsEmpty())
            {
                combined[kvp.Key] = kvp.Value;
            }
        }

        if (handoffState != null)
        {
            foreach (var kvp in handoffState)
            {
                if (!combined.ContainsKey(kvp.Key) && !kvp.Value.IsEmpty())
                {
                    combined[kvp.Key] = kvp.Value;
                }
            }
        }

        return combined;
    }

    private static List<string> FindUnpulledSingleCopyShards(
        ShardVersionVectorMap departingShards,
        string localReplicaId,
        IClusterStateTracker clusterTracker,
        HashSet<Guid> activeMeshPeerGuids,
        IVersionVectorSyncService syncService)
    {
        var trackedPeers = clusterTracker.GetTrackedPeerStates();
        var unpulled = new List<string>();

        foreach (var shardKvp in departingShards)
        {
            var shardId = shardKvp.Key;
            var localShardDvv = shardKvp.Value;
            var anySurvivingPeerCaughtUp = false;

            for (int i = 0; i < trackedPeers.Count; i++)
            {
                var peer = trackedPeers[i];
                if (string.IsNullOrWhiteSpace(peer.ReplicaId) ||
                    string.Equals(peer.ReplicaId, localReplicaId, StringComparison.Ordinal) ||
                    string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) ||
                    !Guid.TryParse(peer.ActiveNetworkPeerId, out var peerGuid) ||
                    !activeMeshPeerGuids.Contains(peerGuid))
                {
                    continue;
                }

                if (peer.State != null && peer.State.TryGetValue(shardId, out var peerShardDvv))
                {
                    var req = syncService.CalculateRequirement(
                        peer.ReplicaId,
                        peerShardDvv,
                        localReplicaId,
                        localShardDvv,
                        shardId);

                    if (!req.IsBehind)
                    {
                        anySurvivingPeerCaughtUp = true;
                        break;
                    }
                }
            }

            if (!anySurvivingPeerCaughtUp)
            {
                unpulled.Add(shardId);
            }
        }

        return unpulled;
    }

    private async Task ExecuteLastResortSingleTargetEphemeralHandoffAsync(
        ICrdtDocumentOrchestrator orchestrator,
        IReadOnlyList<string> unpulledShards,
        ShardVersionVectorMap departingShardStates,
        IReadOnlyList<MappedSurvivingPeerDto> mappedSurvivingPeers,
        string localReplicaId,
        string logicalScopeId,
        CancellationToken cancellationToken)
    {
        var concreteOrchestrator = orchestrator as CrdtDocumentOrchestrator;
        var effectiveShardCatalogIndex = concreteOrchestrator?.ShardCatalogIndex ?? shardCatalogIndex;
        var registryDoc = orchestrator.Registry;
        var registryEntries = registryDoc?.ReadData()?.Documents;

        Dictionary<string, List<EphemeralDocKeyDto>>? fallbackDocsByShard = null;
        if (effectiveShardCatalogIndex != null)
        {
            await effectiveShardCatalogIndex.EnsureSynchronizedAsync(orchestrator, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            var targetShardSet = new HashSet<string>(unpulledShards, StringComparer.Ordinal);
            fallbackDocsByShard = new Dictionary<string, List<EphemeralDocKeyDto>>(StringComparer.Ordinal);

            foreach (var doc in orchestrator.EnumerateActiveDocuments(includeRegistry: false))
            {
                if (!targetShardSet.Contains(doc.ShardId) ||
                    string.Equals(doc.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
                {
                    continue;
                }

                if (!fallbackDocsByShard.TryGetValue(doc.ShardId, out var list))
                {
                    list = new List<EphemeralDocKeyDto>();
                    fallbackDocsByShard[doc.ShardId] = list;
                }

                var cKey = CrdtRegistryEntry.GetRegistryKey(doc.TypeAlias, doc.DocumentId);
                list.Add(new EphemeralDocKeyDto(cKey, doc.DocumentId, doc.TypeAlias));
            }

            if (registryEntries != null)
            {
                foreach (var entry in registryEntries.Values)
                {
                    if (entry == null || entry.IsDeleted)
                    {
                        continue;
                    }

                    var resolvedShard = await orchestrator.TryGetShardIdAsync(entry.DocumentId, entry.TypeAlias, cancellationToken).ConfigureAwait(false);
                    if (!string.IsNullOrWhiteSpace(resolvedShard) && targetShardSet.Contains(resolvedShard))
                    {
                        if (!fallbackDocsByShard.TryGetValue(resolvedShard, out var list))
                        {
                            list = new List<EphemeralDocKeyDto>();
                            fallbackDocsByShard[resolvedShard] = list;
                        }

                        var cKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                        list.Add(new EphemeralDocKeyDto(cKey, entry.DocumentId, entry.TypeAlias));
                    }
                }
            }
        }

        for (int s = 0; s < unpulledShards.Count; s++)
        {
            var shardId = unpulledShards[s];
            var singleTarget = await SelectSingleSurvivingTargetForShardAsync(
                shardId,
                mappedSurvivingPeers,
                localReplicaId,
                logicalScopeId,
                cancellationToken).ConfigureAwait(false);

            if (singleTarget == null)
            {
                continue;
            }

            var shardStateMap = new ShardVersionVectorMap();
            if (departingShardStates.TryGetValue(shardId, out var shardDvv))
            {
                shardStateMap[shardId] = shardDvv;
            }

            if (registryDoc != null && string.Equals(shardId, registryDoc.ShardId, StringComparison.Ordinal))
            {
                await ProvideSnapshotAsync(
                    orchestrator,
                    registryDoc.DocumentId,
                    null,
                    singleTarget.Value.ReplicaId,
                    singleTarget.Value.PeerId,
                    [registryDoc.DocumentId],
                    shardStateMap,
                    cancellationToken).ConfigureAwait(false);
                continue;
            }

            var docEntries = new List<EphemeralDocKeyDto>();
            var seenKeys = new HashSet<string>(StringComparer.Ordinal);

            if (effectiveShardCatalogIndex != null)
            {
                foreach (var cKey in effectiveShardCatalogIndex.GetDocumentKeysForShard(shardId))
                {
                    if (string.IsNullOrWhiteSpace(cKey) || !seenKeys.Add(cKey))
                    {
                        continue;
                    }

                    CompositeDocumentKey.Split(cKey, out var parsedAlias, out var parsedDocId);
                    if (registryEntries != null &&
                        (registryEntries.TryGetValue(cKey, out var regEntry) || registryEntries.TryGetValue(parsedDocId, out regEntry)) &&
                        regEntry != null)
                    {
                        if (regEntry.IsDeleted)
                        {
                            seenKeys.Remove(cKey);
                            continue;
                        }

                        docEntries.Add(new EphemeralDocKeyDto(cKey, regEntry.DocumentId, regEntry.TypeAlias));
                    }
                    else
                    {
                        var liveDoc = concreteOrchestrator?.TryGetActiveOrDemotingDocument(parsedDocId, parsedAlias);
                        docEntries.Add(new EphemeralDocKeyDto(
                            cKey,
                            liveDoc?.DocumentId ?? parsedDocId,
                            liveDoc?.TypeAlias ?? parsedAlias));
                    }
                }
            }
            else if (fallbackDocsByShard != null && fallbackDocsByShard.TryGetValue(shardId, out var pregroupedList))
            {
                for (int i = 0; i < pregroupedList.Count; i++)
                {
                    if (seenKeys.Add(pregroupedList[i].CompositeKey))
                    {
                        docEntries.Add(pregroupedList[i]);
                    }
                }
            }

            if (handoffRegistry != null && handoffRegistry.TryGetHandoffShard(shardId, out var handoffEntry))
            {
                for (int i = 0; i < handoffEntry.DocumentKeys.Count; i++)
                {
                    var cKey = handoffEntry.DocumentKeys[i];
                    if (seenKeys.Add(cKey))
                    {
                        CompositeDocumentKey.Split(cKey, out var alias, out var docId);
                        if (registryEntries != null &&
                            (registryEntries.TryGetValue(cKey, out var regEntry) || registryEntries.TryGetValue(docId, out regEntry)) &&
                            regEntry is { IsDeleted: true })
                        {
                            continue;
                        }

                        docEntries.Add(new EphemeralDocKeyDto(cKey, docId, alias));
                    }
                }
            }

            if (docEntries.Count == 0)
            {
                continue;
            }

            var batchKeys = new List<string>(docEntries.Count);
            for (int i = 0; i < docEntries.Count; i++)
            {
                batchKeys.Add(docEntries[i].CompositeKey);
            }

            for (int i = 0; i < docEntries.Count; i++)
            {
                await ProvideSnapshotAsync(
                    orchestrator,
                    docEntries[i].DocumentId,
                    docEntries[i].TypeAlias,
                    singleTarget.Value.ReplicaId,
                    singleTarget.Value.PeerId,
                    batchKeys,
                    shardStateMap,
                    cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async ValueTask<MappedSurvivingPeerDto?> SelectSingleSurvivingTargetForShardAsync(
        string shardId,
        IReadOnlyList<MappedSurvivingPeerDto> mappedSurvivingPeers,
        string localReplicaId,
        string logicalScopeId,
        CancellationToken cancellationToken)
    {
        var targetNodes = await distributionManager.GetTargetNodesForShardAsync(shardId, cancellationToken).ConfigureAwait(false);
        if (targetNodes != null)
        {
            for (int i = 0; i < targetNodes.Count; i++)
            {
                var candidateReplica = targetNodes[i];
                if (string.Equals(candidateReplica, localReplicaId, StringComparison.Ordinal))
                {
                    continue;
                }

                for (int p = 0; p < mappedSurvivingPeers.Count; p++)
                {
                    if (string.Equals(mappedSurvivingPeers[p].ReplicaId, candidateReplica, StringComparison.Ordinal) &&
                        await scopeMeshResolver.CanReplicateScopeToPeerAsync(logicalScopeId, mappedSurvivingPeers[p].PeerId.Value.ToString(), null, "CrdtSnapshot", cancellationToken).ConfigureAwait(false))
                    {
                        return mappedSurvivingPeers[p];
                    }
                }
            }
        }

        var startIndex = Math.Abs(shardId.GetHashCode(StringComparison.Ordinal)) % mappedSurvivingPeers.Count;
        for (int offset = 0; offset < mappedSurvivingPeers.Count; offset++)
        {
            var candidate = mappedSurvivingPeers[(startIndex + offset) % mappedSurvivingPeers.Count];
            if (await scopeMeshResolver.CanReplicateScopeToPeerAsync(logicalScopeId, candidate.PeerId.Value.ToString(), null, "CrdtSnapshot", cancellationToken).ConfigureAwait(false))
            {
                return candidate;
            }
        }

        return null;
    }

    private ReplicaContext GetRequiredReplicaContext() =>
        replicaContext ?? throw new InvalidOperationException($"No service for type '{typeof(ReplicaContext)}' has been registered.");

    private IShardVersionVectorManager GetRequiredVersionVectorManager() =>
        versionVectorManager ?? throw new InvalidOperationException($"No service for type '{typeof(IShardVersionVectorManager)}' has been registered.");

    private IDirectMessageSender GetRequiredDirectSender() =>
        directSender ?? throw new InvalidOperationException($"No service for type '{typeof(IDirectMessageSender)}' has been registered.");

    private ICrdtSerializer GetRequiredSerializer() =>
        serializer ?? throw new InvalidOperationException($"No service for type '{typeof(ICrdtSerializer)}' has been registered.");

    private ICrdtSnapshotPullCoordinator? ResolveSnapshotPullCoordinator()
    {
        if (Volatile.Read(ref snapshotPullCoordinatorResolved) != 0)
        {
            return Volatile.Read(ref snapshotPullCoordinator);
        }

        var resolved = serviceProvider.GetService<ICrdtSnapshotPullCoordinator>();
        Volatile.Write(ref snapshotPullCoordinator, resolved);
        Volatile.Write(ref snapshotPullCoordinatorResolved, 1);
        return resolved;
    }

    private IInboundMessageQueue<IMeshMessage>[] GetBoundInboundQueues()
    {
        var cached = Volatile.Read(ref cachedInboundQueues);
        if (cached is not null)
        {
            return cached;
        }

        var boundMeshIds = scopeMeshResolver.GetBoundMeshIds(replicaContext?.ReplicaId);
        if (boundMeshIds.Count == 0)
        {
            var empty = Array.Empty<IInboundMessageQueue<IMeshMessage>>();
            Volatile.Write(ref cachedInboundQueues, empty);
            return empty;
        }

        List<IInboundMessageQueue<IMeshMessage>>? resolved = null;
        foreach (var meshId in boundMeshIds)
        {
            var inboundQueue = serviceProvider.GetKeyedService<IInboundMessageQueue<IMeshMessage>>(meshId);
            if (inboundQueue is not null)
            {
                resolved ??= new List<IInboundMessageQueue<IMeshMessage>>(boundMeshIds.Count);
                resolved.Add(inboundQueue);
            }
        }

        var result = resolved is not null ? resolved.ToArray() : Array.Empty<IInboundMessageQueue<IMeshMessage>>();
        return Interlocked.CompareExchange(ref cachedInboundQueues, result, null) ?? result;
    }

    private static int GetScopePendingCommandCount(
        ICrdtDocumentOrchestrator orchestrator,
        IDocumentCommandPipeline? commandPipeline)
    {
        var pipelinePending = commandPipeline?.PendingCommandCount ?? 0;
        if (orchestrator is CrdtDocumentOrchestrator concreteOrchestrator &&
            !concreteOrchestrator.SharesCommandPipeline(commandPipeline))
        {
            return concreteOrchestrator.PendingCommandCount + pipelinePending;
        }

        return pipelinePending;
    }

    private readonly record struct MappedSurvivingPeerDto(string ReplicaId, PeerId PeerId);

    private readonly record struct EphemeralDocKeyDto(string CompositeKey, string DocumentId, string? TypeAlias);

    private sealed class AntiEntropyWorkScope(CrdtAntiEntropyCoordinator owner) : IDisposable
    {
        private int disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref disposed, 1) == 0)
            {
                Interlocked.Decrement(ref owner.activeAntiEntropyCount);
            }
        }
    }

    private sealed class ShardAntiEntropyWorkScope(CrdtAntiEntropyCoordinator owner, string shardId) : IDisposable
    {
        private int disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref disposed, 1) == 0)
            {
                owner.activeAntiEntropyShards.TryRemove(shardId, out _);
            }
        }
    }
}