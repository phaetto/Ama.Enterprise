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
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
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
    private readonly ConcurrentDictionary<string, byte> activeAntiEntropyShards = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<PeerId, long> lastOutboundIdentityTicks = new();
    private int activeAntiEntropyCount;

    public CrdtAntiEntropyCoordinator(
        IServiceProvider serviceProvider,
        IShardDistributionManager distributionManager,
        IDistributedCrdtTelemetry telemetry,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtAntiEntropyCoordinator> logger,
        ICrdtStringPool? stringPool = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
        this.options = options.Value;
    }

    /// <inheritdoc />
    public bool IsAntiEntropyBusy =>
        Volatile.Read(ref activeAntiEntropyCount) > 0 ||
        !activeAntiEntropyShards.IsEmpty ||
        (serviceProvider.GetService<ICrdtSnapshotPullCoordinator>()?.ActivePullLeaseCount > 0);

    /// <inheritdoc />
    public async Task<CrdtAntiEntropyWorkLoadDto> EvaluateAndDispatchAntiEntropyStateAsync(
        ICrdtDocumentOrchestrator orchestrator,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);

        var commandPipeline = serviceProvider.GetService<IDocumentCommandPipeline>();
        var versionVectorManager = serviceProvider.GetService<IShardVersionVectorManager>();
        var pullCoordinator = serviceProvider.GetService<ICrdtSnapshotPullCoordinator>();

        var orchestratorPending = (orchestrator as CrdtDocumentOrchestrator)?.PendingCommandCount ?? 0;
        var inboundNetworkDepth = GetPendingInboundNetworkQueueDepth();
        var queueDepth = orchestratorPending + (commandPipeline?.PendingCommandCount ?? 0) + inboundNetworkDepth;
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

        var postOrchestratorPending = (orchestrator as CrdtDocumentOrchestrator)?.PendingCommandCount ?? 0;
        var postQueueDepth = postOrchestratorPending + (commandPipeline?.PendingCommandCount ?? 0) + GetPendingInboundNetworkQueueDepth();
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
            var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
            var logicalScopeId = GetLogicalScopeId(replicaContext.ReplicaId);
            if (!await CanCommunicateScopeWithPeerAsync(logicalScopeId, targetPeerId.Value.ToString(), "CrdtSync", cancellationToken).ConfigureAwait(false))
            {
                return;
            }

            var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
            var directSender = serviceProvider.GetRequiredService<IDirectMessageSender>();
            var serializer = serviceProvider.GetRequiredService<ICrdtSerializer>();

            var announcementShards = await GetLocalAntiEntropyShardsAsync(orchestrator, versionVectorManager, cancellationToken).ConfigureAwait(false);
            if (orchestrator.Registry != null)
            {
                versionVectorManager.EnsureShardRegistered(orchestrator.Registry.ShardId);
                announcementShards.Add(orchestrator.Registry.ShardId);
            }

            var announcedState = announcementShards.Count > 0
                ? await versionVectorManager.GetShardsSnapshotAsync(announcementShards, cancellationToken).ConfigureAwait(false)
                : new ShardVersionVectorMap();

            var handoffState = GetNonOverlappingHandoffState(announcedState);

            var clusterTracker = serviceProvider.GetService<IClusterStateTracker>();
            var isTargetUnmapped = clusterTracker != null &&
                string.IsNullOrWhiteSpace(clusterTracker.GetReplicaIdByPeerId(targetPeerId.Value.ToString()));

            var syncMsg = new CrdtStateSyncMessage(
                replicaContext.ReplicaId,
                announcedState,
                IsTopologyAnnouncementOnly: true,
                RequestIdentityReply: isTargetUnmapped,
                AvailableHandoffState: handoffState);
            var payload = serializer.SerializeToBytes(syncMsg);

            var wrapper = new CrdtMessageWrapper(
                "Cluster",
                "CrdtSync",
                payload,
                replicaContext.ReplicaId,
                ScopeId: GetWireScopeId());
            var finalBytes = serializer.SerializeToBytes(wrapper);

            RecordOutboundIdentityAnnouncement(targetPeerId);
            await directSender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);

            telemetry.RecordOrchestratorAntiEntropySync(replicaContext.ReplicaId);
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

        var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
        var logicalScopeId = GetLogicalScopeId(replicaContext.ReplicaId);
        var isExpected = await CanReplicateScopeToPeerAsync(logicalScopeId, targetPeerId.Value.ToString(), "CrdtSnapshot", cancellationToken).ConfigureAwait(false);
        if (!isExpected)
        {
            logger.LogWarning("Rejected snapshot request for document {DocumentId} from excluded peer {PeerId}.", documentId, targetPeerId.Value);
            return;
        }

        if (!IsPeerConnectedInBoundMeshes(replicaContext.ReplicaId, targetPeerId, cancellationToken))
        {
            logger.LogWarning("Rejected snapshot request for document {DocumentId} from peer {PeerId} not connected in replica {ReplicaId} bound meshes.", documentId, targetPeerId.Value, replicaContext.ReplicaId);
            return;
        }

        var activeDocs = orchestrator.GetActiveDocuments();
        IDistributedCrdtDocument? targetDoc = null;

        for (int i = 0; i < activeDocs.Count; i++)
        {
            var doc = activeDocs[i];
            if (string.Equals(doc.DocumentId, documentId, StringComparison.Ordinal) &&
                (string.IsNullOrWhiteSpace(typeAlias) ||
                 string.Equals(doc.TypeAlias, typeAlias, StringComparison.Ordinal) ||
                 string.Equals(documentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal)))
            {
                targetDoc = doc;
                break;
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
                    var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
                    globalState = consistentGlobalState ?? (!string.IsNullOrWhiteSpace(shardId)
                        ? versionVectorManager.GetShardSnapshot(shardId)
                        : new ShardVersionVectorMap());
                }

                if (snapshotData.Length == 0)
                {
                    logger.LogWarning("Requested snapshot for unknown document {DocumentId} ({TypeAlias}).", documentId, typeAlias);
                    return;
                }
            }

            var directSender = serviceProvider.GetRequiredService<IDirectMessageSender>();
            var serializer = serviceProvider.GetRequiredService<ICrdtSerializer>();

            IList<string>? batchDocIds = shardDocumentIds != null
                ? (shardDocumentIds as IList<string> ?? new List<string>(shardDocumentIds))
                : null;

            var resMsg = new CrdtSnapshotMessage(replicaContext.ReplicaId, snapshotData, globalState, batchDocIds);
            var payload = serializer.SerializeToBytes(resMsg);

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
                replicaContext.ReplicaId,
                documentTypeAlias,
                GetWireScopeId());
            var finalBytes = serializer.SerializeToBytes(wrapper);

            RecordOutboundIdentityAnnouncement(targetPeerId);
            await directSender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);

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
        var commandPipeline = serviceProvider.GetService<IDocumentCommandPipeline>();
        var queueDepth = orchestratorPendingCommandCount + (commandPipeline?.PendingCommandCount ?? 0) + GetPendingInboundNetworkQueueDepth();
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

        var commandPipeline = serviceProvider.GetService<IDocumentCommandPipeline>();
        var queueDepth = orchestratorPendingCommandCount + (commandPipeline?.PendingCommandCount ?? 0) + GetPendingInboundNetworkQueueDepth();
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
            var peerRegistry = serviceProvider.GetService<IPeerRegistry>();
            var directSender = serviceProvider.GetService<IDirectMessageSender>();
            if (peerRegistry == null || directSender == null)
            {
                return;
            }

            var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
            var logicalScopeId = GetLogicalScopeId(replicaContext.ReplicaId);
            var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
            var serializer = serviceProvider.GetRequiredService<ICrdtSerializer>();
            var boundMeshIds = GetBoundMeshIds(replicaContext.ReplicaId);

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

                    if (await CanCommunicateScopeWithPeerAsync(logicalScopeId, peer.Id.Value.ToString(), "CrdtSync", cancellationToken).ConfigureAwait(false))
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
                versionVectorManager.EnsureShardRegistered(orchestrator.Registry.ShardId);
            }

            var departingActiveState = await versionVectorManager.GetFullSnapshotAsync(cancellationToken).ConfigureAwait(false);
            if (orchestrator.Registry != null)
            {
                CrdtCheckpointService.MergeRegistryVersionVector(orchestrator.Registry, departingActiveState);
            }

            var handoffState = GetNonOverlappingHandoffState(departingActiveState);

            var departingAdvisoryMsg = new CrdtStateSyncMessage(
                ReplicaId: replicaContext.ReplicaId,
                State: departingActiveState,
                IsTopologyAnnouncementOnly: false,
                IsPartialShardSelection: false,
                RequestIdentityReply: false,
                IsAdvisoryReply: true,
                AvailableHandoffState: handoffState,
                IsDepartingNode: true);
            var payload = serializer.SerializeToBytes(departingAdvisoryMsg);

            var wrapper = new CrdtMessageWrapper(
                "Cluster",
                "CrdtSync",
                payload,
                replicaContext.ReplicaId,
                ScopeId: GetWireScopeId());
            var finalBytes = serializer.SerializeToBytes(wrapper);

            for (int i = 0; i < activeAuthorizedPeers.Count; i++)
            {
                var targetPeerId = activeAuthorizedPeers[i];
                RecordOutboundIdentityAnnouncement(targetPeerId);
                await directSender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);
                telemetry.RecordOrchestratorAntiEntropySync(replicaContext.ReplicaId);
            }

            var storage = serviceProvider.GetService<IDistributedCrdtStorage>();
            var clusterTracker = serviceProvider.GetService<IClusterStateTracker>();
            var syncService = serviceProvider.GetService<IVersionVectorSyncService>();

            if (storage == null || !IsPureMemoryStorage(storage) || clusterTracker == null || syncService == null)
            {
                return;
            }

            var mappedSurvivingPeers = GetMappedActivePeers(clusterTracker, replicaContext.ReplicaId, seenPeerGuids);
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
                replicaContext.ReplicaId,
                clusterTracker,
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
                        replicaContext.ReplicaId,
                        clusterTracker,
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

            mappedSurvivingPeers = GetMappedActivePeers(clusterTracker, replicaContext.ReplicaId, seenPeerGuids);
            if (mappedSurvivingPeers.Count == 0)
            {
                return;
            }

            await ExecuteLastResortSingleTargetEphemeralHandoffAsync(
                orchestrator,
                unpulledSingleCopyShards,
                combinedShardsToVerify,
                mappedSurvivingPeers,
                replicaContext.ReplicaId,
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
            var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
            var logicalScopeId = GetLogicalScopeId(replicaContext.ReplicaId);
            var peerRegistry = serviceProvider.GetService<IPeerRegistry>();
            if (peerRegistry == null)
            {
                return;
            }

            var clusterTracker = serviceProvider.GetService<IClusterStateTracker>();
            var boundMeshIds = GetBoundMeshIds(replicaContext.ReplicaId);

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
                    var isExpected = await CanCommunicateScopeWithPeerAsync(logicalScopeId, networkIdStr, "CrdtSync", cancellationToken).ConfigureAwait(false);
                    if (isExpected)
                    {
                        if (clusterTracker != null && string.IsNullOrWhiteSpace(clusterTracker.GetReplicaIdByPeerId(networkIdStr)))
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
            var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
            var logicalScopeId = GetLogicalScopeId(replicaContext.ReplicaId);
            var isExpected = await CanCommunicateScopeWithPeerAsync(logicalScopeId, targetPeerId.Value.ToString(), "CrdtSync", cancellationToken).ConfigureAwait(false);
            if (!isExpected)
            {
                return;
            }

            var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
            var directSender = serviceProvider.GetRequiredService<IDirectMessageSender>();
            var serializer = serviceProvider.GetRequiredService<ICrdtSerializer>();

            HashSet<string> localShards;
            var isPartialSelection = false;
            if (allowedShards != null)
            {
                localShards = new HashSet<string>(allowedShards, StringComparer.Ordinal);
                var allLocalShards = await GetLocalAntiEntropyShardsAsync(orchestrator, versionVectorManager, cancellationToken).ConfigureAwait(false);
                isPartialSelection = localShards.Count < allLocalShards.Count;
            }
            else
            {
                localShards = await GetLocalAntiEntropyShardsAsync(orchestrator, versionVectorManager, cancellationToken).ConfigureAwait(false);
            }

            var globalState = await versionVectorManager.GetShardsSnapshotAsync(localShards, cancellationToken).ConfigureAwait(false);
            var handoffState = GetNonOverlappingHandoffState(globalState);

            var clusterTracker = serviceProvider.GetService<IClusterStateTracker>();
            var isTargetUnmapped = clusterTracker != null &&
                string.IsNullOrWhiteSpace(clusterTracker.GetReplicaIdByPeerId(targetPeerId.Value.ToString()));

            var syncMsg = new CrdtStateSyncMessage(
                replicaContext.ReplicaId,
                globalState,
                IsTopologyAnnouncementOnly: false,
                IsPartialShardSelection: isPartialSelection,
                RequestIdentityReply: isTargetUnmapped,
                AvailableHandoffState: handoffState);
            var payload = serializer.SerializeToBytes(syncMsg);

            var wrapper = new CrdtMessageWrapper(
                "Cluster",
                "CrdtSync",
                payload,
                replicaContext.ReplicaId,
                ScopeId: GetWireScopeId());
            var finalBytes = serializer.SerializeToBytes(wrapper);

            RecordOutboundIdentityAnnouncement(targetPeerId);
            await directSender.SendDirectAsync(targetPeerId, finalBytes, cancellationToken).ConfigureAwait(false);

            telemetry.RecordOrchestratorAntiEntropySync(replicaContext.ReplicaId);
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
            var replicaContext = serviceProvider.GetService<ReplicaContext>();
            var boundMeshIds = GetBoundMeshIds(replicaContext?.ReplicaId);
            var total = 0;

            foreach (var meshId in boundMeshIds)
            {
                var inboundQueue = serviceProvider.GetKeyedService<IInboundMessageQueue<IMeshMessage>>(meshId);
                if (inboundQueue != null)
                {
                    total += inboundQueue.PendingCount;
                }
            }

            return total;
        }
        catch
        {
            return 0;
        }
    }

    private HashSet<string> GetBoundMeshIds(string? localReplicaId)
    {
        var meshIds = new HashSet<string>(StringComparer.Ordinal);
        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        var hostReplicaId = scopeContext?.HostReplicaId;

        if (!string.IsNullOrWhiteSpace(localReplicaId) || !string.IsNullOrWhiteSpace(hostReplicaId))
        {
            var p2pRegistrations = serviceProvider.GetServices<DistributedCrdtP2pRegistration>();
            foreach (var registration in p2pRegistrations)
            {
                if ((string.Equals(registration.ReplicaId, localReplicaId, StringComparison.Ordinal) ||
                     (!string.IsNullOrWhiteSpace(hostReplicaId) && string.Equals(registration.ReplicaId, hostReplicaId, StringComparison.Ordinal))) &&
                    !string.IsNullOrWhiteSpace(registration.MeshId))
                {
                    meshIds.Add(registration.MeshId);
                }
            }
        }

        if (meshIds.Count == 0)
        {
            var meshes = serviceProvider.GetServices<P2pMeshMetadata>();
            foreach (var mesh in meshes)
            {
                if (!string.IsNullOrWhiteSpace(mesh.MeshId))
                {
                    meshIds.Add(mesh.MeshId);
                }
            }
        }

        return meshIds;
    }

    private string GetLogicalScopeId(string fallbackReplicaId)
    {
        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        return !string.IsNullOrWhiteSpace(scopeContext?.ScopeId) ? scopeContext.ScopeId : fallbackReplicaId;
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

    private async ValueTask<bool> CanReplicateScopeToPeerAsync(
        string scopeId,
        string peerNetworkId,
        string messageType,
        CancellationToken cancellationToken)
    {
        var topologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        if (topologyProvider != null)
        {
            return await topologyProvider.CanReplicateScopeToPeerAsync(
                new ScopeAccessContext(scopeId, peerNetworkId, null, messageType),
                cancellationToken).ConfigureAwait(false);
        }

        return true;
    }

    private async ValueTask<bool> CanCommunicateScopeWithPeerAsync(
        string scopeId,
        string peerNetworkId,
        string messageType,
        CancellationToken cancellationToken)
    {
        var topologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        if (topologyProvider != null)
        {
            var ctx = new ScopeAccessContext(scopeId, peerNetworkId, null, messageType);
            if (await topologyProvider.CanReplicateScopeToPeerAsync(ctx, cancellationToken).ConfigureAwait(false))
            {
                return true;
            }

            return await topologyProvider.CanAcceptScopeFromPeerAsync(ctx, cancellationToken).ConfigureAwait(false);
        }

        return true;
    }

    private bool IsPeerConnectedInBoundMeshes(string localReplicaId, PeerId targetPeerId, CancellationToken cancellationToken)
    {
        var peerRegistry = serviceProvider.GetService<IPeerRegistry>();
        if (peerRegistry == null)
        {
            return true;
        }

        var boundMeshIds = GetBoundMeshIds(localReplicaId);
        if (boundMeshIds.Count == 0)
        {
            return true;
        }

        var hasAnyRegisteredPeers = false;
        foreach (var meshId in boundMeshIds)
        {
            var peers = peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).GetAwaiter().GetResult();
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
        var peerRegistry = serviceProvider.GetService<IPeerRegistry>();
        if (peerRegistry == null)
        {
            return false;
        }

        var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
        var logicalScopeId = GetLogicalScopeId(replicaContext.ReplicaId);
        var boundMeshIds = GetBoundMeshIds(replicaContext.ReplicaId);

        foreach (var meshId in boundMeshIds)
        {
            var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
            foreach (var peer in activePeers)
            {
                if (await CanCommunicateScopeWithPeerAsync(logicalScopeId, peer.Id.Value.ToString(), "CrdtSync", cancellationToken).ConfigureAwait(false))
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
            if (orchestrator is CrdtDocumentOrchestrator concreteOrchestrator)
            {
                foreach (var doc in concreteOrchestrator.EnumerateActiveDocuments())
                {
                    activeShardIds.Add(doc.ShardId);
                }
            }
            else
            {
                var activeDocs = orchestrator.GetActiveDocuments();
                for (int i = 0; i < activeDocs.Count; i++)
                {
                    activeShardIds.Add(activeDocs[i].ShardId);
                }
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
            var versionVectorManager = serviceProvider.GetService<IShardVersionVectorManager>();
            var clusterTracker = serviceProvider.GetService<IClusterStateTracker>();
            var replicaContext = serviceProvider.GetService<ReplicaContext>();
            var logicalScopeId = GetLogicalScopeId(replicaContext?.ReplicaId ?? string.Empty);
            if (versionVectorManager == null || clusterTracker == null)
            {
                return 0;
            }

            var localState = await versionVectorManager.GetFullSnapshotAsync(cancellationToken).ConfigureAwait(false);
            if (localState.Count == 0)
            {
                return 0;
            }

            var filteredStates = new List<ShardVersionVectorMap>();
            foreach (var replicaId in clusterTracker.GetActiveReplicaIds())
            {
                var peerNetworkId = clusterTracker.GetPeerIdByReplicaId(replicaId);
                if (!string.IsNullOrWhiteSpace(peerNetworkId))
                {
                    var isExpected = await CanReplicateScopeToPeerAsync(logicalScopeId, peerNetworkId, "CrdtSync", cancellationToken).ConfigureAwait(false);
                    if (!isExpected)
                    {
                        continue;
                    }
                }

                var state = clusterTracker.TryGetPeerState(replicaId);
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
        catch
        {
            return 0;
        }
    }

    private ShardVersionVectorMap? GetNonOverlappingHandoffState(ShardVersionVectorMap activeState)
    {
        var handoffRegistry = serviceProvider.GetService<IDemotedShardHandoffRegistry>();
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

    private static bool IsPureMemoryStorage(IDistributedCrdtStorage candidate)
    {
        if (candidate is BufferedDistributedCrdtStorageDecorator buffered)
        {
            candidate = buffered.InnerStorage;
        }

        if (candidate is SeedFallbackDistributedCrdtStorageDecorator seedFallback)
        {
            candidate = seedFallback.PrimaryStorage;
        }

        return candidate is MemoryCrdtStorage;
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
            if (!IsVersionVectorEmpty(kvp.Value))
            {
                combined[kvp.Key] = kvp.Value;
            }
        }

        if (handoffState != null)
        {
            foreach (var kvp in handoffState)
            {
                if (!combined.ContainsKey(kvp.Key) && !IsVersionVectorEmpty(kvp.Value))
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
        var handoffRegistry = serviceProvider.GetService<IDemotedShardHandoffRegistry>();
        var registryDoc = orchestrator.Registry;
        var registryEntries = registryDoc?.ReadData()?.Documents;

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

            var activeDocs = orchestrator.GetActiveDocuments();
            for (int i = 0; i < activeDocs.Count; i++)
            {
                var doc = activeDocs[i];
                if (string.Equals(doc.ShardId, shardId, StringComparison.Ordinal) &&
                    !string.Equals(doc.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
                {
                    var cKey = CrdtRegistryEntry.GetRegistryKey(doc.TypeAlias, doc.DocumentId);
                    if (seenKeys.Add(cKey))
                    {
                        docEntries.Add(new EphemeralDocKeyDto(cKey, doc.DocumentId, doc.TypeAlias));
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
                        SplitCompositeKey(cKey, out var alias, out var docId);
                        docEntries.Add(new EphemeralDocKeyDto(cKey, docId, alias));
                    }
                }
            }

            if (registryEntries != null)
            {
                foreach (var entry in registryEntries.Values)
                {
                    if (entry == null || entry.IsDeleted)
                    {
                        continue;
                    }

                    var cKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                    if (seenKeys.Contains(cKey))
                    {
                        continue;
                    }

                    var resolvedShard = await orchestrator.TryGetShardIdAsync(entry.DocumentId, entry.TypeAlias, cancellationToken).ConfigureAwait(false);
                    if (string.Equals(resolvedShard, shardId, StringComparison.Ordinal) && seenKeys.Add(cKey))
                    {
                        docEntries.Add(new EphemeralDocKeyDto(cKey, entry.DocumentId, entry.TypeAlias));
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
                        await CanReplicateScopeToPeerAsync(logicalScopeId, mappedSurvivingPeers[p].PeerId.Value.ToString(), "CrdtSnapshot", cancellationToken).ConfigureAwait(false))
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
            if (await CanReplicateScopeToPeerAsync(logicalScopeId, candidate.PeerId.Value.ToString(), "CrdtSnapshot", cancellationToken).ConfigureAwait(false))
            {
                return candidate;
            }
        }

        return null;
    }

    private static void SplitCompositeKey(string compositeKey, out string? typeAlias, out string documentId)
    {
        var colonIdx = compositeKey.IndexOf(':', StringComparison.Ordinal);
        if (colonIdx > 0 && colonIdx < compositeKey.Length - 1)
        {
            typeAlias = compositeKey[..colonIdx];
            documentId = compositeKey[(colonIdx + 1)..];
            return;
        }

        typeAlias = null;
        documentId = compositeKey;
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
                if (dots is { Count: > 0 })
                {
                    return false;
                }
            }
        }

        return true;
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