namespace Ama.Enterprise.CRDT.Distributed.Services.P2p;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Journaling;
using Ama.CRDT.Services.Serialization;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="ICrdtStateSyncPayloadProcessor"/> managing causal diff calculation, per-peer dispatch cooldowns, and snapshot streaming.
/// </summary>
public sealed class CrdtStateSyncPayloadProcessor : ICrdtStateSyncPayloadProcessor
{
    private readonly ICrdtSerializer serializer;
    private readonly ILogger<CrdtStateSyncPayloadProcessor> logger;
    private readonly ConcurrentDictionary<SnapshotDispatchKey, SnapshotDispatchState> recentSnapshotDispatches = new();

    private readonly record struct SnapshotDispatchKey(string ScopeReplicaId, string PeerReplicaId, string ShardId);

    private readonly record struct SnapshotDispatchState(
        long DispatchedAtTicks,
        long CooldownMs,
        DottedVersionVector DispatchedDvv,
        DottedVersionVector PeerSourceDvv);

    public CrdtStateSyncPayloadProcessor(
        ICrdtSerializer serializer,
        ILogger<CrdtStateSyncPayloadProcessor> logger)
    {
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <inheritdoc />
    public async Task ProcessStateSyncAsync(
        IDistributedCrdtScope scope,
        string meshId,
        CrdtMessageWrapper wrapper,
        PeerId senderId,
        Func<IDistributedCrdtScope, string, string, string, CancellationToken, Task> rejectEvictedReplicaAsync,
        Func<IDistributedCrdtScope, string, PeerId, bool> isLocalLoopbackSender,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(wrapper);
        ArgumentNullException.ThrowIfNull(rejectEvictedReplicaAsync);
        ArgumentNullException.ThrowIfNull(isLocalLoopbackSender);

        var logicalScopeId = !string.IsNullOrWhiteSpace(scope.ScopeId) ? scope.ScopeId : scope.ReplicaId;
        var wireScopeId = !string.IsNullOrWhiteSpace(wrapper.ScopeId)
            ? wrapper.ScopeId
            : (!string.IsNullOrWhiteSpace(scope.ScopeId) && !string.Equals(scope.ScopeId, scope.HostReplicaId, StringComparison.Ordinal)
                ? scope.ScopeId
                : null);

        var topologyProvider = scope.ServiceProvider.GetService<IScopeTopologyProvider>();
        var senderIdStr = senderId.Value != Guid.Empty ? senderId.Value.ToString() : string.Empty;

        if (senderId.Value != Guid.Empty && topologyProvider != null)
        {
            var accessContext = new ScopeAccessContext(logicalScopeId, senderIdStr, meshId, "CrdtSync");
            var canAccept = await topologyProvider.CanAcceptScopeFromPeerAsync(accessContext, cancellationToken).ConfigureAwait(false);
            var canReplicate = await topologyProvider.CanReplicateScopeToPeerAsync(accessContext, cancellationToken).ConfigureAwait(false);
            if (!canAccept && !canReplicate)
            {
                logger.LogWarning(
                    "[{ReplicaId}] Rejected CrdtSync payload for scope '{ScopeId}' from unauthorized peer '{PeerId}'.",
                    scope.ReplicaId,
                    logicalScopeId,
                    senderId.Value);
                return;
            }
        }

        var syncMsg = serializer.DeserializeFromBytes<CrdtStateSyncMessage>(wrapper.Payload!);
        if (syncMsg is null)
        {
            return;
        }

        if (syncMsg.ReplicaId != null && scope.ClusterTracker.IsReplicaTombstoned(syncMsg.ReplicaId))
        {
            await rejectEvictedReplicaAsync(scope, meshId, scope.Orchestrator.Registry.DocumentId, syncMsg.ReplicaId, cancellationToken).ConfigureAwait(false);
            return;
        }

        var replicaContext = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
        var versionVectorManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var directSender = scope.ServiceProvider.GetService<IDirectMessageSender>();
        var syncService = scope.ServiceProvider.GetRequiredService<IVersionVectorSyncService>();
        var journalManager = scope.ServiceProvider.GetRequiredService<IJournalManager>();
        var distributionManager = scope.ServiceProvider.GetRequiredService<IShardDistributionManager>();
        var antiEntropyCoordinator = scope.ServiceProvider.GetService<ICrdtAntiEntropyCoordinator>();
        var options = scope.ServiceProvider.GetService<IOptions<DistributedCrdtOptions>>()?.Value;
        var shardingEnabled = options?.EnableSharding ?? false;

        if (string.IsNullOrEmpty(syncMsg.ReplicaId) || syncMsg.State == null)
        {
            return;
        }

        if (string.Equals(syncMsg.ReplicaId, replicaContext.ReplicaId, StringComparison.Ordinal))
        {
            if (isLocalLoopbackSender(scope, meshId, senderId))
            {
                return;
            }

            logger.LogCritical(
                "[{ReplicaId}] Duplicate replica ID collision detected! Received CrdtSync message from remote peer '{PeerId}' claiming the same ReplicaId '{DuplicateReplicaId}'. Ignoring payload to prevent DVV corruption.",
                replicaContext.ReplicaId,
                senderId.Value,
                syncMsg.ReplicaId);
            return;
        }

        var previousReplicaForSender = senderId.Value != Guid.Empty
            ? scope.ClusterTracker.GetReplicaIdByPeerId(senderIdStr)
            : null;
        var previousPeerForReplica = scope.ClusterTracker.GetPeerIdByReplicaId(syncMsg.ReplicaId);
        var isNewOrChangedPeerMapping = senderId.Value != Guid.Empty &&
            (!string.Equals(previousReplicaForSender, syncMsg.ReplicaId, StringComparison.Ordinal) ||
             !string.Equals(previousPeerForReplica, senderIdStr, StringComparison.Ordinal));
        var needsBidirectionalIdentityReply = isNewOrChangedPeerMapping || syncMsg.RequestIdentityReply;
        var bypassIdentityReplyEchoSuppression = syncMsg.RequestIdentityReply && !isNewOrChangedPeerMapping;

        scope.ClusterTracker.UpdatePeerState(syncMsg.ReplicaId, senderIdStr, syncMsg.State);
        if (syncMsg.AvailableHandoffState is { Count: > 0 })
        {
            scope.ClusterTracker.UpdatePeerState(syncMsg.ReplicaId, senderIdStr, syncMsg.AvailableHandoffState);
        }

        var pullCoordinator = scope.ServiceProvider.GetService<ICrdtSnapshotPullCoordinator>();

        if (syncMsg.IsTopologyAnnouncementOnly || syncMsg.IsAdvisoryReply)
        {
            if (syncMsg.IsAdvisoryReply)
            {
                pullCoordinator?.RecordAdvisoryAndTriggerPull(
                    scope.Orchestrator,
                    syncMsg.ReplicaId,
                    syncMsg.State,
                    syncMsg.AvailableHandoffState,
                    syncMsg.IsDepartingNode);
            }
            else
            {
                await TryDispatchBidirectionalTopologyReplyAsync(
                    scope,
                    meshId,
                    senderId,
                    antiEntropyCoordinator,
                    needsBidirectionalIdentityReply,
                    syncMsg.IsTopologyAnnouncementOnly,
                    bypassIdentityReplyEchoSuppression,
                    cancellationToken).ConfigureAwait(false);

                pullCoordinator?.NotifyTopologyAnnouncementReceived(
                    scope.Orchestrator,
                    syncMsg.ReplicaId,
                    syncMsg.State,
                    syncMsg.AvailableHandoffState,
                    syncMsg.IsDepartingNode);
            }

            return;
        }

        if (syncMsg.IsDepartingNode)
        {
            pullCoordinator?.RecordAdvisoryAndTriggerPull(
                scope.Orchestrator,
                syncMsg.ReplicaId,
                advisoryState: syncMsg.State,
                availableHandoffState: syncMsg.AvailableHandoffState,
                isDepartingNode: true);
        }
        else if (syncMsg.State.Count > 0 || syncMsg.AvailableHandoffState is { Count: > 0 })
        {
            pullCoordinator?.TriggerBackgroundPullEvaluation(scope.Orchestrator);
        }

        if (senderId.Value != Guid.Empty && topologyProvider != null)
        {
            var canReplicateToSender = await topologyProvider.CanReplicateScopeToPeerAsync(
                new ScopeAccessContext(logicalScopeId, senderIdStr, meshId, "CrdtPatch"),
                cancellationToken).ConfigureAwait(false);
            if (!canReplicateToSender)
            {
                await TryDispatchBidirectionalTopologyReplyAsync(
                    scope,
                    meshId,
                    senderId,
                    antiEntropyCoordinator,
                    needsBidirectionalIdentityReply,
                    syncMsg.IsTopologyAnnouncementOnly,
                    bypassIdentityReplyEchoSuppression,
                    cancellationToken).ConfigureAwait(false);
                return;
            }
        }

        var concreteOrchestrator = scope.Orchestrator as CrdtDocumentOrchestrator;
        var safeLocalState = await versionVectorManager.GetFullSnapshotAsync(cancellationToken).ConfigureAwait(false);
        var handoffRegistry = scope.ServiceProvider.GetService<IDemotedShardHandoffRegistry>();
        var retainedHandoffState = handoffRegistry?.GetAvailableHandoffStateSnapshot();

        if (retainedHandoffState is { Count: > 0 })
        {
            foreach (var handoffKvp in retainedHandoffState)
            {
                if (!safeLocalState.ContainsKey(handoffKvp.Key))
                {
                    safeLocalState[handoffKvp.Key] = handoffKvp.Value;
                }
            }
        }

        var allShardsToEvaluate = new HashSet<string>(StringComparer.Ordinal);
        if (syncMsg.IsPartialShardSelection)
        {
            foreach (var remoteShardId in syncMsg.State.Keys)
            {
                allShardsToEvaluate.Add(remoteShardId);
            }
        }
        else
        {
            foreach (var remoteShardId in syncMsg.State.Keys)
            {
                allShardsToEvaluate.Add(remoteShardId);
            }

            foreach (var localShardId in safeLocalState.Keys)
            {
                if (!shardingEnabled)
                {
                    allShardsToEvaluate.Add(localShardId);
                    continue;
                }

                var targetNodes = await distributionManager.GetTargetNodesForShardAsync(localShardId, cancellationToken).ConfigureAwait(false);
                if (targetNodes.Contains(syncMsg.ReplicaId, StringComparer.Ordinal))
                {
                    allShardsToEvaluate.Add(localShardId);
                }
            }
        }

        var documents = scope.Orchestrator.GetActiveDocuments();
        var localActiveShards = new HashSet<string>(StringComparer.Ordinal);
        foreach (var doc in documents)
        {
            localActiveShards.Add(doc.ShardId);
        }

        foreach (var knownLocalShard in safeLocalState.Keys)
        {
            localActiveShards.Add(knownLocalShard);
        }

        allShardsToEvaluate.IntersectWith(localActiveShards);

        var acquiredShardScopes = new List<IDisposable>(allShardsToEvaluate.Count);
        try
        {
            if (antiEntropyCoordinator != null)
            {
                var orchestratorPending = concreteOrchestrator?.PendingCommandCount ?? 0;
                var availableShards = new HashSet<string>(StringComparer.Ordinal);
                foreach (var shardId in allShardsToEvaluate)
                {
                    var shardScope = antiEntropyCoordinator.TryAcquireAntiEntropyWorkScope(shardId, orchestratorPending);
                    if (shardScope != null)
                    {
                        acquiredShardScopes.Add(shardScope);
                        availableShards.Add(shardId);
                    }
                }

                if (allShardsToEvaluate.Count > 0 && availableShards.Count == 0)
                {
                    logger.LogDebug(
                        "[{ReplicaId}] Deferring incoming CrdtSync response to peer '{PeerReplicaId}' because all {ShardCount} target shard(s) or local queues are already busy.",
                        replicaContext.ReplicaId,
                        syncMsg.ReplicaId,
                        allShardsToEvaluate.Count);
                    await TryDispatchBidirectionalTopologyReplyAsync(
                        scope,
                        meshId,
                        senderId,
                        antiEntropyCoordinator,
                        needsBidirectionalIdentityReply,
                        syncMsg.IsTopologyAnnouncementOnly,
                        bypassIdentityReplyEchoSuppression,
                        cancellationToken).ConfigureAwait(false);
                    return;
                }

                allShardsToEvaluate = availableShards;
            }

            var requirements = new List<ReplicaSyncRequirement>();
            var missingOpsStreams = new List<IAsyncEnumerable<JournaledOperation>>();
            var shardsWithNoCausalOverlap = new HashSet<string>(StringComparer.Ordinal);

            foreach (var shardId in allShardsToEvaluate)
            {
                var sourceVector = syncMsg.State.TryGetValue(shardId, out var sv) ? sv : new DottedVersionVector();
                var targetVector = safeLocalState.TryGetValue(shardId, out var tv) ? tv : new DottedVersionVector();

                var req = syncService.CalculateRequirement(syncMsg.ReplicaId, sourceVector, replicaContext.ReplicaId, targetVector, shardId);
                if (req.IsBehind)
                {
                    requirements.Add(req);
                    missingOpsStreams.Add(journalManager.GetMissingOperationsAsync(shardId, req, cancellationToken));
                }

                var addedNoCausalOverlap = false;
                if (!req.IsBehind && IsVersionVectorEmpty(sourceVector))
                {
                    var registryDocInstance = scope.Orchestrator.Registry;
                    if (registryDocInstance != null &&
                        string.Equals(shardId, registryDocInstance.ShardId, StringComparison.Ordinal))
                    {
                        var localRegistryData = registryDocInstance.ReadData();
                        if (localRegistryData?.Documents is { Count: > 0 })
                        {
                            shardsWithNoCausalOverlap.Add(shardId);
                            addedNoCausalOverlap = true;
                        }
                    }
                    else if (!(IsVersionVectorEmpty(sourceVector) && IsVersionVectorEmpty(targetVector)))
                    {
                        var shouldIncludeShard = !shardingEnabled;
                        if (shardingEnabled)
                        {
                            var targetNodes = await distributionManager.GetTargetNodesForShardAsync(shardId, cancellationToken).ConfigureAwait(false);
                            shouldIncludeShard = targetNodes.Contains(syncMsg.ReplicaId, StringComparer.Ordinal);
                        }

                        if (shouldIncludeShard)
                        {
                            for (int d = 0; d < documents.Count; d++)
                            {
                                if (string.Equals(documents[d].ShardId, shardId, StringComparison.Ordinal) &&
                                    !string.Equals(documents[d].DocumentId, scope.Orchestrator.Registry.DocumentId, StringComparison.Ordinal))
                                {
                                    shardsWithNoCausalOverlap.Add(shardId);
                                    addedNoCausalOverlap = true;
                                    break;
                                }
                            }

                            if (!addedNoCausalOverlap &&
                                handoffRegistry != null &&
                                handoffRegistry.TryGetHandoffShard(shardId, out var handoffShard) &&
                                handoffShard.DocumentKeys.Count > 0)
                            {
                                shardsWithNoCausalOverlap.Add(shardId);
                                addedNoCausalOverlap = true;
                            }
                        }
                    }
                }

                if (!req.IsBehind && !addedNoCausalOverlap)
                {
                    recentSnapshotDispatches.TryRemove(new SnapshotDispatchKey(scope.ReplicaId, syncMsg.ReplicaId, shardId), out _);
                }
            }

            if (requirements.Count == 0 && shardsWithNoCausalOverlap.Count == 0)
            {
                await TryDispatchBidirectionalTopologyReplyAsync(
                    scope,
                    meshId,
                    senderId,
                    antiEntropyCoordinator,
                    needsBidirectionalIdentityReply,
                    syncMsg.IsTopologyAnnouncementOnly,
                    bypassIdentityReplyEchoSuppression,
                    cancellationToken).ConfigureAwait(false);
                return;
            }

            var sentDirectPayloadToSender = false;
            var shardsRequiringSnapshot = new HashSet<string>(shardsWithNoCausalOverlap, StringComparer.Ordinal);
            var allOps = new List<JournaledOperation>();

            for (int i = 0; i < requirements.Count; i++)
            {
                var syncResult = await syncService.EvaluateJournalCompletionAsync(missingOpsStreams[i], requirements[i], cancellationToken).ConfigureAwait(false);
                if (syncResult.SnapshotRequired)
                {
                    shardsRequiringSnapshot.Add(requirements[i].ShardId);
                }
                else
                {
                    allOps.AddRange(syncResult.Operations);
                }
            }

            if (shardsRequiringSnapshot.Count > 0 && directSender != null && senderId.Value != Guid.Empty)
            {
                var nowTicks = Environment.TickCount64;

                shardsRequiringSnapshot.RemoveWhere(shardId =>
                {
                    var peerSourceVector = syncMsg.State.TryGetValue(shardId, out var psv) ? psv : new DottedVersionVector();
                    return ShouldThrottleShardDispatch(
                        scope.ReplicaId,
                        syncMsg.ReplicaId,
                        replicaContext.ReplicaId,
                        shardId,
                        nowTicks,
                        peerSourceVector,
                        safeLocalState,
                        syncService);
                });

                if (shardsRequiringSnapshot.Count > 0)
                {
                    var advisorySendAllowed = true;
                    if (topologyProvider != null)
                    {
                        advisorySendAllowed = await topologyProvider.CanReplicateScopeToPeerAsync(
                            new ScopeAccessContext(logicalScopeId, senderIdStr, meshId, "CrdtSnapshot"),
                            cancellationToken).ConfigureAwait(false);
                    }

                    if (advisorySendAllowed)
                    {
                        var registryDocument = scope.Orchestrator.Registry;
                        var shardsToAdvertise = new HashSet<string>(shardsRequiringSnapshot, StringComparer.Ordinal);
                        if (registryDocument != null)
                        {
                            shardsToAdvertise.Add(registryDocument.ShardId);
                        }

                        var latestSnapshotState = await versionVectorManager.GetShardsSnapshotAsync(shardsToAdvertise, cancellationToken).ConfigureAwait(false);
                        var advisoryState = new ShardVersionVectorMap();
                        var handoffState = new ShardVersionVectorMap();
                        var startupSec = options?.AntiEntropyStartupIntervalSeconds ?? 2;
                        var advisoryCooldownMs = startupSec <= 1 ? 500L : Math.Max(500L, startupSec * 1000L);

                        foreach (var shardId in shardsToAdvertise)
                        {
                            var isRegistryShard = registryDocument != null && string.Equals(shardId, registryDocument.ShardId, StringComparison.Ordinal);
                            var hasShardData = isRegistryShard
                                ? (registryDocument!.ReadData()?.Documents is { Count: > 0 })
                                : (HasActiveOrCatalogDocumentsInShard(documents, registryDocument, shardId) ||
                                   (handoffRegistry != null && handoffRegistry.TryGetHandoffShard(shardId, out var retainedShard) && retainedShard.DocumentKeys.Count > 0));

                            if (!hasShardData &&
                                !latestSnapshotState.ContainsKey(shardId) &&
                                !safeLocalState.ContainsKey(shardId))
                            {
                                continue;
                            }

                            if (!latestSnapshotState.TryGetValue(shardId, out var shardDvv) &&
                                !safeLocalState.TryGetValue(shardId, out shardDvv))
                            {
                                shardDvv = new DottedVersionVector();
                            }

                            var isLocalShard = isRegistryShard ||
                                !shardingEnabled ||
                                await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false);

                            if (isLocalShard)
                            {
                                advisoryState[shardId] = shardDvv;
                            }
                            else
                            {
                                handoffState[shardId] = shardDvv;
                            }

                            if (shardsRequiringSnapshot.Contains(shardId))
                            {
                                var peerShardSourceDvv = syncMsg.State.TryGetValue(shardId, out var rawPeerShardDvv)
                                    ? CloneDvv(rawPeerShardDvv)
                                    : new DottedVersionVector();
                                var dispatchKey = new SnapshotDispatchKey(scope.ReplicaId, syncMsg.ReplicaId, shardId);
                                recentSnapshotDispatches[dispatchKey] = new SnapshotDispatchState(
                                    Environment.TickCount64,
                                    advisoryCooldownMs,
                                    shardDvv,
                                    peerShardSourceDvv);
                            }
                        }

                        if (advisoryState.Count > 0 || handoffState.Count > 0)
                        {
                            var advisoryMsg = new CrdtStateSyncMessage(
                                ReplicaId: replicaContext.ReplicaId,
                                State: advisoryState,
                                IsTopologyAnnouncementOnly: false,
                                IsPartialShardSelection: true,
                                RequestIdentityReply: false,
                                IsAdvisoryReply: true,
                                AvailableHandoffState: handoffState.Count > 0 ? handoffState : null,
                                IsDepartingNode: false);
                            var advisoryPayload = serializer.SerializeToBytes(advisoryMsg);
                            var advisoryWrapper = new CrdtMessageWrapper(
                                "Cluster",
                                "CrdtSync",
                                advisoryPayload,
                                replicaContext.ReplicaId,
                                ScopeId: wireScopeId);
                            var advisoryBytes = serializer.SerializeToBytes(advisoryWrapper);

                            antiEntropyCoordinator?.RecordOutboundIdentityAnnouncement(senderId);
                            await directSender.SendDirectAsync(senderId, advisoryBytes, cancellationToken).ConfigureAwait(false);
                            sentDirectPayloadToSender = true;

                            logger.LogDebug(
                                "[{ReplicaId}] Journal missing or trimmed for {ShardCount} shard(s) requested by '{PeerReplicaId}'. Sent lightweight pull-coordination DVV advisory without pushing snapshots.",
                                replicaContext.ReplicaId,
                                shardsRequiringSnapshot.Count,
                                syncMsg.ReplicaId);
                        }
                    }
                }
            }

            if (allOps.Count > 0 && directSender != null)
            {
                var nowTicks = Environment.TickCount64;
                var startupSec = options?.AntiEntropyStartupIntervalSeconds ?? 2;
                var basePatchCooldownMs = startupSec <= 1 ? 500L : Math.Max(1500L, startupSec * 1000L);

                var opsByShard = allOps
                    .Where(x => !string.IsNullOrEmpty(x.Operation.ShardId) && !shardsRequiringSnapshot.Contains(x.Operation.ShardId!))
                    .GroupBy(x => x.Operation.ShardId!, StringComparer.Ordinal)
                    .ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal);

                var throttledPatchShards = new HashSet<string>(StringComparer.Ordinal);
                foreach (var shardOpKvp in opsByShard)
                {
                    var shardId = shardOpKvp.Key;
                    var peerSourceVector = syncMsg.State.TryGetValue(shardId, out var psv) ? psv : new DottedVersionVector();
                    if (ShouldThrottleShardDispatch(
                        scope.ReplicaId,
                        syncMsg.ReplicaId,
                        replicaContext.ReplicaId,
                        shardId,
                        nowTicks,
                        peerSourceVector,
                        safeLocalState,
                        syncService))
                    {
                        throttledPatchShards.Add(shardId);
                        continue;
                    }

                    if (safeLocalState.TryGetValue(shardId, out var dispatchedDvv))
                    {
                        var dynamicPatchCooldownMs = startupSec <= 1
                            ? basePatchCooldownMs
                            : Math.Clamp(basePatchCooldownMs + (shardOpKvp.Value * 5L), basePatchCooldownMs, 300_000L);
                        var key = new SnapshotDispatchKey(scope.ReplicaId, syncMsg.ReplicaId, shardId);
                        recentSnapshotDispatches[key] = new SnapshotDispatchState(nowTicks, dynamicPatchCooldownMs, dispatchedDvv, CloneDvv(peerSourceVector));
                    }
                }

                var opsByDoc = allOps
                    .Where(x => string.IsNullOrEmpty(x.Operation.ShardId) || !throttledPatchShards.Contains(x.Operation.ShardId))
                    .GroupBy(x => (Key: x.DocumentId?.ToString() ?? string.Empty, ShardId: x.Operation.ShardId ?? string.Empty))
                    .ToDictionary(g => g.Key, g => g.Select(x => x.Operation).ToArray());

                var activeDocsByCompositeAndShard = new Dictionary<(string Key, string ShardId), IDistributedCrdtDocument>(documents.Count);
                var activeDocsByDocIdAndShard = new Dictionary<(string Key, string ShardId), IDistributedCrdtDocument>(documents.Count);
                for (int i = 0; i < documents.Count; i++)
                {
                    var d = documents[i];
                    var cKey = CrdtRegistryEntry.GetRegistryKey(d.TypeAlias, d.DocumentId);
                    activeDocsByCompositeAndShard[(cKey, d.ShardId)] = d;
                    activeDocsByDocIdAndShard.TryAdd((d.DocumentId, d.ShardId), d);
                }

                foreach (var kvp in opsByDoc)
                {
                    if (!string.IsNullOrEmpty(kvp.Key.ShardId) &&
                        (shardsRequiringSnapshot.Contains(kvp.Key.ShardId) || throttledPatchShards.Contains(kvp.Key.ShardId)))
                    {
                        continue;
                    }

                    var docOps = kvp.Value;
                    if (docOps == null || docOps.Length == 0 || string.IsNullOrWhiteSpace(kvp.Key.Key))
                    {
                        continue;
                    }

                    if (!activeDocsByCompositeAndShard.TryGetValue(kvp.Key, out var targetDoc) &&
                        !activeDocsByDocIdAndShard.TryGetValue(kvp.Key, out targetDoc))
                    {
                        var fallbackShardId = docOps[0].ShardId ?? string.Empty;
                        if (!string.IsNullOrEmpty(fallbackShardId))
                        {
                            _ = activeDocsByCompositeAndShard.TryGetValue((kvp.Key.Key, fallbackShardId), out targetDoc) ||
                                activeDocsByDocIdAndShard.TryGetValue((kvp.Key.Key, fallbackShardId), out targetDoc);
                        }
                    }

                    string rawDocId;
                    string? docTypeAlias;

                    if (targetDoc != null)
                    {
                        rawDocId = targetDoc.DocumentId;
                        docTypeAlias = string.Equals(targetDoc.DocumentId, scope.Orchestrator.Registry.DocumentId, StringComparison.Ordinal)
                            ? null
                            : targetDoc.TypeAlias;
                    }
                    else
                    {
                        rawDocId = kvp.Key.Key;
                        docTypeAlias = null;
                        var colonIdx = rawDocId.IndexOf(':', StringComparison.Ordinal);
                        if (colonIdx > 0 && colonIdx < rawDocId.Length - 1)
                        {
                            docTypeAlias = rawDocId[..colonIdx];
                            rawDocId = rawDocId[(colonIdx + 1)..];
                        }
                    }

                    var patchMsg = new CrdtPatchMessage(replicaContext.ReplicaId, new CrdtPatch(docOps));
                    var patchPayload = serializer.SerializeToBytes(patchMsg);
                    var replyWrapper = new CrdtMessageWrapper(
                        rawDocId,
                        "CrdtPatch",
                        patchPayload,
                        replicaContext.ReplicaId,
                        docTypeAlias,
                        wireScopeId);
                    var replyBytes = serializer.SerializeToBytes(replyWrapper);

                    await directSender.SendDirectAsync(senderId, replyBytes, cancellationToken).ConfigureAwait(false);
                    sentDirectPayloadToSender = true;
                }
            }

            if (!sentDirectPayloadToSender)
            {
                await TryDispatchBidirectionalTopologyReplyAsync(
                    scope,
                    meshId,
                    senderId,
                    antiEntropyCoordinator,
                    needsBidirectionalIdentityReply,
                    syncMsg.IsTopologyAnnouncementOnly,
                    bypassIdentityReplyEchoSuppression,
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                antiEntropyCoordinator?.ClearPeerIdentityAnnouncement(senderId);
            }
        }
        finally
        {
            for (int i = 0; i < acquiredShardScopes.Count; i++)
            {
                acquiredShardScopes[i].Dispose();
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

    private bool ShouldThrottleShardDispatch(
        string scopeReplicaId,
        string peerReplicaId,
        string localReplicaId,
        string shardId,
        long nowTicks,
        DottedVersionVector peerSourceVector,
        ShardVersionVectorMap safeLocalState,
        IVersionVectorSyncService syncService)
    {
        var key = new SnapshotDispatchKey(scopeReplicaId, peerReplicaId, shardId);
        if (!recentSnapshotDispatches.TryGetValue(key, out var prevDispatch))
        {
            return false;
        }

        if (nowTicks - prevDispatch.DispatchedAtTicks >= prevDispatch.CooldownMs)
        {
            return false;
        }

        var peerRegressionCheck = syncService.CalculateRequirement(
            peerReplicaId,
            peerSourceVector,
            peerReplicaId,
            prevDispatch.PeerSourceDvv,
            shardId);

        if (peerRegressionCheck.IsBehind)
        {
            recentSnapshotDispatches.TryRemove(key, out _);
            return false;
        }

        if (!safeLocalState.TryGetValue(shardId, out var currentLocalDvv))
        {
            return true;
        }

        var deltaReq = syncService.CalculateRequirement(
            peerReplicaId,
            prevDispatch.DispatchedDvv,
            localReplicaId,
            currentLocalDvv,
            shardId);

        return !deltaReq.IsBehind;
    }

    private static DottedVersionVector CloneDvv(DottedVersionVector source)
    {
        var versions = source.Versions != null && source.Versions.Count > 0
            ? new Dictionary<string, long>(source.Versions, StringComparer.Ordinal)
            : new Dictionary<string, long>(StringComparer.Ordinal);

        var dots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
        if (source.Dots != null)
        {
            foreach (var kvp in source.Dots)
            {
                if (kvp.Value != null && kvp.Value.Count > 0)
                {
                    dots[kvp.Key] = new HashSet<long>(kvp.Value);
                }
            }
        }

        return new DottedVersionVector(versions, dots);
    }

    private static async Task TryDispatchBidirectionalTopologyReplyAsync(
        IDistributedCrdtScope scope,
        string meshId,
        PeerId senderId,
        ICrdtAntiEntropyCoordinator? antiEntropyCoordinator,
        bool needsBidirectionalIdentityReply,
        bool isIncomingTopologyAnnouncement,
        bool bypassEchoSuppression,
        CancellationToken cancellationToken)
    {
        if (!needsBidirectionalIdentityReply || senderId.Value == Guid.Empty || antiEntropyCoordinator == null)
        {
            return;
        }

        if (!await IsPeerActiveInMeshAsync(scope, meshId, senderId, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        if (antiEntropyCoordinator.TryClaimTopologyAnnouncementReply(senderId, isIncomingTopologyAnnouncement, bypassEchoSuppression))
        {
            await antiEntropyCoordinator.DispatchTopologyAnnouncementAsync(scope.Orchestrator, senderId, cancellationToken).ConfigureAwait(false);
        }
    }

    private static async ValueTask<bool> IsPeerActiveInMeshAsync(
        IDistributedCrdtScope scope,
        string meshId,
        PeerId senderId,
        CancellationToken cancellationToken)
    {
        if (senderId.Value == Guid.Empty || string.IsNullOrWhiteSpace(meshId))
        {
            return false;
        }

        var peerRegistry = scope.ServiceProvider.GetService<IPeerRegistry>();
        if (peerRegistry == null)
        {
            return false;
        }

        var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
        foreach (var peer in activePeers)
        {
            if (peer.Id.Value == senderId.Value)
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasActiveOrCatalogDocumentsInShard(
        IReadOnlyList<IDistributedCrdtDocument> activeDocuments,
        IDistributedCrdtDocument<CrdtRegistryState>? registryDocument,
        string shardId)
    {
        for (int i = 0; i < activeDocuments.Count; i++)
        {
            var doc = activeDocuments[i];
            if (string.Equals(doc.ShardId, shardId, StringComparison.Ordinal) &&
                (registryDocument == null || !string.Equals(doc.DocumentId, registryDocument.DocumentId, StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }
}