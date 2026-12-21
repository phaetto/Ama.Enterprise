namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Options;

/// <summary>
/// Default scoped implementation of <see cref="IEphemeralDepartingHandoffCoordinator"/> handling
/// single-copy shard verification and last-resort single-target snapshot handoff for departing
/// replicas running on pure <see cref="MemoryCrdtStorage"/>.
/// </summary>
public sealed class EphemeralDepartingHandoffCoordinator : IEphemeralDepartingHandoffCoordinator
{
    private readonly ReplicaContext replicaContext;
    private readonly IShardDistributionManager distributionManager;
    private readonly IScopeMeshResolver scopeMeshResolver;
    private readonly DistributedCrdtOptions options;
    private readonly IDistributedCrdtStorage storage;
    private readonly IClusterStateTracker clusterStateTracker;
    private readonly IVersionVectorSyncService syncService;
    private readonly IDemotedShardHandoffRegistry? handoffRegistry;
    private readonly IShardCatalogIndex? shardCatalogIndex;

    /// <summary>
    /// Initializes a new instance of the <see cref="EphemeralDepartingHandoffCoordinator"/> class.
    /// </summary>
    /// <param name="replicaContext">The local CRDT replica context.</param>
    /// <param name="distributionManager">The shard distribution manager.</param>
    /// <param name="scopeMeshResolver">The scope mesh and topology authorization resolver.</param>
    /// <param name="options">The distributed CRDT configuration options.</param>
    /// <param name="storage">The local CRDT storage implementation.</param>
    /// <param name="clusterStateTracker">The cluster state tracker holding remote peer version vectors.</param>
    /// <param name="syncService">The causal version vector comparison service.</param>
    /// <param name="handoffRegistry">The optional demoted shard handoff registry.</param>
    /// <param name="shardCatalogIndex">The optional secondary shard catalog index.</param>
    public EphemeralDepartingHandoffCoordinator(
        ReplicaContext replicaContext,
        IShardDistributionManager distributionManager,
        IScopeMeshResolver scopeMeshResolver,
        IOptions<DistributedCrdtOptions> options,
        IDistributedCrdtStorage storage,
        IClusterStateTracker clusterStateTracker,
        IVersionVectorSyncService syncService,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        IShardCatalogIndex? shardCatalogIndex = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.scopeMeshResolver = scopeMeshResolver ?? throw new ArgumentNullException(nameof(scopeMeshResolver));
        this.options = options.Value;
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.clusterStateTracker = clusterStateTracker ?? throw new ArgumentNullException(nameof(clusterStateTracker));
        this.syncService = syncService ?? throw new ArgumentNullException(nameof(syncService));
        this.handoffRegistry = handoffRegistry;
        this.shardCatalogIndex = shardCatalogIndex;
    }

    /// <inheritdoc />
    public async Task CoordinateEphemeralHandoffAsync(
        ICrdtDocumentOrchestrator orchestrator,
        ICrdtAntiEntropyCoordinator snapshotDispatcher,
        ShardVersionVectorMap departingActiveState,
        ShardVersionVectorMap? availableHandoffState,
        IReadOnlySet<Guid> activeAuthorizedPeerIds,
        TimeSpan pullGraceWindow,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(snapshotDispatcher);
        ArgumentNullException.ThrowIfNull(departingActiveState);
        ArgumentNullException.ThrowIfNull(activeAuthorizedPeerIds);

        if (!storage.IsPureMemoryStorage() || activeAuthorizedPeerIds.Count == 0)
        {
            return;
        }

        var localReplicaId = replicaContext.ReplicaId;
        var mappedSurvivingPeers = GetMappedActivePeers(clusterStateTracker, localReplicaId, activeAuthorizedPeerIds);
        if (mappedSurvivingPeers.Count == 0)
        {
            return;
        }

        var combinedShardsToVerify = CombineDepartingShards(departingActiveState, availableHandoffState);
        if (combinedShardsToVerify.Count == 0)
        {
            return;
        }

        var unpulledSingleCopyShards = FindUnpulledSingleCopyShards(
            combinedShardsToVerify,
            localReplicaId,
            clusterStateTracker,
            activeAuthorizedPeerIds,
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
                    localReplicaId,
                    clusterStateTracker,
                    activeAuthorizedPeerIds,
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

        mappedSurvivingPeers = GetMappedActivePeers(clusterStateTracker, localReplicaId, activeAuthorizedPeerIds);
        if (mappedSurvivingPeers.Count == 0)
        {
            return;
        }

        var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(localReplicaId);
        await ExecuteLastResortSingleTargetEphemeralHandoffAsync(
            orchestrator,
            snapshotDispatcher,
            unpulledSingleCopyShards,
            combinedShardsToVerify,
            mappedSurvivingPeers,
            localReplicaId,
            logicalScopeId,
            cancellationToken).ConfigureAwait(false);
    }

    private static List<MappedSurvivingPeerDto> GetMappedActivePeers(
        IClusterStateTracker clusterTracker,
        string localReplicaId,
        IReadOnlySet<Guid> activeMeshPeerGuids)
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
        IReadOnlySet<Guid> activeMeshPeerGuids,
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
        ICrdtAntiEntropyCoordinator snapshotDispatcher,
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
                await snapshotDispatcher.ProvideSnapshotAsync(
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
                await snapshotDispatcher.ProvideSnapshotAsync(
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

    private readonly record struct MappedSurvivingPeerDto(string ReplicaId, PeerId PeerId);

    private readonly record struct EphemeralDocKeyDto(string CompositeKey, string DocumentId, string? TypeAlias);
}