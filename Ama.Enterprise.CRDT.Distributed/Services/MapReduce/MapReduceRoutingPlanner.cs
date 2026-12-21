namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;

/// <summary>
/// Default implementation of <see cref="IMapReduceRoutingPlanner"/> handling candidate discovery and
/// <see cref="CrdtMapReduceRoutingMode.MinimalShardCover"/>, <see cref="CrdtMapReduceRoutingMode.PrimaryReplicaOnly"/>,
/// and <see cref="CrdtMapReduceRoutingMode.AllReplicas"/> batch assignment.
/// </summary>
public sealed class MapReduceRoutingPlanner : IMapReduceRoutingPlanner
{
    private readonly ReplicaContext replicaContext;
    private readonly IShardIdProvider shardIdProvider;
    private readonly IShardDistributionManager distributionManager;
    private readonly IClusterStateTracker clusterStateTracker;
    private readonly ICrdtRemoteProxyClient remoteProxyClient;
    private readonly IShardCatalogIndex? shardCatalogIndex;
    private readonly ICrdtStringPool stringPool;

    /// <summary>
    /// Initializes a new instance of the <see cref="MapReduceRoutingPlanner"/> class.
    /// </summary>
    /// <param name="replicaContext">The local replica context.</param>
    /// <param name="shardIdProvider">The shard identifier provider.</param>
    /// <param name="distributionManager">The shard distribution manager.</param>
    /// <param name="clusterStateTracker">The cluster state tracker.</param>
    /// <param name="remoteProxyClient">The remote proxy client used for shard fallback discovery.</param>
    /// <param name="shardCatalogIndex">Optional secondary shard catalog index for O(1) shard-targeted queries.</param>
    /// <param name="stringPool">Optional string pool instance.</param>
    public MapReduceRoutingPlanner(
        ReplicaContext replicaContext,
        IShardIdProvider shardIdProvider,
        IShardDistributionManager distributionManager,
        IClusterStateTracker clusterStateTracker,
        ICrdtRemoteProxyClient remoteProxyClient,
        IShardCatalogIndex? shardCatalogIndex = null,
        ICrdtStringPool? stringPool = null)
    {
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.shardIdProvider = shardIdProvider ?? throw new ArgumentNullException(nameof(shardIdProvider));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.clusterStateTracker = clusterStateTracker ?? throw new ArgumentNullException(nameof(clusterStateTracker));
        this.remoteProxyClient = remoteProxyClient ?? throw new ArgumentNullException(nameof(remoteProxyClient));
        this.shardCatalogIndex = shardCatalogIndex;
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
    }

    /// <inheritdoc />
    public async Task<MapReduceRoutingPlanDto<TState>> BuildRoutingPlanAsync<TState>(
        ICrdtDocumentOrchestrator orchestrator,
        string documentTypeAlias,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken = default)
        where TState : class, new()
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentException.ThrowIfNullOrWhiteSpace(documentTypeAlias);

        var candidateDocuments = await ResolveCandidateDocumentsAsync<TState>(
            orchestrator,
            documentTypeAlias,
            scope,
            cancellationToken).ConfigureAwait(false);

        if (candidateDocuments.Count == 0)
        {
            return new MapReduceRoutingPlanDto<TState>(
                TotalDocumentsTargeted: 0,
                LocalDocumentBatch: Array.Empty<MapReduceLocalCandidateDto<TState>>(),
                RemoteBatchesByReplicaId: new Dictionary<string, IList<string>>(StringComparer.Ordinal),
                DocumentCandidateReplicas: new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal),
                UnreachableDocumentIds: Array.Empty<string>());
        }

        var concreteOrchestrator = orchestrator as CrdtDocumentOrchestrator;
        var localDocumentBatch = new List<MapReduceLocalCandidateDto<TState>>(candidateDocuments.Count);
        var remoteBatchesByReplicaId = new Dictionary<string, IList<string>>(StringComparer.Ordinal);
        var docCandidateReplicas = new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal);
        var unreachableDocumentIds = new List<string>();
        Dictionary<string, IReadOnlyList<string>>? shardTargetNodesCache = null;
        Dictionary<string, List<string>>? shardFallbackRemotesCache = null;
        Dictionary<string, string?>? replicaPeerIdCache = null;

        string? GetCachedPeerId(string targetReplicaId)
        {
            replicaPeerIdCache ??= new Dictionary<string, string?>(StringComparer.Ordinal);
            if (!replicaPeerIdCache.TryGetValue(targetReplicaId, out var cachedPeerId))
            {
                cachedPeerId = clusterStateTracker.GetPeerIdByReplicaId(targetReplicaId);
                replicaPeerIdCache[targetReplicaId] = cachedPeerId;
            }

            return cachedPeerId;
        }

        async ValueTask<List<string>> GetCachedFallbackRemotesAsync(string targetShardId)
        {
            shardFallbackRemotesCache ??= new Dictionary<string, List<string>>(StringComparer.Ordinal);
            if (!shardFallbackRemotesCache.TryGetValue(targetShardId, out var cachedFallbacks))
            {
                cachedFallbacks = await remoteProxyClient
                    .GetCandidateRemoteReplicasForShardAsync(targetShardId, cancellationToken)
                    .ConfigureAwait(false);
                shardFallbackRemotesCache[targetShardId] = cachedFallbacks;
            }

            return cachedFallbacks;
        }

        async ValueTask<IReadOnlyList<string>> GetCachedShardReplicasAsync(string targetShardId)
        {
            shardTargetNodesCache ??= new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal);
            if (!shardTargetNodesCache.TryGetValue(targetShardId, out var cachedShardReplicas))
            {
                var targetNodes = await distributionManager
                    .GetTargetNodesForShardAsync(targetShardId, cancellationToken)
                    .ConfigureAwait(false);
                cachedShardReplicas = targetNodes ?? Array.Empty<string>();
                shardTargetNodesCache[targetShardId] = cachedShardReplicas;
            }

            return cachedShardReplicas;
        }

        var localReplicaId = replicaContext.ReplicaId;

        for (var c = 0; c < candidateDocuments.Count; c++)
        {
            var item = candidateDocuments[c];
            var docId = item.DocumentId;
            var shardId = item.ShardId;
            var liveLocalDoc = item.LiveDocument ?? (concreteOrchestrator is not null
                ? concreteOrchestrator.TryGetLocalDocumentFast<TState>(docId, documentTypeAlias)
                : orchestrator.TryGetLocalDocument<TState>(docId));

            // Fast path for MinimalShardCover: if the document is already promoted in local memory,
            // skip consistent hash ring SHA-256 calculation and shard target node dictionary allocations entirely.
            if (scope.RoutingMode == CrdtMapReduceRoutingMode.MinimalShardCover && liveLocalDoc is not null)
            {
                localDocumentBatch.Add(new MapReduceLocalCandidateDto<TState>(docId, shardId, liveLocalDoc));
                continue;
            }

            var orderedReplicas = await GetCachedShardReplicasAsync(shardId).ConfigureAwait(false);

            switch (scope.RoutingMode)
            {
                case CrdtMapReduceRoutingMode.MinimalShardCover:
                {
                    if (ContainsReplica(orderedReplicas, localReplicaId))
                    {
                        docCandidateReplicas[docId] = orderedReplicas;
                        localDocumentBatch.Add(new MapReduceLocalCandidateDto<TState>(docId, shardId, liveLocalDoc));
                        break;
                    }

                    string? chosenRemote = null;
                    for (var i = 0; i < orderedReplicas.Count; i++)
                    {
                        var candidate = orderedReplicas[i];
                        if (!string.Equals(candidate, localReplicaId, StringComparison.Ordinal) &&
                            remoteBatchesByReplicaId.ContainsKey(candidate) &&
                            !string.IsNullOrWhiteSpace(GetCachedPeerId(candidate)))
                        {
                            chosenRemote = candidate;
                            break;
                        }
                    }

                    if (chosenRemote is null)
                    {
                        for (var i = 0; i < orderedReplicas.Count; i++)
                        {
                            var candidate = orderedReplicas[i];
                            if (!string.Equals(candidate, localReplicaId, StringComparison.Ordinal) &&
                                !string.IsNullOrWhiteSpace(GetCachedPeerId(candidate)))
                            {
                                chosenRemote = candidate;
                                break;
                            }
                        }
                    }

                    if (chosenRemote is null)
                    {
                        var fallbackRemotes = await GetFallbackRemotesForUnreachableOwnersAsync(
                            shardId,
                            localReplicaId,
                            orderedReplicas.Count == 0,
                            GetCachedFallbackRemotesAsync).ConfigureAwait(false);
                        if (fallbackRemotes.Count > 0)
                        {
                            orderedReplicas = ExpandReplicaListAndChooseConnected(
                                orderedReplicas,
                                fallbackRemotes,
                                GetCachedPeerId,
                                out chosenRemote);
                            shardTargetNodesCache![shardId] = orderedReplicas;
                        }
                    }

                    docCandidateReplicas[docId] = orderedReplicas;

                    if (chosenRemote is not null)
                    {
                        AddDocumentToRemoteBatch(remoteBatchesByReplicaId, chosenRemote, docId);
                    }
                    else
                    {
                        unreachableDocumentIds.Add(docId);
                    }

                    break;
                }

                case CrdtMapReduceRoutingMode.PrimaryReplicaOnly:
                {
                    string? chosenPrimary = null;
                    for (var i = 0; i < orderedReplicas.Count; i++)
                    {
                        var candidate = orderedReplicas[i];
                        if (string.Equals(candidate, localReplicaId, StringComparison.Ordinal))
                        {
                            chosenPrimary = candidate;
                            break;
                        }

                        if (!string.IsNullOrWhiteSpace(GetCachedPeerId(candidate)))
                        {
                            chosenPrimary = candidate;
                            break;
                        }
                    }

                    if (chosenPrimary is null)
                    {
                        var fallbackRemotes = await GetFallbackRemotesForUnreachableOwnersAsync(
                            shardId,
                            localReplicaId,
                            orderedReplicas.Count == 0,
                            GetCachedFallbackRemotesAsync).ConfigureAwait(false);
                        if (fallbackRemotes.Count > 0)
                        {
                            orderedReplicas = ExpandReplicaListAndChooseConnected(
                                orderedReplicas,
                                fallbackRemotes,
                                GetCachedPeerId,
                                out chosenPrimary);
                            shardTargetNodesCache![shardId] = orderedReplicas;
                        }
                    }

                    if (chosenPrimary is null)
                    {
                        unreachableDocumentIds.Add(docId);
                    }
                    else if (string.Equals(chosenPrimary, localReplicaId, StringComparison.Ordinal))
                    {
                        if (liveLocalDoc is null)
                        {
                            docCandidateReplicas[docId] = orderedReplicas;
                        }

                        localDocumentBatch.Add(new MapReduceLocalCandidateDto<TState>(docId, shardId, liveLocalDoc));
                    }
                    else
                    {
                        docCandidateReplicas[docId] = orderedReplicas;
                        AddDocumentToRemoteBatch(remoteBatchesByReplicaId, chosenPrimary, docId);
                    }

                    break;
                }

                case CrdtMapReduceRoutingMode.AllReplicas:
                {
                    var assignedAny = false;
                    for (var i = 0; i < orderedReplicas.Count; i++)
                    {
                        var replica = orderedReplicas[i];
                        if (string.Equals(replica, localReplicaId, StringComparison.Ordinal))
                        {
                            localDocumentBatch.Add(new MapReduceLocalCandidateDto<TState>(docId, shardId, liveLocalDoc));
                            assignedAny = true;
                        }
                        else if (!string.IsNullOrWhiteSpace(GetCachedPeerId(replica)))
                        {
                            AddDocumentToRemoteBatch(remoteBatchesByReplicaId, replica, docId);
                            assignedAny = true;
                        }
                    }

                    if (!assignedAny)
                    {
                        unreachableDocumentIds.Add(docId);
                    }

                    break;
                }
            }
        }

        return new MapReduceRoutingPlanDto<TState>(
            TotalDocumentsTargeted: candidateDocuments.Count,
            LocalDocumentBatch: localDocumentBatch,
            RemoteBatchesByReplicaId: remoteBatchesByReplicaId,
            DocumentCandidateReplicas: docCandidateReplicas,
            UnreachableDocumentIds: unreachableDocumentIds);
    }

    /// <inheritdoc />
    public async ValueTask<string?> TryResolveFallbackReplicaAsync(
        string documentId,
        string shardId,
        IDictionary<string, IReadOnlyList<string>> documentCandidateReplicas,
        ISet<string> excludedReplicas,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(shardId);
        ArgumentNullException.ThrowIfNull(documentCandidateReplicas);
        ArgumentNullException.ThrowIfNull(excludedReplicas);

        if (!documentCandidateReplicas.ContainsKey(documentId))
        {
            var shardReplicas = await distributionManager
                .GetTargetNodesForShardAsync(shardId, cancellationToken)
                .ConfigureAwait(false) ?? Array.Empty<string>();
            var fallbackRemotes = await remoteProxyClient
                .GetCandidateRemoteReplicasForShardAsync(shardId, cancellationToken)
                .ConfigureAwait(false);

            var combinedCandidates = new List<string>(shardReplicas.Count + fallbackRemotes.Count);
            for (var r = 0; r < shardReplicas.Count; r++)
            {
                combinedCandidates.Add(shardReplicas[r]);
            }

            for (var f = 0; f < fallbackRemotes.Count; f++)
            {
                if (!combinedCandidates.Contains(fallbackRemotes[f]))
                {
                    combinedCandidates.Add(fallbackRemotes[f]);
                }
            }

            documentCandidateReplicas[documentId] = combinedCandidates;
        }

        return TrySelectFallbackReplica(documentId, documentCandidateReplicas, excludedReplicas, out var fallbackReplica)
            ? fallbackReplica
            : null;
    }

    /// <inheritdoc />
    public bool TrySelectFallbackReplica(
        string documentId,
        IDictionary<string, IReadOnlyList<string>>? documentCandidateReplicas,
        ISet<string> excludedReplicas,
        out string? fallbackReplica)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);
        ArgumentNullException.ThrowIfNull(excludedReplicas);

        fallbackReplica = null;
        var localReplicaId = replicaContext.ReplicaId;

        if (documentCandidateReplicas is not null &&
            documentCandidateReplicas.TryGetValue(documentId, out var candidates))
        {
            for (var i = 0; i < candidates.Count; i++)
            {
                var candidate = candidates[i];
                if (string.Equals(candidate, localReplicaId, StringComparison.Ordinal) ||
                    excludedReplicas.Contains(candidate))
                {
                    continue;
                }

                if (!string.IsNullOrWhiteSpace(clusterStateTracker.GetPeerIdByReplicaId(candidate)))
                {
                    fallbackReplica = candidate;
                    return true;
                }
            }
        }

        var activeReplicas = clusterStateTracker.GetActiveReplicaIds();
        for (var i = 0; i < activeReplicas.Count; i++)
        {
            var candidate = activeReplicas[i];
            if (string.Equals(candidate, localReplicaId, StringComparison.Ordinal) ||
                excludedReplicas.Contains(candidate))
            {
                continue;
            }

            if (!string.IsNullOrWhiteSpace(clusterStateTracker.GetPeerIdByReplicaId(candidate)))
            {
                fallbackReplica = candidate;
                return true;
            }
        }

        return false;
    }

    private static bool ContainsReplica(IReadOnlyList<string> replicas, string replicaId)
    {
        for (var i = 0; i < replicas.Count; i++)
        {
            if (string.Equals(replicas[i], replicaId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static void AddDocumentToRemoteBatch(
        IDictionary<string, IList<string>> remoteBatchesByReplicaId,
        string targetReplicaId,
        string documentId)
    {
        if (!remoteBatchesByReplicaId.TryGetValue(targetReplicaId, out var batchList))
        {
            batchList = new List<string>();
            remoteBatchesByReplicaId[targetReplicaId] = batchList;
        }

        batchList.Add(documentId);
    }

    private static IReadOnlyList<string> ExpandReplicaListAndChooseConnected(
        IReadOnlyList<string> orderedReplicas,
        IList<string> fallbackRemotes,
        Func<string, string?> resolvePeerId,
        out string? chosenConnectedReplica)
    {
        chosenConnectedReplica = null;
        var expandedReplicas = new List<string>(orderedReplicas.Count + fallbackRemotes.Count);

        for (var i = 0; i < orderedReplicas.Count; i++)
        {
            expandedReplicas.Add(orderedReplicas[i]);
        }

        for (var i = 0; i < fallbackRemotes.Count; i++)
        {
            var candidate = fallbackRemotes[i];
            if (!expandedReplicas.Contains(candidate))
            {
                expandedReplicas.Add(candidate);
            }

            if (chosenConnectedReplica is null && !string.IsNullOrWhiteSpace(resolvePeerId(candidate)))
            {
                chosenConnectedReplica = candidate;
            }
        }

        return expandedReplicas;
    }

    private async ValueTask<IList<string>> GetFallbackRemotesForUnreachableOwnersAsync(
        string targetShardId,
        string localReplicaId,
        bool allowAllActiveRemotes,
        Func<string, ValueTask<List<string>>> getAllRemotesAsync)
    {
        if (allowAllActiveRemotes)
        {
            return await getAllRemotesAsync(targetShardId).ConfigureAwait(false);
        }

        List<string>? advertisingRemotes = null;
        var trackedPeers = clusterStateTracker.GetTrackedPeerStates();
        for (var i = 0; i < trackedPeers.Count; i++)
        {
            var trackedPeer = trackedPeers[i];
            if (string.Equals(trackedPeer.ReplicaId, localReplicaId, StringComparison.Ordinal) ||
                string.IsNullOrWhiteSpace(trackedPeer.ActiveNetworkPeerId) ||
                !trackedPeer.State.ContainsKey(targetShardId))
            {
                continue;
            }

            advertisingRemotes ??= new List<string>();
            advertisingRemotes.Add(trackedPeer.ReplicaId);
        }

        return (IList<string>?)advertisingRemotes ?? Array.Empty<string>();
    }

    private async Task<List<MapReduceLocalCandidateDto<TState>>> ResolveCandidateDocumentsAsync<TState>(
        ICrdtDocumentOrchestrator orchestrator,
        string documentTypeAlias,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken)
        where TState : class, new()
    {
        var registry = orchestrator.Registry
            ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var registryData = registry.ReadData();
        var registryMap = registryData.Documents;
        var concreteOrchestrator = orchestrator as CrdtDocumentOrchestrator;

        var initialCapacity = scope.TargetDocumentIds is { Count: > 0 }
            ? scope.TargetDocumentIds.Count
            : registryMap.Count;
        var candidates = new List<MapReduceLocalCandidateDto<TState>>(initialCapacity);
        var seenDocIds = new HashSet<string>(initialCapacity, StringComparer.Ordinal);
        HashSet<string>? targetShardSet = null;

        if (scope.TargetShardIds is { Count: > 0 })
        {
            targetShardSet = new HashSet<string>(scope.TargetShardIds, StringComparer.Ordinal);
        }

        if (scope.TargetDocumentIds is { Count: > 0 })
        {
            for (var i = 0; i < scope.TargetDocumentIds.Count; i++)
            {
                var docId = scope.TargetDocumentIds[i];
                if (string.IsNullOrWhiteSpace(docId))
                {
                    continue;
                }

                docId = stringPool.GetOrAdd(docId);
                if (!seenDocIds.Add(docId))
                {
                    continue;
                }

                var compositeKey = CrdtRegistryEntry.GetRegistryKey(documentTypeAlias, docId);
                if ((registryMap.TryGetValue(compositeKey, out var entry) || registryMap.TryGetValue(docId, out entry)) &&
                    entry is { IsDeleted: true })
                {
                    continue;
                }

                var liveDoc = concreteOrchestrator is not null
                    ? concreteOrchestrator.TryGetLocalDocumentFast<TState>(docId, documentTypeAlias)
                    : orchestrator.TryGetLocalDocument<TState>(docId);

                var shardId = liveDoc is not null
                    ? liveDoc.ShardId
                    : await orchestrator.TryGetShardIdAsync(docId, documentTypeAlias, cancellationToken).ConfigureAwait(false)
                      ?? stringPool.GetOrAdd(shardIdProvider.GetShardId<TState>(docId) ?? docId);

                if (targetShardSet is null || targetShardSet.Contains(shardId))
                {
                    candidates.Add(new MapReduceLocalCandidateDto<TState>(docId, shardId, liveDoc));
                }
            }

            return candidates;
        }

        var resolvedShardCatalogIndex = concreteOrchestrator?.ShardCatalogIndex ?? shardCatalogIndex;
        if (targetShardSet is not null && resolvedShardCatalogIndex is not null)
        {
            await resolvedShardCatalogIndex.EnsureSynchronizedAsync(orchestrator, cancellationToken).ConfigureAwait(false);
            foreach (var targetShardId in targetShardSet)
            {
                foreach (var indexedKey in resolvedShardCatalogIndex.GetDocumentKeysForShard(targetShardId))
                {
                    CompositeDocumentKey.Split(indexedKey, out var parsedAlias, out var parsedDocId);
                    if ((registryMap.TryGetValue(indexedKey, out var regEntry) || registryMap.TryGetValue(parsedDocId, out regEntry)) &&
                        regEntry is { IsDeleted: true })
                    {
                        continue;
                    }

                    var resolvedAlias = regEntry?.TypeAlias ?? parsedAlias;
                    if (!string.Equals(resolvedAlias, documentTypeAlias, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    var docId = regEntry?.DocumentId ?? parsedDocId;
                    if (string.IsNullOrWhiteSpace(docId) || !seenDocIds.Add(docId))
                    {
                        continue;
                    }

                    var liveDoc = concreteOrchestrator is not null
                        ? concreteOrchestrator.TryGetLocalDocumentFast<TState>(docId, documentTypeAlias)
                        : orchestrator.TryGetLocalDocument<TState>(docId);

                    candidates.Add(new MapReduceLocalCandidateDto<TState>(docId, targetShardId, liveDoc));
                }
            }

            return candidates;
        }

        foreach (var kvp in registryMap)
        {
            var entry = kvp.Value;
            if (entry.IsDeleted || !string.Equals(entry.TypeAlias, documentTypeAlias, StringComparison.Ordinal))
            {
                continue;
            }

            if (!seenDocIds.Add(entry.DocumentId))
            {
                continue;
            }

            var liveDoc = concreteOrchestrator is not null
                ? concreteOrchestrator.TryGetLocalDocumentFast<TState>(entry.DocumentId, documentTypeAlias)
                : orchestrator.TryGetLocalDocument<TState>(entry.DocumentId);

            var shardId = liveDoc is not null
                ? liveDoc.ShardId
                : await orchestrator.TryGetShardIdAsync(entry.DocumentId, documentTypeAlias, cancellationToken).ConfigureAwait(false)
                  ?? stringPool.GetOrAdd(shardIdProvider.GetShardId<TState>(entry.DocumentId) ?? entry.DocumentId);

            if (targetShardSet is null || targetShardSet.Contains(shardId))
            {
                candidates.Add(new MapReduceLocalCandidateDto<TState>(entry.DocumentId, shardId, liveDoc));
            }
        }

        foreach (var activeDoc in orchestrator.EnumerateActiveDocuments(includeRegistry: false))
        {
            if (!string.Equals(activeDoc.TypeAlias, documentTypeAlias, StringComparison.Ordinal))
            {
                continue;
            }

            if (!seenDocIds.Add(activeDoc.DocumentId))
            {
                continue;
            }

            if (targetShardSet is null || targetShardSet.Contains(activeDoc.ShardId))
            {
                candidates.Add(new MapReduceLocalCandidateDto<TState>(
                    activeDoc.DocumentId,
                    activeDoc.ShardId,
                    activeDoc as IDistributedCrdtDocument<TState>));
            }
        }

        return candidates;
    }
}