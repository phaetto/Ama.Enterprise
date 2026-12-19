namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default scoped implementation of <see cref="ICrdtJournalTrimService"/> unifying topology-aware,
/// shard-ring-aware Global Minimum Version Vector (GMVV) calculation and journal trimming across
/// background maintenance and reactive threshold-driven journal trimming.
/// </summary>
public sealed class CrdtJournalTrimService : ICrdtJournalTrimService
{
    private readonly IDistributedCrdtStorage storage;
    private readonly IClusterStateTracker clusterTracker;
    private readonly IScopeTopologyProvider topologyProvider;
    private readonly IShardDistributionManager distributionManager;
    private readonly IVersionVectorSyncService syncService;
    private readonly CrdtTrimCoordinator trimCoordinator;
    private readonly ReplicaContext replicaContext;
    private readonly CrdtScopeContext? scopeContext;
    private readonly IOptions<DistributedCrdtOptions> options;
    private readonly ILogger<CrdtJournalTrimService> logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtJournalTrimService"/> class.
    /// </summary>
    /// <param name="storage">The scoped distributed CRDT storage.</param>
    /// <param name="clusterTracker">The scoped cluster state tracker.</param>
    /// <param name="topologyProvider">The scoped topology authorization provider.</param>
    /// <param name="distributionManager">The scoped shard distribution manager.</param>
    /// <param name="syncService">The version vector synchronization service.</param>
    /// <param name="trimCoordinator">The per-host trim lock coordinator.</param>
    /// <param name="replicaContext">The local replica context.</param>
    /// <param name="options">The distributed CRDT configuration options.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="scopeContext">The optional logical scope context.</param>
    public CrdtJournalTrimService(
        IDistributedCrdtStorage storage,
        IClusterStateTracker clusterTracker,
        IScopeTopologyProvider topologyProvider,
        IShardDistributionManager distributionManager,
        IVersionVectorSyncService syncService,
        CrdtTrimCoordinator trimCoordinator,
        ReplicaContext replicaContext,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtJournalTrimService> logger,
        CrdtScopeContext? scopeContext = null)
    {
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.clusterTracker = clusterTracker ?? throw new ArgumentNullException(nameof(clusterTracker));
        this.topologyProvider = topologyProvider ?? throw new ArgumentNullException(nameof(topologyProvider));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.syncService = syncService ?? throw new ArgumentNullException(nameof(syncService));
        this.trimCoordinator = trimCoordinator ?? throw new ArgumentNullException(nameof(trimCoordinator));
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.options = options ?? throw new ArgumentNullException(nameof(options));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.scopeContext = scopeContext;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<TrackedClusterPeerStateDto>> GetEligibleGmvvPeersAsync(CancellationToken cancellationToken = default)
    {
        var trackedPeerStates = this.clusterTracker.GetTrackedPeerStates();
        if (trackedPeerStates.Count == 0)
        {
            return Array.Empty<TrackedClusterPeerStateDto>();
        }

        var logicalScopeId = !string.IsNullOrWhiteSpace(this.scopeContext?.ScopeId)
            ? this.scopeContext.ScopeId
            : this.replicaContext.ReplicaId;

        var eligiblePeers = new List<TrackedClusterPeerStateDto>(trackedPeerStates.Count);
        for (int p = 0; p < trackedPeerStates.Count; p++)
        {
            var trackedPeer = trackedPeerStates[p];
            if (!string.IsNullOrWhiteSpace(trackedPeer.ActiveNetworkPeerId))
            {
                var isExpected = await this.topologyProvider.CanReplicateScopeToPeerAsync(
                    new ScopeAccessContext(logicalScopeId, trackedPeer.ActiveNetworkPeerId, null, "GMVV"),
                    cancellationToken).ConfigureAwait(false);

                if (!isExpected)
                {
                    continue;
                }
            }

            eligiblePeers.Add(trackedPeer);
        }

        return eligiblePeers;
    }

    /// <inheritdoc />
    public async Task<ShardGmvvEvaluationDto> CalculateShardGmvvAsync(
        string shardId,
        DottedVersionVector localShardDvv,
        string? registryShardId,
        IReadOnlyList<TrackedClusterPeerStateDto> eligiblePeers,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardId);
        ArgumentNullException.ThrowIfNull(localShardDvv);
        ArgumentNullException.ThrowIfNull(eligiblePeers);

        if (eligiblePeers.Count == 0)
        {
            return ShardGmvvEvaluationDto.NoEligiblePeers;
        }

        var validClusterStates = new List<DottedVersionVector>(eligiblePeers.Count + 1) { localShardDvv };
        var isRegistryShard = !string.IsNullOrWhiteSpace(registryShardId) &&
            string.Equals(shardId, registryShardId, StringComparison.Ordinal);

        IReadOnlyList<string>? shardTargetReplicas = null;
        if (this.options.Value.EnableSharding && !isRegistryShard)
        {
            shardTargetReplicas = await this.distributionManager.GetTargetNodesForShardAsync(shardId, cancellationToken).ConfigureAwait(false);
        }

        for (int p = 0; p < eligiblePeers.Count; p++)
        {
            var peer = eligiblePeers[p];

            // In sharded clusters, only replicas assigned to this shard (or temporarily offline replicas
            // that actually hold state for this shard) participate in this shard's GMVV calculation.
            if (shardTargetReplicas != null &&
                !ContainsReplica(shardTargetReplicas, peer.ReplicaId) &&
                (!string.IsNullOrWhiteSpace(peer.ActiveNetworkPeerId) || !peer.State.ContainsKey(shardId)))
            {
                continue;
            }

            validClusterStates.Add(peer.State.TryGetValue(shardId, out var peerDvv) ? peerDvv : new DottedVersionVector());
        }

        if (validClusterStates.Count <= 1)
        {
            return ShardGmvvEvaluationDto.NoEligiblePeers;
        }

        var gmvv = this.syncService.CalculateGlobalMinimumVersionVector(validClusterStates);
        return new ShardGmvvEvaluationDto(hasEligiblePeers: true, gmvv);
    }

    /// <inheritdoc />
    public async Task<CrdtJournalTrimResultDto> TrimForMaintenanceAsync(
        ShardVersionVectorMap localShardStates,
        string? registryShardId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(localShardStates);

        if (localShardStates.Count == 0)
        {
            return new CrdtJournalTrimResultDto(0, 0);
        }

        var currentOptions = this.options.Value;
        var softThreshold = currentOptions.JournalSoftTrimThreshold;
        var hardThreshold = currentOptions.JournalHardTrimThreshold;
        var replicaId = this.replicaContext.ReplicaId;

        var eligiblePeers = await this.GetEligibleGmvvPeersAsync(cancellationToken).ConfigureAwait(false);

        long totalScopeJournalCount = 0;
        Dictionary<string, long>? shardJournalCounts = null;

        if (softThreshold > 0 || hardThreshold > 0)
        {
            shardJournalCounts = new Dictionary<string, long>(localShardStates.Count, StringComparer.Ordinal);
            foreach (var shardKvp in localShardStates)
            {
                var count = await this.storage.GetJournalCountAsync(shardKvp.Key, cancellationToken).ConfigureAwait(false);
                shardJournalCounts[shardKvp.Key] = count;
                totalScopeJournalCount += count;
            }
        }

        var scopeThresholdExceeded = (softThreshold > 0 && totalScopeJournalCount >= softThreshold) ||
                                     (hardThreshold > 0 && totalScopeJournalCount >= hardThreshold);

        var trimmedShardCount = 0;
        var aggressiveTrimShardCount = 0;

        foreach (var shardKvp in localShardStates)
        {
            var shardId = shardKvp.Key;
            var shardDvv = shardKvp.Value;
            long journalCount = 0;
            shardJournalCounts?.TryGetValue(shardId, out journalCount);

            var trimThresholdExceeded = (softThreshold > 0 && journalCount >= softThreshold) ||
                                        (hardThreshold > 0 && journalCount >= hardThreshold) ||
                                        (scopeThresholdExceeded && journalCount > 0);

            if (trimThresholdExceeded)
            {
                // Force a journal trim up to the local logical bounds, intentionally offloading lagging peers to fallback snapshots.
                if (shardDvv.Versions.Count > 0)
                {
                    await this.trimCoordinator.WaitAsync(cancellationToken).ConfigureAwait(false);
                    try
                    {
                        await this.storage.TrimAsync(shardId, shardDvv.Versions.AsReadOnly(), cancellationToken).ConfigureAwait(false);
                        trimmedShardCount++;
                        aggressiveTrimShardCount++;

                        var exceededThreshold = (softThreshold > 0 && totalScopeJournalCount >= softThreshold) ? softThreshold : hardThreshold;
                        this.logger.LogWarning(
                            "[{ReplicaId}] Journal size (Shard: {Count}, Total: {TotalCount}) for shard '{ShardId}' exceeded threshold ({Threshold}). Forced an aggressive journal trim up to the local logical bounds.",
                            replicaId,
                            journalCount,
                            totalScopeJournalCount,
                            shardId,
                            exceededThreshold);
                    }
                    finally
                    {
                        this.trimCoordinator.Release();
                    }
                }
            }
            else
            {
                // Only trim via GMVV when at least one eligible peer participated; in an isolated 1-node cluster with zero known peers,
                // wait until peers connect or JournalSoftTrimThreshold / JournalHardTrimThreshold triggers so late joiners do not lose delta ops.
                var gmvvEvaluation = await this.CalculateShardGmvvAsync(
                    shardId,
                    shardDvv,
                    registryShardId,
                    eligiblePeers,
                    cancellationToken).ConfigureAwait(false);

                if (gmvvEvaluation.HasEligiblePeers && gmvvEvaluation.GlobalMinimumVersionVector.Count > 0)
                {
                    await this.trimCoordinator.WaitAsync(cancellationToken).ConfigureAwait(false);
                    try
                    {
                        await this.storage.TrimAsync(shardId, gmvvEvaluation.GlobalMinimumVersionVector, cancellationToken).ConfigureAwait(false);
                        trimmedShardCount++;
                        this.logger.LogTrace(
                            "[{ReplicaId}] Executed background journal trim for shard '{ShardId}' matching Global Minimum Version Vector bounds across expected topology peers.",
                            replicaId,
                            shardId);
                    }
                    finally
                    {
                        this.trimCoordinator.Release();
                    }
                }
            }
        }

        return new CrdtJournalTrimResultDto(trimmedShardCount, aggressiveTrimShardCount);
    }

    private static bool ContainsReplica(IReadOnlyList<string> replicas, string replicaId)
    {
        for (int i = 0; i < replicas.Count; i++)
        {
            if (string.Equals(replicas[i], replicaId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}