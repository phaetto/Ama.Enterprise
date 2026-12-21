namespace Ama.Enterprise.CRDT.Distributed.Services.Sharding;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// Applies cluster replica evictions across active CRDT documents and re-bootstraps the local replica identity if tombstoned.
/// </summary>
public sealed class CrdtEvictionService : ICrdtEvictionService, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly ILogger<CrdtEvictionService> logger;

    private readonly Meter meter;
    private readonly Counter<long> replicasEvictedCounter;
    private readonly Counter<long> identitiesRebootedCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtEvictionService"/> class.
    /// </summary>
    /// <param name="serviceProvider">The scoped service provider.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="meterFactory">The optional meter factory for metrics.</param>
    public CrdtEvictionService(
        IServiceProvider serviceProvider,
        ILogger<CrdtEvictionService> logger,
        IMeterFactory? meterFactory = null)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.CrdtEvictionService") ?? new Meter("Ama.Enterprise.CRDT.Distributed.CrdtEvictionService");
        this.replicasEvictedCounter = this.meter.CreateCounter<long>("crdt.eviction.replicas_evicted", "replicas", "Total replica evictions applied across active documents");
        this.identitiesRebootedCounter = this.meter.CreateCounter<long>("crdt.eviction.identities_rebooted", "reboots", "Total local replica identities re-bootstrapped after cluster tombstoning");
    }

    /// <inheritdoc />
    public Task EvictPeersAsync(IReadOnlyList<string> replicaIds, CancellationToken cancellationToken = default)
    {
        return EvictPeersAsync(replicaIds, IntentDeliveryMode.Acknowledged, cancellationToken);
    }

    /// <inheritdoc />
    public async Task EvictPeersAsync(IReadOnlyList<string> replicaIds, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default)
    {
        if (replicaIds == null || replicaIds.Count == 0) return;

        var orchestrator = serviceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
        var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
        var evictedDocCount = 0;

        foreach (var document in orchestrator.EnumerateActiveDocuments())
        {
            evictedDocCount++;
            foreach (var replicaId in replicaIds)
            {
                await document.EvictReplicaAsync(replicaId, deliveryMode, cancellationToken).ConfigureAwait(false);
            }
        }

        versionVectorManager.EvictReplicas(replicaIds);

        replicasEvictedCounter.Add(replicaIds.Count, new KeyValuePair<string, object?>("replica_id", replicaContext.ReplicaId));
        logger.LogInformation("[{LocalReplicaId}] Applied eviction across {DocCount} documents for {ReplicaCount} replicas.", replicaContext.ReplicaId, evictedDocCount, replicaIds.Count);
    }

    /// <inheritdoc />
    public async Task RebootLocalIdentityAsync(CancellationToken cancellationToken = default)
    {
        var replicaContext = serviceProvider.GetRequiredService<ReplicaContext>();
        var versionVectorManager = serviceProvider.GetRequiredService<IShardVersionVectorManager>();
        var orchestrator = serviceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        logger.LogCritical("CRITICAL: This replica ({ReplicaId}) has been tombstoned by the cluster. Rebootstrapping local replica identity to prevent split-brain amnesia.", replicaContext.ReplicaId);

        var currentId = replicaContext.ReplicaId ?? string.Empty;
        var lastUnderscore = currentId.LastIndexOf('_');

        var prefix = (lastUnderscore >= 0 && currentId.Length - lastUnderscore - 1 == 32)
            ? currentId[..lastUnderscore]
            : currentId;

        replicaContext.ReplicaId = string.IsNullOrEmpty(prefix)
            ? Guid.NewGuid().ToString("N")
            : $"{prefix}_{Guid.NewGuid():N}";

        logger.LogCritical("CRITICAL: This replica has rebootstrapped with new identity: {ReplicaId}", replicaContext.ReplicaId);

        versionVectorManager.Clear();

        foreach (var document in orchestrator.EnumerateActiveDocuments())
        {
            versionVectorManager.EnsureShardRegistered(document.ShardId);
        }

        await orchestrator.DispatchAntiEntropyStateAsync(cancellationToken).ConfigureAwait(false);

        identitiesRebootedCounter.Add(1, new KeyValuePair<string, object?>("replica_id", replicaContext.ReplicaId));
        logger.LogInformation("Completed local replica identity rebootstrap.");
    }

    public void Dispose()
    {
        meter.Dispose();
    }
}