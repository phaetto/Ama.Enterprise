namespace Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Hosted service responsible for initializing distributed CRDT replica scopes on application startup.
/// </summary>
public sealed class CrdtInitializationService : IHostedService, IDisposable
{
    private readonly DistributedCrdtScopeManager scopeManager;
    private readonly ILogger<CrdtInitializationService> logger;
    private readonly IHostApplicationLifetime? hostApplicationLifetime;

    private readonly Meter meter;
    private readonly Counter<long> replayedOperationsCounter;
    private readonly Counter<long> globalDvvRestoredCounter;

    public CrdtInitializationService(
        DistributedCrdtScopeManager scopeManager,
        ILogger<CrdtInitializationService> logger,
        IMeterFactory? meterFactory = null,
        IHostApplicationLifetime? hostApplicationLifetime = null)
    {
        this.scopeManager = scopeManager ?? throw new ArgumentNullException(nameof(scopeManager));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.hostApplicationLifetime = hostApplicationLifetime;

        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.CrdtInitializationService") ?? new Meter("Ama.Enterprise.CRDT.Distributed.CrdtInitializationService");
        this.replayedOperationsCounter = this.meter.CreateCounter<long>("crdt.initialization.replayed_operations", "operations", "Total journaled operations actively replayed restoring states");
        this.globalDvvRestoredCounter = this.meter.CreateCounter<long>("crdt.initialization.global_dvv_restored", "events", "Total overarching cluster global bounds restored natively");
    }

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        logger.LogInformation("Initializing distributed CRDT global state and dynamically orchestrated documents...");

        var scopes = scopeManager.GetActiveScopes();
        var shouldCompactHeap = false;
        foreach (var scope in scopes)
        {
            var options = scope.ServiceProvider.GetRequiredService<IOptions<DistributedCrdtOptions>>().Value;
            var maxRetries = Math.Max(1, options.InitializationMaxRetries);
            var retryDelayMs = Math.Max(0, options.InitializationRetryDelayMilliseconds);
            Exception? lastException = null;

            for (int attempt = 1; attempt <= maxRetries; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                try
                {
                    var hadHydrationOrReplayWork = await InitializeScopeAsync(scope, options, cancellationToken).ConfigureAwait(false);
                    shouldCompactHeap |= hadHydrationOrReplayWork;
                    lastException = null;
                    break;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    lastException = ex;
                    if (attempt < maxRetries)
                    {
                        logger.LogWarning(
                            ex,
                            "Attempt {Attempt} of {MaxRetries} failed while initializing distributed CRDT documents for replica {ReplicaId}. Retrying...",
                            attempt,
                            maxRetries,
                            scope.ReplicaId);

                        if (retryDelayMs > 0)
                        {
                            await Task.Delay(TimeSpan.FromMilliseconds(retryDelayMs * attempt), cancellationToken).ConfigureAwait(false);
                        }
                    }
                }
            }

            if (lastException != null)
            {
                logger.LogCritical(
                    lastException,
                    "Failed to initialize distributed CRDT documents for replica {ReplicaId} after {MaxRetries} attempts. Terminating application startup.",
                    scope.ReplicaId,
                    maxRetries);

                hostApplicationLifetime?.StopApplication();
                throw new InvalidOperationException(
                    $"Failed to initialize distributed CRDT documents for replica '{scope.ReplicaId}' after {maxRetries} attempts.",
                    lastException);
            }
        }

        if (shouldCompactHeap)
        {
            // Reclaim temporary deserialization buffers, unpacked document states, and WAL replay allocations
            // before the node begins processing live P2P network traffic.
            System.Runtime.GCSettings.LargeObjectHeapCompactionMode = System.Runtime.GCLargeObjectHeapCompactionMode.CompactOnce;
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        }
        
        logger.LogInformation("Distributed CRDT replica matrices initialized.");
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    public void Dispose()
    {
        meter.Dispose();
    }

    private async Task<bool> InitializeScopeAsync(
        IDistributedCrdtScope scope,
        DistributedCrdtOptions options,
        CancellationToken cancellationToken)
    {
        var globalStorage = scope.Storage;
        var replicaContext = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
        var versionVectorManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var tombstoneCooldown = TimeSpan.FromSeconds(options.PeerTombstoneCooldownSeconds);
        var hadPersistedStateOrReplay = false;

        // 0. Recover any uncommitted local disk WAL segments into the primary storage before loading checkpoints or replaying journals
        if (globalStorage is BufferedDistributedCrdtStorageDecorator bufferedDecorator)
        {
            await bufferedDecorator.WriteAheadBuffer.RecoverAsync(bufferedDecorator.InnerStorage, cancellationToken).ConfigureAwait(false);
        }

        var seedStorage = globalStorage.SeedStorage;
        var hydratedFromSeed = false;

        // 1. Initialize the global Dotted Version Vector from persistent storage (falling back to read-only seed storage if primary is empty)
        var savedMap = await globalStorage.LoadShardVersionVectorMapAsync(replicaContext.ReplicaId, cancellationToken).ConfigureAwait(false);
        if (savedMap == null && seedStorage != null)
        {
            savedMap = await seedStorage.LoadShardVersionVectorMapAsync(replicaContext.ReplicaId, cancellationToken).ConfigureAwait(false);
            if (savedMap != null)
            {
                hydratedFromSeed = true;
                logger.LogInformation("Hydrated CRDT global Dotted Version Vector for replica {ReplicaId} from read-only seed storage.", replicaContext.ReplicaId);
            }
        }

        if (savedMap != null)
        {
            hadPersistedStateOrReplay = true;
            versionVectorManager.RestoreFullState(savedMap);
            
            globalDvvRestoredCounter.Add(1, new KeyValuePair<string, object?>("replica_id", replicaContext.ReplicaId));
            logger.LogInformation("Re-initialized in-place CRDT global Dotted Version Vector for replica {ReplicaId}.", replicaContext.ReplicaId);
        }

        // 2. Load preserved cluster tracking state and prune expired tombstones (falling back to read-only seed storage if primary is empty)
        var savedClusterState = await globalStorage.LoadClusterStateAsync(replicaContext.ReplicaId, cancellationToken).ConfigureAwait(false);
        if (savedClusterState == null && seedStorage != null)
        {
            savedClusterState = await seedStorage.LoadClusterStateAsync(replicaContext.ReplicaId, cancellationToken).ConfigureAwait(false);
            if (savedClusterState != null)
            {
                hydratedFromSeed = true;
                logger.LogInformation("Hydrated cluster tracking state matrix for replica {ReplicaId} from read-only seed storage.", replicaContext.ReplicaId);
            }
        }

        if (savedClusterState != null)
        {
            hadPersistedStateOrReplay = true;
            scope.ClusterTracker.InitializeState(savedClusterState, tombstoneCooldown);
            logger.LogInformation("Re-initialized in-place cluster tracking state matrix for replica {ReplicaId}.", replicaContext.ReplicaId);
        }

        var primaryRegistryHadEntriesBeforeReplay = false;
        if (seedStorage != null)
        {
            var primaryRegistryDoc = await globalStorage.LoadDocumentAsync<CrdtRegistryState>(
                Constants.SystemRegistryDocumentId,
                Constants.SystemRegistryDocumentId,
                cancellationToken).ConfigureAwait(false);
            primaryRegistryHadEntriesBeforeReplay = primaryRegistryDoc?.Data?.Documents is { Count: > 0 };
        }

        // 3. Initialize orchestrator and internal registry (documents automatically fall back to globalStorage.SeedStorage when primary storage misses)
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(cancellationToken).ConfigureAwait(false);

        if (orchestrator.ActiveDocumentCount > 1)
        {
            hadPersistedStateOrReplay = true;
        }

        if (seedStorage != null && !primaryRegistryHadEntriesBeforeReplay && orchestrator.Registry.ReadData().Documents.Count > 0)
        {
            hydratedFromSeed = true;
            hadPersistedStateOrReplay = true;
        }

        // 4. Replay uncheckpointed WAL operations from primary storage, or fall back to seed storage journal if primary storage was empty
        var operationsByDocAndShard = new Dictionary<DocumentShardKey, List<CrdtOperation>>();
        var operationsByDocOnly = new Dictionary<string, List<CrdtOperation>>(StringComparer.Ordinal);
        var seenOperationIds = new HashSet<Guid>();
        var replayedFromSeedJournal = false;

        await CollectJournalOperationsAsync(globalStorage, operationsByDocAndShard, operationsByDocOnly, seenOperationIds, cancellationToken).ConfigureAwait(false);

        if (seedStorage != null && (hydratedFromSeed || operationsByDocAndShard.Count == 0))
        {
            var beforeCount = seenOperationIds.Count;
            await CollectJournalOperationsAsync(seedStorage, operationsByDocAndShard, operationsByDocOnly, seenOperationIds, cancellationToken).ConfigureAwait(false);
            if (seenOperationIds.Count > beforeCount)
            {
                hydratedFromSeed = true;
                replayedFromSeedJournal = true;
                logger.LogInformation("Collected {Count} journaled operations from read-only seed storage for replica {ReplicaId}.", seenOperationIds.Count - beforeCount, replicaContext.ReplicaId);
            }
        }

        if (operationsByDocAndShard.Count > 0)
        {
            hadPersistedStateOrReplay = true;
            var totalReplayed = operationsByDocAndShard.Values.Sum(l => l.Count);
            replayedOperationsCounter.Add(totalReplayed, new KeyValuePair<string, object?>("replica_id", replicaContext.ReplicaId));
            logger.LogInformation("Replaying {Count} journaled operations for replica {ReplicaId}.", totalReplayed, replicaContext.ReplicaId);
            
            var registryOps = GetMatchingOperations(operationsByDocAndShard, operationsByDocOnly, orchestrator.Registry);
            if (registryOps.Count > 0)
            {
                await orchestrator.Registry.ApplyJournaledPatchAsync(new CrdtPatch(registryOps), cancellationToken).ConfigureAwait(false);
                await orchestrator.ReevaluateTopologyAsync(cancellationToken).ConfigureAwait(false);
            }

            foreach (var document in orchestrator.EnumerateActiveDocuments(includeRegistry: false))
            {
                if (document.DocumentId != orchestrator.Registry.DocumentId)
                {
                    var docOps = GetMatchingOperations(operationsByDocAndShard, operationsByDocOnly, document);
                    if (docOps.Count > 0)
                    {
                        await document.ApplyJournaledPatchAsync(new CrdtPatch(docOps), cancellationToken).ConfigureAwait(false);
                    }
                }
            }
        }

        // 5. Prune any stale non-active shard DVVs left over in storage from a previous IShardIdProvider implementation
        if (orchestrator.ActiveDocumentCount > 1)
        {
            PruneStaleShardVersionVectors(orchestrator, versionVectorManager);
        }

        // 6. Streamline persistence of hydrated seed state into primary storage so subsequent restarts load directly from the local primary DB
        if (hydratedFromSeed)
        {
            hadPersistedStateOrReplay = true;
            await PersistHydratedSeedStateToPrimaryStorageAsync(
                scope,
                globalStorage,
                orchestrator,
                versionVectorManager,
                replicaContext.ReplicaId,
                replayedFromSeedJournal,
                cancellationToken).ConfigureAwait(false);
        }

        return hadPersistedStateOrReplay;
    }

    private static async Task CollectJournalOperationsAsync(
        IDistributedCrdtReadOnlyStorage sourceStorage,
        Dictionary<DocumentShardKey, List<CrdtOperation>> operationsByDocAndShard,
        Dictionary<string, List<CrdtOperation>> operationsByDocOnly,
        HashSet<Guid> seenOperationIds,
        CancellationToken cancellationToken)
    {
        await foreach (var jOp in sourceStorage.GetAllJournaledOperationsAsync(cancellationToken).ConfigureAwait(false))
        {
            if (jOp.Operation.Id != Guid.Empty && !seenOperationIds.Add(jOp.Operation.Id))
            {
                continue;
            }

            var docIdStr = jOp.DocumentId?.ToString() ?? string.Empty;
            var shardIdStr = jOp.Operation.ShardId ?? string.Empty;
            var key = new DocumentShardKey(docIdStr, shardIdStr);
            if (!operationsByDocAndShard.TryGetValue(key, out var opList))
            {
                opList = new List<CrdtOperation>();
                operationsByDocAndShard[key] = opList;
            }
            opList.Add(jOp.Operation);

            if (!string.IsNullOrEmpty(docIdStr))
            {
                if (!operationsByDocOnly.TryGetValue(docIdStr, out var docOnlyList))
                {
                    docOnlyList = new List<CrdtOperation>();
                    operationsByDocOnly[docIdStr] = docOnlyList;
                }
                docOnlyList.Add(jOp.Operation);
            }
        }
    }

    private async Task PersistHydratedSeedStateToPrimaryStorageAsync(
        IDistributedCrdtScope scope,
        IDistributedCrdtStorage primaryStorage,
        ICrdtDocumentOrchestrator orchestrator,
        IShardVersionVectorManager versionVectorManager,
        string replicaId,
        bool replayedFromSeedJournal,
        CancellationToken cancellationToken)
    {
        if (replayedFromSeedJournal)
        {
            // When uncheckpointed journal operations were replayed from seed storage, force a checkpoint of all active documents
            // so the primary database contains complete checkpoints even if the seed database had no prior document snapshots.
            foreach (var doc in orchestrator.EnumerateActiveDocuments())
            {
                doc.RestoreDirtyAfterFailedCheckpoint();
            }
        }

        var currentDvvSnapshot = versionVectorManager.GetFullSnapshot();

        await CrdtCheckpointService.CheckpointActiveDocumentsInBatchesAsync(
            primaryStorage,
            orchestrator,
            cancellationToken,
            currentDvvSnapshot).ConfigureAwait(false);

        if (currentDvvSnapshot.Count > 0)
        {
            await primaryStorage.SaveShardVersionVectorMapAsync(replicaId, currentDvvSnapshot, cancellationToken).ConfigureAwait(false);
        }

        var clusterStateSnapshot = scope.ClusterTracker.ExportState();
        if (clusterStateSnapshot.PeerStates.Count > 0 || clusterStateSnapshot.TombstonedReplicas.Count > 0)
        {
            await primaryStorage.SaveClusterStateAsync(replicaId, clusterStateSnapshot, cancellationToken).ConfigureAwait(false);
        }

        logger.LogInformation(
            "Streamlined seed storage hydration for replica {ReplicaId}: persisted {DocumentCount} document checkpoint(s) and metadata into primary storage.",
            replicaId,
            orchestrator.ActiveDocumentCount);
    }

    private static void PruneStaleShardVersionVectors(
        ICrdtDocumentOrchestrator orchestrator,
        IShardVersionVectorManager versionVectorManager)
    {
        var activeShardIds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var doc in orchestrator.EnumerateActiveDocuments())
        {
            if (!string.IsNullOrWhiteSpace(doc.ShardId))
            {
                activeShardIds.Add(doc.ShardId);
            }
        }

        foreach (var trackedShardId in versionVectorManager.GetShardIds())
        {
            if (!activeShardIds.Contains(trackedShardId))
            {
                versionVectorManager.RemoveShard(trackedShardId);
            }
        }
    }

    private static List<CrdtOperation> GetMatchingOperations(
        Dictionary<DocumentShardKey, List<CrdtOperation>> operationsByDocAndShard,
        Dictionary<string, List<CrdtOperation>> operationsByDocOnly,
        IDistributedCrdtDocument document)
    {
        var compositeKey = CrdtRegistryEntry.GetRegistryKey(document.TypeAlias, document.DocumentId);

        if (operationsByDocAndShard.TryGetValue(new DocumentShardKey(compositeKey, document.ShardId), out var exactCompositeOps))
        {
            return exactCompositeOps;
        }

        if (operationsByDocAndShard.TryGetValue(new DocumentShardKey(document.DocumentId, document.ShardId), out var exactShardOps))
        {
            return exactShardOps;
        }

        if (operationsByDocAndShard.TryGetValue(new DocumentShardKey(compositeKey, string.Empty), out var fallbackCompositeOps))
        {
            return fallbackCompositeOps;
        }

        if (operationsByDocAndShard.TryGetValue(new DocumentShardKey(document.DocumentId, string.Empty), out var fallbackDocOps))
        {
            return fallbackDocOps;
        }

        // Fallback when IShardIdProvider implementation changed across deployments and operations were journaled under an older ShardId
        if (operationsByDocOnly.TryGetValue(compositeKey, out var migratedCompositeOps))
        {
            return NormalizeOperationsToCurrentShard(migratedCompositeOps, document.ShardId);
        }

        if (operationsByDocOnly.TryGetValue(document.DocumentId, out var migratedDocOps))
        {
            return NormalizeOperationsToCurrentShard(migratedDocOps, document.ShardId);
        }

        return [];
    }

    private static List<CrdtOperation> NormalizeOperationsToCurrentShard(List<CrdtOperation> operations, string currentShardId)
    {
        var normalized = new List<CrdtOperation>(operations.Count);
        for (int i = 0; i < operations.Count; i++)
        {
            var op = operations[i];
            normalized.Add(string.Equals(op.ShardId, currentShardId, StringComparison.Ordinal)
                ? op
                : op with { ShardId = currentShardId });
        }

        return normalized;
    }

    private readonly record struct DocumentShardKey(string DocKey, string ShardId) : IEquatable<DocumentShardKey>
    {
        public bool Equals(DocumentShardKey other)
        {
            return string.Equals(DocKey, other.DocKey, StringComparison.Ordinal) &&
                   string.Equals(ShardId, other.ShardId, StringComparison.Ordinal);
        }

        public override int GetHashCode()
        {
            return HashCode.Combine(
                StringComparer.Ordinal.GetHashCode(DocKey ?? string.Empty),
                StringComparer.Ordinal.GetHashCode(ShardId ?? string.Empty));
        }
    }
}