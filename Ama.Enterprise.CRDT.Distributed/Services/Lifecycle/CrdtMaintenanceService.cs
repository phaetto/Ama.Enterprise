namespace Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Runtime;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Background service responsible for systematically evaluating CRDT network state boundaries, evicting dead peers, and aggressively trimming unbounded multi-mesh journal backlogs based on GMVV.
/// </summary>
public sealed class CrdtMaintenanceService : BackgroundService
{
    private readonly DistributedCrdtScopeManager scopeManager;
    private readonly IOptions<DistributedCrdtOptions> options;
    private readonly ILogger<CrdtMaintenanceService> logger;

    private readonly Meter meter;
    private readonly Counter<long> maintenanceCyclesCounter;
    private readonly Counter<long> trimmedJournalsCounter;
    private readonly Counter<long> evictedPeersCounter;
    private readonly Counter<long> gcCollectionsCounter;

    private const long BytesPerMegabyte = 1024L * 1024L;

    public CrdtMaintenanceService(
        DistributedCrdtScopeManager scopeManager,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtMaintenanceService> logger,
        IMeterFactory? meterFactory = null,
        CrdtTrimCoordinator? trimCoordinator = null)
    {
        this.scopeManager = scopeManager ?? throw new ArgumentNullException(nameof(scopeManager));
        this.options = options ?? throw new ArgumentNullException(nameof(options));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _ = trimCoordinator;

        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.CrdtMaintenanceService") ?? new Meter("Ama.Enterprise.CRDT.Distributed.CrdtMaintenanceService");
        this.maintenanceCyclesCounter = this.meter.CreateCounter<long>("crdt.maintenance.cycles", "cycles", "Total background maintenance cycles executed");
        this.trimmedJournalsCounter = this.meter.CreateCounter<long>("crdt.maintenance.trimmed_journals", "trims", "Total journal trims executed based on local thresholds or GMVV bounds");
        this.evictedPeersCounter = this.meter.CreateCounter<long>("crdt.maintenance.evicted_peers", "peers", "Total dead peers actively tombstoned due to TTL");
        this.gcCollectionsCounter = this.meter.CreateCounter<long>("crdt.maintenance.gc_collections", "collections", "Total explicit garbage collections triggered during maintenance");
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var intervalSeconds = options.Value.MaintenanceIntervalSeconds;
        var delay = intervalSeconds > 0 ? TimeSpan.FromSeconds(intervalSeconds) : TimeSpan.FromSeconds(60);

        logger.LogInformation("CRDT background maintenance and trimming service started with an interval of {Seconds} seconds.", delay.TotalSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(delay, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            if (options.Value.DynamicScopeIdleTtlSeconds > 0)
            {
                try
                {
                    var idleTtl = TimeSpan.FromSeconds(options.Value.DynamicScopeIdleTtlSeconds);
                    var evictedScopes = await scopeManager.EvictIdleDynamicScopesAsync(idleTtl, stoppingToken).ConfigureAwait(false);
                    if (evictedScopes > 0)
                    {
                        logger.LogInformation(
                            "Evicted {Count} idle dynamic CRDT scope(s) exceeding idle TTL of {TtlSeconds} seconds.",
                            evictedScopes,
                            options.Value.DynamicScopeIdleTtlSeconds);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "An error occurred while evicting idle dynamic CRDT scopes.");
                }
            }

            var scopes = scopeManager.GetActiveScopes();

            foreach (var scope in scopes)
            {
                try
                {
                    var versionVectorManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
                    var journalTrimService = scope.ServiceProvider.GetRequiredService<ICrdtJournalTrimService>();

                    var tag = new KeyValuePair<string, object?>("replica_id", scope.ReplicaId);
                    maintenanceCyclesCounter.Add(1, tag);

                    if (options.Value.PeerEvictionTtlSeconds > 0)
                    {
                        var evictionTtl = TimeSpan.FromSeconds(options.Value.PeerEvictionTtlSeconds);
                        var tombstonedPeers = scope.ClusterTracker.GetAndTombstoneExpiredPeers(evictionTtl);

                        if (tombstonedPeers.Count > 0)
                        {
                            scope.ServiceProvider.GetService<IDemotedShardHandoffRegistry>()?.EvictReplicas(tombstonedPeers);
                            evictedPeersCounter.Add(tombstonedPeers.Count, tag);
                            logger.LogInformation("[{ReplicaId}] Tombstoned {Count} dead peers based on TTL threshold ({TtlSeconds}s) preventing network log bound halts.", scope.ReplicaId, tombstonedPeers.Count, options.Value.PeerEvictionTtlSeconds);
                        }
                    }

                    if (options.Value.PeerTombstoneCooldownSeconds > 0)
                    {
                        var cooldown = TimeSpan.FromSeconds(options.Value.PeerTombstoneCooldownSeconds);
                        scope.ClusterTracker.CleanupExpiredTombstones(cooldown);
                    }

                    var safelyPersistedMap = versionVectorManager.GetFullSnapshot();

                    var isMemoryStorage = scope.Storage.IsPureMemoryStorage();
                    if (!isMemoryStorage)
                    {
                        await EnsureActiveDocumentShardsCheckpointedAndPresentAsync(scope.Storage, scope.Orchestrator, safelyPersistedMap, stoppingToken).ConfigureAwait(false);
                        await scope.Storage.SaveShardVersionVectorMapAsync(scope.ReplicaId, safelyPersistedMap, stoppingToken).ConfigureAwait(false);
                    }
                    else if (scope.Orchestrator.Registry != null)
                    {
                        CrdtCheckpointService.MergeRegistryVersionVector(scope.Orchestrator.Registry, safelyPersistedMap);
                    }

                    var trimResult = await journalTrimService.TrimForMaintenanceAsync(
                        safelyPersistedMap,
                        scope.Orchestrator.Registry?.ShardId,
                        stoppingToken).ConfigureAwait(false);

                    if (trimResult.TrimmedShardCount > 0)
                    {
                        trimmedJournalsCounter.Add(trimResult.TrimmedShardCount, tag);
                    }
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "[{ReplicaId}] An error occurred during periodic CRDT journal trimming and maintenance. Cycle aborted.", scope.ReplicaId);
                }
            }

            EvaluateAndExecuteGarbageCollection();
        }
    }

    public override void Dispose()
    {
        meter.Dispose();
        base.Dispose();
    }

    private void EvaluateAndExecuteGarbageCollection()
    {
        try
        {
            var currentOptions = options.Value;

            var hardFragmentationPercent = currentOptions.MaintenanceHardGcFragmentationPercent;
            var softMode = currentOptions.MaintenanceSoftGcMode;
            var softFragmentationPercent = currentOptions.MaintenanceSoftGcFragmentationPercent;

            var isHardConfigured = hardFragmentationPercent > 0;
            var isSoftConfigured = softMode != CrdtMaintenanceGcMode.None;

            if (!isHardConfigured && !isSoftConfigured)
            {
                return;
            }

            var managedBytesBefore = GC.GetTotalMemory(forceFullCollection: false);
            var processBytesBefore = Environment.WorkingSet;
            var gcInfoBefore = GC.GetGCMemoryInfo();
            var fragmentationPercentBefore = CalculateFragmentationPercent(gcInfoBefore);

            var triggerHardGc = isHardConfigured && fragmentationPercentBefore >= hardFragmentationPercent;

            if (triggerHardGc)
            {
                ExecuteGcMode(
                    CrdtMaintenanceGcMode.AggressiveCompactingGen2,
                    currentOptions.MaintenanceCompactLohOnHardGc,
                    managedBytesBefore,
                    processBytesBefore,
                    fragmentationPercentBefore,
                    "hard_fragmentation_percent");
                return;
            }

            if (!isSoftConfigured)
            {
                return;
            }

            var hasSoftThreshold = softFragmentationPercent > 0;
            var triggerSoftGc = !hasSoftThreshold || fragmentationPercentBefore >= softFragmentationPercent;

            if (triggerSoftGc)
            {
                ExecuteGcMode(
                    softMode,
                    currentOptions.MaintenanceCompactLohOnHardGc,
                    managedBytesBefore,
                    processBytesBefore,
                    fragmentationPercentBefore,
                    hasSoftThreshold ? "soft_fragmentation_percent" : "every_cycle");
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "An error occurred while evaluating or executing maintenance garbage collection.");
        }
    }

    private void ExecuteGcMode(
        CrdtMaintenanceGcMode mode,
        bool compactLoh,
        long managedBytesBefore,
        long processBytesBefore,
        double fragmentationPercentBefore,
        string triggerReason)
    {
        switch (mode)
        {
            case CrdtMaintenanceGcMode.SoftOptimizedGen1:
                GC.Collect(1, GCCollectionMode.Optimized, blocking: false, compacting: false);
                break;

            case CrdtMaintenanceGcMode.SoftBackgroundGen2:
                GC.Collect(2, GCCollectionMode.Optimized, blocking: false, compacting: false);
                break;

            case CrdtMaintenanceGcMode.AggressiveCompactingGen2:
                if (compactLoh)
                {
                    GCSettings.LargeObjectHeapCompactionMode = GCLargeObjectHeapCompactionMode.CompactOnce;
                }

                GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: compactLoh);
                GC.WaitForPendingFinalizers();
                break;

            default:
                return;
        }

        var managedBytesAfter = GC.GetTotalMemory(forceFullCollection: false);
        var processBytesAfter = Environment.WorkingSet;
        var gcInfoAfter = GC.GetGCMemoryInfo();
        var fragmentationPercentAfter = CalculateFragmentationPercent(gcInfoAfter);

        gcCollectionsCounter.Add(
            1,
            new KeyValuePair<string, object?>("gc_mode", mode.ToString()),
            new KeyValuePair<string, object?>("trigger", triggerReason));

        if (mode == CrdtMaintenanceGcMode.AggressiveCompactingGen2)
        {
            logger.LogInformation(
                "Executed maintenance GC ({Mode}, Trigger: {Trigger}, CompactLoh: {CompactLoh}). Heap fragmentation: {FragBefore:F1}% -> {FragAfter:F1}% (Managed: {ManagedBeforeMb:F2} MB -> {ManagedAfterMb:F2} MB, Working set: {ProcessBeforeMb:F2} MB -> {ProcessAfterMb:F2} MB).",
                mode,
                triggerReason,
                compactLoh,
                fragmentationPercentBefore,
                fragmentationPercentAfter,
                managedBytesBefore / (double)BytesPerMegabyte,
                managedBytesAfter / (double)BytesPerMegabyte,
                processBytesBefore / (double)BytesPerMegabyte,
                processBytesAfter / (double)BytesPerMegabyte);
        }
        else
        {
            logger.LogInformation(
                "Triggered maintenance soft GC ({Mode}, Trigger: {Trigger}). Heap fragmentation: {FragBefore:F1}% -> {FragAfter:F1}% (Managed: {ManagedBeforeMb:F2} MB -> {ManagedAfterMb:F2} MB, Working set: {ProcessBeforeMb:F2} MB -> {ProcessAfterMb:F2} MB).",
                mode,
                triggerReason,
                fragmentationPercentBefore,
                fragmentationPercentAfter,
                managedBytesBefore / (double)BytesPerMegabyte,
                managedBytesAfter / (double)BytesPerMegabyte,
                processBytesBefore / (double)BytesPerMegabyte,
                processBytesAfter / (double)BytesPerMegabyte);
        }
    }

    private static double CalculateFragmentationPercent(GCMemoryInfo gcInfo)
    {
        if (gcInfo.HeapSizeBytes <= 0 || gcInfo.FragmentedBytes <= 0)
        {
            return 0.0;
        }

        return (gcInfo.FragmentedBytes * 100.0) / gcInfo.HeapSizeBytes;
    }

    private static async Task EnsureActiveDocumentShardsCheckpointedAndPresentAsync(
        IDistributedCrdtStorage storage,
        ICrdtDocumentOrchestrator orchestrator,
        ShardVersionVectorMap safelyPersistedMap,
        CancellationToken cancellationToken)
    {
        try
        {
            await CrdtCheckpointService.CheckpointActiveDocumentsInBatchesAsync(
                storage,
                orchestrator,
                cancellationToken,
                safelyPersistedMap).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // Orchestrator not yet initialized
        }
    }
}