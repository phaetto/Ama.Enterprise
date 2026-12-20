namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Shouldly;
using Xunit;

public sealed class DistributedCrdtOptionsPresetsTests
{
    public static IEnumerable<object[]> GetAllPresets()
    {
        yield return new object[] { "Default", (Action<DistributedCrdtOptions>)(_ => { }) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseCommonUsage), (Action<DistributedCrdtOptions>)(o => o.UseCommonUsage()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseReadHeavy), (Action<DistributedCrdtOptions>)(o => o.UseReadHeavy()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseShardedReadHeavy), (Action<DistributedCrdtOptions>)(o => o.UseShardedReadHeavy()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseWriteHeavy), (Action<DistributedCrdtOptions>)(o => o.UseWriteHeavy()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseDurableWriteHeavy), (Action<DistributedCrdtOptions>)(o => o.UseDurableWriteHeavy()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseHighAvailability), (Action<DistributedCrdtOptions>)(o => o.UseHighAvailability()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseMaxThroughput), (Action<DistributedCrdtOptions>)(o => o.UseMaxThroughput()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseLowLatency), (Action<DistributedCrdtOptions>)(o => o.UseLowLatency()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseLowMemory), (Action<DistributedCrdtOptions>)(o => o.UseLowMemory()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseHighDensityMultiTenant), (Action<DistributedCrdtOptions>)(o => o.UseHighDensityMultiTenant()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseVolatileCluster), (Action<DistributedCrdtOptions>)(o => o.UseVolatileCluster()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseEphemeralInMemory), (Action<DistributedCrdtOptions>)(o => o.UseEphemeralInMemory()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseWanOrEdge), (Action<DistributedCrdtOptions>)(o => o.UseWanOrEdge()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseBulkMigrationOrIngestion), (Action<DistributedCrdtOptions>)(o => o.UseBulkMigrationOrIngestion()) };
        yield return new object[] { nameof(DistributedCrdtOptionsExtensions.UseDevelopment), (Action<DistributedCrdtOptions>)(o => o.UseDevelopment()) };
    }

    [Theory]
    [MemberData(nameof(GetAllPresets))]
    public void Preset_ShouldPassValidation_AndMaintainOperationalInvariants(string presetName, Action<DistributedCrdtOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(presetName);
        ArgumentNullException.ThrowIfNull(configure);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedCrdtCore(configure);

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<DistributedCrdtOptions>>().Value;

        Should.NotThrow(() => options.ValidateConfiguration());

        // WAL capacity must always be able to hold at least a full flush batch (2x+ in all presets)
        options.WalChannelCapacity.ShouldBeGreaterThanOrEqualTo(options.WalMaxBatchSize * 2);

        // Active sync throttling presets must define a bounded max batch size to prevent memory spikes
        options.ActiveSyncMaxBatchSize.ShouldBeGreaterThanOrEqualTo(0);
        if (options.ActiveSyncEnabled && options.ActiveSyncDebounceMilliseconds > 0)
        {
            options.ActiveSyncMaxBatchSize.ShouldBeGreaterThan(0);
        }

        // Snapshot pull options must maintain positive concurrency, page bounds, and timeout budgets
        options.MaxConcurrentSnapshotPulls.ShouldBeGreaterThan(0);
        options.SnapshotPullPageSize.ShouldBeGreaterThan(0);
        options.SnapshotPullMaxResponseBytes.ShouldBeGreaterThan(0);
        options.SnapshotPullTimeoutMilliseconds.ShouldBeGreaterThanOrEqualTo(options.RpcTimeoutMilliseconds);
        options.MaxServingConcurrentSnapshotPulls.ShouldBeGreaterThanOrEqualTo(options.MaxConcurrentSnapshotPulls);

        // Soft trim threshold should never exceed hard trim threshold in built-in presets
        if (options.JournalSoftTrimThreshold > 0 && options.JournalHardTrimThreshold > 0)
        {
            options.JournalHardTrimThreshold.ShouldBeGreaterThanOrEqualTo(options.JournalSoftTrimThreshold);
        }

        // Whenever tombstone compaction is enabled, dead peer eviction must occur strictly earlier than compaction TTL
        // so long-offline peers cannot reconnect un-tombstoned and resurrect compacted tombstones.
        if (options.CompactionTtlSeconds > 0)
        {
            options.PeerEvictionTtlSeconds.ShouldBeGreaterThan(0);
            options.PeerEvictionTtlSeconds.ShouldBeLessThan(options.CompactionTtlSeconds);
        }

        // Stripe guardrail and watchdog thresholds must always be positive across every preset
        options.MaxCommandSpawnDepth.ShouldBeGreaterThan(0);
        options.StripeWatchdogStallThresholdMilliseconds.ShouldBeGreaterThan(0);
    }

    [Fact]
    public void ReadHeavy_And_WriteHeavy_Presets_ShouldDifferAcrossResidencyBatchingAndSyncAxes()
    {
        var readHeavy = new DistributedCrdtOptions().UseReadHeavy().ValidateConfiguration();
        var shardedReadHeavy = new DistributedCrdtOptions().UseShardedReadHeavy().ValidateConfiguration();
        var writeHeavy = new DistributedCrdtOptions().UseWriteHeavy().ValidateConfiguration();
        var durableWriteHeavy = new DistributedCrdtOptions().UseDurableWriteHeavy().ValidateConfiguration();

        // Read-heavy keeps domain TState live while packing cold CRDT metadata + hot LRU cache, and disables hard Gen2 pauses
        readHeavy.DefaultDocumentResidencyMode.ShouldBe(CrdtDocumentResidencyMode.PackedMetadata);
        readHeavy.PackedDocumentLruCacheSize.ShouldBeGreaterThan(0);
        readHeavy.EnableSharding.ShouldBeFalse();
        readHeavy.MaintenanceHardGcFragmentationPercent.ShouldBe(0);

        // Sharded read-heavy increases shard replication factor for local read hit rate and fast RPC failover
        shardedReadHeavy.EnableSharding.ShouldBeTrue();
        shardedReadHeavy.ShardReplicationFactor.ShouldBeGreaterThan(durableWriteHeavy.ShardReplicationFactor);
        shardedReadHeavy.RpcTimeoutMilliseconds.ShouldBeLessThan(writeHeavy.RpcTimeoutMilliseconds);

        // Write-heavy stays unpacked to avoid per-write pack/unpack overhead, uses wider fixed-window coalescing, and deeper WAL/journal buffers
        writeHeavy.DefaultDocumentResidencyMode.ShouldBe(CrdtDocumentResidencyMode.Unpacked);
        writeHeavy.PackedDocumentLruCacheSize.ShouldBe(0);
        writeHeavy.ActiveSyncDebounceMilliseconds.ShouldBeGreaterThan(readHeavy.ActiveSyncDebounceMilliseconds);
        writeHeavy.ActiveSyncMaxBatchSize.ShouldBeGreaterThan(readHeavy.ActiveSyncMaxBatchSize);
        writeHeavy.WalChannelCapacity.ShouldBeGreaterThan(readHeavy.WalChannelCapacity);
        writeHeavy.WalMaxBatchSize.ShouldBeGreaterThan(readHeavy.WalMaxBatchSize);
        writeHeavy.ChannelCapacity.ShouldBeGreaterThan(readHeavy.ChannelCapacity);
        writeHeavy.JournalSoftTrimThreshold.ShouldBeGreaterThan(readHeavy.JournalSoftTrimThreshold);
        writeHeavy.JournalHardTrimThreshold.ShouldBeGreaterThan(readHeavy.JournalHardTrimThreshold);

        // Durable write-heavy enables DiskWal and consistent-hash sharding for horizontal write scaling
        durableWriteHeavy.JournalMode.ShouldBe(CrdtJournalMode.DiskWal);
        durableWriteHeavy.EnableSharding.ShouldBeTrue();
        durableWriteHeavy.FlushModeOnShutdown.ShouldBe(CrdtShutdownFlushMode.FullSyncAndCheckpoint);
    }

    [Fact]
    public void ValidateConfiguration_ShouldRejectInvalidNewBoundaries()
    {
        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.ActiveSyncDebounceMilliseconds = -1;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.ActiveSyncMaxBatchSize = -1;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.PeerTombstoneCooldownSeconds = -10;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.InitializationMaxRetries = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.InitializationRetryDelayMilliseconds = -5;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
            options.MaintenanceSoftGcFragmentationPercent = 50;
            options.MaintenanceHardGcFragmentationPercent = 30;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.MaxConcurrentSnapshotPulls = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.SnapshotPullPageSize = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.SnapshotPullMaxResponseBytes = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.SnapshotPullTimeoutMilliseconds = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.MaxServingConcurrentSnapshotPulls = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.MaxConcurrentSnapshotPulls = -4;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.SnapshotPullPageSize = -25;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.SnapshotPullMaxResponseBytes = -1024;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.SnapshotPullTimeoutMilliseconds = -500;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.MaxServingConcurrentSnapshotPulls = -8;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.MaxCommandSpawnDepth = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.MaxCommandSpawnDepth = -3;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.StripeWatchdogStallThresholdMilliseconds = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.StripeWatchdogStallThresholdMilliseconds = -250;
            options.ValidateConfiguration();
        });
    }

    [Fact]
    public void StripePipelineGuardrailOptions_DefaultValues_ShouldMatchBuildConfigurationAndPassValidation()
    {
        var defaults = new DistributedCrdtOptions().ValidateConfiguration();

        defaults.MaxCommandSpawnDepth.ShouldBe(8);
        defaults.StripeWatchdogStallThresholdMilliseconds.ShouldBe(5_000);
#if DEBUG
        defaults.ThrowOnCrossStripeSynchronousWait.ShouldBeTrue();
        defaults.ThrowOnMaxCommandSpawnDepthExceeded.ShouldBeTrue();
        defaults.EnableStripeWatchdog.ShouldBeTrue();
#else
        defaults.ThrowOnCrossStripeSynchronousWait.ShouldBeFalse();
        defaults.ThrowOnMaxCommandSpawnDepthExceeded.ShouldBeFalse();
        defaults.EnableStripeWatchdog.ShouldBeFalse();
#endif
    }

    [Fact]
    public void SnapshotPullOptions_DefaultValues_And_PresetProfiles_ShouldMatchExpectedWorkloadBounds()
    {
        var defaults = new DistributedCrdtOptions().ValidateConfiguration();
        defaults.MaxConcurrentSnapshotPulls.ShouldBe(4);
        defaults.SnapshotPullPageSize.ShouldBe(25);
        defaults.SnapshotPullMaxResponseBytes.ShouldBe(4 * 1024 * 1024);
        defaults.SnapshotPullTimeoutMilliseconds.ShouldBe(15_000);
        defaults.MaxServingConcurrentSnapshotPulls.ShouldBe(8);

        var common = new DistributedCrdtOptions().UseCommonUsage().ValidateConfiguration();
        var lowMemory = new DistributedCrdtOptions().UseLowMemory().ValidateConfiguration();
        var bulk = new DistributedCrdtOptions().UseBulkMigrationOrIngestion().ValidateConfiguration();
        var lowLatency = new DistributedCrdtOptions().UseLowLatency().ValidateConfiguration();
        var wan = new DistributedCrdtOptions().UseWanOrEdge().ValidateConfiguration();

        lowMemory.MaxConcurrentSnapshotPulls.ShouldBeLessThan(common.MaxConcurrentSnapshotPulls);
        lowMemory.SnapshotPullPageSize.ShouldBeLessThan(common.SnapshotPullPageSize);
        lowMemory.SnapshotPullMaxResponseBytes.ShouldBeLessThan(common.SnapshotPullMaxResponseBytes);
        lowMemory.MaxServingConcurrentSnapshotPulls.ShouldBeLessThan(common.MaxServingConcurrentSnapshotPulls);

        bulk.MaxConcurrentSnapshotPulls.ShouldBeGreaterThan(common.MaxConcurrentSnapshotPulls);
        bulk.SnapshotPullPageSize.ShouldBeGreaterThan(common.SnapshotPullPageSize);
        bulk.SnapshotPullMaxResponseBytes.ShouldBeGreaterThan(common.SnapshotPullMaxResponseBytes);
        bulk.MaxServingConcurrentSnapshotPulls.ShouldBeGreaterThan(common.MaxServingConcurrentSnapshotPulls);

        lowLatency.SnapshotPullTimeoutMilliseconds.ShouldBeLessThan(common.SnapshotPullTimeoutMilliseconds);
        wan.SnapshotPullTimeoutMilliseconds.ShouldBeGreaterThan(common.SnapshotPullTimeoutMilliseconds);
    }

    [Fact]
    public void SnapshotPullWireModels_And_ExtendedStateSyncMessage_ShouldRoundTripThroughAotSerializers()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedCrdtCore();

        using var provider = services.BuildServiceProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();

        var pullReq = new CrdtSnapshotPullRequestDto
        {
            CorrelationId = Guid.NewGuid(),
            RequesterReplicaId = "replica-joiner",
            ShardId = "shard-7",
            DocumentIds = new List<string> { "task:doc-1", "task:doc-2" },
            PageCursor = 25,
            MaxDocuments = 25,
            MaxPayloadBytes = 2 * 1024 * 1024,
            IncludeStoredDemotedDocuments = true
        };

        var reqBytes = serializer.SerializeToBytes(pullReq);
        var deserializedReq = serializer.DeserializeFromBytes<CrdtSnapshotPullRequestDto>(reqBytes);
        deserializedReq.ShouldBe(pullReq);

        var consistentState = new ShardVersionVectorMap
        {
            ["shard-7"] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal) { ["replica-seed"] = 42L },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal) { ["replica-other"] = new HashSet<long> { 5L, 7L } })
        };

        var pullRes = new CrdtSnapshotPullResponseDto
        {
            CorrelationId = pullReq.CorrelationId,
            ResponderReplicaId = "replica-seed",
            ShardId = "shard-7",
            Status = CrdtSnapshotPullStatus.Ok,
            ConsistentShardState = consistentState,
            ShardDocumentIds = new List<string> { "task:doc-1", "task:doc-2", "task:doc-3" },
            Documents = new List<CrdtPulledDocumentSnapshotDto>
            {
                new("doc-1", "task", new byte[] { 1, 2, 3, 4 }),
                new("doc-2", "task", new byte[] { 5, 6, 7, 8 })
            },
            NextPageCursor = 50
        };

        var resBytes = serializer.SerializeToBytes(pullRes);
        var deserializedRes = serializer.DeserializeFromBytes<CrdtSnapshotPullResponseDto>(resBytes);
        deserializedRes.ShouldBe(pullRes);

        var handoffState = new ShardVersionVectorMap
        {
            ["demoted-shard-2"] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal) { ["replica-seed"] = 19L },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
        };

        var advisorySync = new CrdtStateSyncMessage(
            ReplicaId: "replica-seed",
            State: consistentState,
            IsTopologyAnnouncementOnly: false,
            IsPartialShardSelection: false,
            RequestIdentityReply: false,
            IsAdvisoryReply: true,
            AvailableHandoffState: handoffState,
            IsDepartingNode: true);

        var syncBytes = serializer.SerializeToBytes(advisorySync);
        var deserializedSync = serializer.DeserializeFromBytes<CrdtStateSyncMessage>(syncBytes);
        deserializedSync.ShouldBe(advisorySync);
    }

    [Fact]
    public async Task InMemoryWriteAheadBuffer_WhenSingleEnqueueExceedsWalChannelCapacity_ShouldSignalReaderAndNotDeadlock()
    {
        var options = Options.Create(new DistributedCrdtOptions
        {
            WalChannelCapacity = 16,
            WalMaxBatchSize = 64,
            WalFlushIntervalMilliseconds = 20
        });

        using var buffer = new InMemoryWriteAheadBuffer(options);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var operations = new List<JournaledOperation>(40);
        for (int i = 0; i < 40; i++)
        {
            operations.Add(new JournaledOperation($"doc-{i}", default));
        }

        var collected = new List<JournaledOperation>(40);
        var readerTask = Task.Run(async () =>
        {
            while (collected.Count < operations.Count)
            {
                var batch = await buffer.ReadNextBatchAsync(
                    options.Value.WalMaxBatchSize,
                    TimeSpan.FromMilliseconds(options.Value.WalFlushIntervalMilliseconds),
                    cts.Token);
                collected.AddRange(batch);
            }
        }, cts.Token);

        await buffer.EnqueueAsync(operations, cts.Token);
        await readerTask;

        collected.Count.ShouldBe(operations.Count);
    }

    [Fact]
    public void CrdtDocumentOrchestrator_InDiScope_ShouldShareSingleScopedDocumentCommandPipeline()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedCrdtCore(o => o.UseDevelopment());
        services.AddDistributedCrdtReplica("replica-unified-pipeline");

        using var provider = services.BuildServiceProvider();
        var crdtScopeFactory = provider.GetRequiredService<Ama.CRDT.Services.ICrdtScopeFactory>();
        using var scope = crdtScopeFactory.CreateScope("replica-unified-pipeline");

        var pipeline = scope.ServiceProvider.GetRequiredService<IDocumentCommandPipeline>();
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>() as CrdtDocumentOrchestrator;

        orchestrator.ShouldNotBeNull();
        orchestrator!.SharesCommandPipeline(pipeline).ShouldBeTrue();
        orchestrator.PendingCommandCount.ShouldBe(pipeline.PendingCommandCount);
    }

    [Fact]
    public void UseDevelopment_ShouldEnableFailFastStripeGuardrailsAndWatchdog()
    {
        var devOptions = new DistributedCrdtOptions().UseDevelopment().ValidateConfiguration();

        devOptions.ThrowOnCrossStripeSynchronousWait.ShouldBeTrue();
        devOptions.ThrowOnMaxCommandSpawnDepthExceeded.ShouldBeTrue();
        devOptions.EnableStripeWatchdog.ShouldBeTrue();
        devOptions.MaxCommandSpawnDepth.ShouldBe(8);
        devOptions.StripeWatchdogStallThresholdMilliseconds.ShouldBe(5_000);
    }
}