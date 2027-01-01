namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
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
        services.AddMetrics();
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
        if (options.CommandStripeCount.HasValue)
        {
            options.CommandStripeCount.Value.ShouldBeGreaterThan(0);
        }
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

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.CommandStripeCount = 0;
            options.ValidateConfiguration();
        });

        Should.Throw<OptionsValidationException>(() =>
        {
            var options = new DistributedCrdtOptions().UseCommonUsage();
            options.CommandStripeCount = -4;
            options.ValidateConfiguration();
        });
    }

    [Fact]
    public void StripePipelineGuardrailOptions_DefaultValues_ShouldMatchBuildConfigurationAndPassValidation()
    {
        var defaults = new DistributedCrdtOptions().ValidateConfiguration();

        defaults.MaxCommandSpawnDepth.ShouldBe(8);
        defaults.StripeWatchdogStallThresholdMilliseconds.ShouldBe(5_000);
        defaults.CommandStripeCount.ShouldBeNull();
        defaults.AzureWebJobsShutdownFilePathOverride.ShouldBeNull();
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
    public async Task CommandStripeCount_And_AzureWebJobsShutdownFilePathOverride_ShouldValidate_ParticipateInEquality_AndConfigureStripePool()
    {
        // 1. Validation & equality for CommandStripeCount and AzureWebJobsShutdownFilePathOverride
        var baseline = new DistributedCrdtOptions
        {
            CommandStripeCount = 6,
            AzureWebJobsShutdownFilePathOverride = "/var/run/crdt/webjobs.shutdown"
        }.ValidateConfiguration();

        var identical = new DistributedCrdtOptions
        {
            CommandStripeCount = 6,
            AzureWebJobsShutdownFilePathOverride = "/var/run/crdt/webjobs.shutdown"
        }.ValidateConfiguration();

        baseline.ShouldBe(identical);
        baseline.GetHashCode().ShouldBe(identical.GetHashCode());

        var differentStripeCount = new DistributedCrdtOptions
        {
            CommandStripeCount = 12,
            AzureWebJobsShutdownFilePathOverride = "/var/run/crdt/webjobs.shutdown"
        };
        baseline.Equals(differentStripeCount).ShouldBeFalse();

        var nullStripeCount = new DistributedCrdtOptions
        {
            CommandStripeCount = null,
            AzureWebJobsShutdownFilePathOverride = "/var/run/crdt/webjobs.shutdown"
        };
        baseline.Equals(nullStripeCount).ShouldBeFalse();

        var differentShutdownPath = new DistributedCrdtOptions
        {
            CommandStripeCount = 6,
            AzureWebJobsShutdownFilePathOverride = "/var/run/crdt/other.shutdown"
        };
        baseline.Equals(differentShutdownPath).ShouldBeFalse();

        var nullShutdownPath = new DistributedCrdtOptions
        {
            CommandStripeCount = 6,
            AzureWebJobsShutdownFilePathOverride = null
        };
        baseline.Equals(nullShutdownPath).ShouldBeFalse();

        // 2. Explicit CommandStripeCount configures DocumentCommandStripePool.StripeCount, while null falls back to ProcessorCount * 2 (min 4)
        var pinnedServices = new ServiceCollection();
        pinnedServices.AddLogging();
        pinnedServices.AddMetrics();
        pinnedServices.AddDistributedCrdtCore(opt =>
        {
            opt.CommandStripeCount = 6;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.EnableStripeWatchdog = false;
        });

        await using (var pinnedProvider = pinnedServices.BuildServiceProvider())
        {
            var pinnedPool = pinnedProvider.GetRequiredService<IDocumentCommandStripePool>();
            pinnedPool.StripeCount.ShouldBe(6);

            // Direct constructor guard also rejects unvalidated non-positive CommandStripeCount
            var telemetry = pinnedProvider.GetRequiredService<IDistributedCrdtTelemetry>();
            var poolLogger = pinnedProvider.GetRequiredService<ILogger<DocumentCommandStripePool>>();
            Should.Throw<ArgumentOutOfRangeException>(() =>
                new DocumentCommandStripePool(
                    Options.Create(new DistributedCrdtOptions { CommandStripeCount = 0, EnableStripeWatchdog = false }),
                    telemetry,
                    poolLogger));
        }

        var defaultCountServices = new ServiceCollection();
        defaultCountServices.AddLogging();
        defaultCountServices.AddMetrics();
        defaultCountServices.AddDistributedCrdtCore(opt =>
        {
            opt.CommandStripeCount = null;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.EnableStripeWatchdog = false;
        });

        await using (var defaultProvider = defaultCountServices.BuildServiceProvider())
        {
            var defaultPool = defaultProvider.GetRequiredService<IDocumentCommandStripePool>();
            defaultPool.StripeCount.ShouldBe(Math.Max(4, Environment.ProcessorCount * 2));
        }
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
    public async Task SnapshotPullWireModels_And_ExtendedStateSyncMessage_ShouldRoundTripThroughAotSerializers()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(opt =>
        {
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        await using var provider = services.BuildServiceProvider();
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
    public async Task CrdtDocumentOrchestrator_InDiScope_ShouldShareSingleScopedDocumentCommandPipeline()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(o =>
        {
            o.UseDevelopment();
            o.EnableGracefulShutdown = false;
            o.WatchAzureWebJobsShutdownFile = false;
            o.EnableStripeWatchdog = false;
            o.CommandStripeCount = 8;
        });
        services.AddDistributedCrdtReplica("replica-unified-pipeline");

        await using var provider = services.BuildServiceProvider();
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

    [Fact]
    public async Task SystemRegistryScopeDecoration_ShouldWrapCustomProvidersRegardlessOfRegistrationOrder_AndPreserveScopedLifetimes()
    {
        // Case 1: Strict custom providers registered BEFORE AddDistributedCrdtCore
        var beforeServices = new ServiceCollection();
        beforeServices.AddLogging();
        beforeServices.AddMetrics();
        beforeServices.AddSingleton<IDocumentIdProvider, StrictCustomDocumentIdProvider>();
        beforeServices.AddSingleton<IShardIdProvider>(new StrictScopedShardIdProvider("before-shard"));
        beforeServices.AddDistributedCrdtCore(o =>
        {
            o.UseDevelopment();
            o.EnableGracefulShutdown = false;
            o.WatchAzureWebJobsShutdownFile = false;
            o.EnableStripeWatchdog = false;
            o.CommandStripeCount = 8;
        });
        beforeServices.AddDistributedCrdtReplica("replica-before");
        beforeServices.AddCrdt()
            .AddCrdtAotContext(new DynamicTestAotContext())
            .AddCrdtJsonTypeInfoResolver(DynamicTestJsonContext.Default);
        beforeServices.AddDistributedDocumentType<DocumentOrchestratorIntegrationTests.DynamicTestState>("dynamic-type");

        beforeServices.Any(d => d.ImplementationInstance is SystemRegistryShardIdProviderDecorator).ShouldBeFalse();
        beforeServices.Any(d => d.ImplementationInstance is SystemRegistryDocumentIdProviderDecorator).ShouldBeFalse();

        await using (var beforeProvider = beforeServices.BuildServiceProvider())
        {
            var scopeManager = beforeProvider.GetRequiredService<DistributedCrdtScopeManager>();
            var scope = scopeManager.GetOrCreateScope("replica-before");

            await scope.Orchestrator.InitializeAsync(CancellationToken.None);
            scope.Orchestrator.Registry.ShardId.ShouldBe(Constants.SystemRegistryDocumentId);

            await scope.Orchestrator.CreateDocumentAsync("doc-1", "dynamic-type", CancellationToken.None);
            await scope.Orchestrator.ApplyIntentAsync<DocumentOrchestratorIntegrationTests.DynamicTestState>(
                "doc-1",
                new SetIntent(42),
                nameof(DocumentOrchestratorIntegrationTests.DynamicTestState.Value),
                CancellationToken.None);

            var doc = scope.Orchestrator.TryGetLocalDocument<DocumentOrchestratorIntegrationTests.DynamicTestState>("doc-1");
            doc.ShouldNotBeNull();
            doc!.ShardId.ShouldBe("before-shard-doc-1");
            doc.ReadData().Value.ShouldBe(42);
            (await scope.Orchestrator.TryGetShardIdAsync("doc-1", "dynamic-type", CancellationToken.None)).ShouldBe("before-shard-doc-1");
        }

        // Case 2: Scoped custom providers registered AFTER AddDistributedCrdtCore, AddDistributedCrdtReplica, and AddDistributedDocumentType
        var scopedInstancesCreated = 0;
        var afterServices = new ServiceCollection();
        afterServices.AddLogging();
        afterServices.AddMetrics();
        afterServices.AddDistributedCrdtCore(o =>
        {
            o.UseDevelopment();
            o.EnableGracefulShutdown = false;
            o.WatchAzureWebJobsShutdownFile = false;
            o.EnableStripeWatchdog = false;
            o.CommandStripeCount = 8;
        });
        afterServices.AddDistributedCrdtReplica("replica-after-1");
        afterServices.AddDistributedCrdtReplica("replica-after-2");
        afterServices.AddCrdt()
            .AddCrdtAotContext(new DynamicTestAotContext())
            .AddCrdtJsonTypeInfoResolver(DynamicTestJsonContext.Default);
        afterServices.AddDistributedDocumentType<DocumentOrchestratorIntegrationTests.DynamicTestState>("dynamic-type");
        afterServices.AddScoped<IDocumentIdProvider, StrictCustomDocumentIdProvider>();
        afterServices.Replace(ServiceDescriptor.Scoped<IShardIdProvider>(_ =>
        {
            var index = Interlocked.Increment(ref scopedInstancesCreated);
            return new StrictScopedShardIdProvider($"after-scope-{index}");
        }));

        afterServices.Any(d => d.ImplementationInstance is SystemRegistryShardIdProviderDecorator).ShouldBeFalse();
        afterServices.Any(d => d.ImplementationInstance is SystemRegistryDocumentIdProviderDecorator).ShouldBeFalse();

        await using (var afterProvider = afterServices.BuildServiceProvider())
        {
            var scopeManager = afterProvider.GetRequiredService<DistributedCrdtScopeManager>();
            var scope1 = scopeManager.GetOrCreateScope("replica-after-1");
            var scope2 = scopeManager.GetOrCreateScope("replica-after-2");

            await scope1.Orchestrator.InitializeAsync(CancellationToken.None);
            await scope2.Orchestrator.InitializeAsync(CancellationToken.None);

            await scope1.Orchestrator.CreateDocumentAsync("doc-a", "dynamic-type", CancellationToken.None);
            await scope2.Orchestrator.CreateDocumentAsync("doc-a", "dynamic-type", CancellationToken.None);

            await scope1.Orchestrator.ApplyIntentAsync<DocumentOrchestratorIntegrationTests.DynamicTestState>(
                "doc-a",
                new SetIntent(101),
                nameof(DocumentOrchestratorIntegrationTests.DynamicTestState.Value),
                CancellationToken.None);

            var doc1 = scope1.Orchestrator.TryGetLocalDocument<DocumentOrchestratorIntegrationTests.DynamicTestState>("doc-a");
            var doc2 = scope2.Orchestrator.TryGetLocalDocument<DocumentOrchestratorIntegrationTests.DynamicTestState>("doc-a");

            doc1.ShouldNotBeNull();
            doc2.ShouldNotBeNull();
            doc1!.ShardId.ShouldNotBe(doc2!.ShardId);
            scopedInstancesCreated.ShouldBe(2);

            await doc1.ResetLocalStateAsync("replica-after-1", CancellationToken.None);
            doc1.ReadData().Id.ShouldBe("doc-a");
            doc1.ReadData().Value.ShouldBe(0);
        }
    }

    private sealed class StrictCustomDocumentIdProvider : IDocumentIdProvider
    {
        public IComparable GetDocumentId<T>(T? obj)
        {
            ArgumentNullException.ThrowIfNull(obj);

            if (obj is CrdtRegistryState)
            {
                throw new NotSupportedException("CrdtRegistryState must be intercepted by SystemRegistryDocumentIdProviderDecorator.");
            }

            if (obj is DocumentOrchestratorIntegrationTests.DynamicTestState dynamicState)
            {
                return dynamicState.Id;
            }

            throw new NotSupportedException($"Unsupported document state type '{obj.GetType()}'.");
        }

        public void SetDocumentId<T>(T obj, IComparable id)
        {
            ArgumentNullException.ThrowIfNull(obj);
            ArgumentNullException.ThrowIfNull(id);

            if (obj is CrdtRegistryState)
            {
                throw new NotSupportedException("CrdtRegistryState must be intercepted by SystemRegistryDocumentIdProviderDecorator.");
            }

            if (obj is DocumentOrchestratorIntegrationTests.DynamicTestState dynamicState)
            {
                dynamicState.Id = id.ToString()!;
                return;
            }

            throw new NotSupportedException($"Unsupported document state type '{obj.GetType()}'.");
        }

        public T CreateDocumentWithId<T>(IComparable id)
        {
            ArgumentNullException.ThrowIfNull(id);

            if (typeof(T) == typeof(CrdtRegistryState))
            {
                throw new NotSupportedException("CrdtRegistryState must be intercepted by SystemRegistryDocumentIdProviderDecorator.");
            }

            if (typeof(T) == typeof(DocumentOrchestratorIntegrationTests.DynamicTestState))
            {
                return (T)(object)new DocumentOrchestratorIntegrationTests.DynamicTestState
                {
                    Id = id.ToString()!
                };
            }

            throw new NotSupportedException($"Unsupported document state type '{typeof(T)}'.");
        }
    }

    private sealed class StrictScopedShardIdProvider : IShardIdProvider
    {
        private readonly string prefix;

        public StrictScopedShardIdProvider(string prefix)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(prefix);
            this.prefix = prefix;
        }

        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (typeof(T) == typeof(CrdtRegistryState) || document.Data is CrdtRegistryState)
            {
                throw new NotSupportedException("CrdtRegistryState must be intercepted by SystemRegistryShardIdProviderDecorator.");
            }

            if (document.Data is DocumentOrchestratorIntegrationTests.DynamicTestState dynamicState)
            {
                return $"{prefix}-{dynamicState.Id}";
            }

            throw new NotSupportedException($"Unsupported document state type '{typeof(T)}'.");
        }

        public string GetShardId<T>(IComparable documentId) where T : class
        {
            ArgumentNullException.ThrowIfNull(documentId);

            if (typeof(T) == typeof(CrdtRegistryState) ||
                string.Equals(documentId.ToString(), Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            {
                throw new NotSupportedException("CrdtRegistryState must be intercepted by SystemRegistryShardIdProviderDecorator.");
            }

            return $"{prefix}-{documentId}";
        }

        public string GetShardId(IComparable documentId, Type documentType)
        {
            ArgumentNullException.ThrowIfNull(documentId);
            ArgumentNullException.ThrowIfNull(documentType);

            if (documentType == typeof(CrdtRegistryState) ||
                string.Equals(documentId.ToString(), Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            {
                throw new NotSupportedException("CrdtRegistryState must be intercepted by SystemRegistryShardIdProviderDecorator.");
            }

            return $"{prefix}-{documentId}";
        }
    }
}