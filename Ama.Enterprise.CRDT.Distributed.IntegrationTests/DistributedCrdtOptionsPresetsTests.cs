namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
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
}