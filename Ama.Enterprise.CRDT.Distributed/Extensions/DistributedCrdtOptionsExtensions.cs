namespace Ama.Enterprise.CRDT.Distributed.Extensions;

using System;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.Options;

/// <summary>
/// Well-known configuration presets and validation helpers for <see cref="DistributedCrdtOptions"/> covering
/// balanced production, read-heavy, write-heavy, high-availability, high-throughput, low-latency, low-memory,
/// multi-tenant, volatile, ephemeral in-memory, WAN/edge, bulk migration, and local development workloads.
/// </summary>
public static class DistributedCrdtOptionsExtensions
{
    private static readonly DistributedCrdtOptionsValidator OptionsValidator = new();

    /// <summary>
    /// Validates the current <see cref="DistributedCrdtOptions"/> instance immediately using <see cref="DistributedCrdtOptionsValidator"/>
    /// and throws an <see cref="OptionsValidationException"/> if any setting violates logical constraints.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to validate.</param>
    /// <returns>The validated <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="OptionsValidationException">Thrown when one or more configuration values are invalid.</exception>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseReadHeavy()
    ///            .ValidateConfiguration();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions ValidateConfiguration(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var result = OptionsValidator.Validate(Options.DefaultName, options);
        if (result.Failed)
        {
            throw new OptionsValidationException(Options.DefaultName, typeof(DistributedCrdtOptions), result.Failures);
        }

        return options;
    }

    /// <summary>
    /// Configures balanced, general-purpose production settings suitable for mixed read/write distributed applications.
    /// Enables fixed-window active sync throttling with bounded batch flushes, double-buffered in-memory WAL batching, blind checkpoint write avoidance,
    /// graceful journal and checkpoint shutdown, and light background GC under heap fragmentation.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseCommonUsage();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseCommonUsage(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 50;
        options.ActiveSyncMaxBatchSize = 250;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.InMemoryBuffer;
        options.WalChannelCapacity = 2_000;
        options.WalMaxBatchSize = 500;
        options.WalFlushIntervalMilliseconds = 50;

        options.ChannelCapacity = 500;
        options.CheckpointIntervalSeconds = 30;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 60;

        options.AntiEntropyInitialDelaySeconds = 5;
        options.AntiEntropyInitialMaxJitterMilliseconds = 1_000;
        options.AntiEntropyIntervalSeconds = 15;
        options.AntiEntropyStartupDurationSeconds = 120;
        options.AntiEntropyStartupIntervalSeconds = 2;
        options.TopologyStabilizationDelayMilliseconds = 500;
        options.AntiEntropyBusyQueueThreshold = 100;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 1_000;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 60;

        options.MaxConcurrentSnapshotPulls = 4;
        options.SnapshotPullPageSize = 25;
        options.SnapshotPullMaxResponseBytes = 4 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 15_000;
        options.MaxServingConcurrentSnapshotPulls = 8;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 0;

        options.JournalSoftTrimThreshold = 5_000;
        options.JournalHardTrimThreshold = 10_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 300;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 5_000;
        options.RpcMaxRetries = 3;
        options.RpcRetryDelayMilliseconds = 50;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 1_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 25_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 20;
        options.MaintenanceHardGcFragmentationPercent = 40;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures settings optimized for read-dominated workloads (such as feature flags, configuration, catalogs, user profiles, or RBAC rules)
    /// where every node can hold a full replica of the dataset.
    /// Keeps domain data unpacked for O(1) zero-network local reads while packing CRDT metadata (<see cref="CrdtDocumentResidencyMode.PackedMetadata"/>)
    /// with a 512-entry hot LRU cache, propagates infrequent writes quickly (15ms debounce), skips blind checkpoints on unchanged documents,
    /// compacts tombstones after 24 hours so read scans stay fast, and disables blocking Gen2 GC pauses to protect p99 read latency.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseReadHeavy();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseReadHeavy(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 15;
        options.ActiveSyncMaxBatchSize = 128;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.PackedMetadata;
        options.PackedDocumentLruCacheSize = 512;

        options.JournalMode = CrdtJournalMode.InMemoryBuffer;
        options.WalChannelCapacity = 1_000;
        options.WalMaxBatchSize = 250;
        options.WalFlushIntervalMilliseconds = 25;

        options.ChannelCapacity = 256;
        options.CheckpointIntervalSeconds = 60;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 60;

        options.AntiEntropyInitialDelaySeconds = 1;
        options.AntiEntropyInitialMaxJitterMilliseconds = 500;
        options.AntiEntropyIntervalSeconds = 20;
        options.AntiEntropyStartupDurationSeconds = 60;
        options.AntiEntropyStartupIntervalSeconds = 1;
        options.TopologyStabilizationDelayMilliseconds = 300;
        options.AntiEntropyBusyQueueThreshold = 100;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 750;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 60;

        options.MaxConcurrentSnapshotPulls = 4;
        options.SnapshotPullPageSize = 32;
        options.SnapshotPullMaxResponseBytes = 4 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 10_000;
        options.MaxServingConcurrentSnapshotPulls = 12;

        options.PeerEvictionTtlSeconds = 43_200;
        options.PeerTombstoneCooldownSeconds = 172_800;
        options.DynamicScopeIdleTtlSeconds = 600;

        options.JournalSoftTrimThreshold = 2_500;
        options.JournalHardTrimThreshold = 5_000;
        options.CompactionTtlSeconds = 86_400;
        options.CompactionIntervalSeconds = 300;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 2_000;
        options.RpcMaxRetries = 2;
        options.RpcRetryDelayMilliseconds = 20;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 500;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 15_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 20;
        options.MaintenanceHardGcFragmentationPercent = 0;
        options.MaintenanceCompactLohOnHardGc = false;

        return options;
    }

    /// <summary>
    /// Configures settings for large-dataset read-dominated clusters where total state exceeds single-node memory and requires sharding.
    /// Enables consistent-hash sharding with a higher 5x replication factor (maximizing local read hit rates and parallel Map/Reduce shard fan-out),
    /// <see cref="CrdtDocumentResidencyMode.PackedMetadata"/> with a 1,024-entry hot LRU cache, fast secondary-replica RPC failover (1.5s timeout, 15ms backoff),
    /// and zero blocking Gen2 GC pauses.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseShardedReadHeavy();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseShardedReadHeavy(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.UseReadHeavy();

        options.PackedDocumentLruCacheSize = 1_024;
        options.ChannelCapacity = 500;

        options.AntiEntropyIntervalSeconds = 15;
        options.TopologyStabilizationDelayMilliseconds = 500;
        options.MaxConcurrentSnapshotPulls = 6;

        options.EnableSharding = true;
        options.ShardReplicationFactor = 5;
        options.VirtualNodesPerReplica = 150;

        options.RpcTimeoutMilliseconds = 1_500;
        options.RpcMaxRetries = 3;
        options.RpcRetryDelayMilliseconds = 15;

        options.ShutdownTimeoutMilliseconds = 20_000;

        return options;
    }

    /// <summary>
    /// Configures settings optimized for write-dominated workloads (such as telemetry counters, IoT state streams, live collaborative mutations, or high-rate event ingestion).
    /// Keeps documents <see cref="CrdtDocumentResidencyMode.Unpacked"/> to eliminate per-write pack/unpack serialization overhead, coalesces outbound patches over a 75ms fixed window (or 500-op max batch),
    /// uses deep stripe channels and a 16,000-slot in-memory WAL buffer, defers full checkpoints to 60 seconds to amortize storage I/O across thousands of writes,
    /// raises journal trim limits (25,000 / 60,000) to avoid expensive snapshot fallbacks, and backs off anti-entropy under write load.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseWriteHeavy();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseWriteHeavy(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 75;
        options.ActiveSyncMaxBatchSize = 500;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.InMemoryBuffer;
        options.WalChannelCapacity = 16_000;
        options.WalMaxBatchSize = 2_000;
        options.WalFlushIntervalMilliseconds = 100;

        options.ChannelCapacity = 2_000;
        options.CheckpointIntervalSeconds = 60;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 90;

        options.AntiEntropyInitialDelaySeconds = 5;
        options.AntiEntropyInitialMaxJitterMilliseconds = 2_000;
        options.AntiEntropyIntervalSeconds = 30;
        options.AntiEntropyStartupDurationSeconds = 120;
        options.AntiEntropyStartupIntervalSeconds = 3;
        options.TopologyStabilizationDelayMilliseconds = 750;
        options.AntiEntropyBusyQueueThreshold = 500;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 1_500;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 120;

        options.MaxConcurrentSnapshotPulls = 2;
        options.SnapshotPullPageSize = 20;
        options.SnapshotPullMaxResponseBytes = 4 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 20_000;
        options.MaxServingConcurrentSnapshotPulls = 4;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 0;

        options.JournalSoftTrimThreshold = 25_000;
        options.JournalHardTrimThreshold = 60_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 600;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 5_000;
        options.RpcMaxRetries = 3;
        options.RpcRetryDelayMilliseconds = 50;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 1_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 30_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 25;
        options.MaintenanceHardGcFragmentationPercent = 45;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures settings for write-dominated clusters requiring horizontal write partitioning and crash-safe local durability.
    /// Combines <see cref="CrdtDocumentResidencyMode.Unpacked"/> residency and consistent-hash sharding (3x replication, 150 vnodes)
    /// with sequential disk write-ahead logging (<see cref="CrdtJournalMode.DiskWal"/>), high batch capacities, and
    /// <see cref="CrdtShutdownFlushMode.FullSyncAndCheckpoint"/> on shutdown.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseDurableWriteHeavy();
    ///     options.WalDirectoryPath = "/var/lib/crdt/wal";
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseDurableWriteHeavy(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.UseWriteHeavy();

        options.ActiveSyncDebounceMilliseconds = 50;
        options.ActiveSyncMaxBatchSize = 500;

        options.JournalMode = CrdtJournalMode.DiskWal;
        options.WalChannelCapacity = 8_000;
        options.WalMaxBatchSize = 1_000;
        options.WalFlushIntervalMilliseconds = 50;

        options.CheckpointIntervalSeconds = 45;
        options.MaintenanceIntervalSeconds = 60;

        options.AntiEntropyInitialDelaySeconds = 3;
        options.AntiEntropyIntervalSeconds = 15;
        options.AntiEntropyBusyQueueThreshold = 400;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 90;
        options.MaxConcurrentSnapshotPulls = 3;
        options.MaxServingConcurrentSnapshotPulls = 6;

        options.EnableSharding = true;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 150;

        options.RpcMaxRetries = 5;
        options.InitializationMaxRetries = 5;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.FullSyncAndCheckpoint;

        options.MaintenanceSoftGcFragmentationPercent = 20;
        options.MaintenanceHardGcFragmentationPercent = 40;

        return options;
    }

    /// <summary>
    /// Configures high-availability and durability settings focused on resilience against node failures and restarts.
    /// Enables disk write-ahead logging (<see cref="CrdtJournalMode.DiskWal"/>), consistent-hash sharding with 3x replication,
    /// fast anti-entropy sync, frequent checkpoints, higher retry budgets, and <see cref="CrdtShutdownFlushMode.FullSyncAndCheckpoint"/> on shutdown.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseHighAvailability();
    ///     options.WalDirectoryPath = "/var/lib/crdt/wal";
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseHighAvailability(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 20;
        options.ActiveSyncMaxBatchSize = 200;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.DiskWal;
        options.WalChannelCapacity = 1_000;
        options.WalMaxBatchSize = 250;
        options.WalFlushIntervalMilliseconds = 25;

        options.ChannelCapacity = 500;
        options.CheckpointIntervalSeconds = 15;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 30;

        options.AntiEntropyInitialDelaySeconds = 2;
        options.AntiEntropyInitialMaxJitterMilliseconds = 500;
        options.AntiEntropyIntervalSeconds = 5;
        options.AntiEntropyStartupDurationSeconds = 60;
        options.AntiEntropyStartupIntervalSeconds = 1;
        options.TopologyStabilizationDelayMilliseconds = 300;
        options.AntiEntropyBusyQueueThreshold = 200;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 500;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 30;

        options.MaxConcurrentSnapshotPulls = 4;
        options.SnapshotPullPageSize = 25;
        options.SnapshotPullMaxResponseBytes = 4 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 10_000;
        options.MaxServingConcurrentSnapshotPulls = 8;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 0;

        options.JournalSoftTrimThreshold = 10_000;
        options.JournalHardTrimThreshold = 25_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 300;

        options.EnableSharding = true;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 150;

        options.RpcTimeoutMilliseconds = 3_000;
        options.RpcMaxRetries = 5;
        options.RpcRetryDelayMilliseconds = 50;

        options.InitializationMaxRetries = 5;
        options.InitializationRetryDelayMilliseconds = 1_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 25_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.FullSyncAndCheckpoint;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 15;
        options.MaintenanceHardGcFragmentationPercent = 35;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures maximum write and sync throughput settings for high-volume ingestion and burst workloads.
    /// Uses unpacked residency, large bounded channels, aggressive in-memory WAL batching, 100ms active sync coalescing,
    /// relaxed anti-entropy intervals, high journal trim thresholds, and disables blocking Gen2 maintenance GC pauses.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseMaxThroughput();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseMaxThroughput(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 100;
        options.ActiveSyncMaxBatchSize = 1_000;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.InMemoryBuffer;
        options.WalChannelCapacity = 10_000;
        options.WalMaxBatchSize = 2_000;
        options.WalFlushIntervalMilliseconds = 100;

        options.ChannelCapacity = 2_000;
        options.CheckpointIntervalSeconds = 60;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 120;

        options.AntiEntropyInitialDelaySeconds = 5;
        options.AntiEntropyInitialMaxJitterMilliseconds = 2_000;
        options.AntiEntropyIntervalSeconds = 30;
        options.AntiEntropyStartupDurationSeconds = 120;
        options.AntiEntropyStartupIntervalSeconds = 5;
        options.TopologyStabilizationDelayMilliseconds = 1_000;
        options.AntiEntropyBusyQueueThreshold = 500;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 1_500;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 120;

        options.MaxConcurrentSnapshotPulls = 4;
        options.SnapshotPullPageSize = 50;
        options.SnapshotPullMaxResponseBytes = 8 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 20_000;
        options.MaxServingConcurrentSnapshotPulls = 8;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 0;

        options.JournalSoftTrimThreshold = 20_000;
        options.JournalHardTrimThreshold = 50_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 600;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 5_000;
        options.RpcMaxRetries = 3;
        options.RpcRetryDelayMilliseconds = 25;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 1_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 25_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 25;
        options.MaintenanceHardGcFragmentationPercent = 0;
        options.MaintenanceCompactLohOnHardGc = false;

        return options;
    }

    /// <summary>
    /// Configures low-latency settings for real-time interactive workloads such as collaborative apps, presence, or live feature flags.
    /// Uses tight 10ms active sync debouncing, fast RPC timeouts and retries, unpacked in-memory documents,
    /// fast startup convergence, and avoids blocking Gen2 maintenance garbage collections.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseLowLatency();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseLowLatency(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 10;
        options.ActiveSyncMaxBatchSize = 64;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.InMemoryBuffer;
        options.WalChannelCapacity = 1_000;
        options.WalMaxBatchSize = 250;
        options.WalFlushIntervalMilliseconds = 25;

        options.ChannelCapacity = 500;
        options.CheckpointIntervalSeconds = 30;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 60;

        options.AntiEntropyInitialDelaySeconds = 1;
        options.AntiEntropyInitialMaxJitterMilliseconds = 250;
        options.AntiEntropyIntervalSeconds = 10;
        options.AntiEntropyStartupDurationSeconds = 30;
        options.AntiEntropyStartupIntervalSeconds = 1;
        options.TopologyStabilizationDelayMilliseconds = 200;
        options.AntiEntropyBusyQueueThreshold = 100;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 500;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 30;

        options.MaxConcurrentSnapshotPulls = 2;
        options.SnapshotPullPageSize = 16;
        options.SnapshotPullMaxResponseBytes = 2 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 5_000;
        options.MaxServingConcurrentSnapshotPulls = 4;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 0;

        options.JournalSoftTrimThreshold = 5_000;
        options.JournalHardTrimThreshold = 10_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 300;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 1_500;
        options.RpcMaxRetries = 2;
        options.RpcRetryDelayMilliseconds = 15;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 500;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 15_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 20;
        options.MaintenanceHardGcFragmentationPercent = 0;
        options.MaintenanceCompactLohOnHardGc = false;

        return options;
    }

    /// <summary>
    /// Configures memory-efficient settings for constrained containers, small app service plans, or edge devices.
    /// Uses <see cref="CrdtDocumentResidencyMode.PackedMetadata"/> with a 128-entry hot LRU cache so domain reads stay fast while
    /// CRDT metadata stays compact, direct journaling, tighter trim limits, 12-hour dead peer eviction paired with 24-hour tombstone compaction,
    /// idle dynamic scope eviction, and proactive heap defragmentation GC.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseLowMemory();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseLowMemory(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 100;
        options.ActiveSyncMaxBatchSize = 100;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.PackedMetadata;
        options.PackedDocumentLruCacheSize = 128;

        options.JournalMode = CrdtJournalMode.Direct;
        options.WalChannelCapacity = 200;
        options.WalMaxBatchSize = 100;
        options.WalFlushIntervalMilliseconds = 50;

        options.ChannelCapacity = 64;
        options.CheckpointIntervalSeconds = 30;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 30;

        options.AntiEntropyInitialDelaySeconds = 5;
        options.AntiEntropyInitialMaxJitterMilliseconds = 1_000;
        options.AntiEntropyIntervalSeconds = 20;
        options.AntiEntropyStartupDurationSeconds = 60;
        options.AntiEntropyStartupIntervalSeconds = 3;
        options.TopologyStabilizationDelayMilliseconds = 500;
        options.AntiEntropyBusyQueueThreshold = 50;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 1_000;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 60;

        options.MaxConcurrentSnapshotPulls = 1;
        options.SnapshotPullPageSize = 10;
        options.SnapshotPullMaxResponseBytes = 1 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 15_000;
        options.MaxServingConcurrentSnapshotPulls = 2;

        options.PeerEvictionTtlSeconds = 43_200;
        options.PeerTombstoneCooldownSeconds = 172_800;
        options.DynamicScopeIdleTtlSeconds = 300;

        options.JournalSoftTrimThreshold = 1_000;
        options.JournalHardTrimThreshold = 2_500;
        options.CompactionTtlSeconds = 86_400;
        options.CompactionIntervalSeconds = 120;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 50;

        options.RpcTimeoutMilliseconds = 5_000;
        options.RpcMaxRetries = 3;
        options.RpcRetryDelayMilliseconds = 50;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 1_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 20_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftBackgroundGen2;
        options.MaintenanceSoftGcFragmentationPercent = 10;
        options.MaintenanceHardGcFragmentationPercent = 25;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures ultra-dense multi-tenant settings for clusters hosting very large numbers of documents or tenant scopes
    /// where most state is cold at any given moment.
    /// Uses <see cref="CrdtDocumentResidencyMode.FullySerialized"/> with a 64-entry hot LRU cache, consistent-hash sharding,
    /// fast idle dynamic scope eviction, 12-hour dead peer eviction paired with 24-hour tombstone compaction, and aggressive heap compaction thresholds.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseHighDensityMultiTenant();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseHighDensityMultiTenant(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 100;
        options.ActiveSyncMaxBatchSize = 100;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.FullySerialized;
        options.PackedDocumentLruCacheSize = 64;

        options.JournalMode = CrdtJournalMode.Direct;
        options.WalChannelCapacity = 400;
        options.WalMaxBatchSize = 200;
        options.WalFlushIntervalMilliseconds = 50;

        options.ChannelCapacity = 100;
        options.CheckpointIntervalSeconds = 45;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 30;

        options.AntiEntropyInitialDelaySeconds = 5;
        options.AntiEntropyInitialMaxJitterMilliseconds = 1_500;
        options.AntiEntropyIntervalSeconds = 20;
        options.AntiEntropyStartupDurationSeconds = 90;
        options.AntiEntropyStartupIntervalSeconds = 3;
        options.TopologyStabilizationDelayMilliseconds = 500;
        options.AntiEntropyBusyQueueThreshold = 75;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 1_000;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 90;

        options.MaxConcurrentSnapshotPulls = 2;
        options.SnapshotPullPageSize = 16;
        options.SnapshotPullMaxResponseBytes = 2 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 15_000;
        options.MaxServingConcurrentSnapshotPulls = 4;

        options.PeerEvictionTtlSeconds = 43_200;
        options.PeerTombstoneCooldownSeconds = 172_800;
        options.DynamicScopeIdleTtlSeconds = 180;

        options.JournalSoftTrimThreshold = 1_000;
        options.JournalHardTrimThreshold = 2_000;
        options.CompactionTtlSeconds = 86_400;
        options.CompactionIntervalSeconds = 120;

        options.EnableSharding = true;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 5_000;
        options.RpcMaxRetries = 3;
        options.RpcRetryDelayMilliseconds = 50;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 1_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 25_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftBackgroundGen2;
        options.MaintenanceSoftGcFragmentationPercent = 10;
        options.MaintenanceHardGcFragmentationPercent = 20;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures settings for volatile, autoscaling, spot-instance, or short-lived serverless environments where peers frequently join and leave.
    /// Enables immediate startup sync, direct journaling, automatic dead peer eviction (5-minute TTL) and tombstone cooldown (1 hour),
    /// idle dynamic scope eviction, and fast <see cref="CrdtShutdownFlushMode.JournalOnly"/> shutdown within a 5-second budget.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseVolatileCluster();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseVolatileCluster(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 25;
        options.ActiveSyncMaxBatchSize = 128;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.Direct;
        options.WalChannelCapacity = 400;
        options.WalMaxBatchSize = 200;
        options.WalFlushIntervalMilliseconds = 25;

        options.ChannelCapacity = 150;
        options.CheckpointIntervalSeconds = 15;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 30;

        options.AntiEntropyInitialDelaySeconds = 0;
        options.AntiEntropyInitialMaxJitterMilliseconds = 250;
        options.AntiEntropyIntervalSeconds = 10;
        options.AntiEntropyStartupDurationSeconds = 30;
        options.AntiEntropyStartupIntervalSeconds = 1;
        options.TopologyStabilizationDelayMilliseconds = 300;
        options.AntiEntropyBusyQueueThreshold = 100;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 500;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 30;

        options.MaxConcurrentSnapshotPulls = 4;
        options.SnapshotPullPageSize = 25;
        options.SnapshotPullMaxResponseBytes = 4 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 8_000;
        options.MaxServingConcurrentSnapshotPulls = 8;

        options.PeerEvictionTtlSeconds = 300;
        options.PeerTombstoneCooldownSeconds = 3_600;
        options.DynamicScopeIdleTtlSeconds = 300;

        options.JournalSoftTrimThreshold = 2_000;
        options.JournalHardTrimThreshold = 5_000;
        options.CompactionTtlSeconds = 86_400;
        options.CompactionIntervalSeconds = 180;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 3_000;
        options.RpcMaxRetries = 3;
        options.RpcRetryDelayMilliseconds = 50;

        options.InitializationMaxRetries = 3;
        options.InitializationRetryDelayMilliseconds = 500;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 5_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalOnly;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 15;
        options.MaintenanceHardGcFragmentationPercent = 35;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures settings for pure in-memory, ephemeral cache clusters (such as WebRTC signaling, live presence, transient sessions, or rate-limiting)
    /// where nodes run without external disk persistence.
    /// Uses <see cref="CrdtDocumentResidencyMode.Unpacked"/> residency, <see cref="CrdtJournalMode.Direct"/> journaling, tight in-memory journal caps,
    /// fast 3-minute dead peer eviction with 1-hour tombstone compaction, and <see cref="CrdtShutdownFlushMode.FullSyncAndCheckpoint"/> within a 5-second budget
    /// so pending in-memory patches are pushed to surviving peers before a node terminates.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseEphemeralInMemory();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseEphemeralInMemory(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 20;
        options.ActiveSyncMaxBatchSize = 128;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.Direct;
        options.WalChannelCapacity = 400;
        options.WalMaxBatchSize = 200;
        options.WalFlushIntervalMilliseconds = 25;

        options.ChannelCapacity = 500;
        options.CheckpointIntervalSeconds = 60;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 30;

        options.AntiEntropyInitialDelaySeconds = 0;
        options.AntiEntropyInitialMaxJitterMilliseconds = 250;
        options.AntiEntropyIntervalSeconds = 10;
        options.AntiEntropyStartupDurationSeconds = 30;
        options.AntiEntropyStartupIntervalSeconds = 1;
        options.TopologyStabilizationDelayMilliseconds = 250;
        options.AntiEntropyBusyQueueThreshold = 150;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 500;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 30;

        options.MaxConcurrentSnapshotPulls = 4;
        options.SnapshotPullPageSize = 25;
        options.SnapshotPullMaxResponseBytes = 4 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 5_000;
        options.MaxServingConcurrentSnapshotPulls = 8;

        options.PeerEvictionTtlSeconds = 180;
        options.PeerTombstoneCooldownSeconds = 1_800;
        options.DynamicScopeIdleTtlSeconds = 300;

        options.JournalSoftTrimThreshold = 2_000;
        options.JournalHardTrimThreshold = 5_000;
        options.CompactionTtlSeconds = 3_600;
        options.CompactionIntervalSeconds = 120;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 2_000;
        options.RpcMaxRetries = 2;
        options.RpcRetryDelayMilliseconds = 25;

        options.InitializationMaxRetries = 1;
        options.InitializationRetryDelayMilliseconds = 100;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 5_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.FullSyncAndCheckpoint;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 15;
        options.MaintenanceHardGcFragmentationPercent = 35;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures settings for geo-distributed WAN, multi-region, cellular, or intermittently connected edge deployments.
    /// Uses 250ms active-sync batching to conserve cross-region bandwidth, local <see cref="CrdtJournalMode.DiskWal"/> durability across disconnects,
    /// deep journal retention (25,000 / 50,000) so reconnecting nodes catch up via compact delta patches rather than full snapshots,
    /// longer topology stabilization (2,000ms), and tolerant WAN RPC timeouts (15s with 5 retries).
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseWanOrEdge();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseWanOrEdge(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 250;
        options.ActiveSyncMaxBatchSize = 500;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.PackedMetadata;
        options.PackedDocumentLruCacheSize = 256;

        options.JournalMode = CrdtJournalMode.DiskWal;
        options.WalChannelCapacity = 4_000;
        options.WalMaxBatchSize = 500;
        options.WalFlushIntervalMilliseconds = 100;

        options.ChannelCapacity = 500;
        options.CheckpointIntervalSeconds = 45;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 60;

        options.AntiEntropyInitialDelaySeconds = 5;
        options.AntiEntropyInitialMaxJitterMilliseconds = 3_000;
        options.AntiEntropyIntervalSeconds = 30;
        options.AntiEntropyStartupDurationSeconds = 120;
        options.AntiEntropyStartupIntervalSeconds = 5;
        options.TopologyStabilizationDelayMilliseconds = 2_000;
        options.AntiEntropyBusyQueueThreshold = 200;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 1_500;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 180;

        options.MaxConcurrentSnapshotPulls = 2;
        options.SnapshotPullPageSize = 16;
        options.SnapshotPullMaxResponseBytes = 2 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 30_000;
        options.MaxServingConcurrentSnapshotPulls = 4;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 600;

        options.JournalSoftTrimThreshold = 25_000;
        options.JournalHardTrimThreshold = 50_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 600;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 15_000;
        options.RpcMaxRetries = 5;
        options.RpcRetryDelayMilliseconds = 200;

        options.InitializationMaxRetries = 5;
        options.InitializationRetryDelayMilliseconds = 2_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 25_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftOptimizedGen1;
        options.MaintenanceSoftGcFragmentationPercent = 20;
        options.MaintenanceHardGcFragmentationPercent = 40;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures settings for large bulk data imports, seed database hydrations, or live cluster/schema migrations.
    /// Maximizes pipeline and WAL batch sizes (20,000 capacity / 5,000 batch), coalesces sync broadcasts at 250ms,
    /// stretches anti-entropy and checkpoint intervals so background sync never starves backfill throughput, provides a 60-second graceful drain window,
    /// and enables LOH compaction to reclaim temporary bulk allocation waves.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseBulkMigrationOrIngestion();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseBulkMigrationOrIngestion(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 250;
        options.ActiveSyncMaxBatchSize = 1_000;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.InMemoryBuffer;
        options.WalChannelCapacity = 20_000;
        options.WalMaxBatchSize = 5_000;
        options.WalFlushIntervalMilliseconds = 150;

        options.ChannelCapacity = 4_000;
        options.CheckpointIntervalSeconds = 90;
        options.AvoidBlindCheckpointWrites = true;
        options.MaintenanceIntervalSeconds = 120;

        options.AntiEntropyInitialDelaySeconds = 5;
        options.AntiEntropyInitialMaxJitterMilliseconds = 2_000;
        options.AntiEntropyIntervalSeconds = 30;
        options.AntiEntropyStartupDurationSeconds = 120;
        options.AntiEntropyStartupIntervalSeconds = 5;
        options.TopologyStabilizationDelayMilliseconds = 1_000;
        options.AntiEntropyBusyQueueThreshold = 1_000;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 2_000;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 180;

        options.MaxConcurrentSnapshotPulls = 6;
        options.SnapshotPullPageSize = 64;
        options.SnapshotPullMaxResponseBytes = 16 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 30_000;
        options.MaxServingConcurrentSnapshotPulls = 12;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 0;

        options.JournalSoftTrimThreshold = 50_000;
        options.JournalHardTrimThreshold = 100_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 600;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 10_000;
        options.RpcMaxRetries = 5;
        options.RpcRetryDelayMilliseconds = 100;

        options.InitializationMaxRetries = 5;
        options.InitializationRetryDelayMilliseconds = 2_000;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 60_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = true;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftBackgroundGen2;
        options.MaintenanceSoftGcFragmentationPercent = 20;
        options.MaintenanceHardGcFragmentationPercent = 45;
        options.MaintenanceCompactLohOnHardGc = true;

        return options;
    }

    /// <summary>
    /// Configures fast-feedback settings for local development, prototyping, and debugging.
    /// Disables sync debouncing, initial startup delays, jitter, and background GC triggers so changes propagate immediately
    /// and startup errors fail fast.
    /// </summary>
    /// <param name="options">The <see cref="DistributedCrdtOptions"/> instance to configure.</param>
    /// <returns>The configured <see cref="DistributedCrdtOptions"/> instance for fluent chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddDistributedCrdtCore(options =>
    /// {
    ///     options.UseDevelopment();
    /// });
    /// </code>
    /// </example>
    public static DistributedCrdtOptions UseDevelopment(this DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ActiveSyncEnabled = true;
        options.ActiveSyncDebounceMilliseconds = 0;
        options.ActiveSyncMaxBatchSize = 0;

        options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        options.PackedDocumentLruCacheSize = 0;

        options.JournalMode = CrdtJournalMode.Direct;
        options.WalChannelCapacity = 200;
        options.WalMaxBatchSize = 100;
        options.WalFlushIntervalMilliseconds = 25;

        options.ChannelCapacity = 100;
        options.CheckpointIntervalSeconds = 10;
        options.AvoidBlindCheckpointWrites = false;
        options.MaintenanceIntervalSeconds = 15;

        options.AntiEntropyInitialDelaySeconds = 0;
        options.AntiEntropyInitialMaxJitterMilliseconds = 0;
        options.AntiEntropyIntervalSeconds = 5;
        options.AntiEntropyStartupDurationSeconds = 10;
        options.AntiEntropyStartupIntervalSeconds = 1;
        options.TopologyStabilizationDelayMilliseconds = 100;
        options.AntiEntropyBusyQueueThreshold = 0;
        options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds = 0;
        options.AntiEntropyMaxAdaptiveIntervalSeconds = 15;

        options.MaxConcurrentSnapshotPulls = 2;
        options.SnapshotPullPageSize = 25;
        options.SnapshotPullMaxResponseBytes = 4 * 1024 * 1024;
        options.SnapshotPullTimeoutMilliseconds = 5_000;
        options.MaxServingConcurrentSnapshotPulls = 4;

        options.PeerEvictionTtlSeconds = 0;
        options.PeerTombstoneCooldownSeconds = 0;
        options.DynamicScopeIdleTtlSeconds = 0;

        options.JournalSoftTrimThreshold = 1_000;
        options.JournalHardTrimThreshold = 5_000;
        options.CompactionTtlSeconds = 0;
        options.CompactionIntervalSeconds = 60;

        options.EnableSharding = false;
        options.ShardReplicationFactor = 3;
        options.VirtualNodesPerReplica = 100;

        options.RpcTimeoutMilliseconds = 3_000;
        options.RpcMaxRetries = 2;
        options.RpcRetryDelayMilliseconds = 25;

        options.InitializationMaxRetries = 1;
        options.InitializationRetryDelayMilliseconds = 100;

        options.EnableGracefulShutdown = true;
        options.ShutdownTimeoutMilliseconds = 5_000;
        options.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
        options.WatchAzureWebJobsShutdownFile = false;

        options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.None;
        options.MaintenanceSoftGcFragmentationPercent = 0;
        options.MaintenanceHardGcFragmentationPercent = 0;
        options.MaintenanceCompactLohOnHardGc = false;

        return options;
    }
}