namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Configuration options for the Distributed CRDT module.
/// </summary>
public sealed class DistributedCrdtOptions : IEquatable<DistributedCrdtOptions>
{
    /// <summary>
    /// Gets or sets a value indicating whether active mode is enabled.
    /// When enabled, local state changes trigger an immediate network sync broadcast,
    /// bypassing the regular anti-entropy delay.
    /// </summary>
    public bool ActiveSyncEnabled { get; set; }

    /// <summary>
    /// Gets or sets the default in-memory residency representation for distributed CRDT documents
    /// when a specific document type does not specify an explicit override.
    /// Defaults to <see cref="CrdtDocumentResidencyMode.Unpacked"/>.
    /// </summary>
    public CrdtDocumentResidencyMode DefaultDocumentResidencyMode { get; set; } = CrdtDocumentResidencyMode.Unpacked;

    /// <summary>
    /// Gets or sets the maximum number of <see cref="CrdtDocumentResidencyMode.PackedMetadata"/> and
    /// <see cref="CrdtDocumentResidencyMode.FullySerialized"/> documents kept unpacked in the hot in-memory LRU cache.
    /// When set to a value greater than 0, hot documents avoid repeated unpack/pack serialization overhead during bursts of reads and writes,
    /// and are automatically packed back into pooled byte buffers when evicted as Least Recently Used.
    /// Defaults to 0 (disabled, meaning packed documents pack immediately after every access). Must be non-negative.
    /// </summary>
    public int PackedDocumentLruCacheSize { get; set; } = 0;

    /// <summary>
    /// Gets or sets the fixed coalescing window in milliseconds for Active Sync broadcasts.
    /// When greater than 0, rapid successive operations are buffered and broadcasted as a single combined patch once the window elapses
    /// from the first buffered operation (fixed-window throttle, not a resetting trailing-edge debounce), or earlier if
    /// <see cref="ActiveSyncMaxBatchSize"/> is reached.
    /// This prevents network broadcast storms, socket saturation, and unbounded buffer starvation under sustained write loads.
    /// Defaults to 50 milliseconds (yielding at least 20 flushes per second under sustained writes, or more when max batch size triggers).
    /// Set to 0 for legacy immediate broadcasts. Must be non-negative.
    /// </summary>
    public int ActiveSyncDebounceMilliseconds { get; set; } = 50;

    /// <summary>
    /// Gets or sets the maximum number of buffered operations per document before an Active Sync broadcast is flushed immediately,
    /// without waiting for <see cref="ActiveSyncDebounceMilliseconds"/> to elapse.
    /// This bounds per-document buffer memory and keeps Global Minimum Version Vector (GMVV) progression steady under intense write bursts.
    /// Only applies when <see cref="ActiveSyncEnabled"/> is true and <see cref="ActiveSyncDebounceMilliseconds"/> is greater than 0.
    /// Defaults to 250 operations. Set to 0 to disable batch-size flushing (time-window flushing only). Must be non-negative.
    /// </summary>
    public int ActiveSyncMaxBatchSize { get; set; } = 250;

    /// <summary>
    /// Gets or sets the interval in seconds at which the background checkpoint service periodically saves the in-memory state to persistent storage.
    /// Defaults to 30 seconds. Must be greater than 0.
    /// </summary>
    public int CheckpointIntervalSeconds { get; set; } = 30;

    /// <summary>
    /// Gets or sets the interval in seconds at which the background maintenance service periodically trims the journal bounds and evicts dead peers.
    /// Defaults to 60 seconds. Must be greater than 0.
    /// </summary>
    public int MaintenanceIntervalSeconds { get; set; } = 60;

    /// <summary>
    /// Gets or sets the initial delay in seconds before the anti-entropy background service starts broadcasting.
    /// Defaults to 5 seconds. Must be non-negative.
    /// </summary>
    public int AntiEntropyInitialDelaySeconds { get; set; } = 5;

    /// <summary>
    /// Gets or sets the maximum jitter in milliseconds added to the initial delay before the anti-entropy background service starts broadcasting.
    /// This prevents multiple nodes from simultaneously starting their synchronization loops avoiding network broadcast spikes.
    /// Defaults to 1000 milliseconds. Must be non-negative.
    /// </summary>
    public int AntiEntropyInitialMaxJitterMilliseconds { get; set; } = 1000;

    /// <summary>
    /// Gets or sets the interval in seconds between anti-entropy synchronization rounds.
    /// Defaults to 15 seconds. Must be greater than 0.
    /// </summary>
    public int AntiEntropyIntervalSeconds { get; set; } = 15;

    /// <summary>
    /// Gets or sets the duration in seconds for the initial startup fast-sync phase.
    /// During this period, anti-entropy syncs operate at a more frequent interval to quickly converge with the network.
    /// Defaults to 120 seconds. Set to 0 to disable the startup fast-sync phase.
    /// </summary>
    public int AntiEntropyStartupDurationSeconds { get; set; } = 120;

    /// <summary>
    /// Gets or sets the interval in seconds between anti-entropy synchronization rounds during the startup fast-sync phase.
    /// Defaults to 2 seconds. Must be greater than 0.
    /// </summary>
    public int AntiEntropyStartupIntervalSeconds { get; set; } = 2;

    /// <summary>
    /// Gets or sets the debounce window in milliseconds after a peer joins a sharded cluster before triggering an anti-entropy data shard sync.
    /// During this window, joining peers immediately exchange replica identity announcements and the system registry shard to populate the consistent hash ring,
    /// while deferring user data shard evaluations and snapshots until peer discovery stabilizes.
    /// Defaults to 500 milliseconds. Set to 0 to disable stabilization debouncing.
    /// </summary>
    public int TopologyStabilizationDelayMilliseconds { get; set; } = 500;

    /// <summary>
    /// Gets or sets the pending command queue depth threshold (across the document and orchestrator channels)
    /// above which the anti-entropy service skips dispatching a new state sync cycle to avoid overwhelming the node.
    /// Defaults to 100. Set to 0 to disable queue depth throttling.
    /// </summary>
    public int AntiEntropyBusyQueueThreshold { get; set; } = 100;

    /// <summary>
    /// Gets or sets the adaptive delay in milliseconds added to the next anti-entropy cycle per 1,000 pending operations or queued commands.
    /// When thousands of items are waiting to sync, this dynamically stretches the interval so in-flight batches can finish processing.
    /// Defaults to 1000 milliseconds (1 second per 1,000 items). Set to 0 to disable adaptive backlog scaling.
    /// </summary>
    public int AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds { get; set; } = 1000;

    /// <summary>
    /// Gets or sets the maximum adaptive interval in seconds between anti-entropy synchronization rounds when under heavy backlog load.
    /// Defaults to 60 seconds. Must be greater than or equal to <see cref="AntiEntropyIntervalSeconds"/>.
    /// </summary>
    public int AntiEntropyMaxAdaptiveIntervalSeconds { get; set; } = 60;

    /// <summary>
    /// Gets or sets the maximum number of concurrent shard snapshot pull streams that this replica may execute simultaneously
    /// during cold-start bootstrap or consistent-hash ring rebalancing.
    /// Bounding receiver pull concurrency prevents inbound socket saturation and Large Object Heap (LOH) allocation spikes.
    /// Defaults to 4. Must be greater than 0.
    /// </summary>
    public int MaxConcurrentSnapshotPulls { get; set; } = 4;

    /// <summary>
    /// Gets or sets the maximum number of serialized CRDT documents requested in a single paged snapshot pull RPC.
    /// Defaults to 25 documents per page. Must be greater than 0.
    /// </summary>
    public int SnapshotPullPageSize { get; set; } = 25;

    /// <summary>
    /// Gets or sets the soft maximum serialized byte budget for a single snapshot pull response page.
    /// If the next document at the page cursor exceeds this limit on its own, it is returned as a single-document page so paging always progresses.
    /// Defaults to 4,194,304 bytes (4 MiB). Must be greater than 0.
    /// </summary>
    public int SnapshotPullMaxResponseBytes { get; set; } = 4 * 1024 * 1024;

    /// <summary>
    /// Gets or sets the timeout in milliseconds for an individual paged snapshot pull RPC request before the pull lease fails over to another eligible peer.
    /// Defaults to 15,000 milliseconds (15 seconds). Must be greater than 0.
    /// </summary>
    public int SnapshotPullTimeoutMilliseconds { get; set; } = 15_000;

    /// <summary>
    /// Gets or sets the maximum number of concurrent inbound snapshot pull requests that this replica will actively serialize and serve at once.
    /// Requests exceeding this admission cap immediately receive a <see cref="CrdtSnapshotPullStatus.Busy"/> response so pulling nodes spread load across other replicas.
    /// Defaults to 8. Must be greater than 0.
    /// </summary>
    public int MaxServingConcurrentSnapshotPulls { get; set; } = 8;

    /// <summary>
    /// Gets or sets the Time-To-Live (TTL) in seconds before a peer is considered dead and its state is evicted from the local cluster map and document metadata.
    /// Defaults to 0 (is disabled). Set to an int (something long like TimeSpan.FromDays(7).TotalSeconds) to enable peer eviction in volatile networks.
    /// If enabled (> 0), must be at least 3x the <see cref="AntiEntropyIntervalSeconds"/> and >= <see cref="MaintenanceIntervalSeconds"/> to prevent structural cluster oscillation.
    /// </summary>
    public int PeerEvictionTtlSeconds { get; set; } = 0;

    /// <summary>
    /// Gets or sets the cooldown duration in seconds before a tombstoned replica is entirely purged from the cluster state tracking maps.
    /// This allows its structural bounds to be safely forgotten avoiding endless scaling journal bloat.
    /// Defaults to 0 (disabled, meaning tombstones remain indefinitely until manually removed or the process restarts without persistence).
    /// </summary>
    public int PeerTombstoneCooldownSeconds { get; set; } = 0;

    /// <summary>
    /// Gets or sets the Time-To-Live (TTL) in seconds after which an idle dynamic scope (<c>{hostReplicaId}@{scopeId}</c>)
    /// is flushed, checkpointed, and evicted from memory. Pinned host scopes registered at startup are never evicted.
    /// Defaults to 0 (disabled, meaning dynamic scopes remain in memory indefinitely).
    /// </summary>
    public int DynamicScopeIdleTtlSeconds { get; set; } = 0;

    /// <summary>
    /// Gets or sets the soft threshold limit for the total number of operations kept in the background journal.
    /// When this limit is exceeded, an aggressive trim is forced utilizing the local version vector in the background,
    /// seamlessly offloading lagging peer synchronization entirely to fallback Snapshot mechanisms.
    /// Defaults to 5000. Set to 0 to disable forced limits (relying strictly on safe GMVV trims).
    /// </summary>
    public int JournalSoftTrimThreshold { get; set; } = 5000;

    /// <summary>
    /// Gets or sets the hard threshold limit for the total number of operations kept in the background journal.
    /// When this limit is exceeded, incoming operations will be actively throttled, yielding the thread 
    /// to apply natural backpressure while the background trim processes, preventing memory death spirals.
    /// Defaults to 10000. Set to 0 to disable hard limits.
    /// </summary>
    public int JournalHardTrimThreshold { get; set; } = 10000;

    /// <summary>
    /// Gets or sets the Time-To-Live (TTL) in seconds for CRDT metadata compaction.
    /// When operations exceed this age, their associated metadata (like tombstones) is eligible for garbage collection.
    /// Defaults to 0 (compaction disabled).
    /// </summary>
    public int CompactionTtlSeconds { get; set; } = 0;

    /// <summary>
    /// Gets or sets the interval in seconds at which the background compaction service periodically compacts CRDT metadata across active documents.
    /// Defaults to 300 seconds (5 minutes). Must be greater than 0.
    /// </summary>
    public int CompactionIntervalSeconds { get; set; } = 300;

    /// <summary>
    /// Gets or sets a value indicating whether to avoid blind checkpoint writes to storage.
    /// When enabled, the checkpoint service will maintain an in-memory last-known state cache 
    /// and skip storage saves if the payload has not mutated.
    /// Defaults to false.
    /// </summary>
    public bool AvoidBlindCheckpointWrites { get; set; } = false;

    /// <summary>
    /// Gets or sets the maximum capacity of the lock-free document and orchestrator channels.
    /// When set to 0 or negative, the channel is unbounded.
    /// When set to a positive value, the channel is bounded to prevent unbounded memory growth under heavy load.
    /// Defaults to 100.
    /// </summary>
    public int ChannelCapacity { get; set; } = 100;

    /// <summary>
    /// Gets or sets the target replication factor determining how many active replica nodes should host a given isolated shard.
    /// Used by the consistent hashing distribution manager to enforce data redundancy automatically across distributed networks.
    /// Defaults to 3. Must be greater than 0.
    /// </summary>
    public int ShardReplicationFactor { get; set; } = 3;

    /// <summary>
    /// Gets or sets the number of virtual nodes (vnodes) to generate per active replica on the hash ring.
    /// Higher values provide better uniform data distribution at the cost of slight memory overhead resolving data density naturally.
    /// Defaults to 100. Must be greater than 0.
    /// </summary>
    public int VirtualNodesPerReplica { get; set; } = 100;

    /// <summary>
    /// Gets or sets a value indicating whether standard hash ring sharding is enabled.
    /// When disabled (false, the default), all active network nodes will treat every instantiated distributed CRDT document as a local shard natively, bypassing distribution bounds entirely.
    /// </summary>
    public bool EnableSharding { get; set; } = false;

    /// <summary>
    /// Gets or sets the timeout in milliseconds for outbound RPC requests (reads and acknowledged intent forwarding).
    /// Defaults to 5000 milliseconds. Must be greater than 0.
    /// </summary>
    public int RpcTimeoutMilliseconds { get; set; } = 5000;

    /// <summary>
    /// Gets or sets the maximum number of retry and failover attempts when forwarding an acknowledged intent or reading state from a remote shard.
    /// Defaults to 3. Must be greater than 0.
    /// </summary>
    public int RpcMaxRetries { get; set; } = 3;

    /// <summary>
    /// Gets or sets the base backoff delay in milliseconds between RPC retry attempts.
    /// Defaults to 50 milliseconds. Must be non-negative.
    /// </summary>
    public int RpcRetryDelayMilliseconds { get; set; } = 50;

    /// <summary>
    /// Gets or sets the journaling strategy used when persisting CRDT operations.
    /// Defaults to <see cref="CrdtJournalMode.Direct"/>.
    /// </summary>
    public CrdtJournalMode JournalMode { get; set; } = CrdtJournalMode.Direct;

    /// <summary>
    /// Gets or sets the maximum number of uncommitted operations buffered in the WAL channel before applying backpressure to writers.
    /// Should be at least as large as <see cref="WalMaxBatchSize"/> (ideally 2x or more) so writers can stage subsequent operations while a batch is flushing.
    /// Defaults to 1000. Must be greater than 0.
    /// </summary>
    public int WalChannelCapacity { get; set; } = 1_000;

    /// <summary>
    /// Gets or sets the maximum number of journaled operations flushed in a single batch to the underlying storage.
    /// Defaults to 500. Must be greater than 0.
    /// </summary>
    public int WalMaxBatchSize { get; set; } = 500;

    /// <summary>
    /// Gets or sets the maximum time in milliseconds to wait for a batch to fill before flushing available operations.
    /// Defaults to 50 milliseconds. Must be greater than 0.
    /// </summary>
    public int WalFlushIntervalMilliseconds { get; set; } = 50;

    /// <summary>
    /// Gets or sets the local directory path used when <see cref="JournalMode"/> is set to <see cref="CrdtJournalMode.DiskWal"/>.
    /// When null or empty, defaults to a subdirectory in the system temporary folder.
    /// </summary>
    public string? WalDirectoryPath { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of retry attempts when initializing a replica scope during startup.
    /// If all attempts fail, the initialization service throws an exception to fail application startup.
    /// Defaults to 3. Must be greater than 0.
    /// </summary>
    public int InitializationMaxRetries { get; set; } = 3;

    /// <summary>
    /// Gets or sets the base delay in milliseconds between replica initialization retry attempts.
    /// Defaults to 1000 milliseconds. Must be non-negative.
    /// </summary>
    public int InitializationRetryDelayMilliseconds { get; set; } = 1000;

    /// <summary>
    /// Gets or sets a value indicating whether automatic OS and host shutdown signal interception and flushing are enabled.
    /// Defaults to true.
    /// </summary>
    public bool EnableGracefulShutdown { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum time in milliseconds allowed for the shutdown flush pipeline to complete before aborting.
    /// Defaults to 25000 milliseconds (25 seconds) to fit within standard 30-second container and cloud termination windows.
    /// Must be greater than 0.
    /// </summary>
    public int ShutdownTimeoutMilliseconds { get; set; } = 25_000;

    /// <summary>
    /// Gets or sets the persistence strategy executed during shutdown.
    /// Defaults to <see cref="CrdtShutdownFlushMode.JournalAndCheckpoints"/>.
    /// </summary>
    public CrdtShutdownFlushMode FlushModeOnShutdown { get; set; } = CrdtShutdownFlushMode.JournalAndCheckpoints;

    /// <summary>
    /// Gets or sets the list of POSIX signals that trigger a flush and application shutdown on supported operating systems.
    /// Supported values include "SIGTERM", "SIGINT", "SIGQUIT", "SIGHUP", "SIGUSR1", and "SIGUSR2".
    /// Defaults to "SIGTERM", "SIGINT", and "SIGQUIT".
    /// </summary>
    public IList<string> ShutdownPosixSignals { get; set; } =
    [
        "SIGTERM",
        "SIGINT",
        "SIGQUIT"
    ];

    /// <summary>
    /// Gets or sets a value indicating whether to monitor the Azure WebJobs / App Service shutdown sentinel file
    /// specified by the <c>WEBJOBS_SHUTDOWN_FILE</c> environment variable.
    /// Defaults to true.
    /// </summary>
    public bool WatchAzureWebJobsShutdownFile { get; set; } = true;

    /// <summary>
    /// Gets or sets an optional explicit file path override for the Azure WebJobs / App Service shutdown sentinel file.
    /// When configured with a non-empty path, the shutdown service monitors this file path before falling back
    /// to the process-wide <c>WEBJOBS_SHUTDOWN_FILE</c> environment variable.
    /// Defaults to <see langword="null"/>.
    /// </summary>
    public string? AzureWebJobsShutdownFilePathOverride { get; set; }

    /// <summary>
    /// Gets or sets the routine (soft) garbage collection mode executed at the end of every background maintenance cycle,
    /// or when the managed heap fragmentation percentage exceeds <see cref="MaintenanceSoftGcFragmentationPercent"/>.
    /// Defaults to <see cref="CrdtMaintenanceGcMode.None"/>.
    /// </summary>
    public CrdtMaintenanceGcMode MaintenanceSoftGcMode { get; set; } = CrdtMaintenanceGcMode.None;

    /// <summary>
    /// Gets or sets the managed heap fragmentation percentage (<c>GC.GetGCMemoryInfo().FragmentedBytes / HeapSizeBytes * 100</c>)
    /// above which the configured <see cref="MaintenanceSoftGcMode"/> is triggered during a maintenance cycle to keep memory tight and ease defragmentation.
    /// When set to 0, the soft GC mode (if not <see cref="CrdtMaintenanceGcMode.None"/>) runs at the end of every maintenance cycle.
    /// Defaults to 0. Must be between 0 and 100.
    /// </summary>
    public int MaintenanceSoftGcFragmentationPercent { get; set; } = 0;

    /// <summary>
    /// Gets or sets the managed heap fragmentation percentage (<c>GC.GetGCMemoryInfo().FragmentedBytes / HeapSizeBytes * 100</c>)
    /// above which an aggressive Generation 2 garbage collection is forced at the end of a maintenance cycle
    /// to compact fragmented heaps and return uncommitted pages to the OS.
    /// Defaults to 0 (disabled). Must be between 0 and 100.
    /// </summary>
    public int MaintenanceHardGcFragmentationPercent { get; set; } = 0;

    /// <summary>
    /// Gets or sets a value indicating whether to compact the Large Object Heap (LOH) and small object heaps
    /// when a hard Generation 2 garbage collection is triggered by the maintenance service.
    /// Defaults to true.
    /// </summary>
    public bool MaintenanceCompactLohOnHardGc { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether the command stripe pool fails fast with an <see cref="System.InvalidOperationException"/>
    /// whenever an active stripe worker synchronously awaits a command targeting a different worker stripe,
    /// an observer callback synchronously awaits an acknowledged pipeline command, or either invokes a cross-stripe flush barrier.
    /// Defaults to <see langword="true"/> in <c>DEBUG</c> builds and <see langword="false"/> in <c>RELEASE</c> builds.
    /// </summary>
#if DEBUG
    public bool ThrowOnCrossStripeSynchronousWait { get; set; } = true;
#else
    public bool ThrowOnCrossStripeSynchronousWait { get; set; } = false;
#endif

    /// <summary>
    /// Gets or sets the maximum allowed nested command cascade spawn depth before a runaway command loop diagnostic is triggered.
    /// Defaults to 8. Must be greater than 0.
    /// </summary>
    public int MaxCommandSpawnDepth { get; set; } = 8;

    /// <summary>
    /// Gets or sets a value indicating whether exceeding <see cref="MaxCommandSpawnDepth"/> throws an <see cref="System.InvalidOperationException"/>
    /// in addition to logging a critical lineage diagnostic.
    /// Defaults to <see langword="true"/> in <c>DEBUG</c> builds and <see langword="false"/> in <c>RELEASE</c> builds.
    /// </summary>
#if DEBUG
    public bool ThrowOnMaxCommandSpawnDepthExceeded { get; set; } = true;
#else
    public bool ThrowOnMaxCommandSpawnDepthExceeded { get; set; } = false;
#endif

    /// <summary>
    /// Gets or sets a value indicating whether the lightweight background stripe deadlock watchdog timer is enabled
    /// to inspect worker stripes stalled on a single command while stripe queues are non-empty.
    /// Defaults to <see langword="true"/> in <c>DEBUG</c> builds and <see langword="false"/> in <c>RELEASE</c> builds.
    /// </summary>
#if DEBUG
    public bool EnableStripeWatchdog { get; set; } = true;
#else
    public bool EnableStripeWatchdog { get; set; } = false;
#endif

    /// <summary>
    /// Gets or sets the duration in milliseconds after which an actively executing stripe command is reported by the watchdog
    /// when stripe queues are non-empty.
    /// Defaults to 5,000 milliseconds (5 seconds). Must be greater than 0.
    /// </summary>
    public int StripeWatchdogStallThresholdMilliseconds { get; set; } = 5_000;

    /// <summary>
    /// Gets or sets an optional explicit number of background worker stripes for the document command stripe pool.
    /// When <see langword="null"/>, defaults to <c>Math.Max(4, Environment.ProcessorCount * 2)</c>.
    /// When specified, must be greater than 0.
    /// </summary>
    public int? CommandStripeCount { get; set; }

    /// <inheritdoc />
    public bool Equals(DistributedCrdtOptions? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return ActiveSyncEnabled == other.ActiveSyncEnabled &&
               DefaultDocumentResidencyMode == other.DefaultDocumentResidencyMode &&
               PackedDocumentLruCacheSize == other.PackedDocumentLruCacheSize &&
               ActiveSyncDebounceMilliseconds == other.ActiveSyncDebounceMilliseconds &&
               ActiveSyncMaxBatchSize == other.ActiveSyncMaxBatchSize &&
               CheckpointIntervalSeconds == other.CheckpointIntervalSeconds &&
               MaintenanceIntervalSeconds == other.MaintenanceIntervalSeconds &&
               AntiEntropyInitialDelaySeconds == other.AntiEntropyInitialDelaySeconds &&
               AntiEntropyInitialMaxJitterMilliseconds == other.AntiEntropyInitialMaxJitterMilliseconds &&
               AntiEntropyIntervalSeconds == other.AntiEntropyIntervalSeconds &&
               AntiEntropyStartupDurationSeconds == other.AntiEntropyStartupDurationSeconds &&
               AntiEntropyStartupIntervalSeconds == other.AntiEntropyStartupIntervalSeconds &&
               TopologyStabilizationDelayMilliseconds == other.TopologyStabilizationDelayMilliseconds &&
               AntiEntropyBusyQueueThreshold == other.AntiEntropyBusyQueueThreshold &&
               AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds == other.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds &&
               AntiEntropyMaxAdaptiveIntervalSeconds == other.AntiEntropyMaxAdaptiveIntervalSeconds &&
               MaxConcurrentSnapshotPulls == other.MaxConcurrentSnapshotPulls &&
               SnapshotPullPageSize == other.SnapshotPullPageSize &&
               SnapshotPullMaxResponseBytes == other.SnapshotPullMaxResponseBytes &&
               SnapshotPullTimeoutMilliseconds == other.SnapshotPullTimeoutMilliseconds &&
               MaxServingConcurrentSnapshotPulls == other.MaxServingConcurrentSnapshotPulls &&
               PeerEvictionTtlSeconds == other.PeerEvictionTtlSeconds &&
               PeerTombstoneCooldownSeconds == other.PeerTombstoneCooldownSeconds &&
               DynamicScopeIdleTtlSeconds == other.DynamicScopeIdleTtlSeconds &&
               JournalSoftTrimThreshold == other.JournalSoftTrimThreshold &&
               JournalHardTrimThreshold == other.JournalHardTrimThreshold &&
               CompactionTtlSeconds == other.CompactionTtlSeconds &&
               CompactionIntervalSeconds == other.CompactionIntervalSeconds &&
               AvoidBlindCheckpointWrites == other.AvoidBlindCheckpointWrites &&
               ChannelCapacity == other.ChannelCapacity &&
               ShardReplicationFactor == other.ShardReplicationFactor &&
               VirtualNodesPerReplica == other.VirtualNodesPerReplica &&
               EnableSharding == other.EnableSharding &&
               RpcTimeoutMilliseconds == other.RpcTimeoutMilliseconds &&
               RpcMaxRetries == other.RpcMaxRetries &&
               RpcRetryDelayMilliseconds == other.RpcRetryDelayMilliseconds &&
               JournalMode == other.JournalMode &&
               WalChannelCapacity == other.WalChannelCapacity &&
               WalMaxBatchSize == other.WalMaxBatchSize &&
               WalFlushIntervalMilliseconds == other.WalFlushIntervalMilliseconds &&
               string.Equals(WalDirectoryPath, other.WalDirectoryPath, StringComparison.Ordinal) &&
               InitializationMaxRetries == other.InitializationMaxRetries &&
               InitializationRetryDelayMilliseconds == other.InitializationRetryDelayMilliseconds &&
               EnableGracefulShutdown == other.EnableGracefulShutdown &&
               ShutdownTimeoutMilliseconds == other.ShutdownTimeoutMilliseconds &&
               FlushModeOnShutdown == other.FlushModeOnShutdown &&
               AreStringListsEqual(ShutdownPosixSignals, other.ShutdownPosixSignals) &&
               WatchAzureWebJobsShutdownFile == other.WatchAzureWebJobsShutdownFile &&
               string.Equals(AzureWebJobsShutdownFilePathOverride, other.AzureWebJobsShutdownFilePathOverride, StringComparison.Ordinal) &&
               MaintenanceSoftGcMode == other.MaintenanceSoftGcMode &&
               MaintenanceSoftGcFragmentationPercent == other.MaintenanceSoftGcFragmentationPercent &&
               MaintenanceHardGcFragmentationPercent == other.MaintenanceHardGcFragmentationPercent &&
               MaintenanceCompactLohOnHardGc == other.MaintenanceCompactLohOnHardGc &&
               ThrowOnCrossStripeSynchronousWait == other.ThrowOnCrossStripeSynchronousWait &&
               MaxCommandSpawnDepth == other.MaxCommandSpawnDepth &&
               ThrowOnMaxCommandSpawnDepthExceeded == other.ThrowOnMaxCommandSpawnDepthExceeded &&
               EnableStripeWatchdog == other.EnableStripeWatchdog &&
               StripeWatchdogStallThresholdMilliseconds == other.StripeWatchdogStallThresholdMilliseconds &&
               CommandStripeCount == other.CommandStripeCount;
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as DistributedCrdtOptions);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(ActiveSyncEnabled);
        hash.Add(DefaultDocumentResidencyMode);
        hash.Add(PackedDocumentLruCacheSize);
        hash.Add(ActiveSyncDebounceMilliseconds);
        hash.Add(ActiveSyncMaxBatchSize);
        hash.Add(CheckpointIntervalSeconds);
        hash.Add(MaintenanceIntervalSeconds);
        hash.Add(AntiEntropyInitialDelaySeconds);
        hash.Add(AntiEntropyInitialMaxJitterMilliseconds);
        hash.Add(AntiEntropyIntervalSeconds);
        hash.Add(AntiEntropyStartupDurationSeconds);
        hash.Add(AntiEntropyStartupIntervalSeconds);
        hash.Add(TopologyStabilizationDelayMilliseconds);
        hash.Add(AntiEntropyBusyQueueThreshold);
        hash.Add(AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds);
        hash.Add(AntiEntropyMaxAdaptiveIntervalSeconds);
        hash.Add(MaxConcurrentSnapshotPulls);
        hash.Add(SnapshotPullPageSize);
        hash.Add(SnapshotPullMaxResponseBytes);
        hash.Add(SnapshotPullTimeoutMilliseconds);
        hash.Add(MaxServingConcurrentSnapshotPulls);
        hash.Add(PeerEvictionTtlSeconds);
        hash.Add(PeerTombstoneCooldownSeconds);
        hash.Add(DynamicScopeIdleTtlSeconds);
        hash.Add(JournalSoftTrimThreshold);
        hash.Add(JournalHardTrimThreshold);
        hash.Add(CompactionTtlSeconds);
        hash.Add(CompactionIntervalSeconds);
        hash.Add(AvoidBlindCheckpointWrites);
        hash.Add(ChannelCapacity);
        hash.Add(ShardReplicationFactor);
        hash.Add(VirtualNodesPerReplica);
        hash.Add(EnableSharding);
        hash.Add(RpcTimeoutMilliseconds);
        hash.Add(RpcMaxRetries);
        hash.Add(RpcRetryDelayMilliseconds);
        hash.Add(JournalMode);
        hash.Add(WalChannelCapacity);
        hash.Add(WalMaxBatchSize);
        hash.Add(WalFlushIntervalMilliseconds);
        hash.Add(WalDirectoryPath, StringComparer.Ordinal);
        hash.Add(InitializationMaxRetries);
        hash.Add(InitializationRetryDelayMilliseconds);
        hash.Add(EnableGracefulShutdown);
        hash.Add(ShutdownTimeoutMilliseconds);
        hash.Add(FlushModeOnShutdown);

        if (ShutdownPosixSignals is not null)
        {
            hash.Add(ShutdownPosixSignals.Count);
            for (int i = 0; i < ShutdownPosixSignals.Count; i++)
            {
                hash.Add(ShutdownPosixSignals[i], StringComparer.Ordinal);
            }
        }
        else
        {
            hash.Add(-1);
        }

        hash.Add(WatchAzureWebJobsShutdownFile);
        hash.Add(AzureWebJobsShutdownFilePathOverride, StringComparer.Ordinal);
        hash.Add(MaintenanceSoftGcMode);
        hash.Add(MaintenanceSoftGcFragmentationPercent);
        hash.Add(MaintenanceHardGcFragmentationPercent);
        hash.Add(MaintenanceCompactLohOnHardGc);
        hash.Add(ThrowOnCrossStripeSynchronousWait);
        hash.Add(MaxCommandSpawnDepth);
        hash.Add(ThrowOnMaxCommandSpawnDepthExceeded);
        hash.Add(EnableStripeWatchdog);
        hash.Add(StripeWatchdogStallThresholdMilliseconds);
        hash.Add(CommandStripeCount);
        return hash.ToHashCode();
    }

    private static bool AreStringListsEqual(IList<string>? left, IList<string>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        for (int i = 0; i < left.Count; i++)
        {
            if (!string.Equals(left[i], right[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }
}