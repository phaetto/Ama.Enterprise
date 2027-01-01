namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="DistributedCrdtOptions"/> configurations to ensure logical boundaries,
/// non-negative intervals, and safe cross-property invariants before replica scopes initialize.
/// </summary>
public sealed class DistributedCrdtOptionsValidator : IValidateOptions<DistributedCrdtOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        List<string>? failures = null;

        if (!IsValidResidencyMode(options.DefaultDocumentResidencyMode))
        {
            AddFailure(ref failures, "DefaultDocumentResidencyMode must be a valid CrdtDocumentResidencyMode value.");
        }

        if (options.PackedDocumentLruCacheSize < 0)
        {
            AddFailure(ref failures, "PackedDocumentLruCacheSize cannot be negative.");
        }

        if (options.ActiveSyncDebounceMilliseconds < 0)
        {
            AddFailure(ref failures, "ActiveSyncDebounceMilliseconds cannot be negative.");
        }

        if (options.ActiveSyncMaxBatchSize < 0)
        {
            AddFailure(ref failures, "ActiveSyncMaxBatchSize cannot be negative.");
        }

        if (options.CheckpointIntervalSeconds <= 0)
        {
            AddFailure(ref failures, "CheckpointIntervalSeconds must be greater than zero.");
        }

        if (options.MaintenanceIntervalSeconds <= 0)
        {
            AddFailure(ref failures, "MaintenanceIntervalSeconds must be greater than zero.");
        }

        if (options.AntiEntropyIntervalSeconds <= 0)
        {
            AddFailure(ref failures, "AntiEntropyIntervalSeconds must be greater than zero.");
        }

        if (options.AntiEntropyInitialDelaySeconds < 0)
        {
            AddFailure(ref failures, "AntiEntropyInitialDelaySeconds cannot be negative.");
        }

        if (options.AntiEntropyInitialMaxJitterMilliseconds < 0)
        {
            AddFailure(ref failures, "AntiEntropyInitialMaxJitterMilliseconds cannot be negative.");
        }

        if (options.AntiEntropyStartupDurationSeconds < 0)
        {
            AddFailure(ref failures, "AntiEntropyStartupDurationSeconds cannot be negative.");
        }

        if (options.AntiEntropyStartupIntervalSeconds <= 0)
        {
            AddFailure(ref failures, "AntiEntropyStartupIntervalSeconds must be greater than zero.");
        }

        if (options.TopologyStabilizationDelayMilliseconds < 0)
        {
            AddFailure(ref failures, "TopologyStabilizationDelayMilliseconds cannot be negative.");
        }

        if (options.AntiEntropyBusyQueueThreshold < 0)
        {
            AddFailure(ref failures, "AntiEntropyBusyQueueThreshold cannot be negative.");
        }

        if (options.AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds < 0)
        {
            AddFailure(ref failures, "AntiEntropyAdaptiveDelayPerThousandItemsMilliseconds cannot be negative.");
        }

        if (options.AntiEntropyMaxAdaptiveIntervalSeconds < options.AntiEntropyIntervalSeconds)
        {
            AddFailure(ref failures, "AntiEntropyMaxAdaptiveIntervalSeconds must be greater than or equal to AntiEntropyIntervalSeconds.");
        }

        if (options.MaxConcurrentSnapshotPulls <= 0)
        {
            AddFailure(ref failures, "MaxConcurrentSnapshotPulls must be greater than zero.");
        }

        if (options.SnapshotPullPageSize <= 0)
        {
            AddFailure(ref failures, "SnapshotPullPageSize must be greater than zero.");
        }

        if (options.SnapshotPullMaxResponseBytes <= 0)
        {
            AddFailure(ref failures, "SnapshotPullMaxResponseBytes must be greater than zero.");
        }

        if (options.SnapshotPullTimeoutMilliseconds <= 0)
        {
            AddFailure(ref failures, "SnapshotPullTimeoutMilliseconds must be greater than zero.");
        }

        if (options.MaxServingConcurrentSnapshotPulls <= 0)
        {
            AddFailure(ref failures, "MaxServingConcurrentSnapshotPulls must be greater than zero.");
        }

        if (options.PeerEvictionTtlSeconds < 0)
        {
            AddFailure(ref failures, "PeerEvictionTtlSeconds cannot be negative.");
        }
        else if (options.PeerEvictionTtlSeconds > 0)
        {
            if (options.PeerEvictionTtlSeconds < options.AntiEntropyIntervalSeconds * 3)
            {
                AddFailure(ref failures, "PeerEvictionTtlSeconds must be at least 3 times the AntiEntropyIntervalSeconds to prevent peer topology oscillation.");
            }

            if (options.PeerEvictionTtlSeconds < options.MaintenanceIntervalSeconds)
            {
                AddFailure(ref failures, "PeerEvictionTtlSeconds must be greater than or equal to the MaintenanceIntervalSeconds as evictions are processed during maintenance cycles.");
            }
        }

        if (options.PeerTombstoneCooldownSeconds < 0)
        {
            AddFailure(ref failures, "PeerTombstoneCooldownSeconds cannot be negative.");
        }

        if (options.DynamicScopeIdleTtlSeconds < 0)
        {
            AddFailure(ref failures, "DynamicScopeIdleTtlSeconds cannot be negative.");
        }

        if (options.JournalSoftTrimThreshold < 0)
        {
            AddFailure(ref failures, "JournalSoftTrimThreshold cannot be negative.");
        }

        if (options.JournalHardTrimThreshold < 0)
        {
            AddFailure(ref failures, "JournalHardTrimThreshold cannot be negative.");
        }

        if (options.CompactionTtlSeconds < 0)
        {
            AddFailure(ref failures, "CompactionTtlSeconds cannot be negative.");
        }

        if (options.CompactionIntervalSeconds <= 0)
        {
            AddFailure(ref failures, "CompactionIntervalSeconds must be greater than zero.");
        }

        if (options.ShardReplicationFactor <= 0)
        {
            AddFailure(ref failures, "ShardReplicationFactor must be greater than zero.");
        }

        if (options.VirtualNodesPerReplica <= 0)
        {
            AddFailure(ref failures, "VirtualNodesPerReplica must be greater than zero.");
        }

        if (options.RpcTimeoutMilliseconds <= 0)
        {
            AddFailure(ref failures, "RpcTimeoutMilliseconds must be greater than zero.");
        }

        if (options.RpcMaxRetries <= 0)
        {
            AddFailure(ref failures, "RpcMaxRetries must be greater than zero.");
        }

        if (options.RpcRetryDelayMilliseconds < 0)
        {
            AddFailure(ref failures, "RpcRetryDelayMilliseconds cannot be negative.");
        }

        if (!IsValidJournalMode(options.JournalMode))
        {
            AddFailure(ref failures, "JournalMode must be a valid CrdtJournalMode value.");
        }

        if (options.WalChannelCapacity <= 0)
        {
            AddFailure(ref failures, "WalChannelCapacity must be greater than zero.");
        }

        if (options.WalMaxBatchSize <= 0)
        {
            AddFailure(ref failures, "WalMaxBatchSize must be greater than zero.");
        }

        if (options.WalFlushIntervalMilliseconds <= 0)
        {
            AddFailure(ref failures, "WalFlushIntervalMilliseconds must be greater than zero.");
        }

        if (options.InitializationMaxRetries <= 0)
        {
            AddFailure(ref failures, "InitializationMaxRetries must be greater than zero.");
        }

        if (options.InitializationRetryDelayMilliseconds < 0)
        {
            AddFailure(ref failures, "InitializationRetryDelayMilliseconds cannot be negative.");
        }

        if (options.ShutdownTimeoutMilliseconds <= 0)
        {
            AddFailure(ref failures, "ShutdownTimeoutMilliseconds must be greater than zero.");
        }

        if (!IsValidShutdownFlushMode(options.FlushModeOnShutdown))
        {
            AddFailure(ref failures, "FlushModeOnShutdown must be a valid CrdtShutdownFlushMode value.");
        }

        if (options.ShutdownPosixSignals == null)
        {
            AddFailure(ref failures, "ShutdownPosixSignals cannot be null.");
        }

        if (!IsValidMaintenanceGcMode(options.MaintenanceSoftGcMode))
        {
            AddFailure(ref failures, "MaintenanceSoftGcMode must be a valid CrdtMaintenanceGcMode value.");
        }

        if (options.MaintenanceSoftGcFragmentationPercent < 0 || options.MaintenanceSoftGcFragmentationPercent > 100)
        {
            AddFailure(ref failures, "MaintenanceSoftGcFragmentationPercent must be between 0 and 100.");
        }

        if (options.MaintenanceHardGcFragmentationPercent < 0 || options.MaintenanceHardGcFragmentationPercent > 100)
        {
            AddFailure(ref failures, "MaintenanceHardGcFragmentationPercent must be between 0 and 100.");
        }

        if (options.MaintenanceSoftGcMode != CrdtMaintenanceGcMode.None &&
            options.MaintenanceSoftGcFragmentationPercent > 0 &&
            options.MaintenanceHardGcFragmentationPercent > 0 &&
            options.MaintenanceHardGcFragmentationPercent < options.MaintenanceSoftGcFragmentationPercent)
        {
            AddFailure(ref failures, "MaintenanceHardGcFragmentationPercent must be greater than or equal to MaintenanceSoftGcFragmentationPercent when both thresholds are enabled.");
        }

        if (options.MaxCommandSpawnDepth <= 0)
        {
            AddFailure(ref failures, "MaxCommandSpawnDepth must be greater than zero.");
        }

        if (options.StripeWatchdogStallThresholdMilliseconds <= 0)
        {
            AddFailure(ref failures, "StripeWatchdogStallThresholdMilliseconds must be greater than zero.");
        }

        if (options.CommandStripeCount.HasValue && options.CommandStripeCount.Value <= 0)
        {
            AddFailure(ref failures, "CommandStripeCount must be greater than zero.");
        }

        return failures is { Count: > 0 }
            ? ValidateOptionsResult.Fail(failures)
            : ValidateOptionsResult.Success;
    }

    private static void AddFailure(ref List<string>? failures, string message)
    {
        failures ??= new List<string>();
        failures.Add(message);
    }

    private static bool IsValidResidencyMode(CrdtDocumentResidencyMode mode)
    {
        return mode >= CrdtDocumentResidencyMode.Unpacked && mode <= CrdtDocumentResidencyMode.FullySerialized;
    }

    private static bool IsValidJournalMode(CrdtJournalMode mode)
    {
        return mode >= CrdtJournalMode.Direct && mode <= CrdtJournalMode.DiskWal;
    }

    private static bool IsValidShutdownFlushMode(CrdtShutdownFlushMode mode)
    {
        return mode >= CrdtShutdownFlushMode.JournalOnly && mode <= CrdtShutdownFlushMode.FullSyncAndCheckpoint;
    }

    private static bool IsValidMaintenanceGcMode(CrdtMaintenanceGcMode mode)
    {
        return mode >= CrdtMaintenanceGcMode.None && mode <= CrdtMaintenanceGcMode.AggressiveCompactingGen2;
    }
}