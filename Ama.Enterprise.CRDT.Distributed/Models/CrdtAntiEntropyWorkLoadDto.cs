namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Data structure representing the current synchronization backlog, snapshot pull leases, and pipeline queue depth for a local CRDT replica scope.
/// Used by the anti-entropy service to throttle or scale intervals when operations, pull pages, or commands are in flight.
/// </summary>
public readonly record struct CrdtAntiEntropyWorkLoadDto : IEquatable<CrdtAntiEntropyWorkLoadDto>
{
    /// <summary>
    /// Gets a value indicating whether an anti-entropy synchronization, snapshot pull bootstrap, or pipeline drain is currently busy.
    /// </summary>
    public bool IsBusy { get; init; }

    /// <summary>
    /// Gets the total number of commands currently queued across the document pipeline and orchestrator channels.
    /// </summary>
    public int PendingQueueDepth { get; init; }

    /// <summary>
    /// Gets the estimated number of causal version operations that remain to be synchronized across known peers.
    /// </summary>
    public long EstimatedPendingSyncItems { get; init; }

    /// <summary>
    /// Gets the number of shard snapshot pull leases currently active or queued on this replica scope.
    /// </summary>
    public int ActiveSnapshotPullLeases { get; init; }

    /// <summary>
    /// Gets the estimated number of remaining documents or shards across active snapshot pull leases.
    /// </summary>
    public int RemainingSnapshotPullItems { get; init; }

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtAntiEntropyWorkLoadDto"/> struct.
    /// </summary>
    /// <param name="isBusy">Whether the local pipeline or anti-entropy loop is busy.</param>
    /// <param name="pendingQueueDepth">The current channel queue depth.</param>
    /// <param name="estimatedPendingSyncItems">The estimated number of pending causal operations across peers.</param>
    /// <param name="activeSnapshotPullLeases">The number of active shard snapshot pull leases.</param>
    /// <param name="remainingSnapshotPullItems">The estimated number of remaining items across active snapshot pulls.</param>
    public CrdtAntiEntropyWorkLoadDto(
        bool isBusy,
        int pendingQueueDepth,
        long estimatedPendingSyncItems,
        int activeSnapshotPullLeases = 0,
        int remainingSnapshotPullItems = 0)
    {
        IsBusy = isBusy;
        PendingQueueDepth = pendingQueueDepth;
        EstimatedPendingSyncItems = estimatedPendingSyncItems;
        ActiveSnapshotPullLeases = activeSnapshotPullLeases;
        RemainingSnapshotPullItems = remainingSnapshotPullItems;
    }

    /// <inheritdoc />
    public bool Equals(CrdtAntiEntropyWorkLoadDto other)
    {
        return IsBusy == other.IsBusy &&
               PendingQueueDepth == other.PendingQueueDepth &&
               EstimatedPendingSyncItems == other.EstimatedPendingSyncItems &&
               ActiveSnapshotPullLeases == other.ActiveSnapshotPullLeases &&
               RemainingSnapshotPullItems == other.RemainingSnapshotPullItems;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            IsBusy,
            PendingQueueDepth,
            EstimatedPendingSyncItems,
            ActiveSnapshotPullLeases,
            RemainingSnapshotPullItems);
    }
}