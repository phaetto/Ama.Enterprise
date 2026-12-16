namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Represents the outcome of a registry catalog or consistent-hash ring reconciliation pass.
/// </summary>
public readonly record struct CrdtTopologyReconcileOutcomeDto : IEquatable<CrdtTopologyReconcileOutcomeDto>
{
    /// <summary>
    /// Gets a value indicating whether any active local document was promoted, demoted, or deleted during the pass.
    /// </summary>
    public bool TopologyChanged { get; }

    /// <summary>
    /// Gets the number of documents promoted into active local memory.
    /// </summary>
    public int PromotedCount { get; }

    /// <summary>
    /// Gets the number of documents demoted from active local memory due to shard ownership transfer.
    /// </summary>
    public int DemotedCount { get; }

    /// <summary>
    /// Gets the number of tombstoned documents removed from active local memory and storage.
    /// </summary>
    public int DeletedCount { get; }

    /// <summary>
    /// Gets the captured topology epoch after completing the reconciliation pass.
    /// </summary>
    public RingTopologyEpochDto ReconciledEpoch { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtTopologyReconcileOutcomeDto"/> struct.
    /// </summary>
    /// <param name="topologyChanged">Indicates whether the active local document matrix changed.</param>
    /// <param name="promotedCount">The number of promoted documents.</param>
    /// <param name="demotedCount">The number of demoted documents.</param>
    /// <param name="deletedCount">The number of deleted tombstoned documents.</param>
    /// <param name="reconciledEpoch">The topology epoch captured at completion.</param>
    public CrdtTopologyReconcileOutcomeDto(
        bool topologyChanged,
        int promotedCount,
        int demotedCount,
        int deletedCount,
        RingTopologyEpochDto reconciledEpoch)
    {
        TopologyChanged = topologyChanged;
        PromotedCount = promotedCount;
        DemotedCount = demotedCount;
        DeletedCount = deletedCount;
        ReconciledEpoch = reconciledEpoch;
    }

    /// <inheritdoc />
    public bool Equals(CrdtTopologyReconcileOutcomeDto other)
    {
        return TopologyChanged == other.TopologyChanged &&
               PromotedCount == other.PromotedCount &&
               DemotedCount == other.DemotedCount &&
               DeletedCount == other.DeletedCount &&
               ReconciledEpoch.Equals(other.ReconciledEpoch);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(TopologyChanged, PromotedCount, DemotedCount, DeletedCount, ReconciledEpoch);
    }
}