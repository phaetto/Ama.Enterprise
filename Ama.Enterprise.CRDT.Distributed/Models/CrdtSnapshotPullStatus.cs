namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Represents the server-side execution status of a paged CRDT shard snapshot pull request.
/// </summary>
public enum CrdtSnapshotPullStatus
{
    /// <summary>
    /// The requested shard snapshot page was successfully retrieved.
    /// </summary>
    Ok = 0,

    /// <summary>
    /// The responder replica does not host or retain snapshot data for the requested shard.
    /// </summary>
    ShardNotAvailable = 1,

    /// <summary>
    /// The responder replica has reached its concurrent snapshot serving limit and rejected the pull so the requester can fail over to another peer.
    /// </summary>
    Busy = 2
}