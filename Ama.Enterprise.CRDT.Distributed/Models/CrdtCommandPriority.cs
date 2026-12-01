namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Defines the execution priority lane for commands processed by the shared shard-affinitized command stripe pool.
/// </summary>
public enum CrdtCommandPriority
{
    /// <summary>
    /// High priority lane reserved for zero-latency control plane commands, topology evaluations, initialization, and snapshot reads.
    /// </summary>
    High = 0,

    /// <summary>
    /// Normal priority lane used for live data plane mutations (intents and patches).
    /// </summary>
    Normal = 1,

    /// <summary>
    /// Low priority lane used for background maintenance, journal replays, metadata compaction, replica eviction, and anti-entropy snapshot ingestion.
    /// </summary>
    Low = 2
}