namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Defines the garbage collection strategy executed at the end of a CRDT background maintenance cycle.
/// </summary>
public enum CrdtMaintenanceGcMode
{
    /// <summary>
    /// No explicit garbage collection is triggered by the maintenance service.
    /// </summary>
    None = 0,

    /// <summary>
    /// Triggers a lightweight, non-blocking, optimized Generation 1 garbage collection (<see cref="System.GCCollectionMode.Optimized"/>)
    /// to reclaim ephemeral allocations from trimming and serialization without pausing the application.
    /// </summary>
    SoftOptimizedGen1 = 1,

    /// <summary>
    /// Triggers a non-blocking background Generation 2 garbage collection (<see cref="System.GCCollectionMode.Optimized"/>, non-blocking, non-compacting)
    /// to allow the runtime to concurrently sweep tenured objects if beneficial.
    /// </summary>
    SoftBackgroundGen2 = 2,

    /// <summary>
    /// Forces an aggressive, blocking, and compacting Generation 2 garbage collection (<see cref="System.GCCollectionMode.Aggressive"/>)
    /// along with Large Object Heap (LOH) compaction on demand.
    /// </summary>
    AggressiveCompactingGen2 = 3
}