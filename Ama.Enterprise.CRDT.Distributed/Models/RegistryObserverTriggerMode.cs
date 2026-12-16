namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Controls how mutations on the system document registry notify the local orchestrator reconciliation pipeline.
/// </summary>
internal enum RegistryObserverTriggerMode : byte
{
    /// <summary>
    /// Extracts delta keys and schedules an asynchronous delta reconciliation pass (or falls back to catalog reconciliation via <see cref="Services.Observers.OrchestratorRegistryStateObserver"/>),
    /// while notifying all non-orchestrator state observers.
    /// </summary>
    Default = 0,

    /// <summary>
    /// Queues extracted delta keys into the orchestrator delta queue without scheduling a background command and skips <see cref="Services.Observers.OrchestratorRegistryStateObserver"/>,
    /// allowing an acknowledged caller to await a single reconciliation pass while still notifying all non-orchestrator state observers.
    /// </summary>
    QueueKeysOnly = 1,

    /// <summary>
    /// Skips both delta key queueing and <see cref="Services.Observers.OrchestratorRegistryStateObserver"/> when the caller directly handles promotion or catalog reconciliation,
    /// while still notifying all non-orchestrator state observers.
    /// </summary>
    SuppressAll = 2
}