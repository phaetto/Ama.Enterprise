namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Controls how post-mutation hooks route incremental delta notifications and internal state observer callbacks.
/// </summary>
public enum DocumentPostMutationMode
{
    /// <summary>
    /// Standard behavior: schedules incremental delta evaluation if available and notifies external observers.
    /// </summary>
    Default = 0,

    /// <summary>
    /// Queues extracted delta keys without scheduling background stripe commands so an acknowledged caller can reconcile directly.
    /// </summary>
    QueueDeltaOnly = 1,

    /// <summary>
    /// Suppresses internal reconciliation scheduling when the caller has already handled local topology updates directly.
    /// </summary>
    SuppressInternalNotifications = 2
}