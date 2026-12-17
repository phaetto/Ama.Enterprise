namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Internal contract enabling shard ring demotion to drain queued stripe commands, flush debounced patches,
/// and guarantee a persisted serialized checkpoint in local storage before removing the active document footprint.
/// </summary>
/// <example>
/// <code>
/// if (document is IDemotableCrdtDocument demotable)
/// {
///     await demotable.PrepareForDemotionAsync(cancellationToken);
/// }
/// </code>
/// </example>
internal interface IDemotableCrdtDocument
{
    /// <summary>
    /// Drains pending stripe commands for this document, flushes debounced active-sync operations,
    /// and ensures the latest serialized document snapshot is saved to local storage.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous preparation.</returns>
    Task PrepareForDemotionAsync(CancellationToken cancellationToken = default);
}