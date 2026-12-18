namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;

/// <summary>
/// Internal contract enabling shard ring demotion to schedule non-blocking draining, active-sync flushing,
/// local checkpoint persistence, and handoff finalization directly onto the demoted document's own worker stripe.
/// </summary>
/// <example>
/// <code>
/// if (document is IDemotableCrdtDocument demotable)
/// {
///     bool scheduled = demotable.TryScheduleDemotionOnOwnStripe(
///         async (target, ct) => await FinalizeDemotionAsync(target, ct));
/// }
/// </code>
/// </example>
internal interface IDemotableCrdtDocument
{
    /// <summary>
    /// Enqueues a <c>Demote</c> command onto this document's own worker stripe without blocking the calling stripe.
    /// Once all previously queued commands on the document's stripe have completed, the document flushes debounced patches,
    /// saves a serialized checkpoint to local storage, and invokes <paramref name="onDemotionCheckpointedAsync"/>.
    /// </summary>
    /// <param name="onDemotionCheckpointedAsync">The callback invoked on the document's stripe once draining and checkpointing complete.</param>
    /// <returns><see langword="true"/> if the demotion command was scheduled onto the document's stripe; otherwise, <see langword="false"/>.</returns>
    bool TryScheduleDemotionOnOwnStripe(Func<IDocumentCommandTarget, CancellationToken, ValueTask> onDemotionCheckpointedAsync);
}