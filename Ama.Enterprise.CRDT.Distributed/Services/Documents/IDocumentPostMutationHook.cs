namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;

/// <summary>
/// Optional per-state hook invoked by <see cref="DistributedCrdtDocument{TState}"/> to extract incremental delta keys
/// and coordinate specialized post-mutation notifications without coupling generic documents to specific state types.
/// </summary>
/// <typeparam name="TState">The CRDT document state type.</typeparam>
/// <example>
/// <code>
/// public sealed class CatalogMutationHook : IDocumentPostMutationHook&lt;CatalogState&gt;
/// {
///     public DocumentDeltaExtractionResultDto ExtractIntentDelta(
///         IOperationIntent? intent,
///         string? targetProperty,
///         CrdtPatch generatedPatch)
///     {
///         if (intent is MapSetIntent { Key: string key })
///         {
///             return new DocumentDeltaExtractionResultDto(true, [key]);
///         }
///
///         return new DocumentDeltaExtractionResultDto(false, null);
///     }
///
///     public DocumentDeltaExtractionResultDto ExtractPatchDelta(CrdtPatch patch)
///         =&gt; new(false, null);
///
///     [StripeExecutionContext]
///     public bool OnPostMutation(
///         IReadOnlyList&lt;string&gt;? deltaKeys,
///         DocumentPostMutationMode mode,
///         bool isFireAndForget)
///         =&gt; false;
///
///     public bool ShouldSkipStateObserver(IDocumentStateObserver&lt;CatalogState&gt; observer)
///         =&gt; false;
/// }
/// </code>
/// </example>
public interface IDocumentPostMutationHook<TState> where TState : class, new()
{
    /// <summary>
    /// Extracts incremental delta keys for an applied operation intent and its generated CRDT patch.
    /// </summary>
    /// <param name="intent">The applied operation intent.</param>
    /// <param name="targetProperty">The target property name on <typeparamref name="TState"/>.</param>
    /// <param name="generatedPatch">The single-operation patch generated from the intent.</param>
    /// <returns>
    /// A <see cref="DocumentDeltaExtractionResultDto"/> indicating whether the mutation is a delta update;
    /// when <see cref="DocumentDeltaExtractionResultDto.IsDelta"/> is <see langword="false"/>, the document increments its non-delta state version.
    /// </returns>
    DocumentDeltaExtractionResultDto ExtractIntentDelta(
        IOperationIntent? intent,
        string? targetProperty,
        CrdtPatch generatedPatch);

    /// <summary>
    /// Extracts incremental delta keys from an applied local or remote CRDT patch.
    /// </summary>
    /// <param name="patch">The applied CRDT patch.</param>
    /// <returns>
    /// A <see cref="DocumentDeltaExtractionResultDto"/> indicating whether all operations in the patch represent delta updates;
    /// when <see cref="DocumentDeltaExtractionResultDto.IsDelta"/> is <see langword="false"/>, the document increments its non-delta state version.
    /// </returns>
    DocumentDeltaExtractionResultDto ExtractPatchDelta(CrdtPatch patch);

    /// <summary>
    /// Processes extracted delta keys after a mutation has been applied and appended to the journal on the document's worker stripe.
    /// </summary>
    /// <param name="deltaKeys">The extracted delta keys, or <see langword="null"/> if no delta keys were extracted.</param>
    /// <param name="mode">The post-mutation notification routing mode requested for the command.</param>
    /// <param name="isFireAndForget">Indicates whether the originating command ran in fire-and-forget mode.</param>
    /// <returns>
    /// <see langword="true"/> if internal observers matched by <see cref="ShouldSkipStateObserver"/> should be skipped during
    /// the subsequent state-observer notification pass; otherwise, <see langword="false"/>.
    /// </returns>
    [StripeExecutionContext]
    bool OnPostMutation(
        IReadOnlyList<string>? deltaKeys,
        DocumentPostMutationMode mode,
        bool isFireAndForget);

    /// <summary>
    /// Determines whether a registered state observer is an internal observer managed by this hook and should be skipped
    /// when internal observer suppression is active.
    /// </summary>
    /// <param name="observer">The state observer instance to inspect.</param>
    /// <returns><see langword="true"/> if the observer should be skipped; otherwise, <see langword="false"/>.</returns>
    bool ShouldSkipStateObserver(IDocumentStateObserver<TState> observer);
}