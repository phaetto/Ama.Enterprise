namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Dispatches remote Map/Reduce batches in parallel across cluster peers, handling early short-circuit cancellation
/// and multi-round automatic replica failover.
/// </summary>
/// <example>
/// <code>
/// var remoteOutcome = await remoteBatchDispatcher.DispatchRemoteBatchesAsync(
///     "fleet-battery-stats",
///     "fleet-doc",
///     input,
///     handler,
///     scope,
///     plan.RemoteBatchesByReplicaId,
///     plan.DocumentCandidateReplicas,
///     plan.UnreachableDocumentIds,
///     cancellationToken);
/// </code>
/// </example>
public interface IMapReduceRemoteBatchDispatcher
{
    /// <summary>
    /// Fans out remote Map/Reduce document batches to target replicas, deserializes intermediate accumulators,
    /// cancels sibling RPCs on short-circuit, and fails over missing or unreachable documents across retries.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <typeparam name="TInput">The serializable input DTO type.</typeparam>
    /// <typeparam name="TAccumulate">The serializable intermediate accumulator type.</typeparam>
    /// <typeparam name="TResult">The final reduced result type.</typeparam>
    /// <param name="jobAlias">The wire alias identifying the Map/Reduce job.</param>
    /// <param name="documentTypeAlias">The resolved document type alias.</param>
    /// <param name="input">The job input value.</param>
    /// <param name="handler">The Map/Reduce handler used to evaluate short-circuit conditions.</param>
    /// <param name="scope">The job scope controlling routing mode and partial-result failure tolerance.</param>
    /// <param name="initialRemoteBatches">The initial document batches grouped by target replica identifier.</param>
    /// <param name="documentCandidateReplicas">The ordered candidate replicas per document used during failover.</param>
    /// <param name="unreachableDocumentIds">The mutable list collecting documents that could not be evaluated on any replica.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>A <see cref="MapReduceRemoteDispatchOutcomeDto{TAccumulate}"/> summarizing remote accumulators and peer diagnostics.</returns>
    Task<MapReduceRemoteDispatchOutcomeDto<TAccumulate>> DispatchRemoteBatchesAsync<TState, TInput, TAccumulate, TResult>(
        string jobAlias,
        string documentTypeAlias,
        TInput input,
        ICrdtMapReduce<TState, TInput, TAccumulate, TResult> handler,
        CrdtMapReduceScopeDto scope,
        IDictionary<string, IList<string>> initialRemoteBatches,
        IDictionary<string, IReadOnlyList<string>> documentCandidateReplicas,
        IList<string> unreachableDocumentIds,
        CancellationToken cancellationToken = default)
        where TState : class, new();
}