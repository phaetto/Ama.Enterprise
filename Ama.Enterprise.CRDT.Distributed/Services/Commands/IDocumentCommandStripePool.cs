namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Defines a node-wide shard-affinitized multi-lane priority striped command processor that routes CRDT document and orchestrator commands across a fixed pool of worker stripes.
/// </summary>
/// <example>
/// <code>
/// var cmd = stripePool.RentCommand();
/// cmd.Target = document;
/// cmd.Type = DocumentCommandType.Initialize;
/// try
/// {
///     await stripePool.EnqueueAndWaitAsync(cmd, cancellationToken);
/// }
/// finally
/// {
///     stripePool.ReturnCommand(cmd);
/// }
/// </code>
/// </example>
public interface IDocumentCommandStripePool
{
    /// <summary>
    /// Gets the number of worker stripes in the pool.
    /// </summary>
    int StripeCount { get; }

    /// <summary>
    /// Gets the total number of commands currently queued or actively executing across all worker stripes.
    /// </summary>
    int PendingCommandCount { get; }

    /// <summary>
    /// Gets a value indicating whether the current execution context is running inside one of the stripe pool's worker loops.
    /// </summary>
    bool IsCurrentThreadStripeProcessor { get; }

    /// <summary>
    /// Gets the active execution lineage frame when the current asynchronous control flow is running inside a worker stripe or tracked observer callback; otherwise, <see langword="null"/>.
    /// </summary>
    /// <example>
    /// <code>
    /// if (stripePool.CurrentExecutionFrame is { } frame)
    /// {
    ///     Console.WriteLine($"Running {frame.CommandType} at depth {frame.SpawnDepth} on stripe {frame.StripeIndex}");
    /// }
    /// </code>
    /// </example>
    StripeExecutionFrame? CurrentExecutionFrame { get; }

    /// <summary>
    /// Determines whether the current execution context is actively executing on the worker stripe assigned to the specified target's <c>(ScopeReplicaId, ShardId)</c>.
    /// </summary>
    /// <param name="target">The command target to evaluate.</param>
    /// <returns><see langword="true"/> if the current thread is already running inside the target's assigned shard stripe; otherwise, <see langword="false"/>.</returns>
    bool IsCurrentThreadProcessingTarget(IDocumentCommandTarget target);

    /// <summary>
    /// Marks or restores the <see cref="StripeExecutionFrame.IsInsideObserverCallback"/> flag on the current asynchronous execution frame.
    /// </summary>
    /// <param name="isInsideObserverCallback">The new observer callback flag state to apply.</param>
    /// <param name="previousState">When this method returns, contains the previous observer callback flag state if an execution frame was active.</param>
    /// <returns><see langword="true"/> if an execution frame was active or updated; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// var updated = stripePool.TrySetObserverCallbackState(true, out var previous);
    /// try
    /// {
    ///     await observer.OnStateChangedAsync(state);
    /// }
    /// finally
    /// {
    ///     if (updated)
    ///     {
    ///         stripePool.TrySetObserverCallbackState(previous, out _);
    ///     }
    /// }
    /// </code>
    /// </example>
    bool TrySetObserverCallbackState(bool isInsideObserverCallback, out bool previousState);

    /// <summary>
    /// Enters a tracked observer callback execution scope that sets <see cref="StripeExecutionFrame.IsInsideObserverCallback"/> to <see langword="true"/>
    /// for the duration of the observer notification and forbids synchronous acknowledged command re-entry.
    /// </summary>
    /// <param name="sourceTarget">The optional command target emitting the observer notification when invoked outside an active stripe worker.</param>
    /// <returns>A disposable <see cref="ObserverCallbackScope"/> that restores the prior execution frame upon disposal.</returns>
    /// <example>
    /// <code>
    /// using var observerScope = stripePool.EnterObserverCallbackScope(target);
    /// await observer.OnTopologyChangedAsync(cancellationToken);
    /// </code>
    /// </example>
    ObserverCallbackScope EnterObserverCallbackScope(IDocumentCommandTarget? sourceTarget = null);

    /// <summary>
    /// Captures a diagnostic snapshot dump of all worker stripes, their priority lane depths, and any currently executing commands.
    /// </summary>
    /// <returns>A formatted multi-line diagnostic report describing all stripes in the pool.</returns>
    /// <example>
    /// <code>
    /// var diagnostics = stripePool.CaptureStripeDiagnosticsDump();
    /// logger.LogWarning("{StripeDiagnostics}", diagnostics);
    /// </code>
    /// </example>
    string CaptureStripeDiagnosticsDump();

    /// <summary>
    /// Rents a pooled command object from the shared pool.
    /// </summary>
    /// <returns>A clean <see cref="PooledDocumentCommand"/> instance.</returns>
    PooledDocumentCommand RentCommand();

    /// <summary>
    /// Resets and returns a command object to the shared pool.
    /// </summary>
    /// <param name="command">The command instance to return.</param>
    void ReturnCommand(PooledDocumentCommand command);

    /// <summary>
    /// Enqueues a command to its target's assigned shard stripe and priority lane, and awaits its execution completion.
    /// </summary>
    /// <param name="command">The command to execute.</param>
    /// <param name="cancellationToken">A token to cancel waiting or execution.</param>
    /// <returns>A value task representing the asynchronous operation.</returns>
    [ForbidFromStripeContext]
    ValueTask EnqueueAndWaitAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to synchronously write a fire-and-forget command to its target's assigned shard stripe and priority lane without waiting.
    /// </summary>
    /// <param name="command">The command to enqueue.</param>
    /// <returns><see langword="true"/> if the command was immediately enqueued; otherwise, <see langword="false"/>.</returns>
    bool TryEnqueueFireAndForget(PooledDocumentCommand command);

    /// <summary>
    /// Enqueues a fire-and-forget command to its target's assigned shard stripe and priority lane. The pool automatically returns the command upon completion.
    /// </summary>
    /// <param name="command">The command to enqueue.</param>
    /// <param name="cancellationToken">A token to cancel writing to a bounded queue.</param>
    /// <returns>A value task representing the enqueue operation.</returns>
    ValueTask EnqueueFireAndForgetAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default);

    /// <summary>
    /// Enqueues a non-destructive flush barrier into the low-priority lane across all worker stripes (excluding the calling stripe if re-entrant) and waits until all previously enqueued commands have been processed.
    /// </summary>
    /// <param name="scopeReplicaId">The composite replica identifier of the scope requesting the flush.</param>
    /// <param name="cancellationToken">A token to cancel waiting for the flush.</param>
    /// <returns>A task that completes when all commands queued prior to this call have finished executing.</returns>
    [ForbidFromStripeContext]
    Task FlushScopeAsync(string scopeReplicaId, CancellationToken cancellationToken = default);
}