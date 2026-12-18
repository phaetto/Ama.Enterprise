namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Represents a document or orchestrator instance capable of executing commands dispatched by the shared <see cref="IDocumentCommandPipeline"/>.
/// </summary>
/// <example>
/// <code>
/// if (!target.IsInitialized)
/// {
///     await target.WaitForInitializationGateAsync();
/// }
///
/// await target.ExecuteCommandInternalAsync(command);
/// </code>
/// </example>
public interface IDocumentCommandTarget
{
    /// <summary>
    /// Gets the composite replica identifier of the scope owning this target.
    /// </summary>
    string ScopeReplicaId { get; }

    /// <summary>
    /// Gets the unique identifier of the document.
    /// </summary>
    string DocumentId { get; }

    /// <summary>
    /// Gets the shard identifier of the document.
    /// </summary>
    string ShardId { get; }

    /// <summary>
    /// Gets a value indicating whether the target has completed initialization and opened its command processing gate.
    /// </summary>
    bool IsInitialized { get; }

    /// <summary>
    /// Gets a value indicating whether initialization for this target is actively running outside of its assigned worker stripe,
    /// allowing the worker stripe to safely await <see cref="WaitForInitializationGateAsync"/> without self-deadlocking.
    /// </summary>
    bool IsExternallyInitializing => false;

    /// <summary>
    /// Gets a value indicating whether this target is expected to initialize via a command scheduled on its assigned worker stripe.
    /// </summary>
    bool IsInitializationExpectedOnStripe => false;

    /// <summary>
    /// Waits asynchronously until the target has finished initializing before processing any enqueued stripe commands.
    /// </summary>
    /// <returns>A value task that completes once initialization has finished.</returns>
    ValueTask WaitForInitializationGateAsync();

    /// <summary>
    /// Executes the specified pooled command against the target state machine.
    /// </summary>
    /// <param name="command">The pooled command to execute.</param>
    /// <returns>A task representing the asynchronous command execution.</returns>
    [StripeExecutionContext]
    Task ExecuteCommandInternalAsync(PooledDocumentCommand command);
}