namespace Ama.Enterprise.CRDT.Distributed.Services.Observers;

using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Notifies subscribers when the state of a CRDT document of type <typeparamref name="TState"/> changes.
/// </summary>
/// <typeparam name="TState">The CRDT document state type.</typeparam>
/// <example>
/// <code>
/// public sealed class CounterStateObserver : IDocumentStateObserver&lt;CounterState&gt;
/// {
///     public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
///     {
///         Console.WriteLine($"Counter document '{documentId}' was updated.");
///         return Task.CompletedTask;
///     }
/// }
/// </code>
/// </example>
public interface IDocumentStateObserver<TState> where TState : class, new()
{
    /// <summary>
    /// Called asynchronously whenever the specified CRDT document state changes.
    /// </summary>
    /// <param name="documentId">The identifier of the modified document.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous notification.</returns>
    Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default);
}