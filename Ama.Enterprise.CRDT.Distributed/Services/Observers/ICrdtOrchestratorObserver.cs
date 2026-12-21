namespace Ama.Enterprise.CRDT.Distributed.Services.Observers;

using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Notifies subscribers when the CRDT document orchestrator promotes, demotes, creates, or deletes active documents.
/// </summary>
/// <example>
/// <code>
/// public sealed class CatalogCacheInvalidator : ICrdtOrchestratorObserver
/// {
///     public Task OnTopologyChangedAsync(CancellationToken cancellationToken = default)
///     {
///         // Refresh cached document list when local shard ownership or catalog changes.
///         return Task.CompletedTask;
///     }
/// }
/// </code>
/// </example>
public interface ICrdtOrchestratorObserver
{
    /// <summary>
    /// Called asynchronously after active documents are registered, promoted, demoted, or deleted.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous notification.</returns>
    Task OnTopologyChangedAsync(CancellationToken cancellationToken = default);
}