namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Lightweight scoped facade over the shared node-wide <see cref="IDocumentCommandStripePool"/>
/// unifying pending command accounting and cross-stripe flush barriers across all documents and the orchestrator in a scope.
/// </summary>
public sealed class DocumentCommandPipeline : IDocumentCommandPipeline, IDisposable
{
    private readonly IDocumentCommandStripePool stripePool;
    private readonly string scopeReplicaId;
    private int scopePendingCommandCount;
    private volatile bool isDisposed;

    /// <summary>
    /// Gets the underlying node-wide command stripe pool backing this scoped pipeline.
    /// </summary>
    internal IDocumentCommandStripePool StripePool => stripePool;

    /// <inheritdoc />
    public bool IsCurrentThreadPipelineProcessor => stripePool.IsCurrentThreadStripeProcessor;

    /// <inheritdoc />
    public StripeExecutionFrame? CurrentExecutionFrame => stripePool.CurrentExecutionFrame;

    /// <inheritdoc />
    public bool IsCurrentThreadProcessingTarget(IDocumentCommandTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        return stripePool.IsCurrentThreadProcessingTarget(target);
    }

    /// <inheritdoc />
    public ObserverCallbackScope EnterObserverCallbackScope(IDocumentCommandTarget? sourceTarget = null)
    {
        return stripePool.EnterObserverCallbackScope(sourceTarget);
    }

    /// <inheritdoc />
    public int PendingCommandCount => Math.Max(0, Volatile.Read(ref scopePendingCommandCount));

    /// <summary>
    /// Initializes a new instance of the <see cref="DocumentCommandPipeline"/> class.
    /// </summary>
    /// <param name="stripePool">The shared node-wide striped command processor.</param>
    /// <param name="scopeContext">The optional scope context identifying the current replica scope.</param>
    public DocumentCommandPipeline(
        IDocumentCommandStripePool stripePool,
        CrdtScopeContext? scopeContext = null)
    {
        this.stripePool = stripePool ?? throw new ArgumentNullException(nameof(stripePool));
        this.scopeReplicaId = scopeContext?.ReplicaId ?? string.Empty;
    }

    /// <inheritdoc />
    public PooledDocumentCommand RentCommand() => stripePool.RentCommand();

    /// <inheritdoc />
    public void ReturnCommand(PooledDocumentCommand command) => stripePool.ReturnCommand(command);

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async ValueTask EnqueueAndWaitAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);

        IncrementPendingCount();
        try
        {
            await stripePool.EnqueueAndWaitAsync(command, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            DecrementPendingCount();
        }
    }

    /// <inheritdoc />
    public bool TryEnqueueFireAndForget(PooledDocumentCommand command)
    {
        ArgumentNullException.ThrowIfNull(command);

        command.TrackScopePending(this);
        try
        {
            if (stripePool.TryEnqueueFireAndForget(command))
            {
                return true;
            }

            command.ReleaseScopePendingTracking();
            return false;
        }
        catch
        {
            command.ReleaseScopePendingTracking();
            throw;
        }
    }

    /// <inheritdoc />
    public ValueTask EnqueueFireAndForgetAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);

        command.TrackScopePending(this);
        ValueTask enqueueTask;
        try
        {
            enqueueTask = stripePool.EnqueueFireAndForgetAsync(command, cancellationToken);
        }
        catch
        {
            command.ReleaseScopePendingTracking();
            throw;
        }

        if (enqueueTask.IsCompletedSuccessfully)
        {
            return ValueTask.CompletedTask;
        }

        return AwaitEnqueueFireAndForgetAsync(enqueueTask, command);
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public Task FlushAsync(CancellationToken cancellationToken = default)
    {
        if (isDisposed)
        {
            return Task.CompletedTask;
        }

        return stripePool.FlushScopeAsync(scopeReplicaId, cancellationToken);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        isDisposed = true;
    }

    internal void IncrementPendingCount() => Interlocked.Increment(ref scopePendingCommandCount);

    internal void DecrementPendingCount() => Interlocked.Decrement(ref scopePendingCommandCount);

    private static async ValueTask AwaitEnqueueFireAndForgetAsync(ValueTask enqueueTask, PooledDocumentCommand command)
    {
        try
        {
            await enqueueTask.ConfigureAwait(false);
        }
        catch
        {
            command.ReleaseScopePendingTracking();
            throw;
        }
    }
}