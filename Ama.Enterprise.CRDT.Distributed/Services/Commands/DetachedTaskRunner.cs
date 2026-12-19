namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Centralizes detached background task and timer dispatch with <see cref="ExecutionContext.SuppressFlow"/>
/// so background loops, timers, and fallback workers never inherit active command stripe or observer <see cref="AsyncLocal{T}"/> frames.
/// </summary>
internal static class DetachedTaskRunner
{
    /// <summary>
    /// Executes an action with <see cref="ExecutionContext"/> flow temporarily suppressed.
    /// </summary>
    /// <param name="action">The action to execute while execution context flow is suppressed.</param>
    [AllowDetachedStripeDispatch]
    public static void RunWithSuppressedFlow(Action action)
    {
        ArgumentNullException.ThrowIfNull(action);

        var restoreFlow = false;
        try
        {
            if (!ExecutionContext.IsFlowSuppressed())
            {
                ExecutionContext.SuppressFlow();
                restoreFlow = true;
            }

            action();
        }
        finally
        {
            if (restoreFlow)
            {
                ExecutionContext.RestoreFlow();
            }
        }
    }

    /// <summary>
    /// Executes a function with <see cref="ExecutionContext"/> flow temporarily suppressed and returns its result.
    /// </summary>
    /// <typeparam name="TResult">The return type.</typeparam>
    /// <param name="func">The function to invoke while execution context flow is suppressed.</param>
    /// <returns>The value returned by <paramref name="func"/>.</returns>
    [AllowDetachedStripeDispatch]
    public static TResult RunWithSuppressedFlow<TResult>(Func<TResult> func)
    {
        ArgumentNullException.ThrowIfNull(func);

        var restoreFlow = false;
        try
        {
            if (!ExecutionContext.IsFlowSuppressed())
            {
                ExecutionContext.SuppressFlow();
                restoreFlow = true;
            }

            return func();
        }
        finally
        {
            if (restoreFlow)
            {
                ExecutionContext.RestoreFlow();
            }
        }
    }

    /// <summary>
    /// Schedules an asynchronous work delegate on the thread pool via <see cref="Task.Run(Func{Task?}, CancellationToken)"/>
    /// with <see cref="ExecutionContext"/> flow suppressed.
    /// </summary>
    /// <param name="work">The asynchronous work delegate.</param>
    /// <param name="cancellationToken">An optional cancellation token.</param>
    /// <returns>The detached background <see cref="Task"/>.</returns>
    [AllowDetachedStripeDispatch]
    public static Task Run(Func<Task> work, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(work);

        return RunWithSuppressedFlow(() => Task.Run(work, cancellationToken));
    }

    /// <summary>
    /// Starts an asynchronous operation with <see cref="ExecutionContext"/> flow suppressed without capturing the caller's execution context.
    /// </summary>
    /// <param name="work">The asynchronous factory to start immediately.</param>
    [AllowDetachedStripeDispatch]
    public static void FireAndForget(Func<Task> work)
    {
        ArgumentNullException.ThrowIfNull(work);

        RunWithSuppressedFlow(() => _ = work());
    }
}