namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Represents a disposable scope that marks the current asynchronous control flow as executing inside an observer callback
/// and restores the previous stripe execution frame upon disposal.
/// </summary>
public readonly record struct ObserverCallbackScope : IDisposable, IEquatable<ObserverCallbackScope>
{
    private readonly Action<object?, object?>? restoreAction;
    private readonly object? previousHolder;
    private readonly object? currentHolder;

    internal ObserverCallbackScope(
        Action<object?, object?>? restoreAction,
        object? previousHolder,
        object? currentHolder)
    {
        this.restoreAction = restoreAction;
        this.previousHolder = previousHolder;
        this.currentHolder = currentHolder;
    }

    /// <summary>
    /// Gets a value indicating whether this scope actively tracks an observer execution frame.
    /// </summary>
    public bool IsActive => restoreAction is not null;

    /// <summary>
    /// Marks the observer callback execution frame as exited and restores the previous execution frame on the current control flow.
    /// </summary>
    public void Dispose()
    {
        restoreAction?.Invoke(previousHolder, currentHolder);
    }
}