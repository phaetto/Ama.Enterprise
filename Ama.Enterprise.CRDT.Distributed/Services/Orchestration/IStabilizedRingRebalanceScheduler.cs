namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Schedules debounced shard ring rebalancing with bounded maximum deferral so rapid peer join or departure bursts
/// coalesce without starving ring ownership convergence.
/// </summary>
/// <example>
/// <code>
/// if (scheduler.ShouldStabilize)
/// {
///     scheduler.Schedule(ct => orchestrator.RebalanceShardRingAsync(IntentDeliveryMode.FireAndForget, ct));
/// }
/// </code>
/// </example>
public interface IStabilizedRingRebalanceScheduler : IDisposable
{
    /// <summary>
    /// Gets a value indicating whether sharding and a positive topology stabilization delay are configured.
    /// </summary>
    bool ShouldStabilize { get; }

    /// <summary>
    /// Gets a value indicating whether a stabilized ring rebalance timer is currently armed and pending execution.
    /// </summary>
    bool IsPending { get; }

    /// <summary>
    /// Schedules or extends a debounced ring rebalance timer up to the bounded maximum deferral window,
    /// invoking <paramref name="onStabilizedCallback"/> on a detached background worker once the window elapses.
    /// </summary>
    /// <param name="onStabilizedCallback">The asynchronous callback invoked when the stabilization window completes.</param>
    /// <example>
    /// <code>
    /// scheduler.Schedule(async ct => await RebalanceAsync(ct));
    /// </code>
    /// </example>
    [AllowDetachedStripeDispatch]
    void Schedule(Func<CancellationToken, Task> onStabilizedCallback);

    /// <summary>
    /// Cancels and disposes any currently armed ring stabilization timer without invoking its callback.
    /// </summary>
    /// <example>
    /// <code>
    /// scheduler.CancelPending();
    /// </code>
    /// </example>
    void CancelPending();
}