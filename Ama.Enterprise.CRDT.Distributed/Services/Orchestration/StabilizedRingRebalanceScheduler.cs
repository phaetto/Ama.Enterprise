namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default scoped implementation of <see cref="IStabilizedRingRebalanceScheduler"/> enforcing bounded-deferral
/// topology stabilization timers for shard ring rebalancing.
/// </summary>
public sealed class StabilizedRingRebalanceScheduler : IStabilizedRingRebalanceScheduler
{
    private const long MaxRingStabilizationDeferralMultiplier = 5L;

    private readonly DistributedCrdtOptions options;
    private readonly ILogger<StabilizedRingRebalanceScheduler> logger;
    private readonly Lock ringStabilizationLock = new();
    private readonly CancellationTokenSource disposeCts = new();

    private CancellationTokenSource? ringStabilizationCts;
    private long ringStabilizationFirstQueuedTicks;
    private int disposed;

    /// <inheritdoc />
    public bool ShouldStabilize => options.EnableSharding && options.TopologyStabilizationDelayMilliseconds > 0;

    /// <inheritdoc />
    public bool IsPending
    {
        get
        {
            lock (ringStabilizationLock)
            {
                return ringStabilizationCts is not null;
            }
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="StabilizedRingRebalanceScheduler"/> class.
    /// </summary>
    public StabilizedRingRebalanceScheduler(
        IOptions<DistributedCrdtOptions> options,
        ILogger<StabilizedRingRebalanceScheduler> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        this.options = options.Value;
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <inheritdoc />
    [AllowDetachedStripeDispatch]
    public void Schedule(Func<CancellationToken, Task> onStabilizedCallback)
    {
        ArgumentNullException.ThrowIfNull(onStabilizedCallback);

        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        CancellationTokenSource? previousCts = null;
        CancellationTokenSource? nextCts = null;

        lock (ringStabilizationLock)
        {
            if (Volatile.Read(ref disposed) != 0)
            {
                return;
            }

            var nowTicks = Environment.TickCount64;
            var delayMs = Math.Max(1, options.TopologyStabilizationDelayMilliseconds);
            var maxDeferralMs = Math.Max((long)delayMs, delayMs * MaxRingStabilizationDeferralMultiplier);

            if (ringStabilizationCts is null)
            {
                ringStabilizationFirstQueuedTicks = nowTicks;
                nextCts = CancellationTokenSource.CreateLinkedTokenSource(disposeCts.Token);
                ringStabilizationCts = nextCts;
            }
            else
            {
                var elapsedMs = nowTicks - ringStabilizationFirstQueuedTicks;
                if (elapsedMs + delayMs <= maxDeferralMs)
                {
                    previousCts = ringStabilizationCts;
                    nextCts = CancellationTokenSource.CreateLinkedTokenSource(disposeCts.Token);
                    ringStabilizationCts = nextCts;
                }
            }
        }

        if (previousCts is not null)
        {
            try
            {
                previousCts.Cancel();
                previousCts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        if (nextCts is not null)
        {
            DetachedTaskRunner.FireAndForget(() => ExecuteTimerAsync(nextCts, onStabilizedCallback));
        }
    }

    /// <inheritdoc />
    public void CancelPending()
    {
        CancellationTokenSource? ctsToCancel;
        lock (ringStabilizationLock)
        {
            ctsToCancel = ringStabilizationCts;
            ringStabilizationCts = null;
            ringStabilizationFirstQueuedTicks = 0;
        }

        if (ctsToCancel is not null)
        {
            try
            {
                ctsToCancel.Cancel();
                ctsToCancel.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        CancelPending();

        try
        {
            disposeCts.Cancel();
            disposeCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private async Task ExecuteTimerAsync(
        CancellationTokenSource currentCts,
        Func<CancellationToken, Task> onStabilizedCallback)
    {
        try
        {
            await Task.Delay(
                TimeSpan.FromMilliseconds(Math.Max(1, options.TopologyStabilizationDelayMilliseconds)),
                currentCts.Token).ConfigureAwait(false);

            var isCurrent = false;
            lock (ringStabilizationLock)
            {
                if (ReferenceEquals(ringStabilizationCts, currentCts))
                {
                    ringStabilizationCts = null;
                    ringStabilizationFirstQueuedTicks = 0;
                    isCurrent = true;
                }
            }

            if (!isCurrent || Volatile.Read(ref disposed) != 0)
            {
                return;
            }

            await onStabilizedCallback(CancellationToken.None).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to execute stabilized shard ring rebalance.");
        }
        finally
        {
            try
            {
                currentCts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }
}