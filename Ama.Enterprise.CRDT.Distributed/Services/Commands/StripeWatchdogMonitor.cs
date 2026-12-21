namespace Ama.Enterprise.CRDT.Distributed.Services.Commands;

using System;
using System.Text;
using System.Threading;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.Logging;

/// <summary>
/// Lock-free background stall watchdog and diagnostics formatter that monitors active commands and priority lane
/// backlogs across all worker stripes in a <see cref="DocumentCommandStripePool"/>.
/// </summary>
internal sealed class StripeWatchdogMonitor : IDisposable
{
    private readonly PriorityStripeQueue[] stripes;
    private readonly Func<int> getActiveCommandCount;
    private readonly ILogger logger;
    private readonly long[] activeCommandStartTicks;
    private readonly long[] lastReportedStallStartTicks;
    private readonly PooledDocumentCommand?[] activeStripeCommands;
    private readonly Timer? watchdogTimer;
    private readonly int watchdogStallThresholdMs;
    private int watchdogInspectionRunning;
    private int disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="StripeWatchdogMonitor"/> class.
    /// </summary>
    /// <param name="stripes">The worker stripe priority queues to inspect.</param>
    /// <param name="getActiveCommandCount">Delegate returning the current number of actively executing commands.</param>
    /// <param name="enableWatchdog">Whether periodic background stall polling should be armed.</param>
    /// <param name="stallThresholdMilliseconds">The duration in milliseconds before an active command with queued backlog is flagged as stalled.</param>
    /// <param name="logger">The logger instance.</param>
    public StripeWatchdogMonitor(
        PriorityStripeQueue[] stripes,
        Func<int> getActiveCommandCount,
        bool enableWatchdog,
        int stallThresholdMilliseconds,
        ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(stripes);
        ArgumentNullException.ThrowIfNull(getActiveCommandCount);
        ArgumentNullException.ThrowIfNull(logger);

        this.stripes = stripes;
        this.getActiveCommandCount = getActiveCommandCount;
        this.logger = logger;
        this.watchdogStallThresholdMs = Math.Max(1, stallThresholdMilliseconds);
        this.activeCommandStartTicks = new long[stripes.Length];
        this.lastReportedStallStartTicks = new long[stripes.Length];
        this.activeStripeCommands = new PooledDocumentCommand?[stripes.Length];

        if (enableWatchdog)
        {
            var pollIntervalMs = Math.Max(250, Math.Min(1_000, this.watchdogStallThresholdMs / 2));
            this.watchdogTimer = DetachedTaskRunner.RunWithSuppressedFlow(() => new Timer(
                static state => ((StripeWatchdogMonitor)state!).OnWatchdogTimerTick(),
                this,
                pollIntervalMs,
                pollIntervalMs));
        }
    }

    /// <summary>
    /// Records that a worker stripe has begun executing the specified command.
    /// </summary>
    /// <param name="stripeIndex">The zero-based worker stripe index.</param>
    /// <param name="command">The command entering execution.</param>
    public void RecordCommandStarted(int stripeIndex, PooledDocumentCommand command)
    {
        ArgumentNullException.ThrowIfNull(command);

        Volatile.Write(ref activeStripeCommands[stripeIndex], command);
        Volatile.Write(ref activeCommandStartTicks[stripeIndex], GetNonZeroTickCount64());
    }

    /// <summary>
    /// Records that a worker stripe has finished executing its active command.
    /// </summary>
    /// <param name="stripeIndex">The zero-based worker stripe index.</param>
    public void RecordCommandCompleted(int stripeIndex)
    {
        Volatile.Write(ref activeCommandStartTicks[stripeIndex], 0L);
        Volatile.Write(ref activeStripeCommands[stripeIndex], null);
    }

    /// <summary>
    /// Captures a formatted multi-line diagnostic report describing all worker stripes, lane depths, and active commands.
    /// </summary>
    /// <returns>The formatted diagnostics dump.</returns>
    public string CaptureDiagnosticsDump()
    {
        return BuildStripeDiagnosticsDump(GetNonZeroTickCount64());
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        watchdogTimer?.Dispose();
    }

    private static long GetNonZeroTickCount64()
    {
        var ticks = Environment.TickCount64;
        return ticks <= 0 ? 1L : ticks;
    }

    private void OnWatchdogTimerTick()
    {
        if (Volatile.Read(ref disposed) != 0)
        {
            return;
        }

        if (Interlocked.CompareExchange(ref watchdogInspectionRunning, 1, 0) != 0)
        {
            return;
        }

        try
        {
            InspectStalledStripes();
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "Stripe deadlock watchdog tick encountered a transient inspection error.");
        }
        finally
        {
            Volatile.Write(ref watchdogInspectionRunning, 0);
        }
    }

    private void InspectStalledStripes()
    {
        var totalQueued = GetTotalQueuedCount();
        var nowTicks = GetNonZeroTickCount64();
        var foundNewStall = false;

        for (int i = 0; i < stripes.Length; i++)
        {
            var startTicks = Volatile.Read(ref activeCommandStartTicks[i]);
            if (startTicks <= 0)
            {
                Volatile.Write(ref lastReportedStallStartTicks[i], 0L);
                continue;
            }

            if (totalQueued <= 0)
            {
                continue;
            }

            var elapsedMs = nowTicks - startTicks;
            if (elapsedMs >= watchdogStallThresholdMs &&
                Volatile.Read(ref lastReportedStallStartTicks[i]) != startTicks)
            {
                Volatile.Write(ref lastReportedStallStartTicks[i], startTicks);
                foundNewStall = true;
            }
        }

        if (!foundNewStall)
        {
            return;
        }

        var dump = BuildStripeDiagnosticsDump(nowTicks);
        logger.LogCritical("{StripeDeadlockWatchdogDump}", dump);
    }

    private string BuildStripeDiagnosticsDump(long nowTicks)
    {
        var sb = new StringBuilder(1024);
        sb.Append("CRDT Command Stripe Pool Watchdog Dump (Stripes=")
          .Append(stripes.Length)
          .Append(", Active=")
          .Append(getActiveCommandCount())
          .Append(", Queued=")
          .Append(GetTotalQueuedCount())
          .Append(", StallThresholdMs=")
          .Append(watchdogStallThresholdMs)
          .AppendLine("):");

        for (int i = 0; i < stripes.Length; i++)
        {
            var queue = stripes[i];
            var startTicks = Volatile.Read(ref activeCommandStartTicks[i]);
            var activeCmd = Volatile.Read(ref activeStripeCommands[i]);

            sb.Append("  Stripe ")
              .Append(i)
              .Append(" [Queued=")
              .Append(queue.Count)
              .Append(" (H=")
              .Append(queue.HighCount)
              .Append(", N=")
              .Append(queue.NormalCount)
              .Append(", L=")
              .Append(queue.LowCount)
              .Append(")]: ");

            if (startTicks > 0 && activeCmd is not null)
            {
                var target = activeCmd.Target;
                var cmdType = activeCmd.Type;
                var priority = activeCmd.EffectivePriority;
                var docId = target?.DocumentId ?? activeCmd.DocumentId ?? string.Empty;
                var shardId = target?.ShardId ?? string.Empty;
                var scopeId = target?.ScopeReplicaId ?? string.Empty;
                var isInit = target?.IsInitialized ?? true;
                var spawnDepth = activeCmd.SpawnDepth;
                var parentLineage = activeCmd.GetEffectiveParentLineage();
                var elapsedMs = Math.Max(0L, nowTicks - startTicks);

                sb.Append("ACTIVE for ")
                  .Append(elapsedMs)
                  .Append("ms");

                if (elapsedMs >= watchdogStallThresholdMs)
                {
                    sb.Append(" [STALLED]");
                }

                sb.Append(" Cmd=")
                  .Append(cmdType)
                  .Append(", Priority=")
                  .Append(priority)
                  .Append(", Doc='")
                  .Append(docId)
                  .Append("', Shard='")
                  .Append(shardId)
                  .Append("', Scope='")
                  .Append(scopeId)
                  .Append("', TargetInitialized=")
                  .Append(isInit)
                  .Append(", SpawnDepth=")
                  .Append(spawnDepth);

                if (!string.IsNullOrEmpty(parentLineage))
                {
                    sb.Append(", ParentLineage=").Append(parentLineage);
                }

                sb.AppendLine();
            }
            else
            {
                sb.AppendLine("IDLE");
            }
        }

        return sb.ToString();
    }

    private int GetTotalQueuedCount()
    {
        var total = 0;
        for (int i = 0; i < stripes.Length; i++)
        {
            total += stripes[i].Count;
        }

        return total;
    }
}