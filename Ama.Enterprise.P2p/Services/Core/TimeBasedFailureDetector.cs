namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Determines peer health based on monotonic time elapsed since the last received heartbeat, decoupled from protocol-specific options.
/// </summary>
public sealed class TimeBasedFailureDetector : IFailureDetector, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<FailureDetectorOptions> optionsMonitor;
    private readonly ILogger<TimeBasedFailureDetector> logger;
    private readonly TimeProvider timeProvider;

    private readonly ConcurrentDictionary<PeerId, long> lastHeartbeatTimestamps = new();
    private readonly ConcurrentDictionary<PeerId, int> consecutiveSendFailures = new();

    private readonly Meter meter;
    private readonly Counter<long> heartbeatsRecordedCounter;
    private readonly Counter<long> evaluationsCounter;
    private readonly Counter<long> sendFailuresRecordedCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="TimeBasedFailureDetector"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh monitored by this failure detector.</param>
    /// <param name="optionsMonitor">The monitor providing failure detector threshold options.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="meterFactory">An optional meter factory for telemetry instrumentation.</param>
    /// <param name="timeProvider">An optional monotonic time provider; defaults to <see cref="TimeProvider.System"/>.</param>
    public TimeBasedFailureDetector(
        string meshId,
        IOptionsMonitor<FailureDetectorOptions> optionsMonitor,
        ILogger<TimeBasedFailureDetector> logger,
        IMeterFactory? meterFactory = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.optionsMonitor = optionsMonitor;
        this.logger = logger;
        this.timeProvider = timeProvider ?? TimeProvider.System;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.TimeBasedFailureDetector") ?? new Meter("Ama.Enterprise.P2p.TimeBasedFailureDetector");

        this.heartbeatsRecordedCounter = this.meter.CreateCounter<long>(
            "p2p.failure_detector.heartbeats_recorded",
            "heartbeats",
            "Total peer heartbeats successfully recorded");

        this.evaluationsCounter = this.meter.CreateCounter<long>(
            "p2p.failure_detector.evaluations",
            "evaluations",
            "Total peer health evaluations processed");

        this.sendFailuresRecordedCounter = this.meter.CreateCounter<long>(
            "p2p.failure_detector.send_failures_recorded",
            "failures",
            "Total peer outbound send failures recorded");

        this.meter.CreateObservableGauge(
            "p2p.failure_detector.tracked_peers",
            () => new Measurement<int>(
                lastHeartbeatTimestamps.Count,
                new KeyValuePair<string, object?>("mesh_id", meshId)),
            "peers",
            "Current number of peers tracked by the failure detector");
    }

    /// <inheritdoc />
    public Task RecordHeartbeatAsync(PeerId peerId, CancellationToken cancellationToken)
    {
        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        var nowTimestamp = timeProvider.GetTimestamp();
        consecutiveSendFailures.TryRemove(peerId, out _);
        lastHeartbeatTimestamps.AddOrUpdate(
            peerId,
            static (_, timestamp) => timestamp,
            static (_, existingTimestamp, timestamp) => Math.Max(existingTimestamp, timestamp),
            nowTimestamp);

        heartbeatsRecordedCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", meshId));

        logger.LogTrace("[{MeshId}] Recorded heartbeat for peer {PeerId}.", meshId, peerId.Value);

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<PeerStatus> RecordSendFailureAsync(PeerId peerId, CancellationToken cancellationToken)
    {
        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        var failures = consecutiveSendFailures.AddOrUpdate(
            peerId,
            1,
            static (_, existing) => existing == int.MaxValue ? int.MaxValue : existing + 1);

        sendFailuresRecordedCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", meshId));

        var options = optionsMonitor.Get(meshId);

        if (options.ConsecutiveSendFailuresForDead > 0 && failures >= options.ConsecutiveSendFailuresForDead)
        {
            logger.LogWarning(
                "[{MeshId}] Peer {PeerId} reached {Failures} consecutive send failures (dead threshold: {DeadThreshold}). Marking as Dead.",
                meshId,
                peerId.Value,
                failures,
                options.ConsecutiveSendFailuresForDead);
            return Task.FromResult(PeerStatus.Dead);
        }

        if (lastHeartbeatTimestamps.TryGetValue(peerId, out var lastSeenTimestamp))
        {
            var timeSinceLastHeartbeat = GetElapsedSinceTimestamp(lastSeenTimestamp);
            var heartbeatInterval = options.HeartbeatInterval;
            var deadThreshold = TimeSpan.FromTicks(heartbeatInterval.Ticks * options.DeadThresholdMultiplier);
            if (timeSinceLastHeartbeat >= deadThreshold)
            {
                return Task.FromResult(PeerStatus.Dead);
            }

            var suspectThreshold = TimeSpan.FromTicks(heartbeatInterval.Ticks * options.SuspectThresholdMultiplier);
            if (timeSinceLastHeartbeat >= suspectThreshold)
            {
                return Task.FromResult(PeerStatus.Suspect);
            }
        }

        if (options.ConsecutiveSendFailuresForSuspect > 0 && failures >= options.ConsecutiveSendFailuresForSuspect)
        {
            logger.LogDebug(
                "[{MeshId}] Peer {PeerId} reached {Failures} consecutive send failures (suspect threshold: {SuspectThreshold}). Marking as Suspect.",
                meshId,
                peerId.Value,
                failures,
                options.ConsecutiveSendFailuresForSuspect);
            return Task.FromResult(PeerStatus.Suspect);
        }

        logger.LogDebug(
            "[{MeshId}] Recorded transient send failure ({Failures}) for peer {PeerId}. Keeping peer Active.",
            meshId,
            failures,
            peerId.Value);
        return Task.FromResult(PeerStatus.Active);
    }

    /// <inheritdoc />
    public Task RecordSendSuccessAsync(PeerId peerId, CancellationToken cancellationToken)
    {
        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        if (consecutiveSendFailures.TryGetValue(peerId, out var currentFailures))
        {
            var suspectThreshold = optionsMonitor.Get(meshId).ConsecutiveSendFailuresForSuspect;
            if (suspectThreshold <= 0 || currentFailures < suspectThreshold)
            {
                consecutiveSendFailures.TryRemove(peerId, out _);
            }
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<PeerStatus> EvaluatePeerHealthAsync(PeerId peerId, CancellationToken cancellationToken)
    {
        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        evaluationsCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", meshId));

        var options = optionsMonitor.Get(meshId);
        var hasFailures = consecutiveSendFailures.TryGetValue(peerId, out var failureCount);
        if (hasFailures && options.ConsecutiveSendFailuresForDead > 0 && failureCount >= options.ConsecutiveSendFailuresForDead)
        {
            return Task.FromResult(PeerStatus.Dead);
        }

        if (!lastHeartbeatTimestamps.TryGetValue(peerId, out var lastSeenTimestamp))
        {
            // If we have never seen a heartbeat, we assume it's Dead or uninitialized.
            return Task.FromResult(PeerStatus.Dead);
        }

        var timeSinceLastHeartbeat = GetElapsedSinceTimestamp(lastSeenTimestamp);
        var heartbeatInterval = options.HeartbeatInterval;

        var suspectThreshold = TimeSpan.FromTicks(heartbeatInterval.Ticks * options.SuspectThresholdMultiplier);
        var deadThreshold = TimeSpan.FromTicks(heartbeatInterval.Ticks * options.DeadThresholdMultiplier);

        if (timeSinceLastHeartbeat >= deadThreshold)
        {
            return Task.FromResult(PeerStatus.Dead);
        }

        if (timeSinceLastHeartbeat >= suspectThreshold ||
            (hasFailures && options.ConsecutiveSendFailuresForSuspect > 0 && failureCount >= options.ConsecutiveSendFailuresForSuspect))
        {
            return Task.FromResult(PeerStatus.Suspect);
        }

        return Task.FromResult(PeerStatus.Active);
    }

    /// <inheritdoc />
    public void ForgetPeer(PeerId peerId)
    {
        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        lastHeartbeatTimestamps.TryRemove(peerId, out _);
        consecutiveSendFailures.TryRemove(peerId, out _);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
    }

    private TimeSpan GetElapsedSinceTimestamp(long startingTimestamp)
    {
        var currentTimestamp = timeProvider.GetTimestamp();
        if (currentTimestamp <= startingTimestamp)
        {
            return TimeSpan.Zero;
        }

        return timeProvider.GetElapsedTime(startingTimestamp, currentTimestamp);
    }
}