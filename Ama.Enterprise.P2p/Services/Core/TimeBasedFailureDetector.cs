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
/// Determines peer health based on the time elapsed since the last received heartbeat, decoupled from protocol-specific options.
/// </summary>
/// <remarks>
/// Initializes a new instance of the <see cref="TimeBasedFailureDetector"/> class.
/// </remarks>
public sealed class TimeBasedFailureDetector : IFailureDetector, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<FailureDetectorOptions> optionsMonitor;
    private readonly ILogger<TimeBasedFailureDetector> logger;

    private readonly ConcurrentDictionary<PeerId, DateTimeOffset> lastHeartbeats = new ConcurrentDictionary<PeerId, DateTimeOffset>();
    private readonly ConcurrentDictionary<PeerId, int> consecutiveSendFailures = new ConcurrentDictionary<PeerId, int>();

    private readonly Meter meter;
    private readonly Counter<long> heartbeatsRecordedCounter;
    private readonly Counter<long> evaluationsCounter;
    private readonly Counter<long> sendFailuresRecordedCounter;

    public TimeBasedFailureDetector(
        string meshId,
        IOptionsMonitor<FailureDetectorOptions> optionsMonitor,
        ILogger<TimeBasedFailureDetector> logger,
        IMeterFactory? meterFactory = null)
    {
        this.meshId = meshId ?? throw new ArgumentNullException(nameof(meshId));
        this.optionsMonitor = optionsMonitor ?? throw new ArgumentNullException(nameof(optionsMonitor));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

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
                lastHeartbeats.Count,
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

        consecutiveSendFailures.TryRemove(peerId, out _);
        lastHeartbeats.AddOrUpdate(
            peerId,
            _ => DateTimeOffset.UtcNow,
            (_, _) => DateTimeOffset.UtcNow);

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
            (_, existing) => existing == int.MaxValue ? int.MaxValue : existing + 1);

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

        if (lastHeartbeats.TryGetValue(peerId, out var lastSeen))
        {
            var timeSinceLastHeartbeat = DateTimeOffset.UtcNow - lastSeen;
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

        if (!lastHeartbeats.TryGetValue(peerId, out var lastSeen))
        {
            // If we have never seen a heartbeat, we assume it's Dead or uninitialized.
            return Task.FromResult(PeerStatus.Dead);
        }

        var timeSinceLastHeartbeat = DateTimeOffset.UtcNow - lastSeen;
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

    internal void ForgetPeer(PeerId peerId)
    {
        if (peerId.Value != Guid.Empty)
        {
            lastHeartbeats.TryRemove(peerId, out _);
            consecutiveSendFailures.TryRemove(peerId, out _);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
    }
}