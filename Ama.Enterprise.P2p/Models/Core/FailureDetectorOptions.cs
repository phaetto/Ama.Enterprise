namespace Ama.Enterprise.P2p.Models.Core;

using System;

/// <summary>
/// Configuration options for tuning the behavior of the failure detector independently of specific protocols.
/// </summary>
public sealed class FailureDetectorOptions : IEquatable<FailureDetectorOptions>
{
    /// <summary>
    /// Gets or sets the expected base interval between heartbeats or communications.
    /// </summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the multiplier applied to the HeartbeatInterval to determine when a node is considered Suspect.
    /// </summary>
    public int SuspectThresholdMultiplier { get; set; } = 3;

    /// <summary>
    /// Gets or sets the multiplier applied to the HeartbeatInterval to determine when a node is considered Dead.
    /// </summary>
    public int DeadThresholdMultiplier { get; set; } = 6;

    /// <summary>
    /// Gets or sets a value indicating whether active lightweight P2P heartbeat frames are transmitted to idle peers
    /// when no outbound data message has been sent within <see cref="HeartbeatInterval"/>.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    public bool EnableActiveHeartbeats { get; set; } = true;

    /// <summary>
    /// Gets or sets the number of consecutive outbound send failures before an active peer is marked as <see cref="PeerStatus.Suspect"/>.
    /// Set to 0 to disable failure-count-based suspicion and rely only on heartbeat timeouts.
    /// Defaults to 2.
    /// </summary>
    public int ConsecutiveSendFailuresForSuspect { get; set; } = 2;

    /// <summary>
    /// Gets or sets the number of consecutive outbound send failures before a peer is marked as <see cref="PeerStatus.Dead"/> and evicted.
    /// Set to 0 to disable failure-count-based eviction and rely only on heartbeat timeouts.
    /// Defaults to 5.
    /// </summary>
    public int ConsecutiveSendFailuresForDead { get; set; } = 5;

    /// <inheritdoc />
    public bool Equals(FailureDetectorOptions? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;

        return HeartbeatInterval.Equals(other.HeartbeatInterval) &&
               SuspectThresholdMultiplier == other.SuspectThresholdMultiplier &&
               DeadThresholdMultiplier == other.DeadThresholdMultiplier &&
               EnableActiveHeartbeats == other.EnableActiveHeartbeats &&
               ConsecutiveSendFailuresForSuspect == other.ConsecutiveSendFailuresForSuspect &&
               ConsecutiveSendFailuresForDead == other.ConsecutiveSendFailuresForDead;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            HeartbeatInterval,
            SuspectThresholdMultiplier,
            DeadThresholdMultiplier,
            EnableActiveHeartbeats,
            ConsecutiveSendFailuresForSuspect,
            ConsecutiveSendFailuresForDead);
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as FailureDetectorOptions);
}