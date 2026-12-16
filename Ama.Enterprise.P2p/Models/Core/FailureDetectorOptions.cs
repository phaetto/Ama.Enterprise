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

    /// <inheritdoc />
    public bool Equals(FailureDetectorOptions? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;

        return HeartbeatInterval.Equals(other.HeartbeatInterval) &&
               SuspectThresholdMultiplier == other.SuspectThresholdMultiplier &&
               DeadThresholdMultiplier == other.DeadThresholdMultiplier &&
               EnableActiveHeartbeats == other.EnableActiveHeartbeats;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(HeartbeatInterval, SuspectThresholdMultiplier, DeadThresholdMultiplier, EnableActiveHeartbeats);
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as FailureDetectorOptions);
}