namespace Ama.Enterprise.P2p.Models.Core;

using System;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="FailureDetectorOptions"/> to ensure valid heartbeat intervals, suspicion multipliers, and consecutive send failure thresholds.
/// </summary>
public sealed class FailureDetectorOptionsValidator : IValidateOptions<FailureDetectorOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, FailureDetectorOptions options)
    {
        if (options is null)
        {
            return ValidateOptionsResult.Fail("Options instance cannot be null.");
        }

        if (options.HeartbeatInterval <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.HeartbeatInterval)} must be greater than zero.");
        }

        if (options.SuspectThresholdMultiplier <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.SuspectThresholdMultiplier)} must be greater than zero.");
        }

        if (options.DeadThresholdMultiplier < options.SuspectThresholdMultiplier)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.DeadThresholdMultiplier)} must be greater than or equal to {nameof(options.SuspectThresholdMultiplier)}.");
        }

        if (options.ConsecutiveSendFailuresForSuspect < 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.ConsecutiveSendFailuresForSuspect)} must be greater than or equal to 0.");
        }

        if (options.ConsecutiveSendFailuresForDead < 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.ConsecutiveSendFailuresForDead)} must be greater than or equal to 0.");
        }

        if (options.ConsecutiveSendFailuresForSuspect > 0 &&
            options.ConsecutiveSendFailuresForDead > 0 &&
            options.ConsecutiveSendFailuresForDead < options.ConsecutiveSendFailuresForSuspect)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.ConsecutiveSendFailuresForDead)} must be greater than or equal to {nameof(options.ConsecutiveSendFailuresForSuspect)} when both thresholds are enabled.");
        }

        return ValidateOptionsResult.Success;
    }
}