namespace Ama.Enterprise.P2p.Models.Algorithms;

using System;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="GossipOptions"/> to ensure positive intervals, fanout, TTL, and bounded cache capacities.
/// </summary>
public sealed class GossipOptionsValidator : IValidateOptions<GossipOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, GossipOptions options)
    {
        if (options is null)
        {
            return ValidateOptionsResult.Fail("Options instance cannot be null.");
        }

        if (options.GossipInterval <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.GossipInterval)} must be greater than zero.");
        }

        if (options.Fanout <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.Fanout)} must be greater than zero.");
        }

        if (options.DefaultTimeToLive <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.DefaultTimeToLive)} must be greater than zero.");
        }

        if (options.SeenMessageRetention <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.SeenMessageRetention)} must be greater than zero.");
        }

        if (options.MaxSeenMessages <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MaxSeenMessages)} must be greater than zero.");
        }

        if (options.MaxOutboundQueueSize <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MaxOutboundQueueSize)} must be greater than zero.");
        }

        return ValidateOptionsResult.Success;
    }
}