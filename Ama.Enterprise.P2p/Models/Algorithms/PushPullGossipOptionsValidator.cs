namespace Ama.Enterprise.P2p.Models.Algorithms;

using System;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="PushPullGossipOptions"/> to ensure positive intervals, fanout, TTL, digest limits, and bounded cache capacities.
/// </summary>
public sealed class PushPullGossipOptionsValidator : IValidateOptions<PushPullGossipOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, PushPullGossipOptions options)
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

        if (options.PushPullInterval <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.PushPullInterval)} must be greater than zero.");
        }

        if (options.MaxDigestSize <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MaxDigestSize)} must be greater than zero.");
        }

        if (options.PushPullDisabledDelay <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.PushPullDisabledDelay)} must be greater than zero.");
        }

        if (options.MessageCacheRetention <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MessageCacheRetention)} must be greater than zero.");
        }

        if (options.MaxCachedMessages <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MaxCachedMessages)} must be greater than zero.");
        }

        if (options.MaxOutboundQueueSize <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MaxOutboundQueueSize)} must be greater than zero.");
        }

        return ValidateOptionsResult.Success;
    }
}