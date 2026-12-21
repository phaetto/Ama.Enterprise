namespace Ama.Enterprise.P2p.Models.Core;

using System;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="SessionAuthenticatorOptions"/> to ensure positive session eviction timeout intervals.
/// </summary>
public sealed class SessionAuthenticatorOptionsValidator : IValidateOptions<SessionAuthenticatorOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, SessionAuthenticatorOptions options)
    {
        if (options is null)
        {
            return ValidateOptionsResult.Fail("Options instance cannot be null.");
        }

        if (options.SessionEvictionTimeout <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.SessionEvictionTimeout)} must be greater than zero.");
        }

        return ValidateOptionsResult.Success;
    }
}