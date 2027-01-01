namespace Ama.Enterprise.P2p.Models.Transports;

using System;
using System.Net;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="TcpTransportOptions"/> to ensure valid host bindings, port ranges (including <c>0</c> for OS-assigned ephemeral ports), message size limits, and send timeouts.
/// </summary>
public sealed class TcpTransportOptionsValidator : IValidateOptions<TcpTransportOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, TcpTransportOptions options)
    {
        if (options is null)
        {
            return ValidateOptionsResult.Fail("Options instance cannot be null.");
        }

        if (string.IsNullOrWhiteSpace(options.ListenHost))
        {
            return ValidateOptionsResult.Fail($"{nameof(options.ListenHost)} cannot be null or whitespace.");
        }

        if (options.ListenPort < 0 || options.ListenPort > IPEndPoint.MaxPort)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.ListenPort)} must be between 0 (OS-assigned ephemeral port) and {IPEndPoint.MaxPort}.");
        }

        if (options.MaxMessageSize <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MaxMessageSize)} must be greater than zero.");
        }

        if (options.SendTimeout <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.SendTimeout)} must be greater than zero.");
        }

        return ValidateOptionsResult.Success;
    }
}