namespace Ama.Enterprise.P2p.Models.Transports;

using System;
using System.Net;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="UdpTransportOptions"/> to ensure valid host bindings, port ranges, concurrency bounds, and send timeouts.
/// </summary>
public sealed class UdpTransportOptionsValidator : IValidateOptions<UdpTransportOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, UdpTransportOptions options)
    {
        if (options is null)
        {
            return ValidateOptionsResult.Fail("Options instance cannot be null.");
        }

        if (string.IsNullOrWhiteSpace(options.ListenHost))
        {
            return ValidateOptionsResult.Fail($"{nameof(options.ListenHost)} cannot be null or whitespace.");
        }

        if (options.ListenPort < IPEndPoint.MinPort || options.ListenPort > IPEndPoint.MaxPort)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.ListenPort)} must be between {IPEndPoint.MinPort} and {IPEndPoint.MaxPort}.");
        }

        if (options.SendTimeout <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.SendTimeout)} must be greater than zero.");
        }

        if (options.MaxConcurrentDatagrams <= 0)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.MaxConcurrentDatagrams)} must be greater than zero.");
        }

        return ValidateOptionsResult.Success;
    }
}