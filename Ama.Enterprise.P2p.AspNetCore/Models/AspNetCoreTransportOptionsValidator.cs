namespace Ama.Enterprise.P2p.AspNetCore.Models;

using System;
using System.Net;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="AspNetCoreTransportOptions"/> to ensure valid host bindings, port ranges (including <c>0</c> for OS-assigned ephemeral ports), and send timeouts.
/// </summary>
public sealed class AspNetCoreTransportOptionsValidator : IValidateOptions<AspNetCoreTransportOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, AspNetCoreTransportOptions options)
    {
        if (options is null)
        {
            return ValidateOptionsResult.Fail("Options instance cannot be null.");
        }

        if (string.IsNullOrWhiteSpace(options.AdvertisedHost))
        {
            return ValidateOptionsResult.Fail($"{nameof(options.AdvertisedHost)} cannot be null or whitespace.");
        }

        if (options.AdvertisedPort < 0 || options.AdvertisedPort > IPEndPoint.MaxPort)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.AdvertisedPort)} must be between 0 (OS-assigned ephemeral port) and {IPEndPoint.MaxPort}.");
        }

        if (options.HostingMode == AspNetCoreHostingMode.Standalone)
        {
            if (string.IsNullOrWhiteSpace(options.StandaloneListenHost))
            {
                return ValidateOptionsResult.Fail($"{nameof(options.StandaloneListenHost)} cannot be null or whitespace when HostingMode is Standalone.");
            }

            if (options.StandaloneListenPort < 0 || options.StandaloneListenPort > IPEndPoint.MaxPort)
            {
                return ValidateOptionsResult.Fail($"{nameof(options.StandaloneListenPort)} must be between 0 (OS-assigned ephemeral port) and {IPEndPoint.MaxPort}.");
            }
        }

        if (options.SendTimeout <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail($"{nameof(options.SendTimeout)} must be greater than zero.");
        }

        return ValidateOptionsResult.Success;
    }
}