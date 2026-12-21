namespace Ama.Enterprise.P2p.Models.Core;

using System;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="WireEncoderOptions"/> to ensure a valid Base64-encoded 256-bit (32-byte) AES-GCM key is configured when wire encryption is enabled.
/// </summary>
public sealed class WireEncoderOptionsValidator : IValidateOptions<WireEncoderOptions>
{
    private const int RequiredKeySizeBytes = 32;

    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, WireEncoderOptions options)
    {
        if (options is null)
        {
            return ValidateOptionsResult.Fail("Options instance cannot be null.");
        }

        if (options.IsEncryptionEnabled && string.IsNullOrWhiteSpace(options.EncryptionKeyBase64))
        {
            return ValidateOptionsResult.Fail($"{nameof(options.EncryptionKeyBase64)} must be provided when {nameof(options.IsEncryptionEnabled)} is true.");
        }

        if (!string.IsNullOrWhiteSpace(options.EncryptionKeyBase64))
        {
            Span<byte> keyBuffer = stackalloc byte[64];
            if (!Convert.TryFromBase64String(options.EncryptionKeyBase64, keyBuffer, out int bytesWritten) || bytesWritten != RequiredKeySizeBytes)
            {
                return ValidateOptionsResult.Fail($"{nameof(options.EncryptionKeyBase64)} must be a valid Base64-encoded 256-bit (32-byte) key.");
            }
        }

        return ValidateOptionsResult.Success;
    }
}