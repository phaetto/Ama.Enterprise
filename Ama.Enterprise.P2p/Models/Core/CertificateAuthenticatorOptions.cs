namespace Ama.Enterprise.P2p.Models.Core;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography.X509Certificates;

/// <summary>
/// Configuration options for validating peer certificates during P2P authentication.
/// </summary>
public sealed class CertificateAuthenticatorOptions : IEquatable<CertificateAuthenticatorOptions>
{
    /// <summary>
    /// Gets or sets the local certificate bytes used for the handshake data.
    /// </summary>
    public byte[]? LocalCertificateBytes { get; set; }

    /// <summary>
    /// Gets the set of explicitly allowed certificate thumbprints. 
    /// If populated, only certificates matching these thumbprints are accepted.
    /// </summary>
    public ISet<string> AllowedThumbprints { get; set; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets a value indicating whether to validate the standard X.509 certificate chain.
    /// </summary>
    public bool ValidateCertificateChain { get; set; } = true;

    /// <summary>
    /// Gets a value indicating whether to allow unknown certificate authorities when validating the chain.
    /// </summary>
    public bool AllowUnknownCertificateAuthorities { get; set; } = false;

    /// <summary>
    /// Gets or sets the revocation mode used during certificate chain validation.
    /// Defaults to Online, but can be set to NoCheck for air-gapped environments or self-signed certs.
    /// </summary>
    public X509RevocationMode RevocationMode { get; set; } = X509RevocationMode.Online;

    /// <inheritdoc />
    public bool Equals(CertificateAuthenticatorOptions? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        var localCertificatesEqual = (LocalCertificateBytes is null && other.LocalCertificateBytes is null) ||
                                     (LocalCertificateBytes is not null && other.LocalCertificateBytes is not null && LocalCertificateBytes.AsSpan().SequenceEqual(other.LocalCertificateBytes));

        var thumbprintsEqual = (AllowedThumbprints is null && other.AllowedThumbprints is null) ||
                               (AllowedThumbprints is not null &&
                                other.AllowedThumbprints is not null &&
                                AllowedThumbprints.Count == other.AllowedThumbprints.Count &&
                                AllowedThumbprints.All(other.AllowedThumbprints.Contains) &&
                                other.AllowedThumbprints.All(AllowedThumbprints.Contains));

        return ValidateCertificateChain == other.ValidateCertificateChain &&
               AllowUnknownCertificateAuthorities == other.AllowUnknownCertificateAuthorities &&
               RevocationMode == other.RevocationMode &&
               thumbprintsEqual &&
               localCertificatesEqual;
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as CertificateAuthenticatorOptions);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(ValidateCertificateChain);
        hash.Add(AllowUnknownCertificateAuthorities);
        hash.Add(RevocationMode);

        if (AllowedThumbprints is not null)
        {
            hash.Add(AllowedThumbprints.Count);
            var thumbprintsXor = 0;
            var thumbprintsSum = 0;

            foreach (var thumbprint in AllowedThumbprints)
            {
                var elementHash = thumbprint is null ? 0 : StringComparer.OrdinalIgnoreCase.GetHashCode(thumbprint);
                thumbprintsXor ^= elementHash;
                unchecked
                {
                    thumbprintsSum += elementHash;
                }
            }

            hash.Add(thumbprintsXor);
            hash.Add(thumbprintsSum);
        }

        if (LocalCertificateBytes is not null)
        {
            hash.Add(LocalCertificateBytes.Length);
            if (LocalCertificateBytes.Length > 0)
            {
                hash.AddBytes(LocalCertificateBytes);
            }
        }

        return hash.ToHashCode();
    }
}