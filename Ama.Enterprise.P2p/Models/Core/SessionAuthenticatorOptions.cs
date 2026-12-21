namespace Ama.Enterprise.P2p.Models.Core;

using System;

/// <summary>
/// Configuration options for session and token-based authentication in a Zero-Trust P2P mesh.
/// </summary>
public sealed class SessionAuthenticatorOptions : IEquatable<SessionAuthenticatorOptions>
{
    /// <summary>
    /// Gets or sets a value indicating whether an active authenticated session is required for peer communication.
    /// </summary>
    public bool RequireSession { get; set; } = true;

    /// <summary>
    /// Gets or sets the duration before an inactive session is evicted.
    /// </summary>
    public TimeSpan SessionEvictionTimeout { get; set; } = TimeSpan.FromHours(1);

    /// <inheritdoc />
    public bool Equals(SessionAuthenticatorOptions? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return RequireSession == other.RequireSession &&
               SessionEvictionTimeout == other.SessionEvictionTimeout;
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as SessionAuthenticatorOptions);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(RequireSession, SessionEvictionTimeout);
}