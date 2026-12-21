namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;

/// <summary>
/// Authenticates peers using session tokens (such as JWTs) and records validated <see cref="SessionContext"/> entries in <see cref="IPeerSessionRegistry"/>.
/// </summary>
public sealed class SessionPeerAuthenticator : IPeerAuthenticator
{
    private readonly string meshId;
    private readonly ISessionTokenValidator tokenValidator;
    private readonly IPeerSessionRegistry sessionRegistry;
    private readonly ILogger<SessionPeerAuthenticator> logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="SessionPeerAuthenticator"/> class.
    /// </summary>
    public SessionPeerAuthenticator(
        string meshId,
        ISessionTokenValidator tokenValidator,
        IPeerSessionRegistry sessionRegistry,
        ILogger<SessionPeerAuthenticator> logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(tokenValidator);
        ArgumentNullException.ThrowIfNull(sessionRegistry);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.tokenValidator = tokenValidator;
        this.sessionRegistry = sessionRegistry;
        this.logger = logger;
    }

    /// <inheritdoc />
    public Task<ReadOnlyMemory<byte>> GetLocalHandshakeDataAsync(CancellationToken cancellationToken)
    {
        return tokenValidator.GetLocalTokenBytesAsync(meshId, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<bool> AuthenticateAsync(PeerNode node, ReadOnlyMemory<byte> handshakeData, CancellationToken cancellationToken)
    {
        if (node.Id.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(node));
        }

        if (handshakeData.IsEmpty)
        {
            logger.LogWarning("[{MeshId}] Peer {PeerId} provided empty session handshake data. Authentication failed.", meshId, node.Id.Value);
            return false;
        }

        try
        {
            var session = await tokenValidator.ValidateTokenAsync(meshId, handshakeData, cancellationToken).ConfigureAwait(false);
            if (session.HasValue)
            {
                await sessionRegistry.AddOrUpdateSessionAsync(meshId, node.Id, session.Value, cancellationToken).ConfigureAwait(false);
                logger.LogDebug("[{MeshId}] Authenticated peer {PeerId} and registered session successfully.", meshId, node.Id.Value);
                return true;
            }

            logger.LogWarning("[{MeshId}] Session token validation failed for peer {PeerId}.", meshId, node.Id.Value);
            return false;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Failed to validate session token for peer {PeerId}.", meshId, node.Id.Value);
            return false;
        }
    }
}