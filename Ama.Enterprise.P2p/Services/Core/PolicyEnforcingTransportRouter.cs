namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Decorator over <see cref="ITransportRouter"/> that evaluates outbound <see cref="IMeshRoutingPolicy"/> rules before transmitting messages.
/// </summary>
public sealed class PolicyEnforcingTransportRouter : ITransportRouter
{
    private readonly string meshId;
    private readonly ITransportRouter innerRouter;
    private readonly IEnumerable<IMeshRoutingPolicy> policies;
    private readonly IPeerRegistry peerRegistry;
    private readonly IPeerSessionRegistry sessionRegistry;
    private readonly IOptionsMonitor<SessionAuthenticatorOptions> optionsMonitor;
    private readonly ILogger<PolicyEnforcingTransportRouter> logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="PolicyEnforcingTransportRouter"/> class.
    /// </summary>
    public PolicyEnforcingTransportRouter(
        string meshId,
        ITransportRouter innerRouter,
        IEnumerable<IMeshRoutingPolicy> policies,
        IPeerRegistry peerRegistry,
        IPeerSessionRegistry sessionRegistry,
        IOptionsMonitor<SessionAuthenticatorOptions> optionsMonitor,
        ILogger<PolicyEnforcingTransportRouter> logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(innerRouter);
        ArgumentNullException.ThrowIfNull(policies);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(sessionRegistry);
        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.innerRouter = innerRouter;
        this.policies = policies;
        this.peerRegistry = peerRegistry;
        this.sessionRegistry = sessionRegistry;
        this.optionsMonitor = optionsMonitor;
        this.logger = logger;
    }

    /// <inheritdoc />
    public bool CanHandle(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        return innerRouter.CanHandle(endpoint);
    }

    /// <inheritdoc />
    public async Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(message);

        var options = optionsMonitor.Get(meshId);
        var peerEntry = await peerRegistry.TryGetPeerByEndpointAsync(meshId, endpoint, cancellationToken).ConfigureAwait(false);

        if (peerEntry is not { Node: var targetPeer } || targetPeer.Id.Value == Guid.Empty)
        {
            if (options.RequireSession)
            {
                logger.LogWarning("[{MeshId}] Blocked outbound message because the target endpoint is not registered to a known peer.", meshId);
                return;
            }
        }
        else
        {
            var session = await sessionRegistry.GetSessionAsync(meshId, targetPeer.Id, cancellationToken).ConfigureAwait(false);
            if (session.HasValue)
            {
                foreach (var policy in policies)
                {
                    var isAllowed = await policy.EvaluateOutboundAsync(meshId, session.Value, message, cancellationToken).ConfigureAwait(false);
                    if (!isAllowed)
                    {
                        logger.LogDebug("[{MeshId}] Dropped outbound message {MessageId} to peer {PeerId} due to routing policy rejection.", meshId, message.MessageId, targetPeer.Id.Value);
                        return;
                    }
                }
            }
            else if (options.RequireSession)
            {
                logger.LogWarning("[{MeshId}] Dropped outbound message to peer {PeerId} because no active session was found.", meshId, targetPeer.Id.Value);
                return;
            }
        }

        await innerRouter.SendAsync(endpoint, message, cancellationToken).ConfigureAwait(false);
    }
}