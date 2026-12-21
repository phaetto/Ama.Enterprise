namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;

/// <summary>
/// Default keyed implementation of <see cref="IPeerHealthReporter"/> bridging a mesh's <see cref="IFailureDetector"/> and <see cref="IPeerRegistry"/>.
/// </summary>
public sealed class PeerHealthReporter : IPeerHealthReporter
{
    private readonly string meshId;
    private readonly IPeerRegistry peerRegistry;
    private readonly IFailureDetector failureDetector;
    private readonly ILogger<PeerHealthReporter> logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerHealthReporter"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh monitored by this reporter.</param>
    /// <param name="peerRegistry">The peer registry tracking mesh membership and status.</param>
    /// <param name="failureDetector">The failure detector evaluating peer liveness and send failures.</param>
    /// <param name="logger">The logger instance.</param>
    public PeerHealthReporter(
        string meshId,
        IPeerRegistry peerRegistry,
        IFailureDetector failureDetector,
        ILogger<PeerHealthReporter> logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(failureDetector);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.peerRegistry = peerRegistry;
        this.failureDetector = failureDetector;
        this.logger = logger;
    }

    /// <inheritdoc />
    public async Task RecordInboundHeartbeatAsync(PeerId peerId, CancellationToken cancellationToken = default)
    {
        ValidatePeerId(peerId);

        await failureDetector.RecordHeartbeatAsync(peerId, cancellationToken).ConfigureAwait(false);
        await peerRegistry.TryUpdatePeerStatusAsync(meshId, peerId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task ReportSendSuccessAsync(PeerId peerId, CancellationToken cancellationToken = default)
    {
        ValidatePeerId(peerId);

        return failureDetector.RecordSendSuccessAsync(peerId, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<PeerStatus> ReportSendFailureAsync(PeerId peerId, CancellationToken cancellationToken = default)
    {
        ValidatePeerId(peerId);

        try
        {
            var status = await failureDetector.RecordSendFailureAsync(peerId, cancellationToken).ConfigureAwait(false);
            if (status == PeerStatus.Dead)
            {
                failureDetector.ForgetPeer(peerId);
                logger.LogInformation("[{MeshId}] Peer {PeerId} confirmed Dead by failure detector after outbound send failures. Removing from registry.", meshId, peerId.Value);
                await peerRegistry.RemovePeerAsync(meshId, peerId, CancellationToken.None).ConfigureAwait(false);
            }
            else if (status == PeerStatus.Suspect)
            {
                await peerRegistry.TryUpdatePeerStatusAsync(meshId, peerId, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
            }

            return status;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "[{MeshId}] Failed to report outbound send failure for peer {PeerId}.", meshId, peerId.Value);
            return PeerStatus.Active;
        }
    }

    /// <inheritdoc />
    public async Task<PeerStatus> EvaluatePeerHealthAsync(PeerId peerId, CancellationToken cancellationToken = default)
    {
        ValidatePeerId(peerId);

        var health = await failureDetector.EvaluatePeerHealthAsync(peerId, cancellationToken).ConfigureAwait(false);
        if (health == PeerStatus.Dead)
        {
            logger.LogInformation("[{MeshId}] Peer {PeerId} marked as Dead by failure detector. Removing from registry.", meshId, peerId.Value);
            failureDetector.ForgetPeer(peerId);
            await peerRegistry.RemovePeerAsync(meshId, peerId, CancellationToken.None).ConfigureAwait(false);
        }
        else if (health == PeerStatus.Suspect)
        {
            await peerRegistry.TryUpdatePeerStatusAsync(meshId, peerId, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
        }
        else
        {
            await peerRegistry.TryUpdatePeerStatusAsync(meshId, peerId, PeerStatus.Active, CancellationToken.None).ConfigureAwait(false);
        }

        return health;
    }

    /// <inheritdoc />
    public void ForgetPeer(PeerId peerId)
    {
        ValidatePeerId(peerId);

        failureDetector.ForgetPeer(peerId);
    }

    private static void ValidatePeerId(PeerId peerId)
    {
        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }
    }
}