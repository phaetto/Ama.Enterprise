namespace Ama.Enterprise.CRDT.Distributed.Services.P2p;

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// Default scoped implementation of <see cref="IIsolatedPeerDispatcher"/> isolating per-peer outbound direct sends
/// with linked timeouts and mesh-keyed <see cref="IFailureDetector"/> escalation.
/// </summary>
public sealed class IsolatedPeerDispatcher : IIsolatedPeerDispatcher
{
    private readonly IServiceProvider serviceProvider;
    private readonly ILogger<IsolatedPeerDispatcher> logger;
    private readonly ConcurrentDictionary<string, IFailureDetector?> failureDetectorsByMesh = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new instance of the <see cref="IsolatedPeerDispatcher"/> class.
    /// </summary>
    /// <param name="serviceProvider">The scoped service provider used to resolve mesh-keyed failure detectors.</param>
    /// <param name="logger">The logger instance.</param>
    public IsolatedPeerDispatcher(
        IServiceProvider serviceProvider,
        ILogger<IsolatedPeerDispatcher> logger)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <inheritdoc />
    public Task<bool> SendToPeerIsolatedAsync(
        IDirectMessageSender directSender,
        IPeerRegistry peerRegistry,
        string meshId,
        PeerNode targetPeer,
        byte[] payload,
        int timeoutMilliseconds,
        bool useExplicitMeshOverload,
        string operationDescription,
        CancellationToken cancellationToken = default)
    {
        return SendToPeerIsolatedCoreAsync(
            serviceProvider,
            logger,
            directSender,
            peerRegistry,
            meshId,
            targetPeer,
            payload,
            timeoutMilliseconds,
            useExplicitMeshOverload,
            operationDescription,
            failureDetectorsByMesh,
            cancellationToken);
    }

    /// <summary>
    /// Executes an isolated direct send to a single peer using the specified service provider and logger.
    /// </summary>
    internal static Task<bool> SendToPeerIsolatedCoreAsync(
        IServiceProvider scopeServiceProvider,
        ILogger logger,
        IDirectMessageSender directSender,
        IPeerRegistry peerRegistry,
        string meshId,
        PeerNode targetPeer,
        byte[] payload,
        int timeoutMilliseconds,
        bool useExplicitMeshOverload,
        string operationDescription,
        CancellationToken cancellationToken = default)
    {
        return SendToPeerIsolatedCoreAsync(
            scopeServiceProvider,
            logger,
            directSender,
            peerRegistry,
            meshId,
            targetPeer,
            payload,
            timeoutMilliseconds,
            useExplicitMeshOverload,
            operationDescription,
            failureDetectorCache: null,
            cancellationToken);
    }

    private static async Task<bool> SendToPeerIsolatedCoreAsync(
        IServiceProvider scopeServiceProvider,
        ILogger logger,
        IDirectMessageSender directSender,
        IPeerRegistry peerRegistry,
        string meshId,
        PeerNode targetPeer,
        byte[] payload,
        int timeoutMilliseconds,
        bool useExplicitMeshOverload,
        string operationDescription,
        ConcurrentDictionary<string, IFailureDetector?>? failureDetectorCache,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scopeServiceProvider);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(directSender);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(payload);

        var timeoutSpan = TimeSpan.FromMilliseconds(Math.Max(1, timeoutMilliseconds));
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(timeoutSpan);

        Task? sendTask = null;
        try
        {
            sendTask = useExplicitMeshOverload
                ? directSender.SendDirectAsync(meshId, targetPeer.Id, payload, timeoutCts.Token)
                : directSender.SendDirectAsync(targetPeer.Id, payload, timeoutCts.Token);

            await sendTask.WaitAsync(timeoutSpan, cancellationToken).ConfigureAwait(false);

            if (directSender is not DirectMessageSender)
            {
                var failureDetector = ResolveFailureDetector(scopeServiceProvider, failureDetectorCache, meshId);
                if (failureDetector is not null)
                {
                    await failureDetector.RecordSendSuccessAsync(targetPeer.Id, CancellationToken.None).ConfigureAwait(false);
                }
            }

            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Failed to {Operation} to peer {PeerId} in mesh {MeshId}. Isolating failure so healthy peers continue receiving updates.",
                operationDescription,
                targetPeer.Id.Value,
                meshId);

            var timedOutBeforeSendCompleted = sendTask is { IsCompleted: false } || timeoutCts.IsCancellationRequested;
            if (timedOutBeforeSendCompleted || directSender is not DirectMessageSender)
            {
                await ReportPeerSendFailureAsync(scopeServiceProvider, failureDetectorCache, logger, peerRegistry, meshId, targetPeer, operationDescription).ConfigureAwait(false);
            }

            return false;
        }
    }

    private static IFailureDetector? ResolveFailureDetector(
        IServiceProvider scopeServiceProvider,
        ConcurrentDictionary<string, IFailureDetector?>? failureDetectorCache,
        string meshId)
    {
        if (failureDetectorCache is null)
        {
            return scopeServiceProvider.GetKeyedService<IFailureDetector>(meshId);
        }

        if (failureDetectorCache.TryGetValue(meshId, out var cached))
        {
            return cached;
        }

        var resolved = scopeServiceProvider.GetKeyedService<IFailureDetector>(meshId);
        return failureDetectorCache.GetOrAdd(meshId, resolved);
    }

    private static async Task ReportPeerSendFailureAsync(
        IServiceProvider scopeServiceProvider,
        ConcurrentDictionary<string, IFailureDetector?>? failureDetectorCache,
        ILogger logger,
        IPeerRegistry peerRegistry,
        string meshId,
        PeerNode peer,
        string operationDescription)
    {
        try
        {
            var failureDetector = ResolveFailureDetector(scopeServiceProvider, failureDetectorCache, meshId);
            if (failureDetector is null)
            {
                if (peerRegistry is InMemoryPeerRegistry inMemoryRegistry)
                {
                    await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, peer.Id, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await peerRegistry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }

                return;
            }

            var status = await failureDetector.RecordSendFailureAsync(peer.Id, CancellationToken.None).ConfigureAwait(false);
            if (status == PeerStatus.Dead)
            {
                await peerRegistry.RemovePeerAsync(meshId, peer.Id, CancellationToken.None).ConfigureAwait(false);
            }
            else if (status == PeerStatus.Suspect)
            {
                if (peerRegistry is InMemoryPeerRegistry inMemoryRegistry)
                {
                    await inMemoryRegistry.TryUpdatePeerStatusAsync(meshId, peer.Id, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await peerRegistry.AddOrUpdatePeerAsync(meshId, peer, PeerStatus.Suspect, CancellationToken.None).ConfigureAwait(false);
                }
            }
        }
        catch (Exception reportEx)
        {
            logger.LogDebug(
                reportEx,
                "Failed to report send failure during {Operation} for peer {PeerId} in mesh {MeshId}.",
                operationDescription,
                peer.Id.Value,
                meshId);
        }
    }
}