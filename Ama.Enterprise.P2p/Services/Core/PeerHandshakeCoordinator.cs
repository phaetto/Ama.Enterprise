namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="IPeerHandshakeCoordinator"/> that centralizes Phase 2 handshake execution,
/// local payload generation, inbound and outbound peer authentication, heartbeat tracking, registry updates,
/// and concurrent batch probing.
/// </summary>
public sealed class PeerHandshakeCoordinator : IPeerHandshakeCoordinator
{
    private readonly string meshId;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly Func<PeerEndpoint> localEndpointFactory;
    private readonly Func<IPeerHandshaker> handshakerFactory;
    private readonly IPeerAuthenticator authenticator;
    private readonly IFailureDetector failureDetector;
    private readonly IPeerRegistry peerRegistry;
    private readonly ILogger<PeerHandshakeCoordinator> logger;

    private IPeerHandshaker? cachedHandshaker;

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerHandshakeCoordinator"/> class with a direct <see cref="IPeerHandshaker"/> reference.
    /// </summary>
    /// <param name="meshId">The mesh identifier this coordinator belongs to.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing the local node identity.</param>
    /// <param name="localEndpoint">The local data-plane endpoint advertised during handshakes.</param>
    /// <param name="handshaker">The underlying control-plane handshaker.</param>
    /// <param name="authenticator">The peer authenticator used to generate and validate credentials.</param>
    /// <param name="failureDetector">The failure detector used to record peer heartbeats.</param>
    /// <param name="peerRegistry">The peer registry used when <c>registerPeer</c> is enabled.</param>
    /// <param name="logger">The logger instance.</param>
    public PeerHandshakeCoordinator(
        string meshId,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        IPeerHandshaker handshaker,
        IPeerAuthenticator authenticator,
        IFailureDetector failureDetector,
        IPeerRegistry peerRegistry,
        ILogger<PeerHandshakeCoordinator> logger)
        : this(
            meshId,
            nodeOptionsMonitor,
            localEndpoint,
            handshaker is not null ? () => handshaker : throw new ArgumentNullException(nameof(handshaker)),
            authenticator,
            failureDetector,
            peerRegistry,
            logger)
    {
        cachedHandshaker = handshaker;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerHandshakeCoordinator"/> class with a deferred <see cref="IPeerHandshaker"/> factory
    /// so <see cref="IPeerHandshaker"/> implementations can inject <see cref="IPeerHandshakeCoordinator"/> without circular DI resolution.
    /// </summary>
    /// <param name="meshId">The mesh identifier this coordinator belongs to.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing the local node identity.</param>
    /// <param name="localEndpoint">The local data-plane endpoint advertised during handshakes.</param>
    /// <param name="handshakerFactory">The factory resolving the mesh's <see cref="IPeerHandshaker"/> on demand.</param>
    /// <param name="authenticator">The peer authenticator used to generate and validate credentials.</param>
    /// <param name="failureDetector">The failure detector used to record peer heartbeats.</param>
    /// <param name="peerRegistry">The peer registry used when <c>registerPeer</c> is enabled.</param>
    /// <param name="logger">The logger instance.</param>
    public PeerHandshakeCoordinator(
        string meshId,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        Func<IPeerHandshaker> handshakerFactory,
        IPeerAuthenticator authenticator,
        IFailureDetector failureDetector,
        IPeerRegistry peerRegistry,
        ILogger<PeerHandshakeCoordinator> logger)
        : this(
            meshId,
            nodeOptionsMonitor,
            localEndpoint is not null ? () => localEndpoint : throw new ArgumentNullException(nameof(localEndpoint)),
            handshakerFactory,
            authenticator,
            failureDetector,
            peerRegistry,
            logger)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PeerHandshakeCoordinator"/> class with deferred <see cref="PeerEndpoint"/>
    /// and <see cref="IPeerHandshaker"/> factories so OS-assigned ephemeral listener ports bound during startup are advertised dynamically.
    /// </summary>
    /// <param name="meshId">The mesh identifier this coordinator belongs to.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing the local node identity.</param>
    /// <param name="localEndpointFactory">The factory resolving the local data-plane endpoint advertised during handshakes.</param>
    /// <param name="handshakerFactory">The factory resolving the mesh's <see cref="IPeerHandshaker"/> on demand.</param>
    /// <param name="authenticator">The peer authenticator used to generate and validate credentials.</param>
    /// <param name="failureDetector">The failure detector used to record peer heartbeats.</param>
    /// <param name="peerRegistry">The peer registry used when <c>registerPeer</c> is enabled.</param>
    /// <param name="logger">The logger instance.</param>
    public PeerHandshakeCoordinator(
        string meshId,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        Func<PeerEndpoint> localEndpointFactory,
        Func<IPeerHandshaker> handshakerFactory,
        IPeerAuthenticator authenticator,
        IFailureDetector failureDetector,
        IPeerRegistry peerRegistry,
        ILogger<PeerHandshakeCoordinator> logger)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(localEndpointFactory);
        ArgumentNullException.ThrowIfNull(handshakerFactory);
        ArgumentNullException.ThrowIfNull(authenticator);
        ArgumentNullException.ThrowIfNull(failureDetector);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.localEndpointFactory = localEndpointFactory;
        this.handshakerFactory = handshakerFactory;
        this.authenticator = authenticator;
        this.failureDetector = failureDetector;
        this.peerRegistry = peerRegistry;
        this.logger = logger;
    }

    /// <inheritdoc />
    public HandshakeAddress LocalHandshakeAddress => ResolveHandshaker().LocalHandshakeAddress;

    /// <inheritdoc />
    public async Task<PeerHandshakePayload> CreateLocalPayloadAsync(CancellationToken cancellationToken = default)
    {
        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var endpoint = localEndpointFactory()
            ?? throw new InvalidOperationException($"No PeerEndpoint is registered for mesh '{meshId}'.");
        var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), endpoint);
        var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(cancellationToken).ConfigureAwait(false);

        return new PeerHandshakePayload
        {
            Node = localNode,
            HandshakeData = localHandshakeData.IsEmpty ? Array.Empty<byte>() : localHandshakeData.ToArray()
        };
    }

    /// <inheritdoc />
    public Task<PeerNode?> AuthenticateInboundHandshakeAsync(
        PeerHandshakePayload remotePayload,
        bool registerPeer = true,
        CancellationToken cancellationToken = default)
    {
        return ValidateAndAuthenticateRemotePayloadAsync(
            remotePayload,
            registerPeer,
            targetAddress: null,
            cancellationToken);
    }

    /// <inheritdoc />
    public async Task<PeerNode?> HandshakeAsync(
        HandshakeAddress targetAddress,
        bool registerPeer = false,
        CancellationToken cancellationToken = default)
    {
        if (targetAddress.IsEmpty)
        {
            throw new ArgumentException("Target handshake address cannot be empty.", nameof(targetAddress));
        }

        var localPayload = await CreateLocalPayloadAsync(cancellationToken).ConfigureAwait(false);
        var remotePayload = await ResolveHandshaker()
            .HandshakeAsync(localPayload, targetAddress, cancellationToken)
            .ConfigureAwait(false);

        if (!remotePayload.HasValue)
        {
            return null;
        }

        return await ValidateAndAuthenticateRemotePayloadAsync(
            remotePayload.Value,
            registerPeer,
            targetAddress,
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyCollection<PeerNode>> HandshakeBatchAsync(
        IEnumerable<HandshakeAddress> targetAddresses,
        TimeSpan perTargetTimeout,
        bool registerPeer = false,
        int? maxConcurrency = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(targetAddresses);

        if (perTargetTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(perTargetTimeout), "Per-target handshake timeout must be greater than zero.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        HandshakeAddress? localAddress = null;
        var uniqueTargets = new HashSet<HandshakeAddress>();

        foreach (var target in targetAddresses)
        {
            if (target.IsEmpty)
            {
                continue;
            }

            localAddress ??= LocalHandshakeAddress;
            if (!localAddress.Value.IsEmpty && target.Equals(localAddress.Value))
            {
                continue;
            }

            uniqueTargets.Add(target);
        }

        if (uniqueTargets.Count == 0)
        {
            return Array.Empty<PeerNode>();
        }

        using var concurrencyGate = maxConcurrency is > 0 && maxConcurrency.Value < uniqueTargets.Count
            ? new SemaphoreSlim(maxConcurrency.Value, maxConcurrency.Value)
            : null;

        var handshakeTasks = new List<Task<PeerNode?>>(uniqueTargets.Count);
        foreach (var target in uniqueTargets)
        {
            handshakeTasks.Add(HandshakeSingleTargetInBatchAsync(
                target,
                perTargetTimeout,
                registerPeer,
                concurrencyGate,
                cancellationToken));
        }

        var results = await Task.WhenAll(handshakeTasks).ConfigureAwait(false);
        var discoveredPeers = new HashSet<PeerNode>();

        foreach (var peer in results)
        {
            if (peer.HasValue)
            {
                discoveredPeers.Add(peer.Value);
            }
        }

        return discoveredPeers;
    }

    private async Task<PeerNode?> HandshakeSingleTargetInBatchAsync(
        HandshakeAddress target,
        TimeSpan perTargetTimeout,
        bool registerPeer,
        SemaphoreSlim? concurrencyGate,
        CancellationToken cancellationToken)
    {
        var acquired = false;
        try
        {
            if (concurrencyGate is not null)
            {
                await concurrencyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                acquired = true;
            }

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(perTargetTimeout);

            return await HandshakeAsync(target, registerPeer, timeoutCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            logger.LogTrace(
                "[{MeshId}] Batch peer handshake timed out after {Timeout} for target {TargetAddress}.",
                meshId,
                perTargetTimeout,
                target);
            return null;
        }
        catch (Exception ex)
        {
            logger.LogTrace(
                ex,
                "[{MeshId}] Batch peer handshake failed for target {TargetAddress}.",
                meshId,
                target);
            return null;
        }
        finally
        {
            if (acquired && concurrencyGate is not null)
            {
                concurrencyGate.Release();
            }
        }
    }

    private async Task<PeerNode?> ValidateAndAuthenticateRemotePayloadAsync(
        PeerHandshakePayload remotePayload,
        bool registerPeer,
        HandshakeAddress? targetAddress,
        CancellationToken cancellationToken)
    {
        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var remoteNode = remotePayload.Node;

        if (remoteNode.Id.Value == Guid.Empty || remoteNode.Id.Value == nodeOptions.LocalPeerId)
        {
            if (targetAddress.HasValue)
            {
                logger.LogDebug(
                    "[{MeshId}] Ignoring handshake response from self or empty peer ID at {TargetAddress}.",
                    meshId,
                    targetAddress.Value);
            }
            else
            {
                logger.LogDebug(
                    "[{MeshId}] Ignoring inbound handshake from self or empty peer ID.",
                    meshId);
            }

            return null;
        }

        if (remoteNode.Endpoint is null)
        {
            if (targetAddress.HasValue)
            {
                logger.LogDebug(
                    "[{MeshId}] Ignoring handshake response with null endpoint from peer {PeerId} at {TargetAddress}.",
                    meshId,
                    remoteNode.Id.Value,
                    targetAddress.Value);
            }
            else
            {
                logger.LogDebug(
                    "[{MeshId}] Ignoring inbound handshake with null endpoint from peer {PeerId}.",
                    meshId,
                    remoteNode.Id.Value);
            }

            return null;
        }

        bool isAuthenticated;
        try
        {
            var remoteHandshakeData = remotePayload.HandshakeData ?? Array.Empty<byte>();
            isAuthenticated = await authenticator
                .AuthenticateAsync(remoteNode, remoteHandshakeData, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "[{MeshId}] Handshake authentication threw an exception for peer {PeerId}.",
                meshId,
                remoteNode.Id.Value);
            return null;
        }

        if (!isAuthenticated)
        {
            if (targetAddress.HasValue)
            {
                logger.LogDebug(
                    "[{MeshId}] Handshaked peer {PeerId} at {TargetAddress} failed authentication.",
                    meshId,
                    remoteNode.Id.Value,
                    targetAddress.Value);
            }
            else
            {
                logger.LogDebug(
                    "[{MeshId}] Rejected unauthenticated inbound handshake from peer {PeerId}.",
                    meshId,
                    remoteNode.Id.Value);
            }

            return null;
        }

        await failureDetector.RecordHeartbeatAsync(remoteNode.Id, cancellationToken).ConfigureAwait(false);

        if (registerPeer)
        {
            await peerRegistry.AddOrUpdatePeerAsync(meshId, remoteNode, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
        }

        return remoteNode;
    }

    private IPeerHandshaker ResolveHandshaker()
    {
        var resolved = Volatile.Read(ref cachedHandshaker);
        if (resolved is not null)
        {
            return resolved;
        }

        resolved = handshakerFactory()
            ?? throw new InvalidOperationException($"No IPeerHandshaker is registered for mesh '{meshId}'.");

        return Interlocked.CompareExchange(ref cachedHandshaker, resolved, null) ?? resolved;
    }
}