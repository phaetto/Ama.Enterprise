namespace Ama.Enterprise.P2p.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Protocol-agnostic implementation of <see cref="IPeerDiscovery"/> that polls a static list of
/// <see cref="HandshakeAddress"/> targets concurrently through <see cref="IPeerHandshakeCoordinator"/>.
/// </summary>
public sealed class StaticPeerDiscovery : IPeerDiscovery, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<StaticPeerDiscoveryOptions> discoveryOptionsMonitor;
    private readonly IPeerHandshakeCoordinator handshakeCoordinator;
    private readonly ILogger<StaticPeerDiscovery> logger;

    private readonly Meter meter;
    private readonly Counter<long> discoveriesAttemptedCounter;
    private readonly Counter<long> peersFoundCounter;

    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="StaticPeerDiscovery"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this discovery service belongs to.</param>
    /// <param name="discoveryOptionsMonitor">The monitor providing static peer discovery options.</param>
    /// <param name="handshakeCoordinator">The coordinator executing authenticated Phase 2 handshakes.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="meterFactory">Optional meter factory for creating telemetry counters.</param>
    public StaticPeerDiscovery(
        string meshId,
        IOptionsMonitor<StaticPeerDiscoveryOptions> discoveryOptionsMonitor,
        IPeerHandshakeCoordinator handshakeCoordinator,
        ILogger<StaticPeerDiscovery> logger,
        IMeterFactory? meterFactory = null)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.discoveryOptionsMonitor = discoveryOptionsMonitor ?? throw new ArgumentNullException(nameof(discoveryOptionsMonitor));
        this.handshakeCoordinator = handshakeCoordinator ?? throw new ArgumentNullException(nameof(handshakeCoordinator));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.StaticPeerDiscovery") ?? new Meter("Ama.Enterprise.P2p.StaticPeerDiscovery");
        this.discoveriesAttemptedCounter = this.meter.CreateCounter<long>("p2p.discovery.static.attempts", "attempts", "Total static peer discovery attempts");
        this.peersFoundCounter = this.meter.CreateCounter<long>("p2p.discovery.static.peers_found", "peers", "Total peers successfully found via static discovery");
    }

    /// <inheritdoc />
    public TimeSpan DiscoveryInterval => discoveryOptionsMonitor.Get(meshId).DiscoveryInterval;

    /// <inheritdoc />
    public Task StartListeningAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var options = discoveryOptionsMonitor.Get(meshId);
        var uniqueTargets = GetUniqueTargets(options);

        if (uniqueTargets.Count == 0)
        {
            logger.LogWarning(
                "[{MeshId}] Static Peer Discovery started without any configured targets.",
                meshId);
        }
        else
        {
            logger.LogInformation(
                "[{MeshId}] Static Peer Discovery configured with {TargetCount} target(s): {Targets}.",
                meshId,
                uniqueTargets.Count,
                string.Join(", ", uniqueTargets.Select(t => t.Value)));
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StopListeningAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task<IEnumerable<PeerNode>> DiscoverPeersAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var tags = new KeyValuePair<string, object?>[] { new("mesh_id", meshId) };
        discoveriesAttemptedCounter.Add(1, tags);

        var options = discoveryOptionsMonitor.Get(meshId);
        var uniqueTargets = GetUniqueTargets(options);
        var discoveredPeers = new HashSet<PeerNode>();

        if (uniqueTargets.Count == 0)
        {
            logger.LogWarning("[{MeshId}] Static Peer Discovery has no targets configured.", meshId);
            return discoveredPeers;
        }

        var localAddress = handshakeCoordinator.LocalHandshakeAddress;
        var handshakeTasks = new List<Task<PeerNode?>>(uniqueTargets.Count);

        foreach (var target in uniqueTargets)
        {
            if (!localAddress.IsEmpty && target.Equals(localAddress))
            {
                continue;
            }

            handshakeTasks.Add(HandshakeTargetAsync(target, options.DiscoveryTimeout, cancellationToken));
        }

        if (handshakeTasks.Count == 0)
        {
            return discoveredPeers;
        }

        var results = await Task.WhenAll(handshakeTasks).ConfigureAwait(false);
        foreach (var peer in results)
        {
            if (peer.HasValue)
            {
                discoveredPeers.Add(peer.Value);
            }
        }

        peersFoundCounter.Add(discoveredPeers.Count, tags);
        return discoveredPeers;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (isDisposed)
        {
            return;
        }

        meter.Dispose();
        isDisposed = true;
    }

    private static HashSet<HandshakeAddress> GetUniqueTargets(StaticPeerDiscoveryOptions options)
    {
        var uniqueTargets = new HashSet<HandshakeAddress>();
        if (options.Targets is null)
        {
            return uniqueTargets;
        }

        foreach (var target in options.Targets)
        {
            if (!target.IsEmpty)
            {
                uniqueTargets.Add(target);
            }
        }

        return uniqueTargets;
    }

    private async Task<PeerNode?> HandshakeTargetAsync(
        HandshakeAddress target,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        try
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(timeout);

            return await handshakeCoordinator
                .HandshakeAsync(target, registerPeer: false, timeoutCts.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            logger.LogTrace("[{MeshId}] Static peer discovery handshake timed out for target {Target}.", meshId, target);
            return null;
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Static peer discovery handshake failed for target {Target}.", meshId, target);
            return null;
        }
    }
}