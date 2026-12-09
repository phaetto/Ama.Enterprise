namespace Ama.Enterprise.P2p.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Implementation of <see cref="IPeerDiscovery"/> that resolves one or more DNS hostnames, URLs, or SRV records
/// and performs active handshakes against the resolved peer endpoints.
/// </summary>
public sealed class DnsPeerDiscovery : IPeerDiscovery, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<DnsDiscoveryOptions> discoveryOptionsMonitor;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly PeerEndpoint localEndpoint;
    private readonly IPeerHandshaker handshaker;
    private readonly ILogger<DnsPeerDiscovery> logger;
    private readonly IPeerAuthenticator authenticator;
    private readonly IFailureDetector failureDetector;
    private readonly IDnsSrvResolver? srvResolver;

    private bool isDisposed;

    private readonly Meter meter;
    private readonly Counter<long> discoveriesAttemptedCounter;
    private readonly Counter<long> peersFoundCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="DnsPeerDiscovery"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this discovery service belongs to.</param>
    /// <param name="discoveryOptionsMonitor">The monitor providing DNS discovery options.</param>
    /// <param name="nodeOptionsMonitor">The monitor providing local node options.</param>
    /// <param name="localEndpoint">The local endpoint advertised during handshakes.</param>
    /// <param name="handshaker">The peer handshaker used to verify discovered peers.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="peerRegistry">The peer registry instance.</param>
    /// <param name="authenticator">The peer authenticator used during handshakes.</param>
    /// <param name="failureDetector">The failure detector used to record heartbeats.</param>
    /// <param name="srvResolver">Optional DNS SRV resolver required when any target uses SRV records.</param>
    /// <param name="meterFactory">Optional meter factory for creating telemetry counters.</param>
    public DnsPeerDiscovery(
        string meshId,
        IOptionsMonitor<DnsDiscoveryOptions> discoveryOptionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        IPeerHandshaker handshaker,
        ILogger<DnsPeerDiscovery> logger,
        IPeerRegistry peerRegistry,
        IPeerAuthenticator authenticator,
        IFailureDetector failureDetector,
        IDnsSrvResolver? srvResolver = null,
        IMeterFactory? meterFactory = null)
    {
        this.meshId = meshId ?? throw new ArgumentNullException(nameof(meshId));
        this.discoveryOptionsMonitor = discoveryOptionsMonitor ?? throw new ArgumentNullException(nameof(discoveryOptionsMonitor));
        this.nodeOptionsMonitor = nodeOptionsMonitor ?? throw new ArgumentNullException(nameof(nodeOptionsMonitor));
        this.localEndpoint = localEndpoint ?? throw new ArgumentNullException(nameof(localEndpoint));
        this.handshaker = handshaker ?? throw new ArgumentNullException(nameof(handshaker));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.authenticator = authenticator ?? throw new ArgumentNullException(nameof(authenticator));
        this.failureDetector = failureDetector ?? throw new ArgumentNullException(nameof(failureDetector));
        this.srvResolver = srvResolver;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.DnsPeerDiscovery") ?? new Meter("Ama.Enterprise.P2p.DnsPeerDiscovery");
        this.discoveriesAttemptedCounter = this.meter.CreateCounter<long>("p2p.discovery.dns.attempts", "attempts", "Total DNS discovery attempts");
        this.peersFoundCounter = this.meter.CreateCounter<long>("p2p.discovery.dns.peers_found", "peers", "Total peers successfully found via DNS");
    }

    /// <inheritdoc />
    public TimeSpan DiscoveryInterval => discoveryOptionsMonitor.Get(meshId).DiscoveryInterval;

    /// <inheritdoc />
    public Task StartListeningAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        var options = discoveryOptionsMonitor.Get(meshId);
        var effectiveTargets = GetEffectiveTargets(options);

        if (effectiveTargets.Count == 0)
        {
            logger.LogWarning(
                "[{MeshId}] DNS Peer Discovery started without any configured hostnames or targets.",
                meshId);
        }
        else
        {
            logger.LogInformation(
                "[{MeshId}] DNS Peer Discovery orchestrator configured with {TargetCount} target(s): {Targets}.",
                meshId,
                effectiveTargets.Count,
                string.Join(", ", effectiveTargets.Select(t => t.ToString())));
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
        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var discoveredPeers = new HashSet<PeerNode>();
        var effectiveTargets = GetEffectiveTargets(options);

        if (effectiveTargets.Count == 0)
        {
            logger.LogWarning("[{MeshId}] DNS Peer Discovery has no hostnames or targets configured.", meshId);
            return discoveredPeers;
        }

        var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), localEndpoint);

        var resolutionTasks = new List<Task<IReadOnlyList<IPEndPoint>>>(effectiveTargets.Count);
        foreach (var target in effectiveTargets)
        {
            resolutionTasks.Add(ResolveTargetEndpointsAsync(target, cancellationToken));
        }

        var resolvedEndpointBatches = await Task.WhenAll(resolutionTasks).ConfigureAwait(false);

        var uniqueEndpoints = new HashSet<IPEndPoint>();
        foreach (var batch in resolvedEndpointBatches)
        {
            foreach (var endpoint in batch)
            {
                uniqueEndpoints.Add(endpoint);
            }
        }

        if (uniqueEndpoints.Count == 0)
        {
            return discoveredPeers;
        }

        var handshakeTasks = new List<Task>(uniqueEndpoints.Count);
        foreach (var endpoint in uniqueEndpoints)
        {
            handshakeTasks.Add(PerformHandshakeAsync(endpoint, options, nodeOptions, localNode, discoveredPeers, cancellationToken));
        }

        await Task.WhenAll(handshakeTasks).ConfigureAwait(false);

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

    private static HashSet<DnsDiscoveryTarget> GetEffectiveTargets(DnsDiscoveryOptions options)
    {
        var effectiveTargets = new HashSet<DnsDiscoveryTarget>();

        if (options.Targets is not null)
        {
            foreach (var target in options.Targets)
            {
                if (!string.IsNullOrWhiteSpace(target.Hostname))
                {
                    effectiveTargets.Add(target);
                }
            }
        }

        if (!string.IsNullOrWhiteSpace(options.Hostname))
        {
            var legacyTarget = DnsDiscoveryTarget.Parse(options.Hostname, options.TargetPort, options.UseSrvRecords);
            effectiveTargets.Add(legacyTarget);
        }

        return effectiveTargets;
    }

    private async Task<IReadOnlyList<IPEndPoint>> ResolveTargetEndpointsAsync(
        DnsDiscoveryTarget target,
        CancellationToken cancellationToken)
    {
        var endpoints = new List<IPEndPoint>();

        if (target.UseSrvRecords)
        {
            if (srvResolver is null)
            {
                logger.LogError(
                    "[{MeshId}] DNS Discovery is configured to use SRV records for {Hostname}, but no IDnsSrvResolver is registered in the DI container.",
                    meshId,
                    target.Hostname);
                return endpoints;
            }

            IEnumerable<SrvRecordTarget> srvTargets;
            try
            {
                srvTargets = await srvResolver.ResolveSrvAsync(target.Hostname, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "[{MeshId}] Failed to resolve DNS SRV records for {Hostname}.", meshId, target.Hostname);
                return endpoints;
            }

            if (srvTargets is not null)
            {
                foreach (var srvTarget in srvTargets)
                {
                    if (string.IsNullOrWhiteSpace(srvTarget.Hostname) || srvTarget.Port < 1 || srvTarget.Port > 65535)
                    {
                        continue;
                    }

                    var resolvedAddresses = await ResolveHostAddressesAsync(srvTarget.Hostname, isSrvTarget: true, cancellationToken).ConfigureAwait(false);
                    foreach (var ip in resolvedAddresses)
                    {
                        endpoints.Add(new IPEndPoint(ip, srvTarget.Port));
                    }
                }
            }

            return endpoints;
        }

        if (target.Port < 1 || target.Port > 65535)
        {
            logger.LogWarning(
                "[{MeshId}] Skipping DNS target {Hostname} because port {Port} is out of range.",
                meshId,
                target.Hostname,
                target.Port);
            return endpoints;
        }

        var addresses = await ResolveHostAddressesAsync(target.Hostname, isSrvTarget: false, cancellationToken).ConfigureAwait(false);
        foreach (var ip in addresses)
        {
            endpoints.Add(new IPEndPoint(ip, target.Port));
        }

        return endpoints;
    }

    private async Task<IPAddress[]> ResolveHostAddressesAsync(
        string hostname,
        bool isSrvTarget,
        CancellationToken cancellationToken)
    {
        if (IPAddress.TryParse(hostname, out var literalAddress))
        {
            return [literalAddress];
        }

        try
        {
            return await Dns.GetHostAddressesAsync(hostname, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            if (isSrvTarget)
            {
                logger.LogWarning(ex, "[{MeshId}] Failed to resolve IP for SRV target {TargetHostname}.", meshId, hostname);
            }
            else
            {
                logger.LogWarning(ex, "[{MeshId}] Failed to resolve DNS hostname {Hostname}.", meshId, hostname);
            }

            return [];
        }
    }

    private async Task PerformHandshakeAsync(
        IPEndPoint endpoint,
        DnsDiscoveryOptions options,
        P2pNodeOptions nodeOptions,
        PeerNode localNode,
        HashSet<PeerNode> discoveredPeers,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(nodeOptions);
        ArgumentNullException.ThrowIfNull(discoveredPeers);

        try
        {
            using var timeoutCancellationSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCancellationSource.CancelAfter(options.HandshakeTimeout);

            var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(timeoutCancellationSource.Token).ConfigureAwait(false);
            var localPayload = new PeerHandshakePayload
            {
                Node = localNode,
                HandshakeData = localHandshakeData.ToArray()
            };

            var remotePayload = await handshaker.HandshakeAsync(localPayload, endpoint, timeoutCancellationSource.Token).ConfigureAwait(false);

            if (remotePayload.HasValue && remotePayload.Value.Node.Id.Value != nodeOptions.LocalPeerId && remotePayload.Value.Node.Id.Value != Guid.Empty)
            {
                var isAuthenticated = await authenticator.AuthenticateAsync(remotePayload.Value.Node, remotePayload.Value.HandshakeData, timeoutCancellationSource.Token).ConfigureAwait(false);

                if (isAuthenticated)
                {
                    await failureDetector.RecordHeartbeatAsync(remotePayload.Value.Node.Id, timeoutCancellationSource.Token).ConfigureAwait(false);
                    lock (discoveredPeers)
                    {
                        discoveredPeers.Add(remotePayload.Value.Node);
                    }
                }
                else
                {
                    logger.LogDebug("[{MeshId}] DNS handshaked peer {PeerId} failed authentication.", meshId, remotePayload.Value.Node.Id.Value);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Active handshake failed for endpoint {Endpoint}.", meshId, endpoint);
        }
    }
}