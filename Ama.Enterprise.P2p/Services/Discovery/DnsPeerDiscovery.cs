namespace Ama.Enterprise.P2p.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Implementation of <see cref="IPeerDiscovery"/> that resolves one or more DNS hostnames, URLs, or SRV records
/// and performs active handshakes against the resolved control-plane handshake addresses.
/// </summary>
public sealed class DnsPeerDiscovery : IPeerDiscovery, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<DnsDiscoveryOptions> discoveryOptionsMonitor;
    private readonly IPeerHandshakeCoordinator handshakeCoordinator;
    private readonly ILogger<DnsPeerDiscovery> logger;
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
    /// <param name="handshakeCoordinator">The coordinator used to execute Phase 2 handshakes.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="srvResolver">Optional DNS SRV resolver required when any target uses SRV records.</param>
    /// <param name="meterFactory">Optional meter factory for creating telemetry counters.</param>
    public DnsPeerDiscovery(
        string meshId,
        IOptionsMonitor<DnsDiscoveryOptions> discoveryOptionsMonitor,
        IPeerHandshakeCoordinator handshakeCoordinator,
        ILogger<DnsPeerDiscovery> logger,
        IDnsSrvResolver? srvResolver = null,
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
        var discoveredPeers = new HashSet<PeerNode>();
        var effectiveTargets = GetEffectiveTargets(options);

        if (effectiveTargets.Count == 0)
        {
            logger.LogWarning("[{MeshId}] DNS Peer Discovery has no hostnames or targets configured.", meshId);
            return discoveredPeers;
        }

        var resolutionTasks = new List<Task<IReadOnlyList<ResolvedDnsCandidate>>>(effectiveTargets.Count);
        foreach (var target in effectiveTargets)
        {
            resolutionTasks.Add(ResolveTargetCandidatesAsync(target, cancellationToken));
        }

        var resolvedBatches = await Task.WhenAll(resolutionTasks).ConfigureAwait(false);
        var uniqueAddresses = DeduplicateCandidates(resolvedBatches);

        if (uniqueAddresses.Count == 0)
        {
            return discoveredPeers;
        }

        var handshakeTasks = new List<Task>(uniqueAddresses.Count);
        foreach (var address in uniqueAddresses)
        {
            handshakeTasks.Add(PerformHandshakeAsync(address, options.HandshakeTimeout, discoveredPeers, cancellationToken));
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

    private static IReadOnlyList<HandshakeAddress> DeduplicateCandidates(IReadOnlyList<ResolvedDnsCandidate>[] batches)
    {
        var byEndPoint = new Dictionary<IPEndPoint, ResolvedDnsCandidate>();

        foreach (var batch in batches)
        {
            foreach (var candidate in batch)
            {
                if (byEndPoint.TryGetValue(candidate.ResolvedEndPoint, out var existing))
                {
                    if (!existing.PreservesHostname && candidate.PreservesHostname)
                    {
                        byEndPoint[candidate.ResolvedEndPoint] = candidate;
                    }
                }
                else
                {
                    byEndPoint[candidate.ResolvedEndPoint] = candidate;
                }
            }
        }

        var uniqueAddresses = new List<HandshakeAddress>(byEndPoint.Count);
        var seenAddresses = new HashSet<HandshakeAddress>();

        foreach (var candidate in byEndPoint.Values)
        {
            if (seenAddresses.Add(candidate.Address))
            {
                uniqueAddresses.Add(candidate.Address);
            }
        }

        return uniqueAddresses;
    }

    private async Task<IReadOnlyList<ResolvedDnsCandidate>> ResolveTargetCandidatesAsync(
        DnsDiscoveryTarget target,
        CancellationToken cancellationToken)
    {
        var candidates = new List<ResolvedDnsCandidate>();

        if (target.UseSrvRecords)
        {
            if (srvResolver is null)
            {
                logger.LogError(
                    "[{MeshId}] DNS Discovery is configured to use SRV records for {Hostname}, but no IDnsSrvResolver is registered in the DI container.",
                    meshId,
                    target.Hostname);
                return candidates;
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
                return candidates;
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
                    AppendCandidates(candidates, srvTarget.Hostname, srvTarget.Port, resolvedAddresses);
                }
            }

            return candidates;
        }

        if (target.Port < 1 || target.Port > 65535)
        {
            logger.LogWarning(
                "[{MeshId}] Skipping DNS target {Hostname} because port {Port} is out of range.",
                meshId,
                target.Hostname,
                target.Port);
            return candidates;
        }

        var addresses = await ResolveHostAddressesAsync(target.Hostname, isSrvTarget: false, cancellationToken).ConfigureAwait(false);
        AppendCandidates(candidates, target.Hostname, target.Port, addresses);

        return candidates;
    }

    private static void AppendCandidates(
        List<ResolvedDnsCandidate> candidates,
        string hostname,
        int port,
        IPAddress[] resolvedAddresses)
    {
        if (resolvedAddresses.Length == 0)
        {
            return;
        }

        var isIpLiteral = IPAddress.TryParse(hostname, out _);
        var isLocalhost = hostname.Equals("localhost", StringComparison.OrdinalIgnoreCase);

        if (resolvedAddresses.Length == 1 && !isIpLiteral && !isLocalhost)
        {
            var normalizedIp = NormalizeIpAddress(resolvedAddresses[0]);
            var address = HandshakeAddress.FromHostPort(hostname, port);
            candidates.Add(new ResolvedDnsCandidate(address, new IPEndPoint(normalizedIp, port), PreservesHostname: true));
            return;
        }

        foreach (var ip in resolvedAddresses)
        {
            var normalizedIp = NormalizeIpAddress(ip);
            var endPoint = new IPEndPoint(normalizedIp, port);
            candidates.Add(new ResolvedDnsCandidate(HandshakeAddress.FromEndPoint(endPoint), endPoint, PreservesHostname: false));
        }
    }

    private static IPAddress NormalizeIpAddress(IPAddress address)
    {
        return address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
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
        HandshakeAddress targetAddress,
        TimeSpan handshakeTimeout,
        HashSet<PeerNode> discoveredPeers,
        CancellationToken cancellationToken)
    {
        try
        {
            using var timeoutCancellationSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCancellationSource.CancelAfter(handshakeTimeout);

            var discoveredPeer = await handshakeCoordinator
                .HandshakeAsync(targetAddress, registerPeer: false, timeoutCancellationSource.Token)
                .ConfigureAwait(false);

            if (discoveredPeer.HasValue)
            {
                lock (discoveredPeers)
                {
                    discoveredPeers.Add(discoveredPeer.Value);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Active handshake failed for target {TargetAddress}.", meshId, targetAddress);
        }
    }

    private readonly record struct ResolvedDnsCandidate(
        HandshakeAddress Address,
        IPEndPoint ResolvedEndPoint,
        bool PreservesHostname) : IEquatable<ResolvedDnsCandidate>;
}