namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Transports;

/// <summary>
/// Composite transport router that delegates outbound messages to matching transports, tracks per-endpoint outbound activity timestamps,
/// and evicts departed peer endpoint state across active transports.
/// </summary>
public sealed class TransportRouter : ITransportRouter, IPeerTopologyObserver, IDisposable
{
    private static readonly ConcurrentDictionary<Type, KeyValuePair<string, object?>> EndpointTypeTags = new();

    private readonly string? boundMeshId;
    private readonly Func<IReadOnlyList<ITransport>> transportsFactory;
    private IReadOnlyList<ITransport>? resolvedTransports;

    private readonly ConcurrentDictionary<ITransport, byte> trackedTransports = new(ReferenceEqualityComparer.Instance);
    private readonly ConcurrentDictionary<PeerEndpoint, long> lastOutboundTimestamps = new();
    private readonly ConcurrentDictionary<MeshPeerKey, PeerEndpoint> peerEndpoints = new();

    private readonly Meter meter;
    private readonly Counter<long> messagesRoutedCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="TransportRouter"/> class.
    /// </summary>
    /// <param name="transports">The collection of available transports.</param>
    /// <param name="meterFactory">An optional meter factory used to create metrics.</param>
    /// <param name="meshId">An optional mesh identifier restricting topology notifications to a specific mesh.</param>
    public TransportRouter(IEnumerable<ITransport> transports, IMeterFactory? meterFactory = null, string? meshId = null)
    {
        ArgumentNullException.ThrowIfNull(transports);

        var materialized = transports as IReadOnlyList<ITransport> ?? transports.ToArray();
        this.boundMeshId = string.IsNullOrWhiteSpace(meshId) ? null : meshId;
        this.resolvedTransports = materialized;
        this.transportsFactory = () => materialized;

        foreach (var transport in materialized)
        {
            if (transport is not null)
            {
                this.trackedTransports.TryAdd(transport, 0);
            }
        }

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.TransportRouter") ?? new Meter("Ama.Enterprise.P2p.TransportRouter");
        this.messagesRoutedCounter = this.meter.CreateCounter<long>("p2p.router.messages_routed", "messages", "Total messages routed through the transport router");
    }

    internal TransportRouter(string meshId, Func<IReadOnlyList<ITransport>> transportsFactory, IMeterFactory? meterFactory = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(transportsFactory);

        this.boundMeshId = meshId;
        this.transportsFactory = transportsFactory;

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.TransportRouter") ?? new Meter("Ama.Enterprise.P2p.TransportRouter");
        this.messagesRoutedCounter = this.meter.CreateCounter<long>("p2p.router.messages_routed", "messages", "Total messages routed through the transport router");
    }

    /// <inheritdoc />
    public bool CanHandle(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        var transports = GetTransports();
        for (int i = 0; i < transports.Count; i++)
        {
            if (transports[i].CanHandle(endpoint))
            {
                return true;
            }
        }

        return false;
    }

    /// <inheritdoc />
    public async Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(message);

        var endpointTag = EndpointTypeTags.GetOrAdd(
            endpoint.GetType(),
            static type => new KeyValuePair<string, object?>("endpoint_type", type.Name));
        messagesRoutedCounter.Add(1, endpointTag);

        var transports = GetTransports();
        ITransport? matchingTransport = null;
        for (int i = 0; i < transports.Count; i++)
        {
            if (transports[i].CanHandle(endpoint))
            {
                matchingTransport = transports[i];
                break;
            }
        }

        if (matchingTransport is null)
        {
            throw new NotSupportedException($"No outbound transport found for endpoint type {endpoint.GetType().Name}.");
        }

        await matchingTransport.SendAsync(endpoint, message, cancellationToken).ConfigureAwait(false);

        if (message is GossipMessage { MessageType: GossipMessageType.Goodbye })
        {
            lastOutboundTimestamps.TryRemove(endpoint, out _);
        }
        else
        {
            lastOutboundTimestamps[endpoint] = Stopwatch.GetTimestamp();
        }
    }

    /// <summary>
    /// Attempts to retrieve the <see cref="Stopwatch"/> timestamp of the last outbound message successfully sent to <paramref name="endpoint"/>.
    /// </summary>
    /// <param name="endpoint">The remote peer endpoint.</param>
    /// <param name="timestamp">When this method returns, contains the last outbound <see cref="Stopwatch"/> timestamp if found.</param>
    /// <returns><see langword="true"/> if an outbound timestamp exists for the endpoint; otherwise, <see langword="false"/>.</returns>
    public bool TryGetLastOutboundTimestamp(PeerEndpoint endpoint, out long timestamp)
    {
        if (endpoint is null)
        {
            timestamp = 0;
            return false;
        }

        return lastOutboundTimestamps.TryGetValue(endpoint, out timestamp);
    }

    /// <summary>
    /// Asynchronously evicts outbound activity state and underlying transport connection/lock resources for the specified departed endpoint.
    /// </summary>
    /// <param name="endpoint">The departed peer endpoint.</param>
    /// <returns><see langword="true"/> if any state was evicted; otherwise, <see langword="false"/>.</returns>
    public async ValueTask<bool> EvictEndpointAsync(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        var removed = lastOutboundTimestamps.TryRemove(endpoint, out _);
        foreach (var transport in trackedTransports.Keys)
        {
            if (transport is TcpTransport tcpTransport)
            {
                removed |= tcpTransport.EvictEndpoint(endpoint);
            }
            else if (transport is QuicTransport quicTransport)
            {
                removed |= await quicTransport.EvictEndpointAsync(endpoint).ConfigureAwait(false);
            }
        }

        return removed;
    }

    /// <summary>
    /// Evicts outbound activity state and initiates non-blocking transport resource eviction for the specified departed endpoint.
    /// </summary>
    /// <param name="endpoint">The departed peer endpoint.</param>
    /// <returns><see langword="true"/> if any state was evicted; otherwise, <see langword="false"/>.</returns>
    public bool EvictEndpoint(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        var removed = lastOutboundTimestamps.TryRemove(endpoint, out _);
        foreach (var transport in trackedTransports.Keys)
        {
            if (transport is TcpTransport tcpTransport)
            {
                removed |= tcpTransport.EvictEndpoint(endpoint);
            }
            else if (transport is QuicTransport quicTransport)
            {
                removed |= quicTransport.EvictEndpoint(endpoint);
            }
        }

        return removed;
    }

    /// <inheritdoc />
    public async Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if ((boundMeshId is not null && !string.Equals(boundMeshId, meshId, StringComparison.Ordinal)) ||
            node.Id.Value == Guid.Empty)
        {
            return;
        }

        var key = new MeshPeerKey(meshId, node.Id);
        PeerEndpoint? previousEndpoint = null;

        if (node.Endpoint is not null)
        {
            if (peerEndpoints.TryGetValue(key, out var existingEndpoint) && !Equals(existingEndpoint, node.Endpoint))
            {
                previousEndpoint = existingEndpoint;
            }

            peerEndpoints[key] = node.Endpoint;
        }
        else if (peerEndpoints.TryRemove(key, out var removedEndpoint))
        {
            previousEndpoint = removedEndpoint;
        }

        if (previousEndpoint is not null && !IsEndpointReferencedByAnyPeer(previousEndpoint))
        {
            await EvictEndpointAsync(previousEndpoint).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if ((boundMeshId is not null && !string.Equals(boundMeshId, meshId, StringComparison.Ordinal)) ||
            peerId.Value == Guid.Empty)
        {
            return;
        }

        var key = new MeshPeerKey(meshId, peerId);
        if (peerEndpoints.TryRemove(key, out var departedEndpoint) && !IsEndpointReferencedByAnyPeer(departedEndpoint))
        {
            await EvictEndpointAsync(departedEndpoint).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (newStatus == PeerStatus.Dead)
        {
            return OnPeerDepartedAsync(meshId, peerId, cancellationToken);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        lastOutboundTimestamps.Clear();
        peerEndpoints.Clear();
        trackedTransports.Clear();
        meter.Dispose();
    }

    internal void TrackActiveTransport(ITransport transport)
    {
        ArgumentNullException.ThrowIfNull(transport);
        trackedTransports.TryAdd(transport, 0);
    }

    private IReadOnlyList<ITransport> GetTransports()
    {
        var existing = Volatile.Read(ref resolvedTransports);
        if (existing is not null)
        {
            return existing;
        }

        var created = transportsFactory();
        foreach (var transport in created)
        {
            if (transport is not null)
            {
                trackedTransports.TryAdd(transport, 0);
            }
        }

        return Interlocked.CompareExchange(ref resolvedTransports, created, null) ?? created;
    }

    private bool IsEndpointReferencedByAnyPeer(PeerEndpoint target)
    {
        foreach (var mapped in peerEndpoints.Values)
        {
            if (Equals(mapped, target))
            {
                return true;
            }
        }

        return false;
    }

    private readonly record struct MeshPeerKey(string MeshId, PeerId PeerId);
}