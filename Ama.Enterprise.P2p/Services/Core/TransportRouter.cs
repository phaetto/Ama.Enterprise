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

/// <summary>
/// Composite transport router that delegates outbound messages to matching transports and tracks per-endpoint outbound activity timestamps.
/// </summary>
public sealed class TransportRouter : ITransportRouter, IDisposable
{
    private readonly IEnumerable<ITransport> transports;
    private readonly ConcurrentDictionary<PeerEndpoint, long> lastOutboundTimestamps = new();

    private readonly Meter meter;
    private readonly Counter<long> messagesRoutedCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="TransportRouter"/> class.
    /// </summary>
    /// <param name="transports">The collection of available transports.</param>
    /// <param name="meterFactory">An optional meter factory used to create metrics.</param>
    public TransportRouter(IEnumerable<ITransport> transports, IMeterFactory? meterFactory = null)
    {
        this.transports = transports ?? throw new ArgumentNullException(nameof(transports));

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.TransportRouter") ?? new Meter("Ama.Enterprise.P2p.TransportRouter");
        this.messagesRoutedCounter = this.meter.CreateCounter<long>("p2p.router.messages_routed", "messages", "Total messages routed through the transport router");
    }

    /// <inheritdoc />
    public bool CanHandle(PeerEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return transports.Any(t => t.CanHandle(endpoint));
    }

    /// <inheritdoc />
    public async Task SendAsync(PeerEndpoint endpoint, IMeshMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(message);

        messagesRoutedCounter.Add(1, new KeyValuePair<string, object?>("endpoint_type", endpoint.GetType().Name));

        var transport = transports.FirstOrDefault(t => t.CanHandle(endpoint));
        if (transport is null)
        {
            throw new NotSupportedException($"No outbound transport found for endpoint type {endpoint.GetType().Name}.");
        }

        await transport.SendAsync(endpoint, message, cancellationToken).ConfigureAwait(false);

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

    /// <inheritdoc />
    public void Dispose()
    {
        lastOutboundTimestamps.Clear();
        meter.Dispose();
    }
}