namespace Ama.Enterprise.P2p.AspNetCore.Services;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// Default <see cref="IHttpInboundDispatcher"/> implementation that decodes inbound HTTP payloads and routes them to the registered mesh listener.
/// </summary>
public sealed class HttpInboundDispatcher : IHttpInboundDispatcher, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly ILogger<HttpInboundDispatcher> logger;
    
    private readonly ConcurrentDictionary<string, Func<IMeshMessage, Task>> listeners = new(StringComparer.Ordinal);

    private readonly Meter meter;
    private readonly Counter<long> messagesReceivedCounter;
    private readonly Histogram<long> payloadBytesHistogram;

    /// <summary>
    /// Initializes a new instance of the <see cref="HttpInboundDispatcher"/> class.
    /// </summary>
    /// <param name="serviceProvider">The service provider used to resolve keyed wire encoders per mesh.</param>
    /// <param name="logger">The logger used to record inbound dispatch activity and errors.</param>
    /// <param name="meterFactory">An optional meter factory used to create OpenTelemetry metrics.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="serviceProvider"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    public HttpInboundDispatcher(
        IServiceProvider serviceProvider,
        ILogger<HttpInboundDispatcher> logger,
        IMeterFactory? meterFactory = null)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.HttpInboundDispatcher") ?? new Meter("Ama.Enterprise.P2p.HttpInboundDispatcher");
        this.messagesReceivedCounter = this.meter.CreateCounter<long>(
            "p2p.transport.aspnetcore.messages_received",
            "messages",
            "Total messages received via ASP.NET Core transport");
        this.payloadBytesHistogram = this.meter.CreateHistogram<long>(
            "p2p.transport.aspnetcore.inbound_payload_bytes",
            "bytes",
            "Size of inbound ASP.NET Core payload in bytes");
    }

    /// <inheritdoc />
    public void RegisterListener(string meshId, Func<IMeshMessage, Task> onMessageReceived)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(onMessageReceived);

        listeners.AddOrUpdate(meshId, onMessageReceived, (_, _) => onMessageReceived);
        logger.LogInformation("[{MeshId}] HTTP inbound dispatcher registered listener.", meshId);
    }

    /// <inheritdoc />
    public void UnregisterListener(string meshId)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            return;
        }

        if (listeners.TryRemove(meshId, out _))
        {
            logger.LogInformation("[{MeshId}] HTTP inbound dispatcher unregistered listener.", meshId);
        }
    }

    /// <inheritdoc />
    public async Task<HttpPayloadProcessResult> ProcessPayloadAsync(string targetMeshId, string? protocolVersionHeader, Stream bodyStream, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(targetMeshId))
        {
            return HttpPayloadProcessResult.BadRequest;
        }

        try
        {
            if (!string.IsNullOrWhiteSpace(protocolVersionHeader) && !Constants.IsMajorVersionCompatible(protocolVersionHeader))
            {
                logger.LogWarning("[{MeshId}] Header protocol version {IncomingVersion} is not compatible with local version {LocalVersion}.", targetMeshId, protocolVersionHeader, Constants.ProtocolVersion);
                return HttpPayloadProcessResult.UnsupportedVersion;
            }

            using var memoryStream = new MemoryStream();
            await bodyStream.CopyToAsync(memoryStream, cancellationToken).ConfigureAwait(false);
            
            ReadOnlySpan<byte> payloadSpan = memoryStream.TryGetBuffer(out var bufferSegment)
                ? bufferSegment.AsSpan()
                : memoryStream.ToArray();

            var tags = new KeyValuePair<string, object?>[] { new("mesh_id", targetMeshId) };
            messagesReceivedCounter.Add(1, tags);
            payloadBytesHistogram.Record(payloadSpan.Length, tags);

            var wireEncoder = serviceProvider.GetKeyedService<IMeshWireEncoder>(targetMeshId);
            if (wireEncoder is null)
            {
                logger.LogError("[{MeshId}] No generic wire encoder tracking architecture actively registered natively.", targetMeshId);
                return HttpPayloadProcessResult.InternalServerError;
            }

            var validationStatus = InboundPayloadValidator.DecodeAndValidate(
                wireEncoder,
                payloadSpan,
                targetMeshId,
                out var message,
                logger,
                "HTTP");

            switch (validationStatus)
            {
                case InboundPayloadValidationStatus.NullOrCorruptPayload:
                    return HttpPayloadProcessResult.BadRequest;
                case InboundPayloadValidationStatus.IncompatibleProtocolVersion:
                    return HttpPayloadProcessResult.UnsupportedVersion;
                case InboundPayloadValidationStatus.ForeignMesh:
                    return HttpPayloadProcessResult.Forbidden;
            }

            if (message is not null && listeners.TryGetValue(targetMeshId, out var listener))
            {
                try
                {
                    await listener(message).ConfigureAwait(false);
                    return HttpPayloadProcessResult.Success;
                }
                catch (NotSupportedException ex)
                {
                    logger.LogWarning(ex, "[{MeshId}] Message rejected by inner payload handler natively: Protocol version not supported.", targetMeshId);
                    return HttpPayloadProcessResult.UnsupportedVersion;
                }
            }

            logger.LogWarning("[{MeshId}] No active listener registered to process the HTTP payload.", targetMeshId);
            return HttpPayloadProcessResult.ServiceUnavailable;
        }
        catch (NotSupportedException ex)
        {
            logger.LogWarning(ex, "[{MeshId}] HTTP message rejected: Protocol version not supported.", targetMeshId);
            return HttpPayloadProcessResult.UnsupportedVersion;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Error processing incoming HTTP request generically.", targetMeshId);
            return HttpPayloadProcessResult.InternalServerError;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
    }
}