namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Diagnostics.CodeAnalysis;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;

/// <summary>
/// Centralizes allocation-free inbound P2P wire decoding, protocol major version compatibility checks, and mesh isolation validation across transport listeners and host pipelines.
/// </summary>
public static class InboundPayloadValidator
{
    /// <summary>
    /// Validates an already-decoded <see cref="IMeshMessage"/> against the local protocol major version and expected mesh identifier.
    /// </summary>
    /// <param name="message">The decoded mesh message to validate, or <see langword="null"/> if decoding failed.</param>
    /// <param name="expectedMeshId">The mesh identifier bound to the receiving listener or queue.</param>
    /// <param name="logger">An optional logger used to record warnings when a payload is rejected.</param>
    /// <param name="transportName">An optional transport label (for example, <c>"TCP"</c>, <c>"UDP"</c>, or <c>"QUIC"</c>) included in warning logs.</param>
    /// <returns>An <see cref="InboundPayloadValidationStatus"/> describing whether the message is valid or why it was rejected.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="expectedMeshId"/> is <see langword="null"/>, empty, or whitespace.</exception>
    public static InboundPayloadValidationStatus Validate(
        IMeshMessage? message,
        string expectedMeshId,
        ILogger? logger = null,
        string? transportName = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedMeshId);

        if (message is null)
        {
            logger?.LogWarning(
                "[{MeshId}] Dropped unreadable or corrupt {Transport} payload.",
                expectedMeshId,
                ResolveTransportLabel(transportName));
            return InboundPayloadValidationStatus.NullOrCorruptPayload;
        }

        if (!Constants.IsMajorVersionCompatible(message.ProtocolVersion))
        {
            logger?.LogWarning(
                "[{MeshId}] Dropped {Transport} message {MessageId} with incompatible protocol version '{IncomingVersion}' (local '{LocalVersion}').",
                expectedMeshId,
                ResolveTransportLabel(transportName),
                message.MessageId,
                message.ProtocolVersion,
                Constants.ProtocolVersion);
            return InboundPayloadValidationStatus.IncompatibleProtocolVersion;
        }

        if (!string.Equals(message.MeshId, expectedMeshId, StringComparison.Ordinal))
        {
            logger?.LogWarning(
                "[{MeshId}] Dropped {Transport} message {MessageId} targeting foreign mesh '{ForeignMeshId}'.",
                expectedMeshId,
                ResolveTransportLabel(transportName),
                message.MessageId,
                message.MeshId);
            return InboundPayloadValidationStatus.ForeignMesh;
        }

        return InboundPayloadValidationStatus.Valid;
    }

    /// <summary>
    /// Determines whether an already-decoded <see cref="IMeshMessage"/> is non-null, major-version compatible, and addressed to <paramref name="expectedMeshId"/>.
    /// </summary>
    /// <param name="message">The decoded mesh message to validate.</param>
    /// <param name="expectedMeshId">The mesh identifier bound to the receiving listener or queue.</param>
    /// <param name="logger">An optional logger used to record warnings when a payload is rejected.</param>
    /// <param name="transportName">An optional transport label included in warning logs.</param>
    /// <returns><see langword="true"/> if the message passes all validation checks; otherwise, <see langword="false"/>.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="expectedMeshId"/> is <see langword="null"/>, empty, or whitespace.</exception>
    public static bool IsValid(
        [NotNullWhen(true)] IMeshMessage? message,
        string expectedMeshId,
        ILogger? logger = null,
        string? transportName = null)
    {
        return Validate(message, expectedMeshId, logger, transportName) == InboundPayloadValidationStatus.Valid;
    }

    /// <summary>
    /// Decodes a raw inbound wire span using <paramref name="wireEncoder"/> and validates protocol major version compatibility and target mesh isolation.
    /// </summary>
    /// <param name="wireEncoder">The wire encoder used to decrypt and deserialize the raw frame.</param>
    /// <param name="payload">The raw inbound wire payload bytes.</param>
    /// <param name="expectedMeshId">The mesh identifier bound to the receiving listener.</param>
    /// <param name="message">When this method returns <see cref="InboundPayloadValidationStatus.Valid"/>, contains the decoded message; otherwise, <see langword="null"/>.</param>
    /// <param name="logger">An optional logger used to record warnings when a payload is rejected.</param>
    /// <param name="transportName">An optional transport label included in warning logs.</param>
    /// <returns>An <see cref="InboundPayloadValidationStatus"/> describing whether decoding and validation succeeded.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="wireEncoder"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">Thrown when <paramref name="expectedMeshId"/> is <see langword="null"/>, empty, or whitespace.</exception>
    public static InboundPayloadValidationStatus DecodeAndValidate(
        IMeshWireEncoder wireEncoder,
        ReadOnlySpan<byte> payload,
        string expectedMeshId,
        out IMeshMessage? message,
        ILogger? logger = null,
        string? transportName = null)
    {
        ArgumentNullException.ThrowIfNull(wireEncoder);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedMeshId);

        if (payload.IsEmpty)
        {
            message = null;
            logger?.LogWarning(
                "[{MeshId}] Dropped empty {Transport} payload.",
                expectedMeshId,
                ResolveTransportLabel(transportName));
            return InboundPayloadValidationStatus.NullOrCorruptPayload;
        }

        var decoded = wireEncoder.Decode(payload);
        var status = Validate(decoded, expectedMeshId, logger, transportName);
        message = status == InboundPayloadValidationStatus.Valid ? decoded : null;
        return status;
    }

    /// <summary>
    /// Attempts to decode a raw inbound wire span and validate protocol major version compatibility and target mesh isolation.
    /// </summary>
    /// <param name="wireEncoder">The wire encoder used to decrypt and deserialize the raw frame.</param>
    /// <param name="payload">The raw inbound wire payload bytes.</param>
    /// <param name="expectedMeshId">The mesh identifier bound to the receiving listener.</param>
    /// <param name="message">When this method returns <see langword="true"/>, contains the validated <see cref="IMeshMessage"/>; otherwise, <see langword="null"/>.</param>
    /// <param name="logger">An optional logger used to record warnings when a payload is rejected.</param>
    /// <param name="transportName">An optional transport label included in warning logs.</param>
    /// <returns><see langword="true"/> if the payload decoded cleanly and passed all validation checks; otherwise, <see langword="false"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="wireEncoder"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">Thrown when <paramref name="expectedMeshId"/> is <see langword="null"/>, empty, or whitespace.</exception>
    public static bool TryDecodeAndValidate(
        IMeshWireEncoder wireEncoder,
        ReadOnlySpan<byte> payload,
        string expectedMeshId,
        [NotNullWhen(true)] out IMeshMessage? message,
        ILogger? logger = null,
        string? transportName = null)
    {
        return DecodeAndValidate(wireEncoder, payload, expectedMeshId, out message, logger, transportName) == InboundPayloadValidationStatus.Valid &&
               message is not null;
    }

    private static string ResolveTransportLabel(string? transportName)
    {
        return string.IsNullOrWhiteSpace(transportName) ? "P2P" : transportName;
    }
}