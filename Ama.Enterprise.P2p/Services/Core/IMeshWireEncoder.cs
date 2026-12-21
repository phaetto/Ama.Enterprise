namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Buffers;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Encodes and decodes P2P mesh messages with optional application-level AES-GCM encryption.
/// </summary>
/// <remarks>
/// SECURITY EXPECTATIONS AND LIMITATIONS:
/// This encoder acts strictly as a "Defense in Depth" application-level encryption layer.
/// It is NOT a replacement for a secure transport protocol.
/// 
/// - Static Keys: It uses a single shared symmetric key (AES-GCM) across the mesh.
/// - No Perfect Forward Secrecy (PFS): Compromise of the static key allows decryption of historical payloads.
/// - No Replay Protection: It does not track cryptographic sequence numbers to drop replayed packets.
/// 
/// Enterprise Usage:
/// For enterprise security, pair this encoder with a secure transport layer such as HTTPS/mTLS or QUIC.
/// </remarks>
/// <example>
/// <code>
/// using var bufferWriter = new PooledByteBufferWriter();
/// wireEncoder.Encode(message, bufferWriter);
/// IMeshMessage? decoded = wireEncoder.Decode(bufferWriter.WrittenSpan);
/// </code>
/// </example>
public interface IMeshWireEncoder
{
    /// <summary>
    /// Encodes a P2P mesh message into a newly allocated wire-ready byte array.
    /// </summary>
    /// <param name="message">The target message to encode.</param>
    /// <returns>The encoded wire-ready byte payload.</returns>
    byte[] Encode(IMeshMessage message);

    /// <summary>
    /// Encodes a P2P mesh message directly into the target <see cref="IBufferWriter{T}"/> to avoid intermediate byte array allocations.
    /// </summary>
    /// <param name="message">The target message to encode.</param>
    /// <param name="destination">The buffer writer receiving the wire-framed payload.</param>
    void Encode(IMeshMessage message, IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(destination);

        var encoded = Encode(message);
        if (encoded.Length == 0)
        {
            return;
        }

        var span = destination.GetSpan(encoded.Length);
        encoded.CopyTo(span);
        destination.Advance(encoded.Length);
    }

    /// <summary>
    /// Decodes a wire byte span into a mesh message, performing decryption when configured.
    /// </summary>
    /// <param name="payload">The wire byte span to decode.</param>
    /// <returns>The parsed mesh message, or <see langword="null"/> if the payload is empty or rejected.</returns>
    IMeshMessage? Decode(ReadOnlySpan<byte> payload);
}