namespace Ama.Enterprise.P2p.Extensions;

using System;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;

/// <summary>
/// Extension methods for zero-allocation wire encoding into <see cref="PooledByteBufferWriter"/> buffers.
/// </summary>
public static class MeshWireEncoderExtensions
{
    /// <summary>
    /// Encodes the specified <see cref="IMeshMessage"/> directly into a <see cref="PooledByteBufferWriter"/>,
    /// transparently handling both <see cref="MeshWireEncoder"/> instances and mock or custom implementations.
    /// </summary>
    /// <param name="wireEncoder">The mesh wire encoder.</param>
    /// <param name="message">The mesh message to encode.</param>
    /// <param name="destination">The pooled buffer writer receiving the encoded wire bytes.</param>
    public static void EncodeToBuffer(
        this IMeshWireEncoder wireEncoder,
        IMeshMessage message,
        PooledByteBufferWriter destination)
    {
        ArgumentNullException.ThrowIfNull(wireEncoder);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(destination);

        if (wireEncoder is MeshWireEncoder meshWireEncoder)
        {
            meshWireEncoder.Encode(message, destination);
            return;
        }

        var writtenBefore = destination.WrittenCount;
        wireEncoder.Encode(message, destination);

        if (destination.WrittenCount == writtenBefore)
        {
            var fallback = wireEncoder.Encode(message);
            if (fallback is { Length: > 0 })
            {
                destination.Write(fallback);
            }
        }
    }
}