namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;

/// <summary>
/// A lightweight <see cref="IBufferWriter{T}"/> backed by <see cref="ArrayPool{T}.Shared"/> for zero-allocation wire framing.
/// </summary>
public sealed class PooledByteBufferWriter : IBufferWriter<byte>, IDisposable
{
    private readonly int initialCapacity;
    private readonly bool clearOnDispose;
    private byte[]? buffer;
    private int writtenCount;
    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="PooledByteBufferWriter"/> class.
    /// </summary>
    /// <param name="initialCapacity">The minimum initial array size rented on first write.</param>
    /// <param name="clearOnDispose">Whether written bytes should be cryptographically zeroed before returning buffers to the shared pool.</param>
    public PooledByteBufferWriter(int initialCapacity = 256, bool clearOnDispose = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);

        this.initialCapacity = initialCapacity;
        this.clearOnDispose = clearOnDispose;
    }

    /// <summary>
    /// Gets the number of bytes written to the buffer so far.
    /// </summary>
    public int WrittenCount
    {
        get
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            return writtenCount;
        }
    }

    /// <summary>
    /// Gets a read-only memory slice over the bytes written so far.
    /// </summary>
    public ReadOnlyMemory<byte> WrittenMemory
    {
        get
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            return buffer is null ? ReadOnlyMemory<byte>.Empty : buffer.AsMemory(0, writtenCount);
        }
    }

    /// <summary>
    /// Gets a read-only span over the bytes written so far.
    /// </summary>
    public ReadOnlySpan<byte> WrittenSpan
    {
        get
        {
            ObjectDisposedException.ThrowIf(isDisposed, this);
            return buffer is null ? ReadOnlySpan<byte>.Empty : buffer.AsSpan(0, writtenCount);
        }
    }

    /// <inheritdoc />
    public void Advance(int count)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(count);

        if (count == 0)
        {
            return;
        }

        if (buffer is null || writtenCount > buffer.Length - count)
        {
            throw new InvalidOperationException("Cannot advance past the end of the rented buffer.");
        }

        writtenCount += count;
    }

    /// <inheritdoc />
    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(sizeHint);

        EnsureCapacity(sizeHint);
        return buffer!.AsMemory(writtenCount);
    }

    /// <inheritdoc />
    public Span<byte> GetSpan(int sizeHint = 0)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(sizeHint);

        EnsureCapacity(sizeHint);
        return buffer!.AsSpan(writtenCount);
    }

    /// <summary>
    /// Copies the specified byte span into the buffer and advances the write cursor.
    /// </summary>
    /// <param name="source">The bytes to append.</param>
    public void Write(ReadOnlySpan<byte> source)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        if (source.IsEmpty)
        {
            return;
        }

        var destination = GetSpan(source.Length);
        source.CopyTo(destination);
        writtenCount += source.Length;
    }

    /// <summary>
    /// Writes a 32-bit little-endian integer into an already-advanced header region at the specified offset.
    /// </summary>
    /// <param name="offset">The zero-based byte offset within the written region.</param>
    /// <param name="value">The 32-bit integer value to write in little-endian byte order.</param>
    public void WriteInt32LittleEndianAt(int offset, int value)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        if (offset < 0 || buffer is null || offset > writtenCount - sizeof(int))
        {
            throw new ArgumentOutOfRangeException(nameof(offset), "Offset must refer to a reserved 4-byte region within the written buffer.");
        }

        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(offset, sizeof(int)), value);
    }

    /// <summary>
    /// Copies the written bytes into a newly allocated exact-sized byte array.
    /// </summary>
    /// <returns>A new byte array containing the written bytes.</returns>
    public byte[] ToArray()
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        if (writtenCount == 0 || buffer is null)
        {
            return Array.Empty<byte>();
        }

        var copy = GC.AllocateUninitializedArray<byte>(writtenCount);
        buffer.AsSpan(0, writtenCount).CopyTo(copy);
        return copy;
    }

    /// <summary>
    /// Rewinds the write cursor back to an earlier checkpoint within the current written range.
    /// </summary>
    /// <param name="checkpoint">The earlier written byte count to restore.</param>
    internal void RewindTo(int checkpoint)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        if (checkpoint < 0 || checkpoint > writtenCount)
        {
            throw new ArgumentOutOfRangeException(nameof(checkpoint));
        }

        if (clearOnDispose && buffer is not null && checkpoint < writtenCount)
        {
            CryptographicOperations.ZeroMemory(buffer.AsSpan(checkpoint, writtenCount - checkpoint));
        }

        writtenCount = checkpoint;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (isDisposed)
        {
            return;
        }

        isDisposed = true;
        var toReturn = buffer;
        var count = writtenCount;
        buffer = null;
        writtenCount = 0;

        if (toReturn is not null)
        {
            if (clearOnDispose && count > 0)
            {
                CryptographicOperations.ZeroMemory(toReturn.AsSpan(0, count));
            }

            ArrayPool<byte>.Shared.Return(toReturn);
        }
    }

    private void EnsureCapacity(int sizeHint)
    {
        var required = sizeHint == 0 ? 1 : sizeHint;

        if (buffer is null)
        {
            buffer = ArrayPool<byte>.Shared.Rent(Math.Max(initialCapacity, required));
            return;
        }

        var available = buffer.Length - writtenCount;
        if (available >= required)
        {
            return;
        }

        var needed = (long)writtenCount + required;
        if (needed > Array.MaxLength)
        {
            throw new OutOfMemoryException("Requested wire buffer exceeds maximum array length.");
        }

        var doubled = (long)buffer.Length * 2;
        var targetLength = (int)Math.Min(Math.Max(doubled, needed), Array.MaxLength);

        var nextBuffer = ArrayPool<byte>.Shared.Rent(targetLength);
        buffer.AsSpan(0, writtenCount).CopyTo(nextBuffer);

        if (clearOnDispose && writtenCount > 0)
        {
            CryptographicOperations.ZeroMemory(buffer.AsSpan(0, writtenCount));
        }

        ArrayPool<byte>.Shared.Return(buffer);
        buffer = nextBuffer;
    }
}