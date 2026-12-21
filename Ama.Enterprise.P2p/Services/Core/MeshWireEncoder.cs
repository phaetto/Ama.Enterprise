namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Implements the wire encoding pipeline bridging serialization to optional cached AES-GCM encryption with pooled cipher handles.
/// </summary>
/// <remarks>
/// SECURITY EXPECTATIONS AND LIMITATIONS:
/// This encoder is designed strictly as a "Defense in Depth" application-level encryption layer.
/// It is NOT a replacement for a comprehensive secure transport protocol.
/// 
/// - Static Keys: It utilizes a single, static shared symmetric key (AES-GCM) across the entire mesh.
/// - No Perfect Forward Secrecy (PFS): Because the key is static, compromise of the key allows historical payload decryption.
/// - No Replay Protection: It lacks cryptographic nonces or monotonic sequence numbers required to drop duplicated packets.
/// 
/// Enterprise Usage:
/// For enterprise-grade security, this encoder MUST be tunneled over a secure transport layer such as HTTPS/mTLS or QUIC.
/// When combined with mTLS, the transport layer handles Replay Protection, Perfect Forward Secrecy, and Identity Binding automatically.
/// This custom wire encoder then serves as an additional zero-trust boundary, ensuring that payloads remain encrypted 
/// against infrastructure-level packet inspection or intermediate multi-hop routing intercepts.
/// </remarks>
public sealed class MeshWireEncoder : IMeshWireEncoder, IDisposable
{
    private const byte UnencryptedPrefix = 0x00;
    private const byte EncryptedPrefix = 0x01;
    private const int KeySize = 32;
    private const int NonceSize = 12;
    private const int TagSize = 16;
    private const int EncryptedHeaderLength = 1 + NonceSize + TagSize;

    private static readonly int MaxPooledCiphersPerKey = Math.Clamp(Environment.ProcessorCount * 2, 8, 64);

    [ThreadStatic]
    private static BufferWriterStream? threadLocalStream;

    private readonly string meshId;
    private readonly IOptionsMonitor<WireEncoderOptions> optionsMonitor;
    private readonly ICrdtSerializer serializer;
    private readonly ILogger<MeshWireEncoder> logger;
    private readonly IDisposable? optionsChangeRegistration;
    private readonly Lock keyPoolLock = new();

    private AesGcmKeyPool? cachedKeyPool;
    private long keyCacheBuildCount;
    private int disposedState;

    public MeshWireEncoder(
        string meshId,
        IOptionsMonitor<WireEncoderOptions> optionsMonitor,
        ICrdtSerializer serializer,
        ILogger<MeshWireEncoder> logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(logger);

        this.meshId = meshId;
        this.optionsMonitor = optionsMonitor;
        this.serializer = serializer;
        this.logger = logger;
        this.optionsChangeRegistration = optionsMonitor.OnChange(OnOptionsChanged);
    }

    /// <summary>
    /// Gets a value indicating whether a decoded 256-bit encryption key is currently active in the cache.
    /// </summary>
    public bool HasCachedEncryptionKey => Volatile.Read(ref cachedKeyPool) is { IsRetired: false };

    /// <summary>
    /// Gets the number of idle <see cref="AesGcm"/> instances currently pooled for the active encryption key.
    /// </summary>
    public int PooledCipherCount => Volatile.Read(ref cachedKeyPool)?.IdleCipherCount ?? 0;

    /// <summary>
    /// Gets the total number of times the decoded symmetric key cache has been populated or rebuilt.
    /// </summary>
    public long KeyCacheBuildCount => Interlocked.Read(ref keyCacheBuildCount);

    /// <inheritdoc />
    public byte[] Encode(IMeshMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedState) != 0, this);

        var options = optionsMonitor.Get(meshId);

        if (!options.IsEncryptionEnabled)
        {
            using var frameWriter = new PooledByteBufferWriter(initialCapacity: 256, clearOnDispose: false);
            frameWriter.GetSpan(1)[0] = UnencryptedPrefix;
            frameWriter.Advance(1);
            WritePlaintext(message, frameWriter);
            return frameWriter.ToArray();
        }

        if (string.IsNullOrWhiteSpace(options.EncryptionKeyBase64))
        {
            throw new InvalidOperationException($"Encryption is enabled for mesh {meshId} but no EncryptionKeyBase64 is configured.");
        }

        if (!TryAcquireCipherLease(options.EncryptionKeyBase64, out var cipherLease))
        {
            throw new InvalidOperationException($"Encryption key for mesh {meshId} must be a valid 256-bit (32 bytes) Base64 string.");
        }

        using (cipherLease)
        {
            using var plaintextWriter = new PooledByteBufferWriter(initialCapacity: 256, clearOnDispose: true);
            WritePlaintext(message, plaintextWriter);
            var plaintextSpan = plaintextWriter.WrittenSpan;

            var resultBytes = GC.AllocateUninitializedArray<byte>(EncryptedHeaderLength + plaintextSpan.Length);
            WriteEncryptedFrame(cipherLease.Aes, plaintextSpan, resultBytes);
            return resultBytes;
        }
    }

    /// <inheritdoc />
    public void Encode(IMeshMessage message, IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(destination);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedState) != 0, this);

        var options = optionsMonitor.Get(meshId);

        if (!options.IsEncryptionEnabled)
        {
            var prefixSpan = destination.GetSpan(1);
            prefixSpan[0] = UnencryptedPrefix;
            destination.Advance(1);

            WritePlaintext(message, destination);
            return;
        }

        if (string.IsNullOrWhiteSpace(options.EncryptionKeyBase64))
        {
            throw new InvalidOperationException($"Encryption is enabled for mesh {meshId} but no EncryptionKeyBase64 is configured.");
        }

        if (!TryAcquireCipherLease(options.EncryptionKeyBase64, out var cipherLease))
        {
            throw new InvalidOperationException($"Encryption key for mesh {meshId} must be a valid 256-bit (32 bytes) Base64 string.");
        }

        using (cipherLease)
        {
            using var plaintextWriter = new PooledByteBufferWriter(initialCapacity: 256, clearOnDispose: true);
            WritePlaintext(message, plaintextWriter);
            var plaintextSpan = plaintextWriter.WrittenSpan;

            var totalLength = EncryptedHeaderLength + plaintextSpan.Length;
            var outputSpan = destination.GetSpan(totalLength).Slice(0, totalLength);
            WriteEncryptedFrame(cipherLease.Aes, plaintextSpan, outputSpan);
            destination.Advance(totalLength);
        }
    }

    /// <inheritdoc />
    public IMeshMessage? Decode(ReadOnlySpan<byte> payload)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposedState) != 0, this);

        if (payload.IsEmpty)
        {
            return null;
        }

        var options = optionsMonitor.Get(meshId);

        if (payload[0] == UnencryptedPrefix)
        {
            if (options.IsEncryptionEnabled)
            {
                logger.LogWarning("[{MeshId}] Received unencrypted payload but encryption is mandated by configuration. Payload rejected.", meshId);
                return null;
            }

            return serializer.DeserializeFromBytes<IMeshMessage>(payload.Slice(1));
        }

        if (payload[0] == EncryptedPrefix)
        {
            if (!options.IsEncryptionEnabled)
            {
                logger.LogWarning("[{MeshId}] Received encrypted payload while encryption is disabled locally. Payload rejected.", meshId);
                return null;
            }

            if (payload.Length < EncryptedHeaderLength)
            {
                logger.LogWarning("[{MeshId}] Received encrypted payload shorter than the minimum header length.", meshId);
                return null;
            }

            if (string.IsNullOrWhiteSpace(options.EncryptionKeyBase64))
            {
                logger.LogError("[{MeshId}] Received encrypted payload while no EncryptionKeyBase64 is configured.", meshId);
                return null;
            }

            if (!TryAcquireCipherLease(options.EncryptionKeyBase64, out var cipherLease))
            {
                logger.LogError("[{MeshId}] Configured encryption key is not a valid 256-bit Base64 string.", meshId);
                return null;
            }

            using (cipherLease)
            {
                var nonce = payload.Slice(1, NonceSize);
                var tag = payload.Slice(1 + NonceSize, TagSize);
                var ciphertext = payload.Slice(EncryptedHeaderLength);

                var rentedPlaintext = ArrayPool<byte>.Shared.Rent(ciphertext.Length);
                try
                {
                    var plaintextSpan = rentedPlaintext.AsSpan(0, ciphertext.Length);
                    try
                    {
                        cipherLease.Aes.Decrypt(nonce, ciphertext, tag, plaintextSpan);
                    }
                    catch (CryptographicException ex)
                    {
                        logger.LogWarning(ex, "[{MeshId}] Failed to decrypt incoming payload due to authentication tag mismatch or corrupt ciphertext.", meshId);
                        return null;
                    }

                    return serializer.DeserializeFromBytes<IMeshMessage>(plaintextSpan);
                }
                finally
                {
                    CryptographicOperations.ZeroMemory(rentedPlaintext.AsSpan(0, ciphertext.Length));
                    ArrayPool<byte>.Shared.Return(rentedPlaintext);
                }
            }
        }

        logger.LogWarning("[{MeshId}] Received payload with an unknown prefix byte. Payload rejected to prevent downgrade attacks.", meshId);
        return null;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposedState, 1) != 0)
        {
            return;
        }

        optionsChangeRegistration?.Dispose();

        AesGcmKeyPool? poolToRetire;
        lock (keyPoolLock)
        {
            poolToRetire = cachedKeyPool;
            Volatile.Write(ref cachedKeyPool, null);
        }

        poolToRetire?.Retire();
    }

    private static void WriteEncryptedFrame(AesGcm aes, ReadOnlySpan<byte> plaintext, Span<byte> destination)
    {
        destination[0] = EncryptedPrefix;

        var nonce = destination.Slice(1, NonceSize);
        var tag = destination.Slice(1 + NonceSize, TagSize);
        var ciphertext = destination.Slice(EncryptedHeaderLength, plaintext.Length);

        RandomNumberGenerator.Fill(nonce);
        aes.Encrypt(nonce, plaintext, ciphertext, tag);
    }

    private void WritePlaintext(IMeshMessage message, IBufferWriter<byte> destination)
    {
        var pooledDestination = destination as PooledByteBufferWriter;
        var checkpoint = pooledDestination?.WrittenCount ?? 0;

        var stream = RentBufferWriterStream(destination);
        Task? serializeTask = null;
        try
        {
            serializeTask = serializer.SerializeAsync(stream, message, CancellationToken.None);
            if (serializeTask is not null && serializeTask.IsCompleted)
            {
                serializeTask.GetAwaiter().GetResult();

                if (stream.BytesWritten > 0)
                {
                    return;
                }
            }
        }
        finally
        {
            var completedSynchronously = serializeTask is null || serializeTask.IsCompleted;
            ReturnBufferWriterStream(stream, canReuseInstance: completedSynchronously);

            if (!completedSynchronously && pooledDestination is not null)
            {
                pooledDestination.RewindTo(checkpoint);
            }
        }

        var fallbackBytes = serializer.SerializeToBytes(message);
        if (fallbackBytes is { Length: > 0 })
        {
            var span = destination.GetSpan(fallbackBytes.Length);
            fallbackBytes.CopyTo(span);
            destination.Advance(fallbackBytes.Length);
        }
    }

    private static BufferWriterStream RentBufferWriterStream(IBufferWriter<byte> destination)
    {
        var stream = threadLocalStream;
        if (stream is not null)
        {
            threadLocalStream = null;
        }
        else
        {
            stream = new BufferWriterStream();
        }

        stream.Attach(destination);
        return stream;
    }

    private static void ReturnBufferWriterStream(BufferWriterStream stream, bool canReuseInstance)
    {
        stream.Detach();
        if (canReuseInstance)
        {
            threadLocalStream = stream;
        }
    }

    private void OnOptionsChanged(WireEncoderOptions options, string? name)
    {
        if (!string.IsNullOrEmpty(name) && !string.Equals(name, meshId, StringComparison.Ordinal))
        {
            return;
        }

        if (Volatile.Read(ref disposedState) != 0)
        {
            return;
        }

        AesGcmKeyPool? poolToRetire = null;
        lock (keyPoolLock)
        {
            if (cachedKeyPool is not null)
            {
                var shouldInvalidate = options is null ||
                                       !options.IsEncryptionEnabled ||
                                       string.IsNullOrWhiteSpace(options.EncryptionKeyBase64) ||
                                       !string.Equals(cachedKeyPool.KeyBase64, options.EncryptionKeyBase64, StringComparison.Ordinal);
                if (shouldInvalidate)
                {
                    poolToRetire = cachedKeyPool;
                    Volatile.Write(ref cachedKeyPool, null);
                }
            }
        }

        poolToRetire?.Retire();
    }

    private bool TryAcquireCipherLease(string keyBase64, out AesGcmLease lease)
    {
        var existingPool = Volatile.Read(ref cachedKeyPool);
        if (existingPool is not null &&
            string.Equals(existingPool.KeyBase64, keyBase64, StringComparison.Ordinal) &&
            existingPool.TryAcquireLease(out lease))
        {
            return true;
        }

        return TryBuildAndAcquireCipherLeaseSlow(keyBase64, out lease);
    }

    private bool TryBuildAndAcquireCipherLeaseSlow(string keyBase64, out AesGcmLease lease)
    {
        Span<byte> decodedKey = stackalloc byte[64];
        if (!Convert.TryFromBase64String(keyBase64, decodedKey, out var keyBytesWritten) || keyBytesWritten != KeySize)
        {
            CryptographicOperations.ZeroMemory(decodedKey);
            lease = default;
            return false;
        }

        AesGcmKeyPool? poolToRetire = null;
        try
        {
            lock (keyPoolLock)
            {
                ObjectDisposedException.ThrowIf(disposedState != 0, this);

                if (cachedKeyPool is not null &&
                    string.Equals(cachedKeyPool.KeyBase64, keyBase64, StringComparison.Ordinal) &&
                    cachedKeyPool.TryAcquireLease(out lease))
                {
                    return true;
                }

                var keyCopy = new byte[KeySize];
                decodedKey.Slice(0, KeySize).CopyTo(keyCopy);

                var newPool = new AesGcmKeyPool(keyBase64, keyCopy, MaxPooledCiphersPerKey);
                if (!newPool.TryAcquireLease(out lease))
                {
                    newPool.Retire();
                    return false;
                }

                poolToRetire = cachedKeyPool;
                Volatile.Write(ref cachedKeyPool, newPool);
                Interlocked.Increment(ref keyCacheBuildCount);
                return true;
            }
        }
        finally
        {
            CryptographicOperations.ZeroMemory(decodedKey);
            poolToRetire?.Retire();
        }
    }

    private readonly record struct AesGcmLease(AesGcmKeyPool? Pool, AesGcm Aes) : IDisposable
    {
        public void Dispose()
        {
            Pool?.ReturnCipher(Aes);
        }
    }

    private sealed class AesGcmKeyPool
    {
        private readonly byte[] keyBytes;
        private readonly int maxPoolSize;
        private readonly ConcurrentQueue<AesGcm> idleCiphers = new();
        private int idleCount;
        private int activeRefCount = 1;
        private int retiredState;

        public AesGcmKeyPool(string keyBase64, byte[] keyBytes, int maxPoolSize)
        {
            KeyBase64 = keyBase64;
            this.keyBytes = keyBytes;
            this.maxPoolSize = maxPoolSize;
        }

        public string KeyBase64 { get; }

        public bool IsRetired => Volatile.Read(ref retiredState) != 0;

        public int IdleCipherCount => Math.Max(0, Volatile.Read(ref idleCount));

        public bool TryAcquireLease(out AesGcmLease lease)
        {
            while (true)
            {
                var currentRefs = Volatile.Read(ref activeRefCount);
                if (currentRefs <= 0 || Volatile.Read(ref retiredState) != 0)
                {
                    lease = default;
                    return false;
                }

                if (Interlocked.CompareExchange(ref activeRefCount, currentRefs + 1, currentRefs) == currentRefs)
                {
                    try
                    {
                        var cipher = RentCipher();
                        lease = new AesGcmLease(this, cipher);
                        return true;
                    }
                    catch
                    {
                        ReleaseReference();
                        throw;
                    }
                }
            }
        }

        public void ReturnCipher(AesGcm cipher)
        {
            if (Volatile.Read(ref retiredState) == 0)
            {
                var newIdle = Interlocked.Increment(ref idleCount);
                if (newIdle <= maxPoolSize)
                {
                    idleCiphers.Enqueue(cipher);
                    if (Volatile.Read(ref retiredState) != 0)
                    {
                        DrainIdleCiphers();
                    }
                }
                else
                {
                    Interlocked.Decrement(ref idleCount);
                    cipher.Dispose();
                }
            }
            else
            {
                cipher.Dispose();
            }

            ReleaseReference();
        }

        public void Retire()
        {
            if (Interlocked.Exchange(ref retiredState, 1) != 0)
            {
                return;
            }

            DrainIdleCiphers();
            ReleaseReference();
        }

        private AesGcm RentCipher()
        {
            if (idleCiphers.TryDequeue(out var existing))
            {
                Interlocked.Decrement(ref idleCount);
                return existing;
            }

            return new AesGcm(keyBytes, TagSize);
        }

        private void ReleaseReference()
        {
            if (Interlocked.Decrement(ref activeRefCount) == 0)
            {
                DrainIdleCiphers();
                CryptographicOperations.ZeroMemory(keyBytes);
            }
        }

        private void DrainIdleCiphers()
        {
            while (idleCiphers.TryDequeue(out var idle))
            {
                Interlocked.Decrement(ref idleCount);
                idle.Dispose();
            }
        }
    }

    private sealed class BufferWriterStream : Stream
    {
        private IBufferWriter<byte>? target;

        public long BytesWritten { get; private set; }

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => BytesWritten;

        public override long Position
        {
            get => BytesWritten;
            set => throw new NotSupportedException();
        }

        public void Attach(IBufferWriter<byte> destination)
        {
            target = destination;
            BytesWritten = 0;
        }

        public void Detach()
        {
            target = null;
            BytesWritten = 0;
        }

        public override void Flush()
        {
        }

        public override Task FlushAsync(CancellationToken cancellationToken)
        {
            return cancellationToken.IsCancellationRequested
                ? Task.FromCanceled(cancellationToken)
                : Task.CompletedTask;
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            ValidateBufferArguments(buffer, offset, count);
            Write(buffer.AsSpan(offset, count));
        }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            if (buffer.IsEmpty)
            {
                return;
            }

            var writer = target;
            if (writer is null)
            {
                return;
            }

            var destination = writer.GetSpan(buffer.Length);
            buffer.CopyTo(destination);
            writer.Advance(buffer.Length);
            BytesWritten += buffer.Length;
        }

        public override void WriteByte(byte value)
        {
            var writer = target;
            if (writer is null)
            {
                return;
            }

            var destination = writer.GetSpan(1);
            destination[0] = value;
            writer.Advance(1);
            BytesWritten++;
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            ValidateBufferArguments(buffer, offset, count);
            if (cancellationToken.IsCancellationRequested)
            {
                return Task.FromCanceled(cancellationToken);
            }

            Write(buffer.AsSpan(offset, count));
            return Task.CompletedTask;
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return ValueTask.FromCanceled(cancellationToken);
            }

            Write(buffer.Span);
            return ValueTask.CompletedTask;
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();
    }
}