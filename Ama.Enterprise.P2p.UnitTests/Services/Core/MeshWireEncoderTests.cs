namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class MeshWireEncoderTests
{
    private const string MeshId = "wire-encoder-test-mesh";

    [Fact]
    public void EncodeAndDecode_Unencrypted_ShouldRoundTripViaByteArrayAndPooledBufferWriter()
    {
        using var provider = CreateServiceProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();
        var monitor = new MutableWireOptionsMonitor(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = false
        });

        using var encoder = new MeshWireEncoder(MeshId, monitor, serializer, NullLogger<MeshWireEncoder>.Instance);
        var original = CreateGossipMessage("hello-unencrypted");

        var encodedBytes = encoder.Encode(original);
        encodedBytes[0].ShouldBe((byte)0x00);

        using var writer = new PooledByteBufferWriter();
        writer.GetSpan(sizeof(int));
        writer.Advance(sizeof(int));
        encoder.EncodeToBuffer(original, writer);
        var payloadLength = writer.WrittenCount - sizeof(int);
        writer.WriteInt32LittleEndianAt(0, payloadLength);

        var framedSlice = writer.WrittenSpan.Slice(sizeof(int));
        framedSlice.SequenceEqual(encodedBytes).ShouldBeTrue();

        var decodedFromArray = encoder.Decode(encodedBytes).ShouldBeOfType<GossipMessage>();
        var decodedFromWriter = encoder.Decode(framedSlice).ShouldBeOfType<GossipMessage>();

        decodedFromArray.MessageId.ShouldBe(original.MessageId);
        Encoding.UTF8.GetString(decodedFromArray.Payload.Span).ShouldBe("hello-unencrypted");
        decodedFromWriter.MessageId.ShouldBe(original.MessageId);
        Encoding.UTF8.GetString(decodedFromWriter.Payload.Span).ShouldBe("hello-unencrypted");
        encoder.HasCachedEncryptionKey.ShouldBeFalse();
        encoder.KeyCacheBuildCount.ShouldBe(0);
    }

    [Fact]
    public void Encode_ShouldStreamDirectlyViaSerializeAsync_WithoutCallingSerializeToBytes()
    {
        var expectedPlaintext = new byte[] { 11, 22, 33, 44, 55 };
        var serializerMock = new Mock<ICrdtSerializer>();
        serializerMock
            .Setup(s => s.SerializeAsync(It.IsAny<Stream>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Callback<Stream, IMeshMessage, CancellationToken>((stream, _, _) => stream.Write(expectedPlaintext))
            .Returns(Task.CompletedTask);

        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var monitor = new MutableWireOptionsMonitor(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = false
        });

        using var encoder = new MeshWireEncoder(MeshId, monitor, serializerMock.Object, NullLogger<MeshWireEncoder>.Instance);
        var message = CreateGossipMessage("streamed");

        // Unencrypted byte[] + buffer writer paths
        var unencryptedBytes = encoder.Encode(message);
        unencryptedBytes.ShouldBe([0x00, 11, 22, 33, 44, 55]);

        using var unencryptedWriter = new PooledByteBufferWriter();
        encoder.Encode(message, unencryptedWriter);
        unencryptedWriter.WrittenSpan.ToArray().ShouldBe([0x00, 11, 22, 33, 44, 55]);

        // Encrypted byte[] + buffer writer paths
        monitor.Update(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = key
        });

        var encryptedBytes = encoder.Encode(message);
        encryptedBytes[0].ShouldBe((byte)0x01);
        encryptedBytes.Length.ShouldBe(29 + expectedPlaintext.Length);

        using var encryptedWriter = new PooledByteBufferWriter();
        encoder.Encode(message, encryptedWriter);
        encryptedWriter.WrittenCount.ShouldBe(29 + expectedPlaintext.Length);

        serializerMock.Verify(s => s.SerializeToBytes(It.IsAny<IMeshMessage>()), Times.Never);
    }

    [Fact]
    public void EncodeAndDecode_Encrypted_ShouldCacheDecodedKeyAndReusePooledAesGcmInstances()
    {
        using var provider = CreateServiceProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var monitor = new MutableWireOptionsMonitor(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = key
        });

        using var encoder = new MeshWireEncoder(MeshId, monitor, serializer, NullLogger<MeshWireEncoder>.Instance);

        for (int i = 0; i < 25; i++)
        {
            var original = CreateGossipMessage($"encrypted-payload-{i}");
            using var writer = new PooledByteBufferWriter();
            encoder.Encode(original, writer);

            writer.WrittenSpan[0].ShouldBe((byte)0x01);

            var decoded = encoder.Decode(writer.WrittenSpan).ShouldBeOfType<GossipMessage>();
            decoded.MessageId.ShouldBe(original.MessageId);
            Encoding.UTF8.GetString(decoded.Payload.Span).ShouldBe($"encrypted-payload-{i}");
        }

        encoder.HasCachedEncryptionKey.ShouldBeTrue();
        encoder.KeyCacheBuildCount.ShouldBe(1);
        encoder.PooledCipherCount.ShouldBe(1);
    }

    [Fact]
    public void OnOptionsChanged_ShouldInvalidateKeyOnlyForTargetOrGlobalMeshAndRebuildOnNextPacket()
    {
        using var provider = CreateServiceProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();
        var keyV1 = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var keyV2 = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));

        var monitor = new MutableWireOptionsMonitor(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = keyV1
        });

        using var encoder = new MeshWireEncoder(MeshId, monitor, serializer, NullLogger<MeshWireEncoder>.Instance);
        var msgV1 = CreateGossipMessage("v1-secret");
        var cipherV1 = encoder.Encode(msgV1);

        encoder.HasCachedEncryptionKey.ShouldBeTrue();
        encoder.KeyCacheBuildCount.ShouldBe(1);
        encoder.PooledCipherCount.ShouldBe(1);

        // Reloading a different mesh must NOT invalidate this mesh's cached key or pooled AesGcm instance
        monitor.Update("other-unrelated-mesh", new WireEncoderOptions
        {
            IsEncryptionEnabled = false
        });

        encoder.HasCachedEncryptionKey.ShouldBeTrue();
        encoder.KeyCacheBuildCount.ShouldBe(1);
        encoder.PooledCipherCount.ShouldBe(1);

        // Rotating key for this mesh via OnChange must immediately retire the cached key and drain idle AesGcm handles
        monitor.Update(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = keyV2
        });

        encoder.HasCachedEncryptionKey.ShouldBeFalse();
        encoder.PooledCipherCount.ShouldBe(0);

        // Ciphertext encrypted with keyV1 must now fail authentication under keyV2
        encoder.Decode(cipherV1).ShouldBeNull();
        encoder.HasCachedEncryptionKey.ShouldBeTrue();
        encoder.KeyCacheBuildCount.ShouldBe(2);

        // New packets round-trip cleanly under keyV2 without rebuilding the cache again
        var msgV2 = CreateGossipMessage("v2-secret");
        var cipherV2 = encoder.Encode(msgV2);
        var decodedV2 = encoder.Decode(cipherV2).ShouldBeOfType<GossipMessage>();
        Encoding.UTF8.GetString(decodedV2.Payload.Span).ShouldBe("v2-secret");
        encoder.KeyCacheBuildCount.ShouldBe(2);

        // Disabling encryption via global/unnamed reload immediately retires key material
        monitor.Update(
            MeshId,
            new WireEncoderOptions
            {
                IsEncryptionEnabled = false,
                EncryptionKeyBase64 = null
            },
            notificationName: string.Empty);

        encoder.HasCachedEncryptionKey.ShouldBeFalse();
        encoder.PooledCipherCount.ShouldBe(0);
    }

    [Fact]
    public async Task ConcurrentEncodeDecode_DuringLiveKeyRotations_ShouldRemainThreadSafeAndBounded()
    {
        using var provider = CreateServiceProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();
        var keys = new[]
        {
            Convert.ToBase64String(RandomNumberGenerator.GetBytes(32)),
            Convert.ToBase64String(RandomNumberGenerator.GetBytes(32)),
            Convert.ToBase64String(RandomNumberGenerator.GetBytes(32))
        };

        var monitor = new MutableWireOptionsMonitor(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = keys[0]
        });

        using var encoder = new MeshWireEncoder(MeshId, monitor, serializer, NullLogger<MeshWireEncoder>.Instance);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var workers = new Task[12];
        for (int w = 0; w < workers.Length; w++)
        {
            var workerIndex = w;
            workers[w] = Task.Run(() =>
            {
                for (int i = 0; i < 60; i++)
                {
                    var message = CreateGossipMessage($"worker-{workerIndex}-msg-{i}");
                    using var writer = new PooledByteBufferWriter();
                    encoder.Encode(message, writer);
                    writer.WrittenCount.ShouldBeGreaterThan(29);

                    // Decode may return null if key rotated mid-flight, or the exact valid message if keys matched
                    var decoded = encoder.Decode(writer.WrittenSpan);
                    if (decoded is GossipMessage gossip)
                    {
                        gossip.MessageId.ShouldBe(message.MessageId);
                    }
                }
            }, cts.Token);
        }

        var rotator = Task.Run(() =>
        {
            for (int r = 1; r <= 15; r++)
            {
                monitor.Update(MeshId, new WireEncoderOptions
                {
                    IsEncryptionEnabled = true,
                    EncryptionKeyBase64 = keys[r % keys.Length]
                });
                Thread.Yield();
            }
        }, cts.Token);

        await Task.WhenAll(workers);
        await rotator;

        var maxPooledCiphers = Math.Clamp(Environment.ProcessorCount * 2, 8, 64);
        encoder.PooledCipherCount.ShouldBeLessThanOrEqualTo(maxPooledCiphers);

        // If the final key rotation ran after the last worker finished, the key cache was intentionally
        // invalidated and will be lazily repopulated on the next packet. Verify post-rotation recovery.
        var finalMessage = CreateGossipMessage("post-rotation-verification");
        using (var finalWriter = new PooledByteBufferWriter())
        {
            encoder.Encode(finalMessage, finalWriter);
            var finalDecoded = encoder.Decode(finalWriter.WrittenSpan).ShouldBeOfType<GossipMessage>();
            finalDecoded.MessageId.ShouldBe(finalMessage.MessageId);
        }

        encoder.HasCachedEncryptionKey.ShouldBeTrue();
        encoder.PooledCipherCount.ShouldBeGreaterThan(0);
        encoder.PooledCipherCount.ShouldBeLessThanOrEqualTo(maxPooledCiphers);
    }

    [Fact]
    public void InvalidKeysDowngradesAndDisposal_ShouldEnforceSecurityAndLifecycleContracts()
    {
        using var provider = CreateServiceProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();
        var validKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));

        var monitor = new MutableWireOptionsMonitor(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = null
        });

        var encoder = new MeshWireEncoder(MeshId, monitor, serializer, NullLogger<MeshWireEncoder>.Instance);
        var message = CreateGossipMessage("validation");

        Should.Throw<InvalidOperationException>(() => encoder.Encode(message));
        using (var writer = new PooledByteBufferWriter())
        {
            Should.Throw<InvalidOperationException>(() => encoder.Encode(message, writer));
        }

        // Invalid Base64 length (16 bytes instead of 32 bytes)
        monitor.Update(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = Convert.ToBase64String(RandomNumberGenerator.GetBytes(16))
        });

        Should.Throw<InvalidOperationException>(() => encoder.Encode(message));
        encoder.Decode(new byte[35]).ShouldBeNull();

        // Unknown prefix byte & downgrade rejection
        monitor.Update(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = validKey
        });

        var encrypted = encoder.Encode(message);
        encoder.Decode(ReadOnlySpan<byte>.Empty).ShouldBeNull();
        encoder.Decode([0x00, 1, 2, 3]).ShouldBeNull();
        encoder.Decode([0x01, 1, 2]).ShouldBeNull();
        encoder.Decode([0xFF, 1, 2, 3]).ShouldBeNull();
        encoder.Decode(encrypted).ShouldNotBeNull();

        // Dispose drains key cache and rejects further calls
        encoder.Dispose();
        encoder.Dispose();
        encoder.HasCachedEncryptionKey.ShouldBeFalse();
        encoder.PooledCipherCount.ShouldBe(0);

        Should.Throw<ObjectDisposedException>(() => encoder.Encode(message));
        Should.Throw<ObjectDisposedException>(() => _ = encoder.Decode(encrypted));
    }

    [Fact]
    public void PooledByteBufferWriter_ShouldGrowAcrossLargePayloadsAndSupportHeaderPatching()
    {
        using var writer = new PooledByteBufferWriter(initialCapacity: 16, clearOnDispose: true);
        writer.GetSpan(sizeof(int));
        writer.Advance(sizeof(int));

        var largePayload = RandomNumberGenerator.GetBytes(4096);
        writer.Write(largePayload);
        writer.WriteInt32LittleEndianAt(0, largePayload.Length);

        writer.WrittenCount.ShouldBe(sizeof(int) + largePayload.Length);
        BitConverter.ToInt32(writer.WrittenSpan.Slice(0, sizeof(int))).ShouldBe(largePayload.Length);
        writer.WrittenSpan.Slice(sizeof(int)).SequenceEqual(largePayload).ShouldBeTrue();

        var arrayCopy = writer.ToArray();
        arrayCopy.Length.ShouldBe(sizeof(int) + largePayload.Length);

        writer.Dispose();
        Should.Throw<ObjectDisposedException>(() => _ = writer.WrittenCount);
    }

    private static ServiceProvider CreateServiceProvider()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId);
        return services.BuildServiceProvider();
    }

    private static GossipMessage CreateGossipMessage(string text)
    {
        return new GossipMessage(
            MeshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(Guid.NewGuid()),
            3,
            Encoding.UTF8.GetBytes(text));
    }

    private sealed class MutableWireOptionsMonitor : IOptionsMonitor<WireEncoderOptions>
    {
        private readonly Lock syncRoot = new();
        private string configuredName;
        private WireEncoderOptions currentValue;
        private event Action<WireEncoderOptions, string?>? Listeners;

        public MutableWireOptionsMonitor(string name, WireEncoderOptions initial)
        {
            configuredName = name;
            currentValue = initial;
        }

        public WireEncoderOptions CurrentValue
        {
            get
            {
                lock (syncRoot)
                {
                    return currentValue;
                }
            }
        }

        public WireEncoderOptions Get(string? name)
        {
            lock (syncRoot)
            {
                return string.IsNullOrEmpty(name) || string.Equals(name, configuredName, StringComparison.Ordinal)
                    ? currentValue
                    : new WireEncoderOptions();
            }
        }

        public IDisposable OnChange(Action<WireEncoderOptions, string?> listener)
        {
            ArgumentNullException.ThrowIfNull(listener);
            lock (syncRoot)
            {
                Listeners += listener;
            }

            return new ChangeSubscription(this, listener);
        }

        public void Update(string targetMeshName, WireEncoderOptions nextOptions, string? notificationName = null)
        {
            Action<WireEncoderOptions, string?>? snapshot;
            lock (syncRoot)
            {
                if (string.Equals(targetMeshName, configuredName, StringComparison.Ordinal))
                {
                    currentValue = nextOptions;
                }

                snapshot = Listeners;
            }

            snapshot?.Invoke(nextOptions, notificationName ?? targetMeshName);
        }

        private void Unsubscribe(Action<WireEncoderOptions, string?> listener)
        {
            lock (syncRoot)
            {
                Listeners -= listener;
            }
        }

        private sealed class ChangeSubscription(
            MutableWireOptionsMonitor owner,
            Action<WireEncoderOptions, string?> listener) : IDisposable
        {
            public void Dispose()
            {
                owner.Unsubscribe(listener);
            }
        }
    }
}