namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class PeerHandshakeCoordinatorTests
{
    private const string TestMeshId = "CoordinatorUnitMesh";

    [Fact]
    public async Task HandshakeAsync_WhenSuccessfulAndRegisterPeerFalse_ShouldAuthenticateRecordHeartbeatAndReturnPeerWithoutRegistering()
    {
        var localPeerId = Guid.NewGuid();
        var remotePeerId = Guid.NewGuid();
        var targetAddress = HandshakeAddress.Parse("https://peer-remote.internal:8443/p2p");
        var localAuthBytes = new byte[] { 1, 2, 3 };
        var remoteAuthBytes = new byte[] { 4, 5, 6 };
        var remoteNode = new PeerNode(new PeerId(remotePeerId), new TcpPeerEndpoint("10.0.0.2", 8080));

        var harness = CreateHarness(localPeerId);
        harness.Authenticator
            .Setup(a => a.GetLocalHandshakeDataAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(localAuthBytes);
        harness.Handshaker
            .Setup(h => h.HandshakeAsync(
                It.Is<PeerHandshakePayload>(p =>
                    p.Node.Id.Value == localPeerId
                    && p.HandshakeData.Length == 3
                    && p.HandshakeData[0] == 1),
                targetAddress,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(new PeerHandshakePayload
            {
                Node = remoteNode,
                HandshakeData = remoteAuthBytes
            });
        harness.Authenticator
            .Setup(a => a.AuthenticateAsync(
                remoteNode,
                It.Is<ReadOnlyMemory<byte>>(m => MatchesBytes(m, remoteAuthBytes)),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var result = await harness.Coordinator.HandshakeAsync(targetAddress, registerPeer: false, CancellationToken.None);

        result.ShouldBe(remoteNode);
        harness.FailureDetector.Verify(f => f.RecordHeartbeatAsync(remoteNode.Id, It.IsAny<CancellationToken>()), Times.Once);
        harness.PeerRegistry.Verify(
            r => r.AddOrUpdatePeerAsync(It.IsAny<string>(), It.IsAny<PeerNode>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task HandshakeAsync_WhenSuccessfulAndRegisterPeerTrue_ShouldAlsoUpdatePeerRegistry()
    {
        var localPeerId = Guid.NewGuid();
        var remoteNode = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.3", 8080));
        var targetAddress = HandshakeAddress.Parse("mqtt://peer-remote");

        var harness = CreateHarness(localPeerId);
        harness.Handshaker
            .Setup(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), targetAddress, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new PeerHandshakePayload
            {
                Node = remoteNode,
                HandshakeData = Array.Empty<byte>()
            });
        harness.Authenticator
            .Setup(a => a.AuthenticateAsync(remoteNode, It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var result = await harness.Coordinator.HandshakeAsync(targetAddress, registerPeer: true, CancellationToken.None);

        result.ShouldBe(remoteNode);
        harness.FailureDetector.Verify(f => f.RecordHeartbeatAsync(remoteNode.Id, It.IsAny<CancellationToken>()), Times.Once);
        harness.PeerRegistry.Verify(
            r => r.AddOrUpdatePeerAsync(TestMeshId, remoteNode, PeerStatus.Active, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task HandshakeAsync_WhenRemoteRespondsWithSelfOrEmptyPeerId_ShouldReturnNullWithoutAuthenticating()
    {
        var localPeerId = Guid.NewGuid();
        var targetAddress = HandshakeAddress.Parse("udp://10.0.0.4:9001");
        var harness = CreateHarness(localPeerId);

        harness.Handshaker
            .SetupSequence(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), targetAddress, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new PeerHandshakePayload
            {
                Node = new PeerNode(new PeerId(localPeerId), new TcpPeerEndpoint("10.0.0.1", 8080)),
                HandshakeData = Array.Empty<byte>()
            })
            .ReturnsAsync(new PeerHandshakePayload
            {
                Node = new PeerNode(new PeerId(Guid.Empty), new TcpPeerEndpoint("10.0.0.1", 8080)),
                HandshakeData = Array.Empty<byte>()
            });

        var selfResult = await harness.Coordinator.HandshakeAsync(targetAddress, registerPeer: true, CancellationToken.None);
        var emptyResult = await harness.Coordinator.HandshakeAsync(targetAddress, registerPeer: true, CancellationToken.None);

        selfResult.ShouldBeNull();
        emptyResult.ShouldBeNull();
        harness.Authenticator.Verify(
            a => a.AuthenticateAsync(It.IsAny<PeerNode>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()),
            Times.Never);
        harness.FailureDetector.Verify(
            f => f.RecordHeartbeatAsync(It.IsAny<PeerId>(), It.IsAny<CancellationToken>()),
            Times.Never);
        harness.PeerRegistry.Verify(
            r => r.AddOrUpdatePeerAsync(It.IsAny<string>(), It.IsAny<PeerNode>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task HandshakeAsync_WhenAuthenticationFails_ShouldReturnNullWithoutRecordingHeartbeatOrRegistering()
    {
        var localPeerId = Guid.NewGuid();
        var remoteNode = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.5", 8080));
        var targetAddress = HandshakeAddress.Parse("udp://10.0.0.5:9001");
        var harness = CreateHarness(localPeerId);

        harness.Handshaker
            .Setup(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), targetAddress, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new PeerHandshakePayload
            {
                Node = remoteNode,
                HandshakeData = Array.Empty<byte>()
            });
        harness.Authenticator
            .Setup(a => a.AuthenticateAsync(remoteNode, It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        var result = await harness.Coordinator.HandshakeAsync(targetAddress, registerPeer: true, CancellationToken.None);

        result.ShouldBeNull();
        harness.FailureDetector.Verify(f => f.RecordHeartbeatAsync(It.IsAny<PeerId>(), It.IsAny<CancellationToken>()), Times.Never);
        harness.PeerRegistry.Verify(
            r => r.AddOrUpdatePeerAsync(It.IsAny<string>(), It.IsAny<PeerNode>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task HandshakeAsync_WhenHandshakerReturnsNull_ShouldReturnNull()
    {
        var targetAddress = HandshakeAddress.Parse("udp://10.0.0.6:9001");
        var harness = CreateHarness(Guid.NewGuid());

        harness.Handshaker
            .Setup(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), targetAddress, It.IsAny<CancellationToken>()))
            .ReturnsAsync((PeerHandshakePayload?)null);

        var result = await harness.Coordinator.HandshakeAsync(targetAddress, registerPeer: true, CancellationToken.None);

        result.ShouldBeNull();
        harness.Authenticator.Verify(
            a => a.AuthenticateAsync(It.IsAny<PeerNode>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task HandshakeAsync_WithEmptyAddress_ShouldThrowArgumentException()
    {
        var harness = CreateHarness(Guid.NewGuid());

        await Should.ThrowAsync<ArgumentException>(() =>
            harness.Coordinator.HandshakeAsync(default, registerPeer: false, CancellationToken.None));
    }

    [Fact]
    public void LocalHandshakeAddress_ShouldExposeHandshakerLocalAddress()
    {
        var expectedAddress = HandshakeAddress.Parse("udp://0.0.0.0:9001");
        var harness = CreateHarness(Guid.NewGuid());
        harness.Handshaker.Setup(h => h.LocalHandshakeAddress).Returns(expectedAddress);

        harness.Coordinator.LocalHandshakeAddress.ShouldBe(expectedAddress);
    }

    [Fact]
    public async Task CreateLocalPayloadAsync_ShouldIncludeCurrentLocalIdentityEndpointAndHandshakeData()
    {
        var localPeerId = Guid.NewGuid();
        var authBytes = new byte[] { 9, 8, 7 };
        var harness = CreateHarness(localPeerId);
        harness.Authenticator
            .Setup(a => a.GetLocalHandshakeDataAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(authBytes);

        var payload = await harness.Coordinator.CreateLocalPayloadAsync(CancellationToken.None);

        payload.Node.Id.Value.ShouldBe(localPeerId);
        payload.Node.Endpoint.ShouldBe(new TcpPeerEndpoint("127.0.0.1", 8080));
        payload.HandshakeData.ShouldBe(authBytes);
    }

    [Fact]
    public async Task AuthenticateInboundHandshakeAsync_WhenValid_ShouldAuthenticateRecordHeartbeatAndOptionallyRegister()
    {
        var localPeerId = Guid.NewGuid();
        var remoteNode = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.8", 8080));
        var remoteAuthBytes = new byte[] { 5, 6, 7 };
        var harness = CreateHarness(localPeerId);

        harness.Authenticator
            .Setup(a => a.AuthenticateAsync(
                remoteNode,
                It.Is<ReadOnlyMemory<byte>>(m => MatchesBytes(m, remoteAuthBytes)),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var inboundPayload = new PeerHandshakePayload
        {
            Node = remoteNode,
            HandshakeData = remoteAuthBytes
        };

        var withoutRegister = await harness.Coordinator.AuthenticateInboundHandshakeAsync(
            inboundPayload,
            registerPeer: false,
            CancellationToken.None);

        withoutRegister.ShouldBe(remoteNode);
        harness.FailureDetector.Verify(f => f.RecordHeartbeatAsync(remoteNode.Id, It.IsAny<CancellationToken>()), Times.Once);
        harness.PeerRegistry.Verify(
            r => r.AddOrUpdatePeerAsync(It.IsAny<string>(), It.IsAny<PeerNode>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()),
            Times.Never);

        var withRegister = await harness.Coordinator.AuthenticateInboundHandshakeAsync(
            inboundPayload,
            registerPeer: true,
            CancellationToken.None);

        withRegister.ShouldBe(remoteNode);
        harness.PeerRegistry.Verify(
            r => r.AddOrUpdatePeerAsync(TestMeshId, remoteNode, PeerStatus.Active, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task AuthenticateInboundHandshakeAsync_WhenSelfEmptyNullEndpointOrAuthenticatorThrows_ShouldReturnNullSafely()
    {
        var localPeerId = Guid.NewGuid();
        var harness = CreateHarness(localPeerId);

        var selfPayload = new PeerHandshakePayload
        {
            Node = new PeerNode(new PeerId(localPeerId), new TcpPeerEndpoint("10.0.0.1", 8080)),
            HandshakeData = Array.Empty<byte>()
        };
        var emptyIdPayload = new PeerHandshakePayload
        {
            Node = new PeerNode(new PeerId(Guid.Empty), new TcpPeerEndpoint("10.0.0.1", 8080)),
            HandshakeData = Array.Empty<byte>()
        };
        var nullEndpointPayload = new PeerHandshakePayload
        {
            Node = new PeerNode { Id = new PeerId(Guid.NewGuid()) },
            HandshakeData = Array.Empty<byte>()
        };
        var throwingNode = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.9", 8080));
        var throwingPayload = new PeerHandshakePayload
        {
            Node = throwingNode,
            HandshakeData = Array.Empty<byte>()
        };

        harness.Authenticator
            .Setup(a => a.AuthenticateAsync(throwingNode, It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Simulated token validator failure."));

        (await harness.Coordinator.AuthenticateInboundHandshakeAsync(selfPayload)).ShouldBeNull();
        (await harness.Coordinator.AuthenticateInboundHandshakeAsync(emptyIdPayload)).ShouldBeNull();
        (await harness.Coordinator.AuthenticateInboundHandshakeAsync(nullEndpointPayload)).ShouldBeNull();
        (await harness.Coordinator.AuthenticateInboundHandshakeAsync(throwingPayload)).ShouldBeNull();

        harness.FailureDetector.Verify(f => f.RecordHeartbeatAsync(It.IsAny<PeerId>(), It.IsAny<CancellationToken>()), Times.Never);
        harness.PeerRegistry.Verify(
            r => r.AddOrUpdatePeerAsync(It.IsAny<string>(), It.IsAny<PeerNode>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task HandshakeBatchAsync_ShouldDeduplicateSkipSelfIsolateFailuresAndRespectMaxConcurrency()
    {
        var localPeerId = Guid.NewGuid();
        var localAddress = HandshakeAddress.Parse("udp://10.0.0.1:9000");
        var slowAddress = HandshakeAddress.Parse("udp://10.0.0.2:9000");
        var throwingAddress = HandshakeAddress.Parse("udp://10.0.0.3:9000");
        var healthyAddress1 = HandshakeAddress.Parse("udp://10.0.0.4:9000");
        var healthyAddress2 = HandshakeAddress.Parse("udp://10.0.0.5:9000");

        var peer1 = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.4", 8080));
        var peer2 = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.5", 8080));

        var activeCalls = 0;
        var maxObservedCalls = 0;

        var harness = CreateHarness(localPeerId);
        harness.Handshaker.Setup(h => h.LocalHandshakeAddress).Returns(localAddress);
        harness.Authenticator
            .Setup(a => a.AuthenticateAsync(It.IsAny<PeerNode>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        harness.Handshaker
            .Setup(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.IsAny<HandshakeAddress>(), It.IsAny<CancellationToken>()))
            .Returns(async (PeerHandshakePayload _, HandshakeAddress address, CancellationToken ct) =>
            {
                var current = Interlocked.Increment(ref activeCalls);
                int observed = Volatile.Read(ref maxObservedCalls);
                while (current > observed && Interlocked.CompareExchange(ref maxObservedCalls, current, observed) != observed)
                {
                    observed = Volatile.Read(ref maxObservedCalls);
                }

                try
                {
                    if (address.Equals(slowAddress))
                    {
                        await Task.Delay(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                        return (PeerHandshakePayload?)null;
                    }

                    if (address.Equals(throwingAddress))
                    {
                        throw new InvalidOperationException("Simulated transport error.");
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(25), ct).ConfigureAwait(false);
                    var node = address.Equals(healthyAddress1) ? peer1 : peer2;
                    return new PeerHandshakePayload
                    {
                        Node = node,
                        HandshakeData = Array.Empty<byte>()
                    };
                }
                finally
                {
                    Interlocked.Decrement(ref activeCalls);
                }
            });

        var targets = new[]
        {
            default,
            localAddress,
            slowAddress,
            throwingAddress,
            healthyAddress1,
            healthyAddress1, // duplicate
            healthyAddress2
        };

        var discovered = await harness.Coordinator.HandshakeBatchAsync(
            targets,
            TimeSpan.FromMilliseconds(120),
            registerPeer: false,
            maxConcurrency: 2,
            CancellationToken.None);

        discovered.Count.ShouldBe(2);
        discovered.ShouldContain(peer1);
        discovered.ShouldContain(peer2);
        maxObservedCalls.ShouldBeLessThanOrEqualTo(2);
        harness.Handshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), localAddress, It.IsAny<CancellationToken>()),
            Times.Never);
        harness.Handshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), healthyAddress1, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task HandshakeBatchAsync_WithInvalidArguments_ShouldThrow()
    {
        var harness = CreateHarness(Guid.NewGuid());

        await Should.ThrowAsync<ArgumentNullException>(() =>
            harness.Coordinator.HandshakeBatchAsync(null!, TimeSpan.FromSeconds(1)));

        await Should.ThrowAsync<ArgumentOutOfRangeException>(() =>
            harness.Coordinator.HandshakeBatchAsync(Array.Empty<HandshakeAddress>(), TimeSpan.Zero));
    }

    private static CoordinatorTestHarness CreateHarness(Guid localPeerId)
    {
        var nodeOptions = new P2pNodeOptions { LocalPeerId = localPeerId };
        var mockNodeOptionsMonitor = new Mock<IOptionsMonitor<P2pNodeOptions>>();
        mockNodeOptionsMonitor.Setup(m => m.Get(TestMeshId)).Returns(nodeOptions);

        var localEndpoint = new TcpPeerEndpoint("127.0.0.1", 8080);
        var mockHandshaker = new Mock<IPeerHandshaker>();
        var mockAuthenticator = new Mock<IPeerAuthenticator>();
        var mockFailureDetector = new Mock<IFailureDetector>();
        var mockPeerRegistry = new Mock<IPeerRegistry>();

        mockAuthenticator
            .Setup(a => a.GetLocalHandshakeDataAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(ReadOnlyMemory<byte>.Empty);

        var coordinator = new PeerHandshakeCoordinator(
            TestMeshId,
            mockNodeOptionsMonitor.Object,
            localEndpoint,
            mockHandshaker.Object,
            mockAuthenticator.Object,
            mockFailureDetector.Object,
            mockPeerRegistry.Object,
            NullLogger<PeerHandshakeCoordinator>.Instance);

        return new CoordinatorTestHarness(coordinator, mockHandshaker, mockAuthenticator, mockFailureDetector, mockPeerRegistry);
    }

    private static bool MatchesBytes(ReadOnlyMemory<byte> actual, byte[] expected) =>
        actual.Span.SequenceEqual(expected);

    private readonly record struct CoordinatorTestHarness(
        PeerHandshakeCoordinator Coordinator,
        Mock<IPeerHandshaker> Handshaker,
        Mock<IPeerAuthenticator> Authenticator,
        Mock<IFailureDetector> FailureDetector,
        Mock<IPeerRegistry> PeerRegistry);
}