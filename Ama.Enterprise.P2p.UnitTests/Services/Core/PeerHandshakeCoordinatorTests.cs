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