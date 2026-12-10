namespace Ama.Enterprise.P2p.UnitTests.Services.Discovery;

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Discovery;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class StaticPeerDiscoveryTests
{
    private const string TestMeshId = "StaticUnitMesh";

    [Fact]
    public void StaticPeerDiscoveryOptions_EqualityAndCopy_ShouldHandleTargetsStructurally()
    {
        var optionsA = new StaticPeerDiscoveryOptions
        {
            DiscoveryInterval = TimeSpan.FromSeconds(10),
            DiscoveryTimeout = TimeSpan.FromSeconds(3)
        }
            .AddTarget("https://Node-A.Example.com/")
            .AddTarget("udp://10.0.0.5:9001")
            .AddTarget("mqtt://peer-1");

        var optionsB = new StaticPeerDiscoveryOptions
        {
            DiscoveryInterval = TimeSpan.FromSeconds(10),
            DiscoveryTimeout = TimeSpan.FromSeconds(3)
        }
            .AddTargets(new[]
            {
                "HTTPS://node-a.example.com",
                "udp://10.0.0.5:9001",
                "mqtt://peer-1"
            });

        optionsA.ShouldBe(optionsB);
        optionsA.GetHashCode().ShouldBe(optionsB.GetHashCode());

        var copy = optionsA with { DiscoveryTimeout = TimeSpan.FromSeconds(4) };
        copy.AddTarget("10.0.0.6:9002");

        optionsA.Targets.Count.ShouldBe(3);
        copy.Targets.Count.ShouldBe(4);
        optionsA.ShouldNotBe(copy);
    }

    [Fact]
    public void StaticPeerDiscoveryOptions_WithInvalidValues_ShouldThrow()
    {
        var options = new StaticPeerDiscoveryOptions();

        Should.Throw<ArgumentOutOfRangeException>(() => options.DiscoveryInterval = TimeSpan.Zero);
        Should.Throw<ArgumentOutOfRangeException>(() => options.DiscoveryTimeout = TimeSpan.FromSeconds(-1));
        Should.Throw<ArgumentException>(() => options.AddTarget(default(HandshakeAddress)));
        Should.Throw<ArgumentException>(() => options.AddTarget("invalid-address"));
        Should.Throw<ArgumentNullException>(() => options.Targets = null!);
    }

    [Fact]
    public async Task DiscoverPeersAsync_WithMultipleProtocolsAndDuplicates_ShouldHandshakeUniqueTargetsConcurrently()
    {
        var options = new StaticPeerDiscoveryOptions
        {
            DiscoveryTimeout = TimeSpan.FromSeconds(2)
        }
            .AddTarget("https://node-a.example.com:8443/prefix")
            .AddTarget("HTTPS://NODE-A.EXAMPLE.COM:8443/prefix/") // duplicate after normalization
            .AddTarget("udp://10.0.0.5:9001")
            .AddTarget("mqtt://peer-1")
            .AddTarget("10.0.0.6:8081");

        var mockCoordinator = new Mock<IPeerHandshakeCoordinator>();
        mockCoordinator
            .Setup(c => c.HandshakeAsync(It.IsAny<HandshakeAddress>(), false, It.IsAny<CancellationToken>()))
            .ReturnsAsync((HandshakeAddress address, bool _, CancellationToken _) =>
                new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", Math.Abs(address.GetHashCode() % 50000) + 1000)));

        using var discovery = CreateDiscovery(options, mockCoordinator.Object);

        var discovered = (await discovery.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discovered.Count.ShouldBe(4);
        mockCoordinator.Verify(
            c => c.HandshakeAsync(HandshakeAddress.Parse("https://node-a.example.com:8443/prefix"), false, It.IsAny<CancellationToken>()),
            Times.Once);
        mockCoordinator.Verify(
            c => c.HandshakeAsync(HandshakeAddress.Parse("udp://10.0.0.5:9001"), false, It.IsAny<CancellationToken>()),
            Times.Once);
        mockCoordinator.Verify(
            c => c.HandshakeAsync(HandshakeAddress.Parse("mqtt://peer-1"), false, It.IsAny<CancellationToken>()),
            Times.Once);
        mockCoordinator.Verify(
            c => c.HandshakeAsync(HandshakeAddress.Parse("10.0.0.6:8081"), false, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task DiscoverPeersAsync_ShouldSkipLocalHandshakeAddress()
    {
        var localAddress = HandshakeAddress.Parse("https://node-a.example.com:8443/prefix");
        var remoteAddress = HandshakeAddress.Parse("https://node-b.example.com:8443/prefix");

        var options = new StaticPeerDiscoveryOptions()
            .AddTarget(localAddress)
            .AddTarget(remoteAddress);

        var remotePeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.2", 8080));
        var mockCoordinator = new Mock<IPeerHandshakeCoordinator>();
        mockCoordinator.Setup(c => c.LocalHandshakeAddress).Returns(localAddress);
        mockCoordinator
            .Setup(c => c.HandshakeAsync(remoteAddress, false, It.IsAny<CancellationToken>()))
            .ReturnsAsync(remotePeer);

        using var discovery = CreateDiscovery(options, mockCoordinator.Object);

        var discovered = (await discovery.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discovered.ShouldBe(new[] { remotePeer });
        mockCoordinator.Verify(
            c => c.HandshakeAsync(localAddress, It.IsAny<bool>(), It.IsAny<CancellationToken>()),
            Times.Never);
        mockCoordinator.Verify(
            c => c.HandshakeAsync(remoteAddress, false, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task DiscoverPeersAsync_WhenOneTargetFailsOrTimesOut_ShouldStillDiscoverHealthyTargets()
    {
        var failingTarget = HandshakeAddress.Parse("https://failing.example.com");
        var slowTarget = HandshakeAddress.Parse("https://slow.example.com");
        var healthyTarget = HandshakeAddress.Parse("https://healthy.example.com");
        var healthyPeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.9", 8080));

        var options = new StaticPeerDiscoveryOptions
        {
            DiscoveryTimeout = TimeSpan.FromMilliseconds(150)
        }
            .AddTarget(failingTarget)
            .AddTarget(slowTarget)
            .AddTarget(healthyTarget);

        var mockCoordinator = new Mock<IPeerHandshakeCoordinator>();
        mockCoordinator
            .Setup(c => c.HandshakeAsync(failingTarget, false, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Simulated network failure."));
        mockCoordinator
            .Setup(c => c.HandshakeAsync(slowTarget, false, It.IsAny<CancellationToken>()))
            .Returns(async (HandshakeAddress _, bool _, CancellationToken ct) =>
            {
                await Task.Delay(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                return (PeerNode?)null;
            });
        mockCoordinator
            .Setup(c => c.HandshakeAsync(healthyTarget, false, It.IsAny<CancellationToken>()))
            .ReturnsAsync(healthyPeer);

        using var discovery = CreateDiscovery(options, mockCoordinator.Object);

        var discovered = (await discovery.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discovered.ShouldBe(new[] { healthyPeer });
    }

    [Fact]
    public async Task DiscoverPeersAsync_WhenOuterTokenCancelled_ShouldPropagateOperationCanceledException()
    {
        var target = HandshakeAddress.Parse("https://node-a.example.com");
        var options = new StaticPeerDiscoveryOptions
        {
            DiscoveryTimeout = TimeSpan.FromSeconds(10)
        }.AddTarget(target);

        var mockCoordinator = new Mock<IPeerHandshakeCoordinator>();
        mockCoordinator
            .Setup(c => c.HandshakeAsync(target, false, It.IsAny<CancellationToken>()))
            .Returns(async (HandshakeAddress _, bool _, CancellationToken ct) =>
            {
                await Task.Delay(TimeSpan.FromSeconds(10), ct).ConfigureAwait(false);
                return (PeerNode?)null;
            });

        using var discovery = CreateDiscovery(options, mockCoordinator.Object);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Should.ThrowAsync<OperationCanceledException>(() => discovery.DiscoverPeersAsync(cts.Token));
    }

    [Fact]
    public async Task DiscoverPeersAsync_WithNoTargets_ShouldReturnEmpty()
    {
        var options = new StaticPeerDiscoveryOptions();
        var mockCoordinator = new Mock<IPeerHandshakeCoordinator>();

        using var discovery = CreateDiscovery(options, mockCoordinator.Object);
        await discovery.StartListeningAsync(CancellationToken.None);

        var discovered = (await discovery.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discovered.ShouldBeEmpty();
        mockCoordinator.Verify(
            c => c.HandshakeAsync(It.IsAny<HandshakeAddress>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public void AddStaticPeerDiscovery_ShouldRegisterKeyedDiscoveryAndDetectConflictingRegistrations()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        var mockHandshaker = new Mock<IPeerHandshaker>();
        mockHandshaker.Setup(h => h.LocalHandshakeAddress).Returns(HandshakeAddress.Parse("udp://0.0.0.0:9001"));

        var builder = services.AddP2pMesh(TestMeshId);
        services.AddKeyedSingleton<PeerEndpoint>(TestMeshId, new TcpPeerEndpoint("127.0.0.1", 8080));
        services.AddKeyedSingleton<IPeerHandshaker>(TestMeshId, mockHandshaker.Object);

        builder.AddStaticPeerDiscovery(o => o.AddTarget("udp://10.0.0.5:9001"));
        // Duplicate identical registration should be safely ignored
        builder.AddStaticPeerDiscovery(o => o.AddTarget("udp://10.0.0.5:9001"));

        // Conflicting registration should throw
        Should.Throw<InvalidOperationException>(() =>
            builder.AddStaticPeerDiscovery(o => o.AddTarget("udp://10.0.0.6:9001")));

        using var provider = services.BuildServiceProvider();
        var coordinator = provider.GetRequiredKeyedService<IPeerHandshakeCoordinator>(TestMeshId);
        var discovery = provider.GetRequiredKeyedService<IPeerDiscovery>(TestMeshId);

        coordinator.ShouldBeOfType<PeerHandshakeCoordinator>();
        discovery.ShouldBeOfType<StaticPeerDiscovery>();
    }

    private static StaticPeerDiscovery CreateDiscovery(
        StaticPeerDiscoveryOptions options,
        IPeerHandshakeCoordinator coordinator)
    {
        var mockOptionsMonitor = new Mock<IOptionsMonitor<StaticPeerDiscoveryOptions>>();
        mockOptionsMonitor.Setup(m => m.Get(TestMeshId)).Returns(options);

        return new StaticPeerDiscovery(
            TestMeshId,
            mockOptionsMonitor.Object,
            coordinator,
            NullLogger<StaticPeerDiscovery>.Instance);
    }
}