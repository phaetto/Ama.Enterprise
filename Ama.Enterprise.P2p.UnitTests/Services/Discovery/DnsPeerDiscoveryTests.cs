namespace Ama.Enterprise.P2p.UnitTests.Services.Discovery;

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Discovery;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class DnsPeerDiscoveryTests
{
    private const string TestMeshId = "DnsUnitMesh";

    [Theory]
    [InlineData("peer1.internal:8200", "peer1.internal", 8200)]
    [InlineData("http://peer1.internal", "peer1.internal", 80)]
    [InlineData("https://peer1.internal", "peer1.internal", 443)]
    [InlineData("https://peer1.internal:9443/mesh", "peer1.internal", 9443)]
    [InlineData("tcp://peer1.internal:7777", "peer1.internal", 7777)]
    [InlineData("tcp://peer1.internal", "peer1.internal", DnsDiscoveryTarget.DefaultPort)]
    [InlineData("10.0.0.1:8300", "10.0.0.1", 8300)]
    [InlineData("10.0.0.1", "10.0.0.1", DnsDiscoveryTarget.DefaultPort)]
    [InlineData("[::1]:8400", "::1", 8400)]
    [InlineData("[::1]", "::1", DnsDiscoveryTarget.DefaultPort)]
    [InlineData("https://[::1]:9443/mesh", "::1", 9443)]
    [InlineData("::1", "::1", DnsDiscoveryTarget.DefaultPort)]
    [InlineData("ws://peer1.internal/signaling", "peer1.internal", 80)]
    [InlineData("wss://[2001:DB8::1]/signaling", "2001:db8::1", 443)]
    [InlineData("2001:DB8::5", "2001:db8::5", DnsDiscoveryTarget.DefaultPort)]
    public void DnsDiscoveryTarget_Parse_ShouldExtractExpectedHostAndPort(string input, string expectedHost, int expectedPort)
    {
        var target = DnsDiscoveryTarget.Parse(input);

        target.Hostname.ShouldBe(expectedHost);
        target.Port.ShouldBe(expectedPort);
        target.UseSrvRecords.ShouldBeFalse();
    }

    [Fact]
    public void DnsDiscoveryTarget_Parse_WithSrvRecords_ShouldAllowZeroPortAndFormatToString()
    {
        var srvTarget = DnsDiscoveryTarget.Parse("_p2p._tcp.cluster.internal", useSrvRecords: true);

        srvTarget.Hostname.ShouldBe("_p2p._tcp.cluster.internal");
        srvTarget.Port.ShouldBe(0);
        srvTarget.UseSrvRecords.ShouldBeTrue();
        srvTarget.ToString().ShouldBe("_p2p._tcp.cluster.internal (SRV)");

        var ipv6Target = DnsDiscoveryTarget.Parse("[2001:DB8::1]:8400");
        ipv6Target.ToString().ShouldBe("[2001:db8::1]:8400");
    }

    [Fact]
    public void DnsDiscoveryTarget_Equality_ShouldBeCaseInsensitiveOnHostname()
    {
        var targetA = new DnsDiscoveryTarget("https://Peer1.Internal:8081");
        var targetB = new DnsDiscoveryTarget("peer1.internal", 8081);

        targetA.ShouldBe(targetB);
        targetA.GetHashCode().ShouldBe(targetB.GetHashCode());
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("peer1.internal:notaport")]
    [InlineData("http://")]
    [InlineData("[::1:8081")]
    [InlineData("[127.0.0.1]:8081")]
    [InlineData("http://[127.0.0.1]:8081")]
    [InlineData("peer 1.internal:8081")]
    [InlineData("*:8081")]
    public void DnsDiscoveryTarget_Parse_WithInvalidInput_ShouldThrowArgumentException(string input)
    {
        Should.Throw<ArgumentException>(() => DnsDiscoveryTarget.Parse(input));
    }

    [Theory]
    [InlineData("peer1.internal:0")]
    [InlineData("peer1.internal:65536")]
    [InlineData("[::1]:0")]
    [InlineData("https://peer1.internal:70000/mesh")]
    public void DnsDiscoveryTarget_Parse_WithOutOfRangePort_ShouldThrowArgumentOutOfRangeException(string input)
    {
        Should.Throw<ArgumentOutOfRangeException>(() => DnsDiscoveryTarget.Parse(input));
    }

    [Fact]
    public void DnsDiscoveryOptions_EqualityAndCopy_ShouldHandleTargetsStructurally()
    {
        var optionsA = new DnsDiscoveryOptions()
            .AddTarget("peer1.internal", 8081)
            .AddTarget("https://peer2.internal:8082");

        var optionsB = new DnsDiscoveryOptions()
            .AddTarget("PEER1.internal:8081")
            .AddTarget("peer2.internal", 8082);

        optionsA.ShouldBe(optionsB);
        optionsA.GetHashCode().ShouldBe(optionsB.GetHashCode());

        var copy = optionsA with { TargetPort = 9000 };
        copy.AddTarget("peer3.internal", 8083);

        optionsA.Targets.Count.ShouldBe(2);
        copy.Targets.Count.ShouldBe(3);
        optionsA.ShouldNotBe(copy);
    }

    [Fact]
    public async Task DiscoverPeersAsync_WithMultipleUrlAndPortTargets_ShouldHandshakeAllUniqueEndpoints()
    {
        var dnsOptions = new DnsDiscoveryOptions
        {
            Hostname = "10.0.0.1",
            TargetPort = 8100,
            HandshakeTimeout = TimeSpan.FromSeconds(2)
        }
            .AddTarget("https://10.0.0.2:8200")
            .AddTarget("10.0.0.3:8300")
            .AddTarget("10.0.0.2", 8201)
            .AddTarget("http://10.0.0.2:8200"); // duplicate of https://10.0.0.2:8200

        var harness = CreateDiscoveryService(dnsOptions);
        using var disposable = harness.DiscoveryService;

        var discoveredPeers = (await harness.DiscoveryService.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discoveredPeers.Count.ShouldBe(4);

        var expectedAddresses = new[]
        {
            HandshakeAddress.Parse("10.0.0.1:8100"),
            HandshakeAddress.Parse("10.0.0.2:8200"),
            HandshakeAddress.Parse("10.0.0.2:8201"),
            HandshakeAddress.Parse("10.0.0.3:8300")
        };

        foreach (var expected in expectedAddresses)
        {
            harness.Handshaker.Verify(
                h => h.HandshakeAsync(
                    It.IsAny<PeerHandshakePayload>(),
                    expected,
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }
    }

    [Fact]
    public async Task DiscoverPeersAsync_WithMixedSrvAndDirectTargets_ShouldResolveBoth()
    {
        var dnsOptions = new DnsDiscoveryOptions
        {
            HandshakeTimeout = TimeSpan.FromSeconds(2)
        }
            .AddTarget("_p2p._tcp.cluster.internal", useSrvRecords: true)
            .AddTarget("10.0.0.10:9100");

        var mockSrvResolver = new Mock<IDnsSrvResolver>();
        mockSrvResolver
            .Setup(r => r.ResolveSrvAsync("_p2p._tcp.cluster.internal", It.IsAny<CancellationToken>()))
            .ReturnsAsync(new[]
            {
                new SrvRecordTarget("10.0.0.11", 9200),
                new SrvRecordTarget("10.0.0.12", 9201)
            });

        var harness = CreateDiscoveryService(dnsOptions, mockSrvResolver.Object);
        using var disposable = harness.DiscoveryService;

        var discoveredPeers = (await harness.DiscoveryService.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discoveredPeers.Count.ShouldBe(3);

        harness.Handshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), HandshakeAddress.Parse("10.0.0.10:9100"), It.IsAny<CancellationToken>()),
            Times.Once);
        harness.Handshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), HandshakeAddress.Parse("10.0.0.11:9200"), It.IsAny<CancellationToken>()),
            Times.Once);
        harness.Handshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), HandshakeAddress.Parse("10.0.0.12:9201"), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task DiscoverPeersAsync_WithIpv6LiteralTarget_ShouldEmitBracketedHandshakeAddress()
    {
        var dnsOptions = new DnsDiscoveryOptions
        {
            HandshakeTimeout = TimeSpan.FromSeconds(2)
        }
            .AddTarget("[::1]:8400");

        var harness = CreateDiscoveryService(dnsOptions);
        using var disposable = harness.DiscoveryService;

        var discoveredPeers = (await harness.DiscoveryService.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discoveredPeers.Count.ShouldBe(1);
        harness.Handshaker.Verify(
            h => h.HandshakeAsync(
                It.IsAny<PeerHandshakePayload>(),
                HandshakeAddress.Parse("[::1]:8400"),
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task DiscoverPeersAsync_WhenOneTargetFailsResolution_ShouldStillDiscoverOtherTargets()
    {
        var dnsOptions = new DnsDiscoveryOptions
        {
            HandshakeTimeout = TimeSpan.FromSeconds(2)
        }
            .AddTarget("nonexistent.invalid.local:8081")
            .AddTarget("10.0.0.20:8082");

        var harness = CreateDiscoveryService(dnsOptions);
        using var disposable = harness.DiscoveryService;

        var discoveredPeers = (await harness.DiscoveryService.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discoveredPeers.Count.ShouldBe(1);
        harness.Handshaker.Verify(
            h => h.HandshakeAsync(
                It.IsAny<PeerHandshakePayload>(),
                HandshakeAddress.Parse("10.0.0.20:8082"),
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    private static DnsDiscoveryTestHarness CreateDiscoveryService(
        DnsDiscoveryOptions dnsOptions,
        IDnsSrvResolver? srvResolver = null)
    {
        var nodeOptions = new P2pNodeOptions
        {
            LocalPeerId = Guid.NewGuid()
        };

        var mockDnsOptionsMonitor = new Mock<IOptionsMonitor<DnsDiscoveryOptions>>();
        mockDnsOptionsMonitor.Setup(m => m.Get(TestMeshId)).Returns(dnsOptions);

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

        mockAuthenticator
            .Setup(a => a.AuthenticateAsync(It.IsAny<PeerNode>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        mockHandshaker
            .Setup(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.IsAny<HandshakeAddress>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((PeerHandshakePayload _, HandshakeAddress targetAddress, CancellationToken _) =>
            {
                targetAddress.TryGetHostAndPort(out var host, out var port).ShouldBeTrue();
                var remoteId = new PeerId(Guid.NewGuid());
                var remoteEndpoint = new TcpPeerEndpoint(host, port);
                return new PeerHandshakePayload
                {
                    Node = new PeerNode(remoteId, remoteEndpoint),
                    HandshakeData = Array.Empty<byte>()
                };
            });

        var coordinator = new PeerHandshakeCoordinator(
            TestMeshId,
            mockNodeOptionsMonitor.Object,
            localEndpoint,
            mockHandshaker.Object,
            mockAuthenticator.Object,
            mockFailureDetector.Object,
            mockPeerRegistry.Object,
            NullLogger<PeerHandshakeCoordinator>.Instance);

        var discoveryService = new DnsPeerDiscovery(
            TestMeshId,
            mockDnsOptionsMonitor.Object,
            coordinator,
            NullLogger<DnsPeerDiscovery>.Instance,
            srvResolver);

        return new DnsDiscoveryTestHarness(discoveryService, mockHandshaker);
    }

    private readonly record struct DnsDiscoveryTestHarness(
        DnsPeerDiscovery DiscoveryService,
        Mock<IPeerHandshaker> Handshaker);
}