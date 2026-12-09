namespace Ama.Enterprise.P2p.UnitTests.Services.Discovery;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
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
    public void DnsDiscoveryTarget_Parse_ShouldExtractExpectedHostAndPort(string input, string expectedHost, int expectedPort)
    {
        var target = DnsDiscoveryTarget.Parse(input);

        target.Hostname.ShouldBe(expectedHost);
        target.Port.ShouldBe(expectedPort);
        target.UseSrvRecords.ShouldBeFalse();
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
    public void DnsDiscoveryTarget_Parse_WithInvalidInput_ShouldThrowArgumentException(string input)
    {
        Should.Throw<ArgumentException>(() => DnsDiscoveryTarget.Parse(input));
    }

    [Theory]
    [InlineData("peer1.internal:0")]
    [InlineData("peer1.internal:65536")]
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

        var (discoveryService, mockHandshaker) = CreateDiscoveryService(dnsOptions);
        using var disposable = discoveryService;

        var discoveredPeers = (await discoveryService.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discoveredPeers.Count.ShouldBe(4);

        var expectedEndpoints = new[]
        {
            new IPEndPoint(IPAddress.Parse("10.0.0.1"), 8100),
            new IPEndPoint(IPAddress.Parse("10.0.0.2"), 8200),
            new IPEndPoint(IPAddress.Parse("10.0.0.2"), 8201),
            new IPEndPoint(IPAddress.Parse("10.0.0.3"), 8300)
        };

        foreach (var expected in expectedEndpoints)
        {
            mockHandshaker.Verify(
                h => h.HandshakeAsync(
                    It.IsAny<PeerHandshakePayload>(),
                    It.Is<IPEndPoint>(ep => ep.Equals(expected)),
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

        var (discoveryService, mockHandshaker) = CreateDiscoveryService(dnsOptions, mockSrvResolver.Object);
        using var disposable = discoveryService;

        var discoveredPeers = (await discoveryService.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discoveredPeers.Count.ShouldBe(3);

        mockHandshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.Is<IPEndPoint>(ep => ep.Equals(new IPEndPoint(IPAddress.Parse("10.0.0.10"), 9100))), It.IsAny<CancellationToken>()),
            Times.Once);
        mockHandshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.Is<IPEndPoint>(ep => ep.Equals(new IPEndPoint(IPAddress.Parse("10.0.0.11"), 9200))), It.IsAny<CancellationToken>()),
            Times.Once);
        mockHandshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.Is<IPEndPoint>(ep => ep.Equals(new IPEndPoint(IPAddress.Parse("10.0.0.12"), 9201))), It.IsAny<CancellationToken>()),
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

        var (discoveryService, mockHandshaker) = CreateDiscoveryService(dnsOptions);
        using var disposable = discoveryService;

        var discoveredPeers = (await discoveryService.DiscoverPeersAsync(CancellationToken.None)).ToList();

        discoveredPeers.Count.ShouldBe(1);
        mockHandshaker.Verify(
            h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.Is<IPEndPoint>(ep => ep.Equals(new IPEndPoint(IPAddress.Parse("10.0.0.20"), 8082))), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    private static (DnsPeerDiscovery DiscoveryService, Mock<IPeerHandshaker> Handshaker) CreateDiscoveryService(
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
            .Setup(a => a.AuthenticateAsync(It.IsAny<PeerNode>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        mockHandshaker
            .Setup(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.IsAny<IPEndPoint>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((PeerHandshakePayload local, IPEndPoint endpoint, CancellationToken ct) =>
            {
                var remoteId = new PeerId(Guid.NewGuid());
                var remoteEndpoint = new TcpPeerEndpoint(endpoint.Address.ToString(), endpoint.Port);
                return new PeerHandshakePayload
                {
                    Node = new PeerNode(remoteId, remoteEndpoint),
                    HandshakeData = Array.Empty<byte>()
                };
            });

        var discoveryService = new DnsPeerDiscovery(
            TestMeshId,
            mockDnsOptionsMonitor.Object,
            mockNodeOptionsMonitor.Object,
            localEndpoint,
            mockHandshaker.Object,
            NullLogger<DnsPeerDiscovery>.Instance,
            mockPeerRegistry.Object,
            mockAuthenticator.Object,
            mockFailureDetector.Object,
            srvResolver);

        return (discoveryService, mockHandshaker);
    }
}