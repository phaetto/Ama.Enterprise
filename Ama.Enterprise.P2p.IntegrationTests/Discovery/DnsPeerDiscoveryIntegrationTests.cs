namespace Ama.Enterprise.P2p.IntegrationTests.Discovery;

using System;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Discovery;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;

/// <summary>
/// Integration tests validating DNS peer discovery effectively resolving remote records and orchestrating active network handshakes.
/// </summary>
public sealed class DnsPeerDiscoveryIntegrationTests
{
    private const string TestMeshId = "DnsIntegrationMesh";
    private const string TestDomain = "integration-tests.internal.amasoft.dev";
    private const int TestPort = 8200;

    [IntegrationFact]
    public async Task DiscoverPeersAsync_ShouldResolveDomainAndHandshakeWithExpectedIps()
    {
        // Arrange
        var dnsOptions = new DnsDiscoveryOptions
        {
            Hostname = TestDomain,
            TargetPort = TestPort,
            HandshakeTimeout = TimeSpan.FromSeconds(2),
            UseSrvRecords = false
        };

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

        using var discoveryService = new DnsPeerDiscovery(
            TestMeshId,
            mockDnsOptionsMonitor.Object,
            mockNodeOptionsMonitor.Object,
            localEndpoint,
            mockHandshaker.Object,
            NullLogger<DnsPeerDiscovery>.Instance,
            mockPeerRegistry.Object,
            mockAuthenticator.Object,
            mockFailureDetector.Object
        );

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));

        // Act
        var discoveredPeers = await discoveryService.DiscoverPeersAsync(cts.Token);

        // Assert
        var peersList = discoveredPeers.ToList();
        peersList.ShouldNotBeEmpty();

        var expectedIps = new[] { "10.0.0.1", "10.0.0.2", "10.0.0.3" };

        foreach (var expectedIp in expectedIps)
        {
            mockHandshaker.Verify(
                h => h.HandshakeAsync(
                    It.IsAny<PeerHandshakePayload>(),
                    It.Is<IPEndPoint>(ep => ep.Address.ToString() == expectedIp && ep.Port == TestPort),
                    It.IsAny<CancellationToken>()),
                Times.Once,
                $"Expected handshake with {expectedIp}:{TestPort}");

            peersList.ShouldContain(p => p.Endpoint is TcpPeerEndpoint && ((TcpPeerEndpoint)p.Endpoint).Host == expectedIp && ((TcpPeerEndpoint)p.Endpoint).Port == TestPort);
        }
    }

    [IntegrationFact]
    public async Task DiscoverPeersAsync_WithMultipleUrlAndPortTargets_ShouldResolveAndHandshakeAllTargets()
    {
        // Arrange
        const int secondPort = 8201;
        var dnsOptions = new DnsDiscoveryOptions
        {
            HandshakeTimeout = TimeSpan.FromSeconds(2)
        }
            .AddTarget($"https://{TestDomain}:{TestPort}")
            .AddTarget(TestDomain, secondPort);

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

        using var discoveryService = new DnsPeerDiscovery(
            TestMeshId,
            mockDnsOptionsMonitor.Object,
            mockNodeOptionsMonitor.Object,
            localEndpoint,
            mockHandshaker.Object,
            NullLogger<DnsPeerDiscovery>.Instance,
            mockPeerRegistry.Object,
            mockAuthenticator.Object,
            mockFailureDetector.Object
        );

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));

        // Act
        var discoveredPeers = await discoveryService.DiscoverPeersAsync(cts.Token);

        // Assert
        var peersList = discoveredPeers.ToList();
        var expectedIps = new[] { "10.0.0.1", "10.0.0.2", "10.0.0.3" };
        var expectedPorts = new[] { TestPort, secondPort };

        foreach (var expectedIp in expectedIps)
        {
            foreach (var expectedPort in expectedPorts)
            {
                mockHandshaker.Verify(
                    h => h.HandshakeAsync(
                        It.IsAny<PeerHandshakePayload>(),
                        It.Is<IPEndPoint>(ep => ep.Address.ToString() == expectedIp && ep.Port == expectedPort),
                        It.IsAny<CancellationToken>()),
                    Times.Once,
                    $"Expected handshake with {expectedIp}:{expectedPort}");

                peersList.ShouldContain(p => p.Endpoint is TcpPeerEndpoint && ((TcpPeerEndpoint)p.Endpoint).Host == expectedIp && ((TcpPeerEndpoint)p.Endpoint).Port == expectedPort);
            }
        }
    }
}