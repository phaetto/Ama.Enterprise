namespace Ama.Enterprise.P2p.IntegrationTests.Discovery;

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Discovery;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Ama.Enterprise.Project.Tests.Common.Networking;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

/// <summary>
/// Integration tests validating DNS peer discovery effectively resolving remote records and orchestrating active network handshakes.
/// </summary>
public sealed class DnsPeerDiscoveryIntegrationTests(NetworkResourceManager resourceManager) : IClassFixture<NetworkResourceManager>
{
    private const string TestMeshId = "DnsIntegrationMesh";
    private const string TestDomain = "integration-tests.internal.amasoft.dev";
    private const int TestPort = 8200;

    private readonly NetworkResourceManager resourceManager = resourceManager ?? throw new ArgumentNullException(nameof(resourceManager));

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

        var harness = CreateMockedDiscoveryHarness(dnsOptions);
        using var discoveryService = harness.DiscoveryService;

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));

        // Act
        var discoveredPeers = await discoveryService.DiscoverPeersAsync(cts.Token);

        // Assert
        var peersList = discoveredPeers.ToList();
        peersList.ShouldNotBeEmpty();

        var expectedIps = new[] { "10.0.0.1", "10.0.0.2", "10.0.0.3" };

        foreach (var expectedIp in expectedIps)
        {
            var expectedAddress = HandshakeAddress.Parse($"{expectedIp}:{TestPort}");
            harness.Handshaker.Verify(
                h => h.HandshakeAsync(
                    It.IsAny<PeerHandshakePayload>(),
                    expectedAddress,
                    It.IsAny<CancellationToken>()),
                Times.Once,
                $"Expected handshake with {expectedAddress}");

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

        var harness = CreateMockedDiscoveryHarness(dnsOptions);
        using var discoveryService = harness.DiscoveryService;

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
                var expectedAddress = HandshakeAddress.Parse($"{expectedIp}:{expectedPort}");
                harness.Handshaker.Verify(
                    h => h.HandshakeAsync(
                        It.IsAny<PeerHandshakePayload>(),
                        expectedAddress,
                        It.IsAny<CancellationToken>()),
                    Times.Once,
                    $"Expected handshake with {expectedAddress}");

                peersList.ShouldContain(p => p.Endpoint is TcpPeerEndpoint && ((TcpPeerEndpoint)p.Endpoint).Host == expectedIp && ((TcpPeerEndpoint)p.Endpoint).Port == expectedPort);
            }
        }
    }

    [IntegrationFact]
    public async Task DiscoverPeersAsync_WithRealUdpPeerHandshaker_ShouldDiscoverPeerEndToEnd()
    {
        // Arrange
        var meshId = $"dns-udp-e2e-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var peerAId = Guid.NewGuid();
        var peerBId = Guid.NewGuid();

        var tcpPortA = resourceManager.GetNextPort();
        var tcpPortB = resourceManager.GetNextPort();
        var handshakePortA = resourceManager.GetNextPort();
        var handshakePortB = resourceManager.GetNextPort();

        var servicesA = new ServiceCollection();
        servicesA.AddCrdt();
        servicesA.AddLogging();
        servicesA.AddP2pMesh(meshId, o => o.LocalPeerId = peerAId)
            .AddGossipNetwork()
            .AddTcpTransport(o =>
            {
                o.ListenHost = "127.0.0.1";
                o.ListenPort = tcpPortA;
            })
            .AddUdpPeerHandshake(o =>
            {
                o.ListenPort = handshakePortA;
                o.HandshakeTimeout = TimeSpan.FromSeconds(5);
            })
            .AddDnsPeerDiscovery(o =>
            {
                o.AddTarget("127.0.0.1", handshakePortB);
                o.HandshakeTimeout = TimeSpan.FromSeconds(5);
            });

        var servicesB = new ServiceCollection();
        servicesB.AddCrdt();
        servicesB.AddLogging();
        servicesB.AddP2pMesh(meshId, o => o.LocalPeerId = peerBId)
            .AddGossipNetwork()
            .AddTcpTransport(o =>
            {
                o.ListenHost = "127.0.0.1";
                o.ListenPort = tcpPortB;
            })
            .AddUdpPeerHandshake(o =>
            {
                o.ListenPort = handshakePortB;
                o.HandshakeTimeout = TimeSpan.FromSeconds(5);
            });

        await using var providerA = servicesA.BuildServiceProvider();
        await using var providerB = servicesB.BuildServiceProvider();

        var hostedA = providerA.GetServices<IHostedService>().ToList();
        var hostedB = providerB.GetServices<IHostedService>().ToList();

        foreach (var service in hostedB)
        {
            await service.StartAsync(cts.Token);
        }

        foreach (var service in hostedA)
        {
            await service.StartAsync(cts.Token);
        }

        try
        {
            var discoveryA = providerA.GetRequiredKeyedService<IPeerDiscovery>(meshId);

            // Act
            var discovered = (await discoveryA.DiscoverPeersAsync(cts.Token)).ToList();

            // Assert
            discovered.Count.ShouldBe(1);
            discovered[0].Id.Value.ShouldBe(peerBId);
            discovered[0].Endpoint.ShouldBeOfType<TcpPeerEndpoint>().Port.ShouldBe(tcpPortB);

            var registryB = providerB.GetRequiredService<IPeerRegistry>();
            var peersOnB = (await registryB.GetAllPeersAsync(meshId, cts.Token)).ToList();
            peersOnB.ShouldContain(p => p.Id.Value == peerAId);
        }
        finally
        {
            foreach (var service in hostedA.AsEnumerable().Reverse())
            {
                await service.StopAsync(CancellationToken.None);
            }

            foreach (var service in hostedB.AsEnumerable().Reverse())
            {
                await service.StopAsync(CancellationToken.None);
            }
        }
    }

    private static MockedDiscoveryHarness CreateMockedDiscoveryHarness(DnsDiscoveryOptions dnsOptions)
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
            NullLogger<DnsPeerDiscovery>.Instance);

        return new MockedDiscoveryHarness(discoveryService, mockHandshaker);
    }

    private readonly record struct MockedDiscoveryHarness(
        DnsPeerDiscovery DiscoveryService,
        Mock<IPeerHandshaker> Handshaker);
}