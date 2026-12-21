namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Moq;
using Shouldly;
using Xunit;

public sealed class RandomPeerSelectorTests
{
    private const string TestMeshId = "TestMesh";
    private readonly Mock<IPeerRegistry> registryMock;
    private readonly RandomPeerSelector selector;

    public RandomPeerSelectorTests()
    {
        registryMock = new Mock<IPeerRegistry>();
        var loggerMock = new Mock<ILogger<RandomPeerSelector>>();
        selector = new RandomPeerSelector(TestMeshId, registryMock.Object, loggerMock.Object);
    }

    [Fact]
    public async Task GetPeersAsync_WhenFanoutIsZero_ShouldThrowArgumentOutOfRangeException()
    {
        // Act & Assert
        await Should.ThrowAsync<ArgumentOutOfRangeException>(async () =>
            await selector.GetPeersAsync(0, CancellationToken.None));
    }

    [Fact]
    public async Task GetPeersAsync_WithNoActivePeers_ShouldReturnEmpty()
    {
        // Arrange
        registryMock.Setup(r => r.GetPeersByStatusAsync(TestMeshId, PeerStatus.Active, It.IsAny<CancellationToken>()))
            .ReturnsAsync([]);

        // Act
        var result = await selector.GetPeersAsync(3, CancellationToken.None);

        // Assert
        result.ShouldBeEmpty();
    }

    [Fact]
    public async Task GetPeersAsync_WithActivePeers_ShouldReturnUniqueSubsetWithoutMutatingSourceCollection()
    {
        // Arrange
        var activePeers = Enumerable.Range(1, 32)
            .Select(i => new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("localhost", 8000 + i)))
            .ToList();
        var originalSnapshot = activePeers.ToArray();

        registryMock.Setup(r => r.GetPeersByStatusAsync(TestMeshId, PeerStatus.Active, It.IsAny<CancellationToken>()))
            .ReturnsAsync(activePeers);

        // Act
        for (int iteration = 0; iteration < 20; iteration++)
        {
            var result = (await selector.GetPeersAsync(5, CancellationToken.None)).ToList();

            // Assert
            result.Count.ShouldBe(5);
            result.Distinct().Count().ShouldBe(5);
            result.ShouldAllBe(p => activePeers.Contains(p));
            activePeers.ShouldBe(originalSnapshot);
        }
    }

    [Fact]
    public async Task GetPeersAsync_WithFewerActivePeersThanFanout_ShouldReturnAllAvailableWithoutDuplicates()
    {
        // Arrange
        var activePeers = Enumerable.Range(1, 2)
            .Select(i => new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("localhost", 8080 + i)))
            .ToList();
        var originalSnapshot = activePeers.ToArray();

        registryMock.Setup(r => r.GetPeersByStatusAsync(TestMeshId, PeerStatus.Active, It.IsAny<CancellationToken>()))
            .ReturnsAsync(activePeers);

        // Act
        var result = (await selector.GetPeersAsync(5, CancellationToken.None)).ToList();

        // Assert
        result.Count.ShouldBe(2);
        result.Distinct().Count().ShouldBe(2);
        result.ShouldAllBe(p => activePeers.Contains(p));
        activePeers.ShouldBe(originalSnapshot);
    }
}