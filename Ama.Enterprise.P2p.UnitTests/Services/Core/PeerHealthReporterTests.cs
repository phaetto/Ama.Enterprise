namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Shouldly;
using Xunit;

public sealed class PeerHealthReporterTests
{
    private const string MeshId = "HealthReporterTestMesh";

    [Fact]
    public void Constructor_AndMethods_ValidateNullOrEmptyParameters()
    {
        var registryMock = new Mock<IPeerRegistry>();
        var detectorMock = new Mock<IFailureDetector>();
        var logger = NullLogger<PeerHealthReporter>.Instance;

        Should.Throw<ArgumentException>(() =>
            new PeerHealthReporter("   ", registryMock.Object, detectorMock.Object, logger));
        Should.Throw<ArgumentNullException>(() =>
            new PeerHealthReporter(MeshId, null!, detectorMock.Object, logger));
        Should.Throw<ArgumentNullException>(() =>
            new PeerHealthReporter(MeshId, registryMock.Object, null!, logger));
        Should.Throw<ArgumentNullException>(() =>
            new PeerHealthReporter(MeshId, registryMock.Object, detectorMock.Object, null!));

        var reporter = new PeerHealthReporter(MeshId, registryMock.Object, detectorMock.Object, logger);
        var emptyPeerId = new PeerId(Guid.Empty);

        Should.Throw<ArgumentException>(() => reporter.ForgetPeer(emptyPeerId));
    }

    [Fact]
    public async Task AsyncMethods_AndInterfaceDefaults_ThrowArgumentException_WhenPeerIdOrMeshIdIsEmpty()
    {
        var registry = new CustomTestPeerRegistry();
        var detector = new CustomTestFailureDetector();
        var reporter = new PeerHealthReporter(MeshId, registry, detector, NullLogger<PeerHealthReporter>.Instance);
        var emptyPeerId = new PeerId(Guid.Empty);
        var validPeerId = new PeerId(Guid.NewGuid());

        await Should.ThrowAsync<ArgumentException>(() => reporter.RecordInboundHeartbeatAsync(emptyPeerId));
        await Should.ThrowAsync<ArgumentException>(() => reporter.ReportSendSuccessAsync(emptyPeerId));
        await Should.ThrowAsync<ArgumentException>(() => reporter.ReportSendFailureAsync(emptyPeerId));
        await Should.ThrowAsync<ArgumentException>(() => reporter.EvaluatePeerHealthAsync(emptyPeerId));

        Should.Throw<ArgumentException>(() => ((IFailureDetector)detector).ForgetPeer(emptyPeerId));

        IPeerRegistry registryInterface = registry;
        await Should.ThrowAsync<ArgumentException>(() =>
            registryInterface.TryUpdatePeerStatusAsync("  ", validPeerId, PeerStatus.Suspect, CancellationToken.None).AsTask());
        await Should.ThrowAsync<ArgumentException>(() =>
            registryInterface.TryUpdatePeerStatusAsync(MeshId, emptyPeerId, PeerStatus.Suspect, CancellationToken.None).AsTask());
    }

    [Fact]
    public async Task ReportSendFailureAsync_ReconcilesActiveSuspectAndDeadTransitions_ThroughInterfacesWithoutDowncasting()
    {
        var peerId = new PeerId(Guid.NewGuid());
        var registryMock = new Mock<IPeerRegistry>();
        var detectorMock = new Mock<IFailureDetector>();
        var reporter = new PeerHealthReporter(MeshId, registryMock.Object, detectorMock.Object, NullLogger<PeerHealthReporter>.Instance);

        // 1. Transient failure keeps peer Active
        detectorMock
            .Setup(d => d.RecordSendFailureAsync(peerId, It.IsAny<CancellationToken>()))
            .ReturnsAsync(PeerStatus.Active);

        var firstStatus = await reporter.ReportSendFailureAsync(peerId, CancellationToken.None);
        firstStatus.ShouldBe(PeerStatus.Active);
        registryMock.Verify(r => r.TryUpdatePeerStatusAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()), Times.Never);
        registryMock.Verify(r => r.RemovePeerAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<CancellationToken>()), Times.Never);
        detectorMock.Verify(d => d.ForgetPeer(It.IsAny<PeerId>()), Times.Never);

        // 2. Suspect threshold updates peer status via IPeerRegistry.TryUpdatePeerStatusAsync
        detectorMock
            .Setup(d => d.RecordSendFailureAsync(peerId, It.IsAny<CancellationToken>()))
            .ReturnsAsync(PeerStatus.Suspect);

        var secondStatus = await reporter.ReportSendFailureAsync(peerId, CancellationToken.None);
        secondStatus.ShouldBe(PeerStatus.Suspect);
        registryMock.Verify(r => r.TryUpdatePeerStatusAsync(MeshId, peerId, PeerStatus.Suspect, CancellationToken.None), Times.Once);
        registryMock.Verify(r => r.RemovePeerAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<CancellationToken>()), Times.Never);
        detectorMock.Verify(d => d.ForgetPeer(It.IsAny<PeerId>()), Times.Never);

        // 3. Dead threshold forgets peer on IFailureDetector and evicts from IPeerRegistry
        detectorMock
            .Setup(d => d.RecordSendFailureAsync(peerId, It.IsAny<CancellationToken>()))
            .ReturnsAsync(PeerStatus.Dead);

        var thirdStatus = await reporter.ReportSendFailureAsync(peerId, CancellationToken.None);
        thirdStatus.ShouldBe(PeerStatus.Dead);
        detectorMock.Verify(d => d.ForgetPeer(peerId), Times.Once);
        registryMock.Verify(r => r.RemovePeerAsync(MeshId, peerId, CancellationToken.None), Times.Once);
    }

    [Fact]
    public async Task ReportSendFailureAsync_WhenDetectorThrowsUnexpectedException_SwallowsWithoutDisruptingCaller()
    {
        var peerId = new PeerId(Guid.NewGuid());
        var registryMock = new Mock<IPeerRegistry>();
        var detectorMock = new Mock<IFailureDetector>();
        detectorMock
            .Setup(d => d.RecordSendFailureAsync(peerId, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Simulated failure detector fault."));

        var reporter = new PeerHealthReporter(MeshId, registryMock.Object, detectorMock.Object, NullLogger<PeerHealthReporter>.Instance);

        var status = await reporter.ReportSendFailureAsync(peerId, CancellationToken.None);

        status.ShouldBe(PeerStatus.Active);
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_AndRecordInboundHeartbeatAsync_ReconcileStatusAndRecoverSuspectPeers()
    {
        var inMemoryRegistry = new InMemoryPeerRegistry(Enumerable.Empty<IPeerTopologyObserver>(), NullLogger<InMemoryPeerRegistry>.Instance);
        var detectorMock = new Mock<IFailureDetector>();
        var reporter = new PeerHealthReporter(MeshId, inMemoryRegistry, detectorMock.Object, NullLogger<PeerHealthReporter>.Instance);

        var peer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19800));
        await inMemoryRegistry.AddOrUpdatePeerAsync(MeshId, peer, PeerStatus.Active, CancellationToken.None);

        // Evaluate Suspect
        detectorMock.Setup(d => d.EvaluatePeerHealthAsync(peer.Id, It.IsAny<CancellationToken>())).ReturnsAsync(PeerStatus.Suspect);
        (await reporter.EvaluatePeerHealthAsync(peer.Id, CancellationToken.None)).ShouldBe(PeerStatus.Suspect);
        (await inMemoryRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(peer.Id);

        // Inbound heartbeat recovers Suspect -> Active without resurrecting unknown/dead peers
        await reporter.RecordInboundHeartbeatAsync(peer.Id, CancellationToken.None);
        detectorMock.Verify(d => d.RecordHeartbeatAsync(peer.Id, CancellationToken.None), Times.Once);
        (await inMemoryRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(peer.Id);

        var unknownPeerId = new PeerId(Guid.NewGuid());
        await reporter.RecordInboundHeartbeatAsync(unknownPeerId, CancellationToken.None);
        (await inMemoryRegistry.GetAllPeersAsync(MeshId, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldNotContain(unknownPeerId);

        // Evaluate Dead forgets and evicts
        detectorMock.Setup(d => d.EvaluatePeerHealthAsync(peer.Id, It.IsAny<CancellationToken>())).ReturnsAsync(PeerStatus.Dead);
        (await reporter.EvaluatePeerHealthAsync(peer.Id, CancellationToken.None)).ShouldBe(PeerStatus.Dead);
        detectorMock.Verify(d => d.ForgetPeer(peer.Id), Times.Once);
        (await inMemoryRegistry.GetAllPeersAsync(MeshId, CancellationToken.None)).ShouldBeEmpty();
    }

    [Fact]
    public async Task IPeerRegistry_DefaultTryUpdatePeerStatusAsync_UpdatesRegisteredNonDeadPeersOnly()
    {
        var customRegistry = new CustomTestPeerRegistry();
        IPeerRegistry registry = customRegistry;

        var activePeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19801));
        var deadPeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19802));
        var unknownPeerId = new PeerId(Guid.NewGuid());

        await registry.AddOrUpdatePeerAsync(MeshId, activePeer, PeerStatus.Active, CancellationToken.None);
        await registry.AddOrUpdatePeerAsync(MeshId, deadPeer, PeerStatus.Dead, CancellationToken.None);

        // Unknown peer returns false
        (await registry.TryUpdatePeerStatusAsync(MeshId, unknownPeerId, PeerStatus.Suspect, CancellationToken.None)).ShouldBeFalse();

        // Same status returns false
        (await registry.TryUpdatePeerStatusAsync(MeshId, activePeer.Id, PeerStatus.Active, CancellationToken.None)).ShouldBeFalse();

        // Dead peer is not resurrected
        (await registry.TryUpdatePeerStatusAsync(MeshId, deadPeer.Id, PeerStatus.Suspect, CancellationToken.None)).ShouldBeFalse();
        (await registry.TryUpdatePeerStatusAsync(MeshId, deadPeer.Id, PeerStatus.Active, CancellationToken.None)).ShouldBeFalse();

        // Active -> Suspect -> Active transitions succeed
        (await registry.TryUpdatePeerStatusAsync(MeshId, activePeer.Id, PeerStatus.Suspect, CancellationToken.None)).ShouldBeTrue();
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(activePeer.Id);

        (await registry.TryUpdatePeerStatusAsync(MeshId, activePeer.Id, PeerStatus.Active, CancellationToken.None)).ShouldBeTrue();
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(activePeer.Id);
    }

    [Fact]
    public async Task AddP2pMesh_RegistersKeyedIPeerHealthReporterPerMesh()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh("MeshA");
        services.AddP2pMesh("MeshB");

        await using var provider = services.BuildServiceProvider();

        var reporterA = provider.GetRequiredKeyedService<IPeerHealthReporter>("MeshA");
        var reporterB = provider.GetRequiredKeyedService<IPeerHealthReporter>("MeshB");

        reporterA.ShouldBeOfType<PeerHealthReporter>();
        reporterB.ShouldBeOfType<PeerHealthReporter>();
        reporterA.ShouldNotBeSameAs(reporterB);
    }

    private sealed class CustomTestFailureDetector : IFailureDetector
    {
        public Task RecordHeartbeatAsync(PeerId peerId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<PeerStatus> EvaluatePeerHealthAsync(PeerId peerId, CancellationToken cancellationToken) =>
            Task.FromResult(PeerStatus.Active);
    }

    private sealed class CustomTestPeerRegistry : IPeerRegistry
    {
        private readonly Dictionary<PeerId, StoredPeer> peers = new();

        public Task AddOrUpdatePeerAsync(string meshId, PeerNode node, PeerStatus status, CancellationToken cancellationToken)
        {
            peers[node.Id] = new StoredPeer(node, status);
            return Task.CompletedTask;
        }

        public Task RemovePeerAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
        {
            peers.Remove(peerId);
            return Task.CompletedTask;
        }

        public Task<IEnumerable<PeerNode>> GetAllPeersAsync(string meshId, CancellationToken cancellationToken)
        {
            return Task.FromResult<IEnumerable<PeerNode>>(peers.Values.Select(p => p.Node).ToList());
        }

        public Task<IEnumerable<PeerNode>> GetPeersByStatusAsync(string meshId, PeerStatus status, CancellationToken cancellationToken)
        {
            return Task.FromResult<IEnumerable<PeerNode>>(peers.Values.Where(p => p.Status == status).Select(p => p.Node).ToList());
        }

        private readonly record struct StoredPeer(PeerNode Node, PeerStatus Status);
    }
}