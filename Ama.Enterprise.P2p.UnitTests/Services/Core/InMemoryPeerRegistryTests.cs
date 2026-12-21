namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class InMemoryPeerRegistryTests
{
    private const string TestMeshId = "TestMesh";
    private readonly Mock<IPeerTopologyObserver> observerMock;
    private readonly Mock<ILogger<InMemoryPeerRegistry>> loggerMock;
    private readonly InMemoryPeerRegistry registry;

    public InMemoryPeerRegistryTests()
    {
        observerMock = new Mock<IPeerTopologyObserver>();
        loggerMock = new Mock<ILogger<InMemoryPeerRegistry>>();
        registry = new InMemoryPeerRegistry([observerMock.Object], loggerMock.Object);
    }

    [Fact]
    public async Task AddOrUpdatePeerAsync_NewPeer_ShouldAddAndNotifyJoined()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        var node = new PeerNode(peerId, new TcpPeerEndpoint("localhost", 8080));

        // Act
        await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None);

        // Assert
        var peers = await registry.GetAllPeersAsync(TestMeshId, CancellationToken.None);
        peers.ShouldContain(node);

        observerMock.Verify(o => o.OnPeerJoinedAsync(TestMeshId, node, It.IsAny<CancellationToken>()), Times.Once);
        observerMock.Verify(o => o.OnPeerStatusChangedAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task AddOrUpdatePeerAsync_ExistingPeer_StatusChanged_ShouldNotifyStatusChange()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        var node = new PeerNode(peerId, new TcpPeerEndpoint("localhost", 8080));
        
        await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None);
        observerMock.Invocations.Clear();

        // Act
        await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Suspect, CancellationToken.None);

        // Assert
        observerMock.Verify(o => o.OnPeerJoinedAsync(It.IsAny<string>(), It.IsAny<PeerNode>(), It.IsAny<CancellationToken>()), Times.Never);
        observerMock.Verify(o => o.OnPeerStatusChangedAsync(TestMeshId, peerId, PeerStatus.Suspect, It.IsAny<CancellationToken>()), Times.Once);

        var suspectPeers = await registry.GetPeersByStatusAsync(TestMeshId, PeerStatus.Suspect, CancellationToken.None);
        suspectPeers.ShouldContain(node);
    }

    [Fact]
    public async Task RemovePeerAsync_ExistingPeer_ShouldRemoveAndNotifyDeparted()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        var node = new PeerNode(peerId, new TcpPeerEndpoint("localhost", 8080));
        
        await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None);
        observerMock.Invocations.Clear();

        // Act
        await registry.RemovePeerAsync(TestMeshId, peerId, CancellationToken.None);

        // Assert
        var peers = await registry.GetAllPeersAsync(TestMeshId, CancellationToken.None);
        peers.ShouldBeEmpty();

        observerMock.Verify(o => o.OnPeerDepartedAsync(TestMeshId, peerId, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task AddOrUpdatePeerAsync_EmptyGuid_ShouldThrowArgumentException()
    {
        // Arrange
        var peerId = new PeerId(Guid.Empty);
        var node = new PeerNode(peerId, new TcpPeerEndpoint("localhost", 8080));

        // Act & Assert
        await Should.ThrowAsync<ArgumentException>(async () => 
            await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None));
    }

    [Fact]
    public async Task TopologyVersion_IncrementsOnlyWhenPeerMembershipOrStatusChanges()
    {
        // Arrange
        var initialVersion = registry.TopologyVersion;
        initialVersion.ShouldBeGreaterThan(0);

        var peerId = new PeerId(Guid.NewGuid());
        var node = new PeerNode(peerId, new TcpPeerEndpoint("localhost", 8080));

        // Act 1 - Add new peer
        await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None);
        var afterJoinVersion = registry.TopologyVersion;
        afterJoinVersion.ShouldBeGreaterThan(initialVersion);

        // Act 2 - Update existing peer with identical status -> version must NOT advance
        await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None);
        registry.TopologyVersion.ShouldBe(afterJoinVersion);

        // Act 3 - Status transition Active -> Suspect -> version must advance
        await registry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Suspect, CancellationToken.None);
        var afterSuspectVersion = registry.TopologyVersion;
        afterSuspectVersion.ShouldBeGreaterThan(afterSuspectVersion - 1);
        afterSuspectVersion.ShouldBeGreaterThan(afterJoinVersion);

        // Act 4 - Remove peer -> version must advance
        await registry.RemovePeerAsync(TestMeshId, peerId, CancellationToken.None);
        var afterRemoveVersion = registry.TopologyVersion;
        afterRemoveVersion.ShouldBeGreaterThan(afterSuspectVersion);

        // Act 5 - Remove non-existent peer -> version must NOT advance
        await registry.RemovePeerAsync(TestMeshId, peerId, CancellationToken.None);
        registry.TopologyVersion.ShouldBe(afterRemoveVersion);
    }

    [Fact]
    public async Task AddOrUpdatePeerAsync_ExistingPeer_EndpointChanged_ShouldAdvanceVersionAndNotifyJoinedWithUpdatedEndpoint()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        var initialNode = new PeerNode(peerId, new TcpPeerEndpoint("localhost", 8080));
        var updatedNode = new PeerNode(peerId, new TcpPeerEndpoint("localhost", 9090));

        await registry.AddOrUpdatePeerAsync(TestMeshId, initialNode, PeerStatus.Active, CancellationToken.None);
        var beforeUpdateVersion = registry.TopologyVersion;
        observerMock.Invocations.Clear();

        // Act
        await registry.AddOrUpdatePeerAsync(TestMeshId, updatedNode, PeerStatus.Active, CancellationToken.None);

        // Assert
        registry.TopologyVersion.ShouldBeGreaterThan(beforeUpdateVersion);
        observerMock.Verify(o => o.OnPeerJoinedAsync(TestMeshId, updatedNode, It.IsAny<CancellationToken>()), Times.Once);
        observerMock.Verify(o => o.OnPeerStatusChangedAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task TryGetPeerAsync_And_TryGetPeerByEndpointAsync_ShouldIsolateMeshesAndTrackLifecycleTransitions()
    {
        const string meshA = "Mesh-A";
        const string meshB = "Mesh-B";

        var peerIdA = new PeerId(Guid.NewGuid());
        var endpointA1 = new TcpPeerEndpoint("10.0.0.1", 8001);
        var endpointA2 = new TcpPeerEndpoint("10.0.0.1", 8002);
        var nodeA1 = new PeerNode(peerIdA, endpointA1);
        var nodeA2 = new PeerNode(peerIdA, endpointA2);

        var peerIdB = new PeerId(Guid.NewGuid());
        var endpointB = new TcpPeerEndpoint("10.0.0.2", 9001);
        var nodeB = new PeerNode(peerIdB, endpointB);

        await registry.AddOrUpdatePeerAsync(meshA, nodeA1, PeerStatus.Active, CancellationToken.None);
        await registry.AddOrUpdatePeerAsync(meshB, nodeB, PeerStatus.Suspect, CancellationToken.None);

        // Mesh isolation checks
        (await registry.TryGetPeerAsync(meshA, peerIdA, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(nodeA1, PeerStatus.Active));
        (await registry.TryGetPeerAsync(meshA, peerIdB, CancellationToken.None)).ShouldBeNull();
        (await registry.TryGetPeerAsync(meshB, peerIdB, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(nodeB, PeerStatus.Suspect));
        (await registry.TryGetPeerAsync("UnknownMesh", peerIdA, CancellationToken.None)).ShouldBeNull();

        (await registry.TryGetPeerByEndpointAsync(meshA, endpointA1, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(nodeA1, PeerStatus.Active));
        (await registry.TryGetPeerByEndpointAsync(meshA, endpointB, CancellationToken.None)).ShouldBeNull();
        (await registry.TryGetPeerByEndpointAsync(meshB, endpointB, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(nodeB, PeerStatus.Suspect));

        // Status transition reflects in both indexes
        (await registry.TryUpdatePeerStatusAsync(meshA, peerIdA, PeerStatus.Suspect, CancellationToken.None)).ShouldBeTrue();
        (await registry.TryGetPeerAsync(meshA, peerIdA, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(nodeA1, PeerStatus.Suspect));
        (await registry.TryGetPeerByEndpointAsync(meshA, endpointA1, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(nodeA1, PeerStatus.Suspect));

        // Endpoint update removes old reverse index entry and registers new endpoint
        await registry.AddOrUpdatePeerAsync(meshA, nodeA2, PeerStatus.Active, CancellationToken.None);
        (await registry.TryGetPeerByEndpointAsync(meshA, endpointA1, CancellationToken.None)).ShouldBeNull();
        (await registry.TryGetPeerByEndpointAsync(meshA, endpointA2, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(nodeA2, PeerStatus.Active));

        // Pod restart endpoint takeover: new PeerId claims endpointA2 before old PeerId is removed
        var replacementPeerId = new PeerId(Guid.NewGuid());
        var replacementNode = new PeerNode(replacementPeerId, endpointA2);
        await registry.AddOrUpdatePeerAsync(meshA, replacementNode, PeerStatus.Active, CancellationToken.None);
        await registry.RemovePeerAsync(meshA, peerIdA, CancellationToken.None);

        (await registry.TryGetPeerAsync(meshA, peerIdA, CancellationToken.None)).ShouldBeNull();
        (await registry.TryGetPeerByEndpointAsync(meshA, endpointA2, CancellationToken.None)).ShouldBe(new PeerRegistryEntry(replacementNode, PeerStatus.Active));

        // Removal clears both indexes
        await registry.RemovePeerAsync(meshA, replacementPeerId, CancellationToken.None);
        (await registry.TryGetPeerAsync(meshA, replacementPeerId, CancellationToken.None)).ShouldBeNull();
        (await registry.TryGetPeerByEndpointAsync(meshA, endpointA2, CancellationToken.None)).ShouldBeNull();
    }

    [Fact]
    public async Task TryGetPeerAsync_And_TryGetPeerByEndpointAsync_ShouldValidateParameters()
    {
        var validPeerId = new PeerId(Guid.NewGuid());
        var validEndpoint = new TcpPeerEndpoint("127.0.0.1", 8080);

        await Should.ThrowAsync<ArgumentException>(async () =>
            await registry.TryGetPeerAsync(" ", validPeerId, CancellationToken.None));
        await Should.ThrowAsync<ArgumentException>(async () =>
            await registry.TryGetPeerAsync(TestMeshId, new PeerId(Guid.Empty), CancellationToken.None));

        await Should.ThrowAsync<ArgumentException>(async () =>
            await registry.TryGetPeerByEndpointAsync(string.Empty, validEndpoint, CancellationToken.None));
        await Should.ThrowAsync<ArgumentNullException>(async () =>
            await registry.TryGetPeerByEndpointAsync(TestMeshId, null!, CancellationToken.None));

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Should.ThrowAsync<OperationCanceledException>(async () =>
            await registry.TryGetPeerAsync(TestMeshId, validPeerId, cts.Token));
        await Should.ThrowAsync<OperationCanceledException>(async () =>
            await registry.TryGetPeerByEndpointAsync(TestMeshId, validEndpoint, cts.Token));
    }

    [Fact]
    public async Task IPeerRegistry_DefaultInterfaceLookups_ShouldFallbackToStatusAndAllPeersQueries()
    {
        var activeNode = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 7001));
        var suspectNode = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 7002));
        var deadNode = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 7003));

        IPeerRegistry customRegistry = new LegacyOnlyPeerRegistry(
            new Dictionary<PeerStatus, IReadOnlyList<PeerNode>>
            {
                [PeerStatus.Active] = [activeNode],
                [PeerStatus.Suspect] = [suspectNode],
                [PeerStatus.Dead] = [deadNode]
            });

        (await customRegistry.TryGetPeerAsync(TestMeshId, activeNode.Id, CancellationToken.None))
            .ShouldBe(new PeerRegistryEntry(activeNode, PeerStatus.Active));
        (await customRegistry.TryGetPeerAsync(TestMeshId, suspectNode.Id, CancellationToken.None))
            .ShouldBe(new PeerRegistryEntry(suspectNode, PeerStatus.Suspect));
        (await customRegistry.TryGetPeerAsync(TestMeshId, deadNode.Id, CancellationToken.None))
            .ShouldBe(new PeerRegistryEntry(deadNode, PeerStatus.Dead));
        (await customRegistry.TryGetPeerAsync(TestMeshId, new PeerId(Guid.NewGuid()), CancellationToken.None))
            .ShouldBeNull();

        (await customRegistry.TryGetPeerByEndpointAsync(TestMeshId, suspectNode.Endpoint, CancellationToken.None))
            .ShouldBe(new PeerRegistryEntry(suspectNode, PeerStatus.Suspect));
        (await customRegistry.TryGetPeerByEndpointAsync(TestMeshId, new TcpPeerEndpoint("127.0.0.1", 7999), CancellationToken.None))
            .ShouldBeNull();
    }

    [Fact]
    public async Task DirectMessageSender_ShouldPreferActiveMeshOverSuspect_FallbackToSuspect_AndSkipDeadPeers()
    {
        const string meshSuspect = "Mesh-Suspect";
        const string meshActive = "Mesh-Active";

        var targetPeerId = new PeerId(Guid.NewGuid());
        var suspectNode = new PeerNode(targetPeerId, new TcpPeerEndpoint("10.0.1.1", 8101));
        var activeNode = new PeerNode(targetPeerId, new TcpPeerEndpoint("10.0.1.2", 8102));

        await registry.AddOrUpdatePeerAsync(meshSuspect, suspectNode, PeerStatus.Suspect, CancellationToken.None);
        await registry.AddOrUpdatePeerAsync(meshActive, activeNode, PeerStatus.Active, CancellationToken.None);

        var suspectRouterMock = new Mock<ITransportRouter>();
        var activeRouterMock = new Mock<ITransportRouter>();
        var suspectHealthMock = new Mock<IPeerHealthReporter>();
        var activeHealthMock = new Mock<IPeerHealthReporter>();

        var services = new ServiceCollection();
        services.AddSingleton<IPeerRegistry>(registry);
        services.AddKeyedSingleton(meshSuspect, suspectRouterMock.Object);
        services.AddKeyedSingleton(meshActive, activeRouterMock.Object);
        services.AddKeyedSingleton(meshSuspect, suspectHealthMock.Object);
        services.AddKeyedSingleton(meshActive, activeHealthMock.Object);
        services.Configure<P2pNodeOptions>(meshSuspect, o => o.LocalPeerId = Guid.NewGuid());
        services.Configure<P2pNodeOptions>(meshActive, o => o.LocalPeerId = Guid.NewGuid());

        await using var sp = services.BuildServiceProvider();
        using var sender = new DirectMessageSender(
            sp,
            [new P2pMeshMetadata(meshSuspect), new P2pMeshMetadata(meshActive)],
            sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
            new Mock<ILogger<DirectMessageSender>>().Object);

        // 1. Cross-mesh send prefers Active mesh even when Suspect mesh comes first
        await sender.SendDirectAsync(targetPeerId, new byte[] { 1, 2, 3 }, CancellationToken.None);
        activeRouterMock.Verify(r => r.SendAsync(activeNode.Endpoint, It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Once);
        suspectRouterMock.Verify(r => r.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);

        // 2. When peer becomes Dead in meshActive, cross-mesh send falls back to Suspect in meshSuspect
        await registry.TryUpdatePeerStatusAsync(meshActive, targetPeerId, PeerStatus.Dead, CancellationToken.None);
        await sender.SendDirectAsync(targetPeerId, new byte[] { 4, 5 }, CancellationToken.None);
        suspectRouterMock.Verify(r => r.SendAsync(suspectNode.Endpoint, It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Once);

        // 3. Explicit-mesh send skips Dead peers
        activeRouterMock.Invocations.Clear();
        await sender.SendDirectAsync(meshActive, targetPeerId, new byte[] { 6 }, CancellationToken.None);
        activeRouterMock.Verify(r => r.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task PolicyEnforcingTransportRouter_ShouldResolvePeerByEndpointInO1AndEnforcePolicies()
    {
        var registeredPeerId = new PeerId(Guid.NewGuid());
        var registeredEndpoint = new TcpPeerEndpoint("10.0.2.1", 9100);
        var unregisteredEndpoint = new TcpPeerEndpoint("10.0.2.2", 9101);
        await registry.AddOrUpdatePeerAsync(TestMeshId, new PeerNode(registeredPeerId, registeredEndpoint), PeerStatus.Active, CancellationToken.None);

        var innerRouterMock = new Mock<ITransportRouter>();
        var sessionRegistryMock = new Mock<IPeerSessionRegistry>();
        sessionRegistryMock
            .Setup(s => s.GetSessionAsync(TestMeshId, registeredPeerId, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new SessionContext("session-admin", new Dictionary<string, string> { ["role"] = "admin" }, DateTimeOffset.UtcNow.AddHours(1)));

        var policyMock = new Mock<IMeshRoutingPolicy>();
        policyMock
            .Setup(p => p.EvaluateOutboundAsync(TestMeshId, It.IsAny<SessionContext>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var optionsMonitorMock = new Mock<IOptionsMonitor<SessionAuthenticatorOptions>>();
        optionsMonitorMock
            .Setup(o => o.Get(TestMeshId))
            .Returns(new SessionAuthenticatorOptions { RequireSession = true });

        var router = new PolicyEnforcingTransportRouter(
            TestMeshId,
            innerRouterMock.Object,
            [policyMock.Object],
            registry,
            sessionRegistryMock.Object,
            optionsMonitorMock.Object,
            new Mock<ILogger<PolicyEnforcingTransportRouter>>().Object);

        var message = new GossipMessage(
            TestMeshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(Guid.NewGuid()),
            1,
            GossipMessageType.Broadcast,
            null,
            new byte[] { 42 });

        // Registered endpoint with valid session passes policy and forwards to innerRouter
        await router.SendAsync(registeredEndpoint, message, CancellationToken.None);
        innerRouterMock.Verify(r => r.SendAsync(registeredEndpoint, message, It.IsAny<CancellationToken>()), Times.Once);

        // Unregistered endpoint is blocked when RequireSession = true
        await router.SendAsync(unregisteredEndpoint, message, CancellationToken.None);
        innerRouterMock.Verify(r => r.SendAsync(unregisteredEndpoint, It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task ServiceProvider_AddSingletonInMemoryPeerRegistry_ResolvesUnambiguouslyAndNotifiesDependentObserversLazily()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton<RegistryDependentObserver>();
        services.AddSingleton<IPeerTopologyObserver>(sp => sp.GetRequiredService<RegistryDependentObserver>());

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateOnBuild = true,
            ValidateScopes = true
        });

        var resolvedRegistry = provider.GetRequiredService<IPeerRegistry>();
        resolvedRegistry.ShouldBeOfType<InMemoryPeerRegistry>();

        var node = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 9200));
        await resolvedRegistry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None);

        var observer = provider.GetRequiredService<RegistryDependentObserver>();
        observer.PeerRegistry.ShouldBeSameAs(resolvedRegistry);
        observer.JoinedPeerIds.ShouldContain(node.Id);
    }

    [Fact]
    public async Task ServiceProvider_AddP2pMesh_ResolvesInMemoryPeerRegistryAndNotifiesObserversWithoutAmbiguity()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IMeterFactory, TestMeterFactory>();
        services.AddCrdt();
        services.AddP2pMesh(TestMeshId);

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateOnBuild = true,
            ValidateScopes = true
        });

        var resolvedRegistry = provider.GetRequiredService<IPeerRegistry>();
        resolvedRegistry.ShouldBeOfType<InMemoryPeerRegistry>();

        var node = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 9201));
        await resolvedRegistry.AddOrUpdatePeerAsync(TestMeshId, node, PeerStatus.Active, CancellationToken.None);

        var peers = await resolvedRegistry.GetAllPeersAsync(TestMeshId, CancellationToken.None);
        peers.ShouldContain(node);
    }

    private sealed class RegistryDependentObserver(IPeerRegistry peerRegistry) : IPeerTopologyObserver
    {
        public IPeerRegistry PeerRegistry { get; } = peerRegistry ?? throw new ArgumentNullException(nameof(peerRegistry));

        public List<PeerId> JoinedPeerIds { get; } = [];

        public Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
        {
            JoinedPeerIds.Add(node.Id);
            return Task.CompletedTask;
        }

        public Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class LegacyOnlyPeerRegistry(IReadOnlyDictionary<PeerStatus, IReadOnlyList<PeerNode>> peersByStatus) : IPeerRegistry
    {
        public Task AddOrUpdatePeerAsync(string meshId, PeerNode node, PeerStatus status, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task RemovePeerAsync(string meshId, PeerId peerId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<IEnumerable<PeerNode>> GetAllPeersAsync(string meshId, CancellationToken cancellationToken)
        {
            return Task.FromResult<IEnumerable<PeerNode>>(peersByStatus.Values.SelectMany(x => x).ToList());
        }

        public Task<IEnumerable<PeerNode>> GetPeersByStatusAsync(string meshId, PeerStatus status, CancellationToken cancellationToken)
        {
            return Task.FromResult<IEnumerable<PeerNode>>(
                peersByStatus.TryGetValue(status, out var list) ? list : Array.Empty<PeerNode>());
        }
    }

    private sealed class TestMeterFactory : IMeterFactory
    {
        private readonly List<Meter> meters = [];

        public Meter Create(MeterOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);

            var meter = new Meter(options);
            meters.Add(meter);
            return meter;
        }

        public void Dispose()
        {
            foreach (var meter in meters)
            {
                meter.Dispose();
            }

            meters.Clear();
        }
    }
}