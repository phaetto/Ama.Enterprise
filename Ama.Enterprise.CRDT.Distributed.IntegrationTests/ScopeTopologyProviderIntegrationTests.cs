namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using Ama.CRDT.Attributes;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Moq;
using Shouldly;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

[CrdtAotType(typeof(ScopeTopologyProviderIntegrationTests.TopologyTestState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class TopologyTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(ScopeTopologyProviderIntegrationTests.TopologyTestState))]
[JsonSerializable(typeof(CrdtDocument<ScopeTopologyProviderIntegrationTests.TopologyTestState>))]
public sealed partial class TopologyTestJsonContext : JsonSerializerContext
{
}

public sealed class ScopeTopologyProviderIntegrationTests : IAsyncDisposable
{
    private const string TestMeshId = "TestMesh";
    private readonly List<ServiceProvider> serviceProviders = new();
    private readonly List<IHostedService> startedHostedServices = new();

    public sealed class TopologyTestState
    {
        public string Id { get; set; } = "topo-doc";
        public Dictionary<string, string> DataMap { get; set; } = new(StringComparer.Ordinal);
    }

    public sealed class TestTopologyProvider : IScopeTopologyProvider
    {
        public HashSet<string> ExpectedPeers { get; } = new(StringComparer.OrdinalIgnoreCase);

        public ValueTask<bool> CanAcceptScopeFromPeerAsync(ScopeAccessContext context, CancellationToken cancellationToken = default)
        {
            return new ValueTask<bool>(!string.IsNullOrWhiteSpace(context.PeerNetworkId) && ExpectedPeers.Contains(context.PeerNetworkId));
        }

        public ValueTask<bool> CanReplicateScopeToPeerAsync(ScopeAccessContext context, CancellationToken cancellationToken = default)
        {
            return new ValueTask<bool>(!string.IsNullOrWhiteSpace(context.PeerNetworkId) && ExpectedPeers.Contains(context.PeerNetworkId));
        }
    }

    [IntegrationFact]
    public async Task Orchestrator_ProvideSnapshotAsync_ShouldRejectUnexpectedPeer()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var unexpectedPeerGuid = Guid.NewGuid();
        var expectedPeerGuid = Guid.NewGuid();
        
        topologyProvider.ExpectedPeers.Add(expectedPeerGuid.ToString()); // Only expected peer is allowed

        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("topo-doc", "topo-doc", CancellationToken.None);

        // Act - Request snapshot for unexpected peer
        await orchestrator.ProvideSnapshotAsync("topo-doc", "RemoteReplica", new PeerId(unexpectedPeerGuid), CancellationToken.None);

        // Assert - The orchestrator must drop the request preventing state leaks
        mockSender.Verify(p => p.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never());

        // Act - Request snapshot for expected peer
        await orchestrator.ProvideSnapshotAsync("topo-doc", "RemoteReplica", new PeerId(expectedPeerGuid), CancellationToken.None);

        // Assert - Expected peer receives the payload
        mockSender.Verify(p => p.SendDirectAsync(It.Is<PeerId>(id => id.Value == expectedPeerGuid), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Once());
    }

    [IntegrationFact]
    public async Task CrdtMaintenanceService_GMVVCalculation_ShouldIsolateShards()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var expectedPeerGuid = Guid.NewGuid();
        topologyProvider.ExpectedPeers.Add(expectedPeerGuid.ToString());

        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(s => s.GetRequiredService<MemoryCrdtStorage>()));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        
        // Populate multiple shard clocks
        var clusterTracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
        
        lock (context.ShardVersionVectors)
        {
            context.ShardVersionVectors["shard-A"] = new DottedVersionVector { Versions = { ["Replica1"] = 10 } };
            context.ShardVersionVectors["shard-B"] = new DottedVersionVector { Versions = { ["Replica1"] = 20 } };
        }

        var peerMap = new ShardVersionVectorMap();
        peerMap["shard-A"] = new DottedVersionVector { Versions = { ["Replica1"] = 10 } }; // In sync for shard A
        peerMap["shard-B"] = new DottedVersionVector { Versions = { ["Replica1"] = 1 } };  // Lagging for shard B
        
        clusterTracker.UpdatePeerState("ReplicaB", expectedPeerGuid.ToString(), peerMap);

        // Act - The maintenance loop calculates GMVV per shard
        var syncService = scope.ServiceProvider.GetRequiredService<IVersionVectorSyncService>();
        
        var vectorsA = clusterTracker.GetClusterStates().Select(s => s.TryGetValue("shard-A", out var v) ? v : new DottedVersionVector()).ToList();
        vectorsA.Add(context.ShardVersionVectors["shard-A"]);
        var gmvvA = syncService.CalculateGlobalMinimumVersionVector(vectorsA);

        var vectorsB = clusterTracker.GetClusterStates().Select(s => s.TryGetValue("shard-B", out var v) ? v : new DottedVersionVector()).ToList();
        vectorsB.Add(context.ShardVersionVectors["shard-B"]);
        var gmvvB = syncService.CalculateGlobalMinimumVersionVector(vectorsB);

        // Assert - Calculations evaluate strict isolation naturally avoiding mixed process bounds dynamically explicitly
        gmvvA["Replica1"].ShouldBe(10); // Both have 10
        gmvvB["Replica1"].ShouldBe(1);  // Min is 1
    }

    [IntegrationFact]
    public async Task Orchestrator_DispatchAntiEntropyStateAsync_OnlyTargetsExpectedPeers()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var unexpectedPeerGuid = Guid.NewGuid();
        var expectedPeerGuid = Guid.NewGuid();
        
        topologyProvider.ExpectedPeers.Add(expectedPeerGuid.ToString());

        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        // Populate the P2P registry with both expected and unexpected peers
        var peerRegistry = sp.GetRequiredService<IPeerRegistry>();
        
        // Use default PeerNode mappings
        var expectedNode = new PeerNode(new PeerId(expectedPeerGuid), new TcpPeerEndpoint("nice!", 69));
        var unexpectedNode = new PeerNode(new PeerId(unexpectedPeerGuid), new TcpPeerEndpoint("nice!", 69));

        await peerRegistry.AddOrUpdatePeerAsync(TestMeshId, expectedNode, PeerStatus.Active, CancellationToken.None);
        await peerRegistry.AddOrUpdatePeerAsync(TestMeshId, unexpectedNode, PeerStatus.Active, CancellationToken.None);

        // Drain initial join topology announcement triggered by CrdtTopologyObserver before resetting mock invocations.
        await WaitUntilAsync(
            async () =>
            {
                await orchestrator.FlushAsync(CancellationToken.None);
                return mockSender.Invocations.Count >= 1;
            },
            TimeSpan.FromSeconds(5),
            timeoutMessage: "Timed out waiting for initial expected-peer topology announcement.");
        mockSender.Invocations.Clear();

        // Act
        await orchestrator.DispatchAntiEntropyStateAsync(CancellationToken.None);

        // Assert - Ensure only the expected peer was selected as the target for the point-to-point generic state sync
        mockSender.Verify(p => p.SendDirectAsync(It.Is<PeerId>(id => id.Value == expectedPeerGuid), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Once());
        mockSender.Verify(p => p.SendDirectAsync(It.Is<PeerId>(id => id.Value == unexpectedPeerGuid), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never());
    }

    [IntegrationFact]
    public async Task CrdtMaintenanceService_ShouldCalculateGMVV_ExcludingUnexpectedPeers()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var expectedPeerGuid = Guid.NewGuid();
        var unexpectedPeerGuid = Guid.NewGuid();
        
        topologyProvider.ExpectedPeers.Add(expectedPeerGuid.ToString());

        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(s => s.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var clusterTracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("topo-doc", "topo-doc", CancellationToken.None);

        // Generate 5 operations locally, bumping the local DVV for Replica1 appropriately
        for (int i = 0; i < 5; i++)
        {
            var intent = new MapSetIntent($"key{i}", $"value{i}");
            await orchestrator.ApplyIntentAsync<TopologyTestState>("topo-doc", intent, "DataMap", CancellationToken.None);
        }

        var opsBeforeCheckpoint = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        opsBeforeCheckpoint.Count.ShouldBeGreaterThanOrEqualTo(5); // Including registry ops

        // Extract the overarching global clock identifying absolute boundaries.
        var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
        long currentClock = 0;
        lock (context.ShardVersionVectors)
        {
            if (context.ShardVersionVectors.TryGetValue("default", out var dvv))
            {
                currentClock = dvv.Versions.TryGetValue("Replica1", out var v) ? v : 0;
            }
        }

        // The expected peer has fully synced and matches our local state preventing amnesia limits.
        var expectedDvv = new DottedVersionVector();
        expectedDvv.Versions["Replica1"] = currentClock;
        clusterTracker.UpdatePeerState("ReplicaB", expectedPeerGuid.ToString(), new ShardVersionVectorMap { { "default", expectedDvv } });

        // The unexpected peer has NOT synced and is entirely lagging (Clock 0)
        var unexpectedDvv = new DottedVersionVector();
        clusterTracker.UpdatePeerState("ReplicaC", unexpectedPeerGuid.ToString(), new ShardVersionVectorMap { { "default", unexpectedDvv } });

        var maintenanceService = sp.GetServices<IHostedService>().OfType<CrdtMaintenanceService>().First();

        // Act - Trigger maintenance cycle evaluating GMVV math bounds
        await maintenanceService.StartAsync(CancellationToken.None);
        startedHostedServices.Add(maintenanceService);
        try
        {
            await WaitUntilAsync(
                async () =>
                {
                    var currentOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
                    return currentOps.Count < opsBeforeCheckpoint.Count &&
                           !currentOps.Any(o => o.DocumentId == "topo-doc");
                },
                TimeSpan.FromSeconds(10),
                timeoutMessage: "Timed out waiting for CrdtMaintenanceService to trim journaled operations using expected-peer GMVV.");
        }
        finally
        {
            await maintenanceService.StopAsync(CancellationToken.None);
            startedHostedServices.Remove(maintenanceService);
        }

        // Assert - If GMVV included ReplicaC, GMVV would be 0 and no operations would trim.
        // Because the TopologyProvider explicitly limits the causal matrix to expected peers (ReplicaB and Local),
        // the GMVV evaluates trimming the journal matching limits.
        var opsAfterCheckpoint = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();

        opsAfterCheckpoint.Count.ShouldBeLessThan(opsBeforeCheckpoint.Count);

        // Ensure the data operations were collected
        opsAfterCheckpoint.Any(o => o.DocumentId == "topo-doc").ShouldBeFalse();
    }

    [IntegrationFact]
    public async Task Orchestrator_DispatchAntiEntropyStateAsync_ExplicitUnexpectedPeerOverload_ShouldDropDispatch()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var unexpectedPeerGuid = Guid.NewGuid();

        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        // Act - Directly invoke the targeted PeerId overload with an unexpected peer and an empty PeerId
        await orchestrator.DispatchAntiEntropyStateAsync(new PeerId(unexpectedPeerGuid), CancellationToken.None);
        await orchestrator.DispatchAntiEntropyStateAsync(new PeerId(Guid.Empty), CancellationToken.None);

        // Assert - Neither call should dispatch a message over the network
        mockSender.Verify(p => p.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never());
    }

    [IntegrationFact]
    public async Task CrdtTopologyObserver_WhenUnexpectedPeerJoins_DropsInitialSync_AndStillSyncsWhenExpectedPeerJoins()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var unexpectedPeerGuid = Guid.NewGuid();
        var expectedPeerGuid = Guid.NewGuid();
        topologyProvider.ExpectedPeers.Add(expectedPeerGuid.ToString());

        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        await scope.Orchestrator.InitializeAsync(CancellationToken.None);

        var peerRegistry = sp.GetRequiredService<IPeerRegistry>();
        var observer = sp.GetServices<IPeerTopologyObserver>().OfType<Services.P2p.CrdtTopologyObserver>().Single();

        var unexpectedNode = new PeerNode(new PeerId(unexpectedPeerGuid), new TcpPeerEndpoint("127.0.0.1", 5001));
        await peerRegistry.AddOrUpdatePeerAsync(TestMeshId, unexpectedNode, PeerStatus.Active, CancellationToken.None);

        // Assert 1 - AddOrUpdatePeerAsync notifies CrdtTopologyObserver.OnPeerJoinedAsync, which drops the initial sync for the unexpected peer
        mockSender.Verify(p => p.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never());

        // Remove unexpected peer so the active peer count returns to 1 when the expected peer joins
        await peerRegistry.RemovePeerAsync(TestMeshId, unexpectedNode.Id, CancellationToken.None);

        var expectedNode = new PeerNode(new PeerId(expectedPeerGuid), new TcpPeerEndpoint("127.0.0.1", 5002));

        // Act 2 - Expected peer joins (AddOrUpdatePeerAsync invokes CrdtTopologyObserver.OnPeerJoinedAsync)
        await peerRegistry.AddOrUpdatePeerAsync(TestMeshId, expectedNode, PeerStatus.Active, CancellationToken.None);

        // Assert 2 - Expected peer receives the targeted anti-entropy state sync once
        mockSender.Verify(p => p.SendDirectAsync(It.Is<PeerId>(id => id.Value == expectedPeerGuid), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Once());
    }

    [IntegrationFact]
    public async Task CrdtTopologyObserver_WhenPeerLeaves_UnmapsNetworkSessionIdWhilePreservingPeerDvvState()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var peerGuid = Guid.NewGuid();
        topologyProvider.ExpectedPeers.Add(peerGuid.ToString());

        var sp = BuildNode("Replica1", topologyProvider);
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        await scope.Orchestrator.InitializeAsync(CancellationToken.None);

        var dvv = new DottedVersionVector();
        dvv.Versions["ReplicaRemote"] = 42;
        scope.ClusterTracker.UpdatePeerState("ReplicaRemote", peerGuid.ToString(), new ShardVersionVectorMap { { "default", dvv } });

        var observer = sp.GetServices<IPeerTopologyObserver>().OfType<Services.P2p.CrdtTopologyObserver>().Single();
        var peerNode = new PeerNode(new PeerId(peerGuid), new TcpPeerEndpoint("127.0.0.1", 5003));

        // Act
        await observer.OnPeerDepartedAsync(TestMeshId, peerNode.Id, CancellationToken.None);

        // Assert - Ephemeral network session mapping is removed, but the replica's DVV state remains preserved
        scope.ClusterTracker.GetReplicaIdByPeerId(peerGuid.ToString()).ShouldBeNull();
        scope.ClusterTracker.GetPeerIdByReplicaId("ReplicaRemote").ShouldBeNull();

        var preservedStates = scope.ClusterTracker.GetClusterStates();
        preservedStates.Count.ShouldBe(1);
        preservedStates[0]["default"].Versions["ReplicaRemote"].ShouldBe(42);
    }

    [IntegrationFact]
    public async Task CrdtTopologyObserver_WhenEventsArriveForUnregisteredMeshId_IgnoresPeerJoinAndDepart()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var peerGuid = Guid.NewGuid();
        topologyProvider.ExpectedPeers.Add(peerGuid.ToString());

        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        await scope.Orchestrator.InitializeAsync(CancellationToken.None);

        var dvv = new DottedVersionVector();
        dvv.Versions["ReplicaRemote"] = 10;
        scope.ClusterTracker.UpdatePeerState("ReplicaRemote", peerGuid.ToString(), new ShardVersionVectorMap { { "default", dvv } });

        var observer = sp.GetServices<IPeerTopologyObserver>().OfType<Services.P2p.CrdtTopologyObserver>().Single();
        var peerNode = new PeerNode(new PeerId(peerGuid), new TcpPeerEndpoint("127.0.0.1", 5004));

        // Act - Trigger join and depart on a mesh ID ("OtherUnmappedMesh") not bound to Replica1
        await observer.OnPeerJoinedAsync("OtherUnmappedMesh", peerNode, CancellationToken.None);
        await observer.OnPeerDepartedAsync("OtherUnmappedMesh", peerNode.Id, CancellationToken.None);

        // Assert - Neither anti-entropy dispatch nor session unmapping occurred on Replica1's scope
        mockSender.Verify(p => p.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never());
        scope.ClusterTracker.GetReplicaIdByPeerId(peerGuid.ToString()).ShouldBe("ReplicaRemote");
    }

    [IntegrationFact]
    public async Task CrdtP2pPayloadHandler_WhenUnexpectedPeerSendsSyncPatchOrSnapshot_DropsPayloadsBeforeMutatingClusterOrDocuments()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var unexpectedPeerGuid = Guid.NewGuid();
        var expectedPeerGuid = Guid.NewGuid();
        topologyProvider.ExpectedPeers.Add(expectedPeerGuid.ToString());

        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("topo-doc", "topo-doc", CancellationToken.None);

        // Build valid payloads on a separate remote node
        var remoteSp = BuildNode("UnauthorizedReplica", new TestTopologyProvider());
        var remoteScope = remoteSp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("UnauthorizedReplica");
        await remoteScope.Orchestrator.InitializeAsync(CancellationToken.None);
        await remoteScope.Orchestrator.CreateDocumentAsync("topo-doc", "topo-doc", CancellationToken.None);
        await remoteScope.Orchestrator.ApplyIntentAsync<TopologyTestState>("topo-doc", new MapSetIntent("InjectedKey", "InjectedVal"), nameof(TopologyTestState.DataMap), CancellationToken.None);

        var serializer = sp.GetRequiredService<Ama.CRDT.Services.Serialization.ICrdtSerializer>();
        var handler = sp.GetRequiredKeyedService<IApplicationPayloadHandler>(TestMeshId);
        var unexpectedPeerId = new PeerId(unexpectedPeerGuid);

        // 1. CrdtSync from unexpected peer
        var remoteGlobalState = await remoteScope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>().GetFullSnapshotAsync(CancellationToken.None);
        var syncMsg = new CrdtStateSyncMessage("UnauthorizedReplica", remoteGlobalState);
        var syncWrapper = new CrdtMessageWrapper("Cluster", "CrdtSync", serializer.SerializeToBytes(syncMsg), "UnauthorizedReplica");

        // 2. CrdtPatch from unexpected peer
        var remoteOps = (await remoteScope.Storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync())
            .Where(o => o.DocumentId.ToString().Contains("topo-doc", StringComparison.Ordinal))
            .Select(o => o.Operation)
            .ToArray();
        var patchMsg = new CrdtPatchMessage("UnauthorizedReplica", new CrdtPatch(remoteOps));
        var patchWrapper = new CrdtMessageWrapper("topo-doc", "CrdtPatch", serializer.SerializeToBytes(patchMsg), "UnauthorizedReplica", "topo-doc");

        // 3. CrdtSnapshot from unexpected peer
        var remoteDoc = remoteScope.Orchestrator.TryGetLocalDocument<TopologyTestState>("topo-doc")!;
        var snapDto = await remoteDoc.GetSnapshotDataAsync(CancellationToken.None);
        var snapMsg = new CrdtSnapshotMessage("UnauthorizedReplica", snapDto.SnapshotData, snapDto.GlobalState);
        var snapWrapper = new CrdtMessageWrapper("topo-doc", "CrdtSnapshot", serializer.SerializeToBytes(snapMsg), "UnauthorizedReplica", "topo-doc");

        // Act
        await handler.HandlePayloadAsync(TestMeshId, unexpectedPeerId, serializer.SerializeToBytes(syncWrapper), CancellationToken.None);
        await handler.HandlePayloadAsync(TestMeshId, unexpectedPeerId, serializer.SerializeToBytes(patchWrapper), CancellationToken.None);
        await handler.HandlePayloadAsync(TestMeshId, unexpectedPeerId, serializer.SerializeToBytes(snapWrapper), CancellationToken.None);

        // Assert - Unexpected peer was never registered in ClusterTracker, no sync response was sent, and document state remained untouched
        scope.ClusterTracker.GetClusterStates().ShouldBeEmpty();
        scope.ClusterTracker.GetPeerIdByReplicaId("UnauthorizedReplica").ShouldBeNull();
        mockSender.Verify(p => p.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never());

        var localState = await orchestrator.GetDocumentStateAsync<TopologyTestState>("topo-doc", CancellationToken.None);
        localState.Data.DataMap.ShouldBeEmpty();

        // Act 2 - Expected peer sends the same patch
        var expectedPeerId = new PeerId(expectedPeerGuid);
        await handler.HandlePayloadAsync(TestMeshId, expectedPeerId, serializer.SerializeToBytes(patchWrapper), CancellationToken.None);

        // Assert 2 - Expected peer payload is processed and applied
        var updatedState = await orchestrator.GetDocumentStateAsync<TopologyTestState>("topo-doc", CancellationToken.None);
        updatedState.Data.DataMap.ShouldContainKeyAndValue("InjectedKey", "InjectedVal");
    }

    [IntegrationFact]
    public async Task AntiEntropyAndShardDistribution_ShouldExcludePeersInUnboundMeshesAndUnexpectedPeersFromWorkloadAndHashRing()
    {
        // Arrange
        var topologyProvider = new TestTopologyProvider();
        var boundPeerGuid = Guid.NewGuid();
        var unboundMeshPeerGuid = Guid.NewGuid();
        var revokedPeerGuid = Guid.NewGuid();

        // Both boundPeerGuid and unboundMeshPeerGuid are allowed by the topology provider,
        // but unboundMeshPeerGuid is only connected on "UnboundMesh" (not bound to Replica1).
        topologyProvider.ExpectedPeers.Add(boundPeerGuid.ToString());
        topologyProvider.ExpectedPeers.Add(unboundMeshPeerGuid.ToString());

        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", topologyProvider, services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.EnableSharding = true;
                opt.ShardReplicationFactor = 1;
            });
            services.AddSingleton(new P2pMeshMetadata("UnboundMesh"));
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        var peerRegistry = sp.GetRequiredService<IPeerRegistry>();
        await peerRegistry.AddOrUpdatePeerAsync(
            "UnboundMesh",
            new PeerNode(new PeerId(unboundMeshPeerGuid), new TcpPeerEndpoint("127.0.0.1", 6101)),
            PeerStatus.Active,
            CancellationToken.None);

        await peerRegistry.AddOrUpdatePeerAsync(
            TestMeshId,
            new PeerNode(new PeerId(revokedPeerGuid), new TcpPeerEndpoint("127.0.0.1", 6102)),
            PeerStatus.Active,
            CancellationToken.None);

        // Register a previously tracked peer whose permissions were revoked, with a large DVV gap (1000 ops behind)
        scope.ClusterTracker.UpdatePeerState(
            "RevokedReplica",
            revokedPeerGuid.ToString(),
            new ShardVersionVectorMap
            {
                ["default"] = new DottedVersionVector { Versions = { ["RevokedReplica"] = 1000 } }
            });

        mockSender.Invocations.Clear();

        // Act 1 - Dispatch anti-entropy when only an unbound mesh peer and an unexpected bound-mesh peer exist
        var workload = await orchestrator.EvaluateAndDispatchAntiEntropyStateAsync(CancellationToken.None);

        // Assert 1 - No sync sent to unbound mesh peer or revoked peer, and revoked peer's 1000-item gap is ignored
        mockSender.Verify(p => p.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never());
        workload.EstimatedPendingSyncItems.ShouldBe(0);

        // Act 2 - Check consistent hash ring targets while RevokedReplica is active in IPeerRegistry on TestMeshId
        var distributionManager = scope.ServiceProvider.GetRequiredService<IShardDistributionManager>();
        var targets = await distributionManager.GetTargetNodesForShardAsync("user-shard-1", CancellationToken.None);

        // Assert 2 - RevokedReplica must not be included in the hash ring even though its network peer is Active in IPeerRegistry
        // Assert - RevokedReplica must not be included in the hash ring even though its network peer is Active in IPeerRegistry
        targets.ShouldNotContain("RevokedReplica");
        targets.ShouldContain("Replica1");
    }

    public sealed class RoleAndRegionScopeAccessPolicy : IScopeTopologyProvider
    {
        private readonly string localRole;
        private readonly string localRegion;
        private readonly IReadOnlyDictionary<string, (string Role, string Region)> peerSessions;

        public RoleAndRegionScopeAccessPolicy(
            string localRole,
            string localRegion,
            IReadOnlyDictionary<string, (string Role, string Region)> peerSessions)
        {
            this.localRole = localRole;
            this.localRegion = localRegion;
            this.peerSessions = peerSessions;
        }

        public ValueTask<bool> CanAcceptScopeFromPeerAsync(ScopeAccessContext context, CancellationToken cancellationToken = default)
        {
            if (!peerSessions.TryGetValue(context.PeerNetworkId, out var remote))
            {
                return new ValueTask<bool>(false);
            }

            return new ValueTask<bool>(
                IsNodeAuthorizedForScope(localRole, localRegion, context.ScopeId) &&
                IsNodeAuthorizedForScope(remote.Role, remote.Region, context.ScopeId));
        }

        public ValueTask<bool> CanReplicateScopeToPeerAsync(ScopeAccessContext context, CancellationToken cancellationToken = default)
        {
            if (!peerSessions.TryGetValue(context.PeerNetworkId, out var remote))
            {
                return new ValueTask<bool>(false);
            }

            return new ValueTask<bool>(
                IsNodeAuthorizedForScope(localRole, localRegion, context.ScopeId) &&
                IsNodeAuthorizedForScope(remote.Role, remote.Region, context.ScopeId));
        }

        private static bool IsNodeAuthorizedForScope(string role, string region, string scopeId)
        {
            var dash = scopeId.IndexOf('-', StringComparison.Ordinal);
            if (dash <= 0) return true;

            var scopeRegion = scopeId[..dash];
            var remainder = scopeId[(dash + 1)..];
            var secondDash = remainder.IndexOf('-', StringComparison.Ordinal);
            var scopeRole = secondDash > 0 ? remainder[..secondDash] : remainder;

            var isServer = string.IsNullOrEmpty(role);
            if (!isServer &&
                !string.Equals(scopeRole, "shared", StringComparison.OrdinalIgnoreCase) &&
                !string.Equals(role, scopeRole, StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }

            if (string.Equals(scopeRegion, "eu", StringComparison.OrdinalIgnoreCase))
            {
                return string.Equals(region, "EU", StringComparison.OrdinalIgnoreCase);
            }

            if (string.Equals(scopeRegion, "us", StringComparison.OrdinalIgnoreCase))
            {
                return string.Equals(region, "US", StringComparison.OrdinalIgnoreCase) ||
                       string.Equals(region, "EU", StringComparison.OrdinalIgnoreCase);
            }

            return false;
        }
    }

    [IntegrationFact]
    public async Task DynamicReplicaScopes_ShouldIsolateUserAndAdminOnSameServer_AndReplicateUsToEuAcrossMeshesWhileBlockingEuToUs()
    {
        // Arrange: 5 physical nodes across 2 meshes ("server" and "user"):
        // - UserUS   (Role="user",  Region="US", Mesh="user")
        // - ServerUS (Role="",      Region="US", Mesh="server", "user")
        // - ServerEU (Role="",      Region="EU", Mesh="server", "user")
        // - UserEU   (Role="user",  Region="EU", Mesh="user")
        // - AdminEU  (Role="admin", Region="EU", Mesh="user")
        var peerUserUs = new PeerId(Guid.NewGuid());
        var peerServerUs = new PeerId(Guid.NewGuid());
        var peerServerEu = new PeerId(Guid.NewGuid());
        var peerUserEu = new PeerId(Guid.NewGuid());
        var peerAdminEu = new PeerId(Guid.NewGuid());

        var peerDirectory = new Dictionary<string, (string Role, string Region)>(StringComparer.OrdinalIgnoreCase)
        {
            [peerUserUs.Value.ToString()] = ("user", "US"),
            [peerServerUs.Value.ToString()] = (string.Empty, "US"),
            [peerServerEu.Value.ToString()] = (string.Empty, "EU"),
            [peerUserEu.Value.ToString()] = ("user", "EU"),
            [peerAdminEu.Value.ToString()] = ("admin", "EU")
        };

        var nodesByPeerId = new Dictionary<Guid, IServiceProvider>();

        IServiceProvider CreateMultiScopeNode(string hostReplicaId, PeerId localPeerId, string role, string region, string[] meshes)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddMetrics();
            services.AddDistributedCrdtCore(opt =>
            {
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 0;
                opt.EnableGracefulShutdown = false;
                opt.WatchAzureWebJobsShutdownFile = false;
                opt.ThrowOnCrossStripeSynchronousWait = true;
                opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
                opt.EnableStripeWatchdog = false;
                opt.CommandStripeCount = 8;
            });
            services.AddCrdt()
                .AddCrdtAotContext(new TopologyTestAotContext())
                .AddCrdtJsonTypeInfoResolver(TopologyTestJsonContext.Default);
            services.AddDistributedDocumentType<TopologyTestState>("topo-doc");
            services.AddDistributedCrdtReplica(hostReplicaId, meshes);

            var policy = new RoleAndRegionScopeAccessPolicy(role, region, peerDirectory);
            services.Replace(ServiceDescriptor.Scoped<IScopeTopologyProvider>(_ => policy));

            services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
            foreach (var m in meshes)
            {
                services.AddSingleton(new P2pMeshMetadata(m));
            }

            var mockSender = new Mock<IDirectMessageSender>();
            mockSender
                .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns<PeerId, ReadOnlyMemory<byte>, CancellationToken>(async (targetId, payload, ct) =>
                {
                    if (nodesByPeerId.TryGetValue(targetId.Value, out var targetSp))
                    {
                        var handler = targetSp.GetKeyedService<IApplicationPayloadHandler>("user")
                                      ?? targetSp.GetRequiredKeyedService<IApplicationPayloadHandler>("server");
                        await handler.HandlePayloadAsync("user", localPeerId, payload, ct);
                    }
                });

            mockSender
                .Setup(s => s.SendDirectAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns<string, PeerId, ReadOnlyMemory<byte>, CancellationToken>(async (mesh, targetId, payload, ct) =>
                {
                    if (nodesByPeerId.TryGetValue(targetId.Value, out var targetSp))
                    {
                        var handler = targetSp.GetKeyedService<IApplicationPayloadHandler>(mesh)
                                      ?? targetSp.GetKeyedService<IApplicationPayloadHandler>("user")
                                      ?? targetSp.GetRequiredKeyedService<IApplicationPayloadHandler>("server");
                        await handler.HandlePayloadAsync(mesh, localPeerId, payload, ct);
                    }
                });

            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
            services.Replace(ServiceDescriptor.Singleton(Mock.Of<IP2pAlgorithm>()));

            var sp = services.BuildServiceProvider();
            serviceProviders.Add(sp);
            nodesByPeerId[localPeerId.Value] = sp;
            return sp;
        }

        var spUserUs = CreateMultiScopeNode("node-user-us", peerUserUs, "user", "US", ["user"]);
        var spServerUs = CreateMultiScopeNode("node-server-us", peerServerUs, string.Empty, "US", ["server", "user"]);
        var spServerEu = CreateMultiScopeNode("node-server-eu", peerServerEu, string.Empty, "EU", ["server", "user"]);
        var spUserEu = CreateMultiScopeNode("node-user-eu", peerUserEu, "user", "EU", ["user"]);
        var spAdminEu = CreateMultiScopeNode("node-admin-eu", peerAdminEu, "admin", "EU", ["user"]);

        // Wire physical mesh connections:
        // UserUS <-> ServerUS ("user" mesh)
        await spUserUs.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("user", new PeerNode(peerServerUs, new TcpPeerEndpoint("127.0.0.1", 7001)), PeerStatus.Active, CancellationToken.None);
        await spServerUs.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("user", new PeerNode(peerUserUs, new TcpPeerEndpoint("127.0.0.1", 7002)), PeerStatus.Active, CancellationToken.None);

        // ServerUS <-> ServerEU ("server" mesh)
        await spServerUs.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("server", new PeerNode(peerServerEu, new TcpPeerEndpoint("127.0.0.1", 7003)), PeerStatus.Active, CancellationToken.None);
        await spServerEu.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("server", new PeerNode(peerServerUs, new TcpPeerEndpoint("127.0.0.1", 7004)), PeerStatus.Active, CancellationToken.None);

        // ServerEU <-> UserEU and AdminEU ("user" mesh)
        await spServerEu.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("user", new PeerNode(peerUserEu, new TcpPeerEndpoint("127.0.0.1", 7005)), PeerStatus.Active, CancellationToken.None);
        await spUserEu.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("user", new PeerNode(peerServerEu, new TcpPeerEndpoint("127.0.0.1", 7006)), PeerStatus.Active, CancellationToken.None);
        await spServerEu.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("user", new PeerNode(peerAdminEu, new TcpPeerEndpoint("127.0.0.1", 7007)), PeerStatus.Active, CancellationToken.None);
        await spAdminEu.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("user", new PeerNode(peerServerEu, new TcpPeerEndpoint("127.0.0.1", 7008)), PeerStatus.Active, CancellationToken.None);

        // Act 1: User (EU) creates "eu-user-list" in scope "eu-user"
        var userEuScope = await spUserEu.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("eu-user", "node-user-eu", CancellationToken.None);
        await userEuScope.Orchestrator.CreateDocumentAsync("eu-user-list", "topo-doc", CancellationToken.None);
        await userEuScope.Orchestrator.ApplyIntentAsync<TopologyTestState>("eu-user-list", new MapSetIntent("task1", "from-eu-user"), nameof(TopologyTestState.DataMap), CancellationToken.None);
        await userEuScope.Orchestrator.FlushAsync(CancellationToken.None);
        foreach (var obs in userEuScope.ServiceProvider.GetServices<Services.Observers.IDocumentPatchObserver>())
        {
            await obs.FlushAsync(CancellationToken.None);
        }

        // Assert 1:
        // - Server (EU) receives "eu-user-list" inside its isolated "eu-user" scope
        // - Admin (EU) does NOT receive the "eu-user" scope or "eu-user-list"
        // - Server (US) and User (US) do NOT receive "eu-user" (EU data stays in EU)
        var serverEuScopeManager = spServerEu.GetRequiredService<DistributedCrdtScopeManager>();
        serverEuScopeManager.TryGetScope("eu-user", out var serverEuUserScope).ShouldBeTrue();
        (await serverEuUserScope!.Orchestrator.DocumentExistsAsync("eu-user-list", CancellationToken.None)).ShouldBeTrue();

        var adminEuScopeManager = spAdminEu.GetRequiredService<DistributedCrdtScopeManager>();
        adminEuScopeManager.TryGetScope("eu-user", out _).ShouldBeFalse();

        var serverUsScopeManager = spServerUs.GetRequiredService<DistributedCrdtScopeManager>();
        serverUsScopeManager.TryGetScope("eu-user", out _).ShouldBeFalse();

        // Act 2: User (US) creates "us-user-list" in scope "us-user"
        var userUsScope = await spUserUs.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("us-user", "node-user-us", CancellationToken.None);
        await userUsScope.Orchestrator.CreateDocumentAsync("us-user-list", "topo-doc", CancellationToken.None);
        await userUsScope.Orchestrator.ApplyIntentAsync<TopologyTestState>("us-user-list", new MapSetIntent("us-task", "from-us-user"), nameof(TopologyTestState.DataMap), CancellationToken.None);
        await userUsScope.Orchestrator.FlushAsync(CancellationToken.None);
        foreach (var obs in userUsScope.ServiceProvider.GetServices<Services.Observers.IDocumentPatchObserver>())
        {
            await obs.FlushAsync(CancellationToken.None);
        }

        // Assert 2: "us-user-list" bridges across User (US) ->["user" mesh]-> Server (US) ->["server" mesh]-> Server (EU) ->["user" mesh]-> User (EU),
        // while Admin (EU) never receives "us-user"!
        serverUsScopeManager.TryGetScope("us-user", out var serverUsUserScope).ShouldBeTrue();
        (await serverUsUserScope!.Orchestrator.DocumentExistsAsync("us-user-list", CancellationToken.None)).ShouldBeTrue();

        serverEuScopeManager.TryGetScope("us-user", out var serverEuUsUserScope).ShouldBeTrue();
        (await serverEuUsUserScope!.Orchestrator.DocumentExistsAsync("us-user-list", CancellationToken.None)).ShouldBeTrue();

        var userEuScopeManager = spUserEu.GetRequiredService<DistributedCrdtScopeManager>();
        userEuScopeManager.TryGetScope("us-user", out var userEuUsScope).ShouldBeTrue();
        (await userEuUsScope!.Orchestrator.DocumentExistsAsync("us-user-list", CancellationToken.None)).ShouldBeTrue();
        var userEuUsDoc = await userEuUsScope.Orchestrator.GetDocumentStateAsync<TopologyTestState>("us-user-list", CancellationToken.None);
        userEuUsDoc.Data.DataMap.ShouldContainKeyAndValue("us-task", "from-us-user");

        adminEuScopeManager.TryGetScope("us-user", out _).ShouldBeFalse();
    }

    [IntegrationFact]
    public async Task DefaultHostReplicaScopes_WhenRelayingAcrossMultipleMeshes_ShouldNotStampHostReplicaIdAsWireScopeIdOrSpawnPhantomScopes()
    {
        // Arrange: 3 nodes across 2 meshes ("mesh1" and "mesh2") using only their default host replica scopes
        // ("node-a", "node-b", "node-c") without any dynamic compartment scopes.
        // Node A (mesh1) <-> Node B (mesh1, mesh2) <-> Node C (mesh2)
        var peerA = new PeerId(Guid.NewGuid());
        var peerB = new PeerId(Guid.NewGuid());
        var peerC = new PeerId(Guid.NewGuid());

        var nodesByPeerId = new Dictionary<Guid, IServiceProvider>();

        IServiceProvider CreateDefaultReplicaNode(string hostReplicaId, PeerId localPeerId, string[] meshes)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddMetrics();
            services.AddDistributedCrdtCore(opt =>
            {
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 0;
                opt.EnableGracefulShutdown = false;
                opt.WatchAzureWebJobsShutdownFile = false;
                opt.ThrowOnCrossStripeSynchronousWait = true;
                opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
                opt.EnableStripeWatchdog = false;
                opt.CommandStripeCount = 8;
            });
            services.AddCrdt()
                .AddCrdtAotContext(new TopologyTestAotContext())
                .AddCrdtJsonTypeInfoResolver(TopologyTestJsonContext.Default);
            services.AddDistributedDocumentType<TopologyTestState>("topo-doc");
            services.AddDistributedCrdtReplica(hostReplicaId, meshes);

            services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
            foreach (var m in meshes)
            {
                services.AddSingleton(new P2pMeshMetadata(m));
            }

            var mockSender = new Mock<IDirectMessageSender>();
            mockSender
                .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns<PeerId, ReadOnlyMemory<byte>, CancellationToken>(async (targetId, payload, ct) =>
                {
                    if (nodesByPeerId.TryGetValue(targetId.Value, out var targetSp))
                    {
                        var handler = targetSp.GetKeyedService<IApplicationPayloadHandler>(meshes[0])!;
                        await handler.HandlePayloadAsync(meshes[0], localPeerId, payload, ct);
                    }
                });

            mockSender
                .Setup(s => s.SendDirectAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns<string, PeerId, ReadOnlyMemory<byte>, CancellationToken>(async (mesh, targetId, payload, ct) =>
                {
                    if (nodesByPeerId.TryGetValue(targetId.Value, out var targetSp))
                    {
                        var handler = targetSp.GetRequiredKeyedService<IApplicationPayloadHandler>(mesh);
                        await handler.HandlePayloadAsync(mesh, localPeerId, payload, ct);
                    }
                });

            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
            services.Replace(ServiceDescriptor.Singleton(Mock.Of<IP2pAlgorithm>()));

            var sp = services.BuildServiceProvider();
            serviceProviders.Add(sp);
            nodesByPeerId[localPeerId.Value] = sp;
            return sp;
        }

        var spA = CreateDefaultReplicaNode("node-a", peerA, ["mesh1"]);
        var spB = CreateDefaultReplicaNode("node-b", peerB, ["mesh1", "mesh2"]);
        var spC = CreateDefaultReplicaNode("node-c", peerC, ["mesh2"]);

        await spA.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("mesh1", new PeerNode(peerB, new TcpPeerEndpoint("127.0.0.1", 8001)), PeerStatus.Active, CancellationToken.None);
        await spB.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("mesh1", new PeerNode(peerA, new TcpPeerEndpoint("127.0.0.1", 8002)), PeerStatus.Active, CancellationToken.None);

        await spB.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("mesh2", new PeerNode(peerC, new TcpPeerEndpoint("127.0.0.1", 8003)), PeerStatus.Active, CancellationToken.None);
        await spC.GetRequiredService<IPeerRegistry>().AddOrUpdatePeerAsync("mesh2", new PeerNode(peerB, new TcpPeerEndpoint("127.0.0.1", 8004)), PeerStatus.Active, CancellationToken.None);

        var scopeA = await spA.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("node-a", cancellationToken: CancellationToken.None);
        var scopeB = await spB.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("node-b", cancellationToken: CancellationToken.None);
        var scopeC = await spC.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("node-c", cancellationToken: CancellationToken.None);

        // Act: Node A writes to its default host replica scope ("node-a").
        // Node B receives it in its default host replica scope ("node-b") and relays it to Node C on "mesh2".
        await scopeA.Orchestrator.CreateDocumentAsync("default-doc", "topo-doc", CancellationToken.None);
        await scopeA.Orchestrator.ApplyIntentAsync<TopologyTestState>("default-doc", new MapSetIntent("k1", "v1"), nameof(TopologyTestState.DataMap), CancellationToken.None);
        await scopeA.Orchestrator.FlushAsync(CancellationToken.None);
        foreach (var obs in scopeA.ServiceProvider.GetServices<Services.Observers.IDocumentPatchObserver>())
        {
            await obs.FlushAsync(CancellationToken.None);
        }

        // Assert: Node C must receive "default-doc" in its own default host replica scope ("node-c")
        // and must NOT spawn a phantom "node-c@node-b" (scope "node-b") scope!
        var scopeManagerC = spC.GetRequiredService<DistributedCrdtScopeManager>();
        scopeManagerC.TryGetScope("node-b", out _).ShouldBeFalse();
        scopeManagerC.GetActiveScopes().Count.ShouldBe(1);

        (await scopeC.Orchestrator.DocumentExistsAsync("default-doc", CancellationToken.None)).ShouldBeTrue();
        var docC = await scopeC.Orchestrator.GetDocumentStateAsync<TopologyTestState>("default-doc", CancellationToken.None);
        docC.Data.DataMap.ShouldContainKeyAndValue("k1", "v1");
    }

    public async ValueTask DisposeAsync()
    {
        for (int i = startedHostedServices.Count - 1; i >= 0; i--)
        {
            try
            {
                await startedHostedServices[i].StopAsync(CancellationToken.None);
            }
            catch
            {
            }
        }

        startedHostedServices.Clear();

        for (int i = serviceProviders.Count - 1; i >= 0; i--)
        {
            try
            {
                await serviceProviders[i].DisposeAsync();
            }
            catch
            {
            }
        }

        serviceProviders.Clear();
    }

    private IServiceProvider BuildNode(string replicaId, TestTopologyProvider topologyProvider, Action<IServiceCollection>? configureExtra = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);
        ArgumentNullException.ThrowIfNull(topologyProvider);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.CheckpointIntervalSeconds = 1; // Fast for testing
            opt.MaintenanceIntervalSeconds = 1; // Fast for testing
            opt.AntiEntropyIntervalSeconds = 15;
            opt.ActiveSyncEnabled = true;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new TopologyTestAotContext())
                .AddCrdtJsonTypeInfoResolver(TopologyTestJsonContext.Default);

        services.AddDistributedDocumentType<TopologyTestState>("topo-doc");
        services.AddDistributedCrdtReplica(replicaId, TestMeshId);

        services.Replace(ServiceDescriptor.Scoped<IScopeTopologyProvider>(_ => topologyProvider));

        // Mock P2P Outbound
        services.AddSingleton(Mock.Of<IP2pAlgorithm>());
        services.AddSingleton(Mock.Of<IDirectMessageSender>());

        // Mock and construct explicit internal registries resolving localized targeted multi-mesh orchestrations
        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton(new P2pMeshMetadata(TestMeshId));

        configureExtra?.Invoke(services);

        var sp = services.BuildServiceProvider();
        serviceProviders.Add(sp);
        return sp;
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        int pollIntervalMs = 15,
        string? timeoutMessage = null)
    {
        ArgumentNullException.ThrowIfNull(condition);

        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < timeout)
        {
            if (await condition().ConfigureAwait(false))
            {
                return;
            }

            await Task.Delay(pollIntervalMs).ConfigureAwait(false);
        }

        if (await condition().ConfigureAwait(false))
        {
            return;
        }

        throw new TimeoutException(timeoutMessage ?? $"Condition was not satisfied within {timeout.TotalMilliseconds:F0}ms.");
    }
}