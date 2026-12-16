namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Attributes;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Models.Intents;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Ama.Enterprise.Project.Tests.Common.Networking;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Moq;
using Shouldly;
using Xunit;

[CrdtAotType(typeof(DeadPeerAndActiveSyncFaultIsolationIntegrationTests.FaultIsolationDocState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class DeadPeerFaultIsolationTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(DeadPeerAndActiveSyncFaultIsolationIntegrationTests.FaultIsolationDocState))]
[JsonSerializable(typeof(CrdtDocument<DeadPeerAndActiveSyncFaultIsolationIntegrationTests.FaultIsolationDocState>))]
public sealed partial class DeadPeerFaultIsolationTestJsonContext : JsonSerializerContext
{
}

/// <summary>
/// Integration tests verifying Epic 2 guarantees: per-peer fault isolation and parallel outbound dispatch in
/// <c>CrdtPatchBroadcaster</c>, automatic dead-peer eviction on send/timeout failures, and immediate graceful <c>Goodbye</c> unmapping.
/// </summary>
public sealed class DeadPeerAndActiveSyncFaultIsolationIntegrationTests(NetworkResourceManager resourceManager)
    : IClassFixture<NetworkResourceManager>, IAsyncDisposable
{
    private const string MeshId = "FaultIsolationMesh";
    private const string DocTypeAlias = "fault-iso-doc";

    private readonly NetworkResourceManager resourceManager = resourceManager ?? throw new ArgumentNullException(nameof(resourceManager));
    private readonly List<FaultTestNode> nodes = new();

    public sealed class FaultIsolationDocState : IEquatable<FaultIsolationDocState>
    {
        public string Id { get; set; } = "fault-iso-doc";

        public Dictionary<string, string> Entries { get; set; } = new(StringComparer.Ordinal);

        public bool Equals(FaultIsolationDocState? other)
        {
            if (other is null)
            {
                return false;
            }

            if (ReferenceEquals(this, other))
            {
                return true;
            }

            if (!string.Equals(Id, other.Id, StringComparison.Ordinal) || Entries.Count != other.Entries.Count)
            {
                return false;
            }

            foreach (var kvp in Entries)
            {
                if (!other.Entries.TryGetValue(kvp.Key, out var otherVal) ||
                    !string.Equals(kvp.Value, otherVal, StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => Equals(obj as FaultIsolationDocState);

        public override int GetHashCode() => HashCode.Combine(Id, Entries.Count);
    }

    [IntegrationFact]
    public async Task ActiveSync_WhenFirstPeerHangsAndTimesOut_DeliversImmediatelyToHealthyPeer_AndEvictsDeadPeerWithoutCallingItAgain()
    {
        // Arrange - 3-node cluster where Peer 2 hangs indefinitely (exceeding RpcTimeoutMilliseconds = 250ms),
        // while Peer 3 is healthy.
        var node1 = await CreateMockTransportNodeAsync("Replica-1", rpcTimeoutMs: 250);
        var node2 = await CreateMockTransportNodeAsync("Replica-2", rpcTimeoutMs: 250);
        var node3 = await CreateMockTransportNodeAsync("Replica-3", rpcTimeoutMs: 250);

        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node2.PeerId, new TcpPeerEndpoint("127.0.0.1", 19802)), PeerStatus.Active, CancellationToken.None);
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node3.PeerId, new TcpPeerEndpoint("127.0.0.1", 19803)), PeerStatus.Active, CancellationToken.None);
        await node3.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node1.PeerId, new TcpPeerEndpoint("127.0.0.1", 19801)), PeerStatus.Active, CancellationToken.None);

        var seedDvv = new ShardVersionVectorMap
        {
            ["default"] = new DottedVersionVector(new Dictionary<string, long> { ["Replica-2"] = 5 }, new Dictionary<string, ISet<long>>())
        };
        node1.ClusterTracker.UpdatePeerState("Replica-2", node2.PeerId.Value.ToString(), seedDvv);
        node1.ClusterTracker.UpdatePeerState("Replica-3", node3.PeerId.Value.ToString(), new ShardVersionVectorMap());
        node3.ClusterTracker.UpdatePeerState("Replica-1", node1.PeerId.Value.ToString(), new ShardVersionVectorMap());

        await node1.Orchestrator.CreateDocumentAsync("doc-1", DocTypeAlias, CancellationToken.None);
        await node3.Orchestrator.CreateDocumentAsync("doc-1", DocTypeAlias, CancellationToken.None);
        await FlushPatchObserversAsync(node1);

        var deadPeerCalls = 0;
        var healthyPeerDeliveredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var neverCompletingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        node1.SenderMock.Reset();
        node1.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                if (target == node2.PeerId)
                {
                    Interlocked.Increment(ref deadPeerCalls);
                    // Simulate a completely stuck/blackholed socket that ignores cancellation tokens
                    return neverCompletingTcs.Task;
                }

                if (target == node3.PeerId)
                {
                    var copy = payload.ToArray();
                    return Task.Run(async () =>
                    {
                        await node3.PayloadHandler.HandlePayloadAsync(MeshId, node1.PeerId, copy, CancellationToken.None);
                        healthyPeerDeliveredTcs.TrySetResult();
                    });
                }

                return Task.CompletedTask;
            });

        // Act 1 - Apply write on Node 1; Healthy Node 3 must receive the patch BEFORE Dead Node 2's 250ms timeout even expires!
        var sw = Stopwatch.StartNew();
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "doc-1",
            new MapSetIntent("K1", "DeliveredDespiteHangingPeer"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        await healthyPeerDeliveredTcs.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var healthyDeliveryMs = sw.ElapsedMilliseconds;

        await node3.Orchestrator.FlushAsync(CancellationToken.None);
        var node3State = await node3.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("doc-1", CancellationToken.None);
        node3State.Entries.ShouldContainKeyAndValue("K1", "DeliveredDespiteHangingPeer");
        healthyDeliveryMs.ShouldBeLessThan(220, "Parallel dispatch should deliver to healthy peers without head-of-line blocking on the hanging peer.");

        // Wait for CrdtPatchBroadcaster's 250ms per-peer timeout to finish and evict Dead Peer 2
        await FlushPatchObserversAsync(node1);

        // Assert 1 - Dead Peer 2 is removed from IPeerRegistry and unmapped from ClusterStateTracker,
        // while preserving Replica-2's historical DVV state in ClusterStateTracker for GMVV safety!
        var activePeersOnNode1 = (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ToList();
        activePeersOnNode1.Select(p => p.Id).ShouldNotContain(node2.PeerId);
        activePeersOnNode1.Select(p => p.Id).ShouldContain(node3.PeerId);

        node1.ClusterTracker.GetPeerIdByReplicaId("Replica-2").ShouldBeNull();
        node1.ClusterTracker.GetReplicaIdByPeerId(node2.PeerId.Value.ToString()).ShouldBeNull();
        node1.ClusterTracker.TryGetPeerState("Replica-2").ShouldNotBeNull();

        var callsBeforeSecondWrite = Volatile.Read(ref deadPeerCalls);
        callsBeforeSecondWrite.ShouldBeGreaterThanOrEqualTo(1);

        // Act 2 - Subsequent Active Sync write must NOT call dead Peer 2 again
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "doc-1",
            new MapSetIntent("K2", "SecondWriteFast"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);

        // Assert 2 - Dead Peer 2 was not called again, and Healthy Peer 3 received K2
        Volatile.Read(ref deadPeerCalls).ShouldBe(callsBeforeSecondWrite);
        var updatedNode3State = await node3.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("doc-1", CancellationToken.None);
        updatedNode3State.Entries.ShouldContainKeyAndValue("K2", "SecondWriteFast");
    }

    [IntegrationFact]
    public async Task LiveTcpCrdtCluster_WhenPeerStopsGracefully_GoodbyeImmediatelyUnmapsReplicaWithoutWaitingForFailureDetectorTtl()
    {
        var port1 = resourceManager.GetNextPort();
        var port2 = resourceManager.GetNextPort();

        var node1 = await CreateLiveTcpCrdtNodeAsync("Live-Replica-1", port1);
        var node2 = await CreateLiveTcpCrdtNodeAsync("Live-Replica-2", port2);

        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node2.PeerId, new TcpPeerEndpoint("127.0.0.1", port2)), PeerStatus.Active, CancellationToken.None);
        await node2.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node1.PeerId, new TcpPeerEndpoint("127.0.0.1", port1)), PeerStatus.Active, CancellationToken.None);

        // Wait for bidirectional replica mapping
        using (var mapCts = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
        {
            while (!mapCts.IsCancellationRequested)
            {
                if (node1.ClusterTracker.GetPeerIdByReplicaId("Live-Replica-2") == node2.PeerId.Value.ToString())
                {
                    break;
                }

                await Task.Delay(25);
            }
        }

        node1.ClusterTracker.GetPeerIdByReplicaId("Live-Replica-2").ShouldBe(node2.PeerId.Value.ToString());

        // Act - Gracefully stop Node 2's P2pHostedService (while HeartbeatInterval is 60s -> DeadThreshold is 360s!)
        var p2pHost2 = node2.HostedServices.OfType<P2pHostedService>().Single();
        await p2pHost2.StopAsync(CancellationToken.None);

        using (var goodbyeCts = new CancellationTokenSource(TimeSpan.FromSeconds(1)))
        {
            while (!goodbyeCts.IsCancellationRequested)
            {
                if (node1.ClusterTracker.GetPeerIdByReplicaId("Live-Replica-2") is null)
                {
                    break;
                }

                await Task.Delay(20);
            }
        }

        // Assert - Node 1 immediately evicted Node 2 from IPeerRegistry and unmapped Live-Replica-2 in ClusterTracker
        (await node1.PeerRegistry.GetAllPeersAsync(MeshId, CancellationToken.None)).ShouldBeEmpty();
        node1.ClusterTracker.GetPeerIdByReplicaId("Live-Replica-2").ShouldBeNull();
        node1.ClusterTracker.GetReplicaIdByPeerId(node2.PeerId.Value.ToString()).ShouldBeNull();
    }

    [IntegrationFact]
    public async Task ActiveSync_WithRealDirectMessageSenderAndTransportTimeout_DeliversToHealthyPeerAndEvictsTimedOutPeerDespiteCanceledToken()
    {
        // Arrange - Exercises the real CrdtPatchBroadcaster -> DirectMessageSender -> TransportRouter -> ITransport pipeline
        // where per-peer timeout cancellation throws OperationCanceledException (TaskCanceledException) on a hanging peer.
        var transportMock = new Mock<ITransport>();
        transportMock.Setup(t => t.CanHandle(It.IsAny<PeerEndpoint>())).Returns(true);

        var node1 = await CreateRealDirectSenderNodeAsync("RealSender-Replica-1", rpcTimeoutMs: 200, transportMock.Object);
        var node2 = await CreateMockTransportNodeAsync("RealSender-Replica-2", rpcTimeoutMs: 200);
        var node3 = await CreateMockTransportNodeAsync("RealSender-Replica-3", rpcTimeoutMs: 200);

        var deadEndpoint = new TcpPeerEndpoint("127.0.0.1", 19902);
        var healthyEndpoint = new TcpPeerEndpoint("127.0.0.1", 19903);

        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node2.PeerId, deadEndpoint), PeerStatus.Active, CancellationToken.None);
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node3.PeerId, healthyEndpoint), PeerStatus.Active, CancellationToken.None);
        await node3.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node1.PeerId, new TcpPeerEndpoint("127.0.0.1", 19901)), PeerStatus.Active, CancellationToken.None);

        node1.ClusterTracker.UpdatePeerState("RealSender-Replica-2", node2.PeerId.Value.ToString(), new ShardVersionVectorMap());
        node1.ClusterTracker.UpdatePeerState("RealSender-Replica-3", node3.PeerId.Value.ToString(), new ShardVersionVectorMap());
        node3.ClusterTracker.UpdatePeerState("RealSender-Replica-1", node1.PeerId.Value.ToString(), new ShardVersionVectorMap());

        await node1.Orchestrator.CreateDocumentAsync("timeout-cancel-doc", DocTypeAlias, CancellationToken.None);
        await node3.Orchestrator.CreateDocumentAsync("timeout-cancel-doc", DocTypeAlias, CancellationToken.None);
        await FlushPatchObserversAsync(node1);

        var deadTransportCalls = 0;
        var healthyDeliveredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        transportMock
            .Setup(t => t.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Returns(async (PeerEndpoint endpoint, IMeshMessage msg, CancellationToken ct) =>
            {
                if (endpoint.Equals(deadEndpoint))
                {
                    Interlocked.Increment(ref deadTransportCalls);
                    // Wait until CrdtPatchBroadcaster's 200ms timeout cancels ct and throws TaskCanceledException (OperationCanceledException)
                    await Task.Delay(TimeSpan.FromSeconds(30), ct);
                    return;
                }

                if (endpoint.Equals(healthyEndpoint))
                {
                    var payloadCopy = msg.Payload.ToArray();
                    await node3.PayloadHandler.HandlePayloadAsync(MeshId, node1.PeerId, payloadCopy, CancellationToken.None);
                    healthyDeliveredTcs.TrySetResult();
                }
            });

        // Act 1 - Mutate on Node 1; Healthy Peer 3 must receive the patch immediately while Dead Peer 2 times out with OperationCanceledException
        var sw = Stopwatch.StartNew();
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "timeout-cancel-doc",
            new MapSetIntent("TimeoutKey", "HealthyPeerNotBlocked"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        await healthyDeliveredTcs.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var healthyElapsedMs = sw.ElapsedMilliseconds;
        healthyElapsedMs.ShouldBeLessThan(180, "Healthy peer delivery should not wait for the 200ms timeout on the hanging peer.");

        // Wait for the 200ms timeout + eviction on Dead Peer 2 to complete
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);

        // Assert 1 - Dead Peer 2 was evicted from IPeerRegistry and unmapped in ClusterTracker even though cancellationToken was canceled!
        var remainingPeers = (await node1.PeerRegistry.GetAllPeersAsync(MeshId, CancellationToken.None)).ToList();
        remainingPeers.Select(p => p.Id).ShouldNotContain(node2.PeerId);
        remainingPeers.Select(p => p.Id).ShouldContain(node3.PeerId);
        node1.ClusterTracker.GetPeerIdByReplicaId("RealSender-Replica-2").ShouldBeNull();

        var node3Data = await node3.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("timeout-cancel-doc", CancellationToken.None);
        node3Data.Entries.ShouldContainKeyAndValue("TimeoutKey", "HealthyPeerNotBlocked");

        var callsAfterFirstWrite = Volatile.Read(ref deadTransportCalls);
        callsAfterFirstWrite.ShouldBe(1);

        // Act 2 - Second Active Sync write must skip evicted Dead Peer 2 completely
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "timeout-cancel-doc",
            new MapSetIntent("SecondKey", "NoDeadPeerRetry"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);

        Volatile.Read(ref deadTransportCalls).ShouldBe(1);
        var updatedNode3Data = await node3.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("timeout-cancel-doc", CancellationToken.None);
        updatedNode3Data.Entries.ShouldContainKeyAndValue("SecondKey", "NoDeadPeerRetry");
    }

    [IntegrationFact]
    public async Task LiveTcpCrdtCluster_WhenSuspectPeerRecoversOnInboundHeartbeat_AutomaticallyReestablishesReplicaMappingAndActiveSync()
    {
        var port1 = resourceManager.GetNextPort();
        var port2 = resourceManager.GetNextPort();

        // Node 2 sends lightweight idle P2P heartbeats every 80ms; Node 1 listens passively
        var node1 = await CreateLiveTcpCrdtNodeAsync("Suspect-Replica-1", port1, heartbeatInterval: TimeSpan.FromSeconds(60), enableActiveHeartbeats: false);
        var node2 = await CreateLiveTcpCrdtNodeAsync("Suspect-Replica-2", port2, heartbeatInterval: TimeSpan.FromMilliseconds(80), enableActiveHeartbeats: true);

        var peer2OnNode1 = new PeerNode(node2.PeerId, new TcpPeerEndpoint("127.0.0.1", port2));
        var peer1OnNode2 = new PeerNode(node1.PeerId, new TcpPeerEndpoint("127.0.0.1", port1));

        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Active, CancellationToken.None);
        await node2.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer1OnNode2, PeerStatus.Active, CancellationToken.None);

        using (var initialMapCts = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
        {
            while (!initialMapCts.IsCancellationRequested)
            {
                if (node1.ClusterTracker.GetPeerIdByReplicaId("Suspect-Replica-2") == node2.PeerId.Value.ToString() &&
                    node2.ClusterTracker.GetPeerIdByReplicaId("Suspect-Replica-1") == node1.PeerId.Value.ToString())
                {
                    break;
                }

                await Task.Delay(20);
            }
        }

        await node1.Orchestrator.CreateDocumentAsync("suspect-doc", DocTypeAlias, CancellationToken.None);
        await node2.Orchestrator.CreateDocumentAsync("suspect-doc", DocTypeAlias, CancellationToken.None);

        // Downgrade Node 2 to Suspect on Node 1 and clear its network mapping to verify Suspect -> Active recovery re-maps automatically
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Suspect, CancellationToken.None);
        node1.ClusterTracker.RemovePeerByNetworkId(node2.PeerId.Value.ToString());
        node1.Scope.ServiceProvider.GetRequiredService<Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy.ICrdtAntiEntropyCoordinator>()
            .ClearPeerIdentityAnnouncement(node2.PeerId);

        (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ShouldBeEmpty();
        node1.ClusterTracker.GetPeerIdByReplicaId("Suspect-Replica-2").ShouldBeNull();

        // Act - Wait for Node 2's 80ms lightweight P2P Heartbeat frame to promote Node 2 back from Suspect -> Active and re-map Suspect-Replica-2
        using (var recoverCts = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
        {
            while (!recoverCts.IsCancellationRequested)
            {
                if (node1.ClusterTracker.GetPeerIdByReplicaId("Suspect-Replica-2") == node2.PeerId.Value.ToString())
                {
                    break;
                }

                await Task.Delay(20);
            }
        }

        // Assert 1 - Peer status recovered to Active and ReplicaId mapping was restored automatically
        var activePeers = (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ToList();
        activePeers.Select(p => p.Id).ShouldContain(node2.PeerId);
        node1.ClusterTracker.GetPeerIdByReplicaId("Suspect-Replica-2").ShouldBe(node2.PeerId.Value.ToString());

        // Assert 2 - Active Sync immediately delivers subsequent writes from Node 1 to recovered Node 2
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "suspect-doc",
            new MapSetIntent("RecoveredKey", "ActiveSyncRestored"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await FlushPatchObserversAsync(node1);

        using (var syncCts = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
        {
            while (!syncCts.IsCancellationRequested)
            {
                var doc2 = await node2.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("suspect-doc", CancellationToken.None);
                if (doc2.Entries.TryGetValue("RecoveredKey", out var v) && v == "ActiveSyncRestored")
                {
                    break;
                }

                await Task.Delay(20);
            }
        }

        var convergedNode2 = await node2.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("suspect-doc", CancellationToken.None);
        convergedNode2.Entries.ShouldContainKeyAndValue("RecoveredKey", "ActiveSyncRestored");
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in nodes)
        {
            foreach (var hs in node.HostedServices)
            {
                try
                {
                    await hs.StopAsync(CancellationToken.None);
                }
                catch
                {
                }
            }

            if (node.ServiceProvider is IAsyncDisposable asyncSp)
            {
                await asyncSp.DisposeAsync();
            }
            else if (node.ServiceProvider is IDisposable dispSp)
            {
                dispSp.Dispose();
            }
        }

        nodes.Clear();
    }

    private async Task<FaultTestNode> CreateMockTransportNodeAsync(string replicaId, int rpcTimeoutMs)
    {
        var senderMock = new Mock<IDirectMessageSender>();
        var gossipMock = new Mock<IP2pAlgorithm>();
        var peerId = new PeerId(Guid.NewGuid());

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedCrdtCore(opt =>
        {
            opt.EnableSharding = false;
            opt.ActiveSyncEnabled = true;
            opt.ActiveSyncDebounceMilliseconds = 0;
            opt.RpcTimeoutMilliseconds = rpcTimeoutMs;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.AntiEntropyIntervalSeconds = 3600;
            opt.AntiEntropyMaxAdaptiveIntervalSeconds = 3600;
            opt.CheckpointIntervalSeconds = 3600;
            opt.MaintenanceIntervalSeconds = 3600;
            opt.EnableGracefulShutdown = false;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new DeadPeerFaultIsolationTestAotContext())
                .AddCrdtJsonTypeInfoResolver(DeadPeerFaultIsolationTestJsonContext.Default);

        services.AddDistributedDocumentType<FaultIsolationDocState>(DocTypeAlias);
        services.AddDistributedCrdtReplica(replicaId, MeshId);

        services.AddSingleton(senderMock.Object);
        services.AddSingleton(gossipMock.Object);
        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton<IP2pRpcCorrelator, P2pRpcCorrelator>();
        services.AddSingleton(new P2pMeshMetadata(MeshId));

        var sp = services.BuildServiceProvider();
        var hostedServices = sp.GetServices<IHostedService>().ToList();
        foreach (var hs in hostedServices)
        {
            await hs.StartAsync(CancellationToken.None);
        }

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
        await scope.Orchestrator.InitializeAsync(CancellationToken.None);

        var node = new FaultTestNode(
            replicaId,
            peerId,
            sp,
            scope,
            scope.Orchestrator,
            scope.ClusterTracker,
            sp.GetRequiredService<IPeerRegistry>(),
            sp.GetRequiredKeyedService<IApplicationPayloadHandler>(MeshId),
            senderMock,
            hostedServices);

        nodes.Add(node);
        return node;
    }

    private async Task<FaultTestNode> CreateRealDirectSenderNodeAsync(string replicaId, int rpcTimeoutMs, ITransport transport)
    {
        var gossipMock = new Mock<IP2pAlgorithm>();
        var peerId = new PeerId(Guid.NewGuid());

        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<P2pNodeOptions>(MeshId, opt => opt.LocalPeerId = peerId.Value);

        services.AddDistributedCrdtCore(opt =>
        {
            opt.EnableSharding = false;
            opt.ActiveSyncEnabled = true;
            opt.ActiveSyncDebounceMilliseconds = 0;
            opt.RpcTimeoutMilliseconds = rpcTimeoutMs;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.AntiEntropyIntervalSeconds = 3600;
            opt.AntiEntropyMaxAdaptiveIntervalSeconds = 3600;
            opt.CheckpointIntervalSeconds = 3600;
            opt.MaintenanceIntervalSeconds = 3600;
            opt.EnableGracefulShutdown = false;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new DeadPeerFaultIsolationTestAotContext())
                .AddCrdtJsonTypeInfoResolver(DeadPeerFaultIsolationTestJsonContext.Default);

        services.AddDistributedDocumentType<FaultIsolationDocState>(DocTypeAlias);
        services.AddDistributedCrdtReplica(replicaId, MeshId);

        services.AddKeyedSingleton<ITransport>(MeshId, (_, _) => transport);
        services.AddKeyedSingleton<TransportRouter>(MeshId, (sp, key) => new TransportRouter(sp.GetKeyedServices<ITransport>(key)));
        services.AddKeyedSingleton<ITransportRouter>(MeshId, (sp, key) => sp.GetRequiredKeyedService<TransportRouter>(key));
        services.AddSingleton<IDirectMessageSender, DirectMessageSender>();
        services.AddSingleton(gossipMock.Object);
        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton<IP2pRpcCorrelator, P2pRpcCorrelator>();
        services.AddSingleton(new P2pMeshMetadata(MeshId));

        var sp = services.BuildServiceProvider();
        var hostedServices = sp.GetServices<IHostedService>().ToList();
        foreach (var hs in hostedServices)
        {
            await hs.StartAsync(CancellationToken.None);
        }

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
        await scope.Orchestrator.InitializeAsync(CancellationToken.None);

        var node = new FaultTestNode(
            replicaId,
            peerId,
            sp,
            scope,
            scope.Orchestrator,
            scope.ClusterTracker,
            sp.GetRequiredService<IPeerRegistry>(),
            sp.GetRequiredKeyedService<IApplicationPayloadHandler>(MeshId),
            new Mock<IDirectMessageSender>(),
            hostedServices);

        nodes.Add(node);
        return node;
    }

    private async Task<FaultTestNode> CreateLiveTcpCrdtNodeAsync(
        string replicaId,
        int listenPort,
        TimeSpan? heartbeatInterval = null,
        bool enableActiveHeartbeats = false)
    {
        var peerId = new PeerId(Guid.NewGuid());
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddP2pMesh(MeshId, opt =>
            {
                opt.LocalPeerId = peerId.Value;
                opt.HealthCheckInterval = TimeSpan.FromSeconds(60);
                opt.EnableGracefulGoodbye = true;
                opt.GoodbyeTimeout = TimeSpan.FromMilliseconds(500);
            })
            .ConfigureFailureDetector(fd =>
            {
                fd.HeartbeatInterval = heartbeatInterval ?? TimeSpan.FromSeconds(60);
                fd.EnableActiveHeartbeats = enableActiveHeartbeats;
            })
            .AddGossipNetwork()
            .AddTcpTransport(tcp =>
            {
                tcp.ListenHost = "127.0.0.1";
                tcp.ListenPort = listenPort;
                tcp.SendTimeout = TimeSpan.FromSeconds(1);
            });

        services.AddDistributedCrdtCore(opt =>
        {
            opt.EnableSharding = false;
            opt.ActiveSyncEnabled = true;
            opt.ActiveSyncDebounceMilliseconds = 0;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.AntiEntropyIntervalSeconds = 3600;
            opt.AntiEntropyMaxAdaptiveIntervalSeconds = 3600;
            opt.CheckpointIntervalSeconds = 3600;
            opt.MaintenanceIntervalSeconds = 3600;
            opt.EnableGracefulShutdown = false;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new DeadPeerFaultIsolationTestAotContext())
                .AddCrdtJsonTypeInfoResolver(DeadPeerFaultIsolationTestJsonContext.Default);

        services.AddDistributedDocumentType<FaultIsolationDocState>(DocTypeAlias);
        services.AddDistributedCrdtReplica(replicaId, MeshId);

        var sp = services.BuildServiceProvider();
        var hostedServices = sp.GetServices<IHostedService>().ToList();
        foreach (var hs in hostedServices)
        {
            await hs.StartAsync(CancellationToken.None);
        }

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
        await scope.Orchestrator.InitializeAsync(CancellationToken.None);

        var node = new FaultTestNode(
            replicaId,
            peerId,
            sp,
            scope,
            scope.Orchestrator,
            scope.ClusterTracker,
            sp.GetRequiredService<IPeerRegistry>(),
            sp.GetRequiredKeyedService<IApplicationPayloadHandler>(MeshId),
            new Mock<IDirectMessageSender>(),
            hostedServices);

        nodes.Add(node);
        return node;
    }

    private static async Task FlushPatchObserversAsync(FaultTestNode node)
    {
        foreach (var observer in node.Scope.ServiceProvider.GetServices<IDocumentPatchObserver>())
        {
            await observer.FlushAsync(CancellationToken.None);
        }
    }

    private sealed record FaultTestNode(
        string ReplicaId,
        PeerId PeerId,
        IServiceProvider ServiceProvider,
        IDistributedCrdtScope Scope,
        ICrdtDocumentOrchestrator Orchestrator,
        IClusterStateTracker ClusterTracker,
        IPeerRegistry PeerRegistry,
        IApplicationPayloadHandler PayloadHandler,
        Mock<IDirectMessageSender> SenderMock,
        IReadOnlyList<IHostedService> HostedServices);
}