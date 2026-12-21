namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Concurrent;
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
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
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
        // Arrange - 3-node cluster where Peer 2 hangs indefinitely (exceeding RpcTimeoutMilliseconds = 600ms),
        // while Peer 3 is healthy.
        var node1 = await CreateMockTransportNodeAsync("Replica-1", rpcTimeoutMs: 600);
        var node2 = await CreateMockTransportNodeAsync("Replica-2", rpcTimeoutMs: 600);
        var node3 = await CreateMockTransportNodeAsync("Replica-3", rpcTimeoutMs: 600);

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
        healthyDeliveryMs.ShouldBeLessThan(550, "Parallel dispatch should deliver to healthy peers without head-of-line blocking on the hanging peer.");

        // Wait for CrdtPatchBroadcaster's 600ms per-peer timeout to finish; Failure #1 is absorbed as transient (no topology storm!)
        await FlushPatchObserversAsync(node1);
        var activeAfterFirstFailure = (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ToList();
        activeAfterFirstFailure.Select(p => p.Id).ShouldContain(node2.PeerId);

        // Act 2 - Second consecutive write timeout transitions Dead Peer 2 to Suspect (isolating Active Sync without a shard rebalance storm)
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "doc-1",
            new MapSetIntent("K2", "SecondWriteMarksSuspect"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);

        // Assert 1 - Dead Peer 2 is now Suspect (excluded from Active Sync) while ClusterTracker retains its mapping & DVV
        var activePeersOnNode1 = (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ToList();
        activePeersOnNode1.Select(p => p.Id).ShouldNotContain(node2.PeerId);
        activePeersOnNode1.Select(p => p.Id).ShouldContain(node3.PeerId);
        var suspectPeersOnNode1 = (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None)).ToList();
        suspectPeersOnNode1.Select(p => p.Id).ShouldContain(node2.PeerId);
        node1.ClusterTracker.GetPeerIdByReplicaId("Replica-2").ShouldBe(node2.PeerId.Value.ToString());
        node1.ClusterTracker.TryGetPeerState("Replica-2").ShouldNotBeNull();

        var callsBeforeThirdWrite = Volatile.Read(ref deadPeerCalls);
        callsBeforeThirdWrite.ShouldBe(2);

        // Act 3 - Subsequent Active Sync write must NOT call Suspect Peer 2 again
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "doc-1",
            new MapSetIntent("K3", "ThirdWriteFast"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);

        // Assert 2 - Suspect Peer 2 was not called again, and Healthy Peer 3 received K3
        Volatile.Read(ref deadPeerCalls).ShouldBe(callsBeforeThirdWrite);
        var updatedNode3State = await node3.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("doc-1", CancellationToken.None);
        updatedNode3State.Entries.ShouldContainKeyAndValue("K3", "ThirdWriteFast");

        // Act 4 - Once failure detector confirms death (3rd consecutive failure), Peer 2 is evicted and unmapped while preserving DVV for GMVV
        var detector = node1.ServiceProvider.GetRequiredKeyedService<IFailureDetector>(MeshId);
        (await detector.RecordSendFailureAsync(node2.PeerId, CancellationToken.None)).ShouldBe(PeerStatus.Dead);
        await node1.PeerRegistry.RemovePeerAsync(MeshId, node2.PeerId, CancellationToken.None);

        (await node1.PeerRegistry.GetAllPeersAsync(MeshId, CancellationToken.None)).Select(p => p.Id).ShouldNotContain(node2.PeerId);
        node1.ClusterTracker.GetPeerIdByReplicaId("Replica-2").ShouldBeNull();
        node1.ClusterTracker.GetReplicaIdByPeerId(node2.PeerId.Value.ToString()).ShouldBeNull();
        node1.ClusterTracker.TryGetPeerState("Replica-2").ShouldNotBeNull();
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

        using (var goodbyeCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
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

        var node1 = await CreateRealDirectSenderNodeAsync("RealSender-Replica-1", rpcTimeoutMs: 600, transportMock.Object);
        var node2 = await CreateMockTransportNodeAsync("RealSender-Replica-2", rpcTimeoutMs: 600);
        var node3 = await CreateMockTransportNodeAsync("RealSender-Replica-3", rpcTimeoutMs: 600);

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
        healthyElapsedMs.ShouldBeLessThan(550, "Healthy peer delivery should not wait for the 600ms timeout on the hanging peer.");

        // Failure #1 is absorbed as transient - peer remains Active
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);
        (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(node2.PeerId);

        // Act 2 - Failure #2 transitions hanging Peer 2 to Suspect so Active Sync stops blocking on it
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "timeout-cancel-doc",
            new MapSetIntent("SecondKey", "MarksHangingPeerSuspect"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);

        (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldNotContain(node2.PeerId);
        (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(node2.PeerId);

        var node3Data = await node3.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("timeout-cancel-doc", CancellationToken.None);
        node3Data.Entries.ShouldContainKeyAndValue("TimeoutKey", "HealthyPeerNotBlocked");
        node3Data.Entries.ShouldContainKeyAndValue("SecondKey", "MarksHangingPeerSuspect");

        var callsAfterSuspect = Volatile.Read(ref deadTransportCalls);
        callsAfterSuspect.ShouldBe(2);

        // Act 3 - Third Active Sync write must skip Suspect Peer 2 completely
        await node1.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "timeout-cancel-doc",
            new MapSetIntent("ThirdKey", "NoSuspectPeerRetry"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await FlushPatchObserversAsync(node1);
        await node3.Orchestrator.FlushAsync(CancellationToken.None);

        Volatile.Read(ref deadTransportCalls).ShouldBe(2);
        var updatedNode3Data = await node3.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("timeout-cancel-doc", CancellationToken.None);
        updatedNode3Data.Entries.ShouldContainKeyAndValue("ThirdKey", "NoSuspectPeerRetry");

        // Act 4 - Direct probe through real DirectMessageSender fails (Failure #3 -> Dead) and evicts Peer 2 via CancellationToken.None
        var directSender = node1.ServiceProvider.GetRequiredService<IDirectMessageSender>();
        transportMock
            .Setup(t => t.SendAsync(It.Is<PeerEndpoint>(e => e.Equals(deadEndpoint)), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Returns<PeerEndpoint, IMeshMessage, CancellationToken>((_, _, _) =>
            {
                using var expiredCts = new CancellationTokenSource();
                expiredCts.Cancel();
                return Task.FromException(new OperationCanceledException(expiredCts.Token));
            });

        await Should.ThrowAsync<OperationCanceledException>(async () =>
            await directSender.SendDirectAsync(node2.PeerId, new byte[] { 1, 2, 3 }, CancellationToken.None));

        var remainingPeers = (await node1.PeerRegistry.GetAllPeersAsync(MeshId, CancellationToken.None)).ToList();
        remainingPeers.Select(p => p.Id).ShouldNotContain(node2.PeerId);
        remainingPeers.Select(p => p.Id).ShouldContain(node3.PeerId);
        node1.ClusterTracker.GetPeerIdByReplicaId("RealSender-Replica-2").ShouldBeNull();
    }

    [IntegrationFact]
    public async Task LiveTcpCrdtCluster_WhenSuspectPeerRecoversOnInboundHeartbeat_AutomaticallyReestablishesReplicaMappingAndActiveSync()
    {
        var port1 = resourceManager.GetNextPort();
        var port2 = resourceManager.GetNextPort();

        // Node 2 sends lightweight idle P2P heartbeats every 350ms; Node 1 listens passively
        var node1 = await CreateLiveTcpCrdtNodeAsync("Suspect-Replica-1", port1, heartbeatInterval: TimeSpan.FromSeconds(60), enableActiveHeartbeats: false);
        var node2 = await CreateLiveTcpCrdtNodeAsync("Suspect-Replica-2", port2, heartbeatInterval: TimeSpan.FromMilliseconds(350), enableActiveHeartbeats: true);

        var peer2OnNode1 = new PeerNode(node2.PeerId, new TcpPeerEndpoint("127.0.0.1", port2));
        var peer1OnNode2 = new PeerNode(node1.PeerId, new TcpPeerEndpoint("127.0.0.1", port1));

        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Active, CancellationToken.None);
        await node2.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer1OnNode2, PeerStatus.Active, CancellationToken.None);

        using (var initialMapCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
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
        await FlushPatchObserversAsync(node1);
        using (var doc1SyncCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
        {
            while (!doc1SyncCts.IsCancellationRequested)
            {
                await node2.Orchestrator.FlushAsync(CancellationToken.None);
                if (node2.Orchestrator.TryGetLocalDocument<FaultIsolationDocState>("suspect-doc") != null)
                {
                    break;
                }

                await Task.Delay(20);
            }
        }

        // Send a setup write from Node 2 and await delivery on Node 1 so zero setup packets remain in flight
        // and Node 2's outbound idle-heartbeat stopwatch resets cleanly at t=0 before the Suspect transition.
        await node2.Orchestrator.CreateDocumentAsync("suspect-doc-peer2", DocTypeAlias, CancellationToken.None);
        await FlushPatchObserversAsync(node2);
        using (var doc2SyncCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
        {
            while (!doc2SyncCts.IsCancellationRequested)
            {
                await node1.Orchestrator.FlushAsync(CancellationToken.None);
                if (node1.Orchestrator.TryGetLocalDocument<FaultIsolationDocState>("suspect-doc-peer2") != null)
                {
                    break;
                }

                await Task.Delay(20);
            }
        }

        // Downgrade Node 2 to Suspect on Node 1 and clear its network mapping to verify Suspect -> Active recovery re-maps automatically
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Suspect, CancellationToken.None);
        node1.ClusterTracker.RemovePeerByNetworkId(node2.PeerId.Value.ToString());
        node1.Scope.ServiceProvider.GetRequiredService<Services.AntiEntropy.ICrdtAntiEntropyCoordinator>()
            .ClearPeerIdentityAnnouncement(node2.PeerId);

        (await node1.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ShouldBeEmpty();
        node1.ClusterTracker.GetPeerIdByReplicaId("Suspect-Replica-2").ShouldBeNull();

        // Act - Wait for Node 2's lightweight P2P Heartbeat frame to promote Node 2 back from Suspect -> Active and re-map Suspect-Replica-2
        using (var recoverCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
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

    [IntegrationFact]
    public async Task SnapshotPullCoordinator_WhenPrimaryPeerHangsMidPaginationOrIsSuspect_ReleasesLeaseAndFailsOverToHealthyReplica()
    {
        // Arrange: Seed-Hanging serves Page 1 (2 documents) and then hangs indefinitely on Page 2 (exceeding 600ms SnapshotPullTimeoutMilliseconds).
        // Joiner must time out the hung page request, release the peer lease, and seamlessly fail over to Seed-Healthy.
        var hangingSeed = await CreatePullFaultTestNodeAsync("Seed-Hanging", pullTimeoutMs: 600, pageSize: 2, maxServingPulls: 8);
        var healthySeed = await CreatePullFaultTestNodeAsync("Seed-Healthy", pullTimeoutMs: 600, pageSize: 2, maxServingPulls: 8);
        var joiner = await CreatePullFaultTestNodeAsync("Joiner-Failover", pullTimeoutMs: 600, pageSize: 2, maxServingPulls: 8);
        var serializer = joiner.ServiceProvider.GetRequiredService<ICrdtSerializer>();

        for (int i = 1; i <= 5; i++)
        {
            var docId = $"mid-pull-doc-{i}";
            await healthySeed.Orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
            await healthySeed.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
                docId,
                new MapSetIntent($"K{i}", $"V{i}"),
                nameof(FaultIsolationDocState.Entries),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);

            await hangingSeed.Orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
            await hangingSeed.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
                docId,
                new MapSetIntent($"K{i}", $"V{i}"),
                nameof(FaultIsolationDocState.Entries),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        var trimVector = new Dictionary<string, long>(StringComparer.Ordinal)
        {
            ["Seed-Healthy"] = 100L,
            ["Seed-Hanging"] = 100L
        };
        await healthySeed.Scope.Storage.TrimAsync(Constants.SystemRegistryDocumentId, trimVector, CancellationToken.None);
        await healthySeed.Scope.Storage.TrimAsync("default", trimVector, CancellationToken.None);
        await hangingSeed.Scope.Storage.TrimAsync(Constants.SystemRegistryDocumentId, trimVector, CancellationToken.None);
        await hangingSeed.Scope.Storage.TrimAsync("default", trimVector, CancellationToken.None);

        var page1ServedByHangingPeer = 0;
        var page2HungOnHangingPeer = 0;

        hangingSeed.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                if (target == joiner.PeerId)
                {
                    var copy = payload.ToArray();
                    Task.Run(() => joiner.PayloadHandler.HandlePayloadAsync(MeshId, hangingSeed.PeerId, copy, CancellationToken.None));
                }

                return Task.CompletedTask;
            });

        healthySeed.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                if (target == joiner.PeerId)
                {
                    var copy = payload.ToArray();
                    Task.Run(() => joiner.PayloadHandler.HandlePayloadAsync(MeshId, healthySeed.PeerId, copy, CancellationToken.None));
                }

                return Task.CompletedTask;
            });

        joiner.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                var copy = payload.ToArray();
                if (target == healthySeed.PeerId)
                {
                    Task.Run(() => healthySeed.PayloadHandler.HandlePayloadAsync(MeshId, joiner.PeerId, copy, CancellationToken.None));
                    return Task.CompletedTask;
                }

                if (target == hangingSeed.PeerId)
                {
                    var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(copy);
                    if (string.Equals(wrapper.MessageType, "CrdtSnapshotPullReq", StringComparison.Ordinal) && wrapper.Payload != null)
                    {
                        var req = serializer.DeserializeFromBytes<CrdtSnapshotPullRequestDto>(wrapper.Payload);
                        if (string.Equals(req.ShardId, "default", StringComparison.Ordinal) && req.PageCursor > 0)
                        {
                            // Hang indefinitely on Page 2 mid-bootstrap!
                            Interlocked.Increment(ref page2HungOnHangingPeer);
                            return Task.CompletedTask;
                        }

                        if (string.Equals(req.ShardId, "default", StringComparison.Ordinal) && req.PageCursor == 0)
                        {
                            Interlocked.Increment(ref page1ServedByHangingPeer);
                        }
                    }

                    Task.Run(() => hangingSeed.PayloadHandler.HandlePayloadAsync(MeshId, joiner.PeerId, copy, CancellationToken.None));
                }

                return Task.CompletedTask;
            });

        await joiner.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(hangingSeed.PeerId, new TcpPeerEndpoint("127.0.0.1", 19951)), PeerStatus.Active, CancellationToken.None);
        await joiner.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(healthySeed.PeerId, new TcpPeerEndpoint("127.0.0.1", 19952)), PeerStatus.Active, CancellationToken.None);

        var healthyState = await healthySeed.Scope.ServiceProvider
            .GetRequiredService<IShardVersionVectorManager>()
            .GetFullSnapshotAsync(CancellationToken.None);

        // Advertise higher version magnitude on Seed-Hanging so Joiner prefers Seed-Hanging first
        var preferredHangingState = new ShardVersionVectorMap
        {
            [Constants.SystemRegistryDocumentId] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal) { ["Seed-Hanging"] = 50L, ["Seed-Healthy"] = 5L },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal)),
            ["default"] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal) { ["Seed-Hanging"] = 50L, ["Seed-Healthy"] = 5L },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
        };

        joiner.ClusterTracker.UpdatePeerState("Seed-Hanging", hangingSeed.PeerId.Value.ToString(), preferredHangingState);
        joiner.ClusterTracker.UpdatePeerState("Seed-Healthy", healthySeed.PeerId.Value.ToString(), healthyState);

        var pullCoordinator = joiner.Scope.ServiceProvider.GetRequiredService<ICrdtSnapshotPullCoordinator>();

        // Act 1: Pull registry and then pull "default" shard (which hangs on Page 2 on Seed-Hanging and fails over to Seed-Healthy)
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        (await pullCoordinator.PullShardAsync(joiner.Orchestrator, Constants.SystemRegistryDocumentId, cts.Token)).ShouldBeTrue();
        (await pullCoordinator.PullShardAsync(joiner.Orchestrator, "default", cts.Token)).ShouldBeTrue();

        // Assert 1: Seed-Hanging served Page 1, hung on Page 2, lease was released, and Joiner failed over to Seed-Healthy and converged all 5 docs
        Volatile.Read(ref page1ServedByHangingPeer).ShouldBe(1);
        Volatile.Read(ref page2HungOnHangingPeer).ShouldBe(1);
        pullCoordinator.ActivePullLeaseCount.ShouldBe(0);
        pullCoordinator.HasActivePullLease("default").ShouldBeFalse();

        for (int i = 1; i <= 5; i++)
        {
            var docData = await joiner.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>($"mid-pull-doc-{i}", CancellationToken.None);
            docData.Entries.ShouldContainKeyAndValue($"K{i}", $"V{i}");
        }

        // Act 2: Mark Seed-Hanging as Suspect in IPeerRegistry and apply a new mutation on Seed-Healthy;
        // verify Suspect peer is completely bypassed on subsequent pull without waiting for a timeout.
        await joiner.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(hangingSeed.PeerId, new TcpPeerEndpoint("127.0.0.1", 19951)), PeerStatus.Suspect, CancellationToken.None);
        await healthySeed.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "mid-pull-doc-1",
            new MapSetIntent("PostSuspectKey", "BypassedSuspectPeer"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await healthySeed.Scope.Storage.TrimAsync("default", new Dictionary<string, long>(StringComparer.Ordinal) { ["Seed-Healthy"] = 200L }, CancellationToken.None);

        var updatedHealthyState = await healthySeed.Scope.ServiceProvider
            .GetRequiredService<IShardVersionVectorManager>()
            .GetFullSnapshotAsync(CancellationToken.None);
        joiner.ClusterTracker.UpdatePeerState("Seed-Healthy", healthySeed.PeerId.Value.ToString(), updatedHealthyState);
        joiner.ClusterTracker.UpdatePeerState(
            "Seed-Hanging",
            hangingSeed.PeerId.Value.ToString(),
            new ShardVersionVectorMap
            {
                ["default"] = new DottedVersionVector(
                    new Dictionary<string, long>(StringComparer.Ordinal) { ["Seed-Hanging"] = 999L, ["Seed-Healthy"] = 200L },
                    new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
            });

        var page1CallsBeforeSuspectPull = Volatile.Read(ref page1ServedByHangingPeer);
        var sw = Stopwatch.StartNew();
        (await pullCoordinator.PullShardAsync(joiner.Orchestrator, "default", cts.Token)).ShouldBeTrue();
        sw.ElapsedMilliseconds.ShouldBeLessThan(500, "Suspect peer should be skipped immediately without incurring a pull timeout.");
        Volatile.Read(ref page1ServedByHangingPeer).ShouldBe(page1CallsBeforeSuspectPull);

        var updatedDoc1 = await joiner.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("mid-pull-doc-1", CancellationToken.None);
        updatedDoc1.Entries.ShouldContainKeyAndValue("PostSuspectKey", "BypassedSuspectPeer");
    }

    [IntegrationFact]
    public async Task SnapshotPullCoordinator_WhenServerExceedsMaxServingConcurrentSnapshotPulls_EmitsRealBusyStatusAndFailsOverToHealthyReplica()
    {
        // Arrange: SaturatedSeed has MaxServingConcurrentSnapshotPulls = 1 and is blocked serving an in-flight pull on "gated-shard".
        // Joiner prefers SaturatedSeed first, receives a real server-generated CrdtSnapshotPullStatus.Busy response, and fails over to HealthySeed.
        var gateEnteredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var saturatedSeed = await CreatePullFaultTestNodeAsync(
            "Seed-Saturated",
            pullTimeoutMs: 5_000,
            pageSize: 10,
            maxServingPulls: 1,
            gatedShardId: "gated-shard",
            gateEnteredTcs: gateEnteredTcs,
            releaseGateTcs: releaseGateTcs);

        var healthySeed = await CreatePullFaultTestNodeAsync("Seed-Available", pullTimeoutMs: 5_000, pageSize: 10, maxServingPulls: 4);
        var joiner = await CreatePullFaultTestNodeAsync("Joiner-Admission", pullTimeoutMs: 5_000, pageSize: 10, maxServingPulls: 4);
        var serializer = joiner.ServiceProvider.GetRequiredService<ICrdtSerializer>();

        await healthySeed.Orchestrator.CreateDocumentAsync("admission-doc", DocTypeAlias, CancellationToken.None);
        await healthySeed.Orchestrator.ApplyIntentAsync<FaultIsolationDocState>(
            "admission-doc",
            new MapSetIntent("AdmissionKey", "ServedBySecondaryAfterBusy"),
            nameof(FaultIsolationDocState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        // Register a stored demoted shard "gated-shard" on SaturatedSeed so CrdtRpcPayloadProcessor holds its single serving admission slot while loading storage
        var handoffRegistry = saturatedSeed.Scope.ServiceProvider.GetRequiredService<IDemotedShardHandoffRegistry>();
        var gatedCompositeKey = CrdtRegistryEntry.GetRegistryKey(DocTypeAlias, "gated-doc");
        await saturatedSeed.Scope.Storage.SaveSerializedDocumentAsync<FaultIsolationDocState>(
            "gated-shard",
            gatedCompositeKey,
            new byte[] { 1, 2, 3, 4 },
            CancellationToken.None);
        handoffRegistry.RecordDemotedShard(
            "gated-shard",
            new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal) { ["Seed-Saturated"] = 1L },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal)),
            [gatedCompositeKey]);

        // Populate PeerRegistries BEFORE wiring mock transport senders so CrdtTopologyObserver.OnPeerJoinedAsync
        // does not fire unsolicited CrdtSync topology announcements that kick off background snapshot pulls on Joiner
        // (which would otherwise race with the gated third-party pull and the test's explicit PullShardAsync calls).
        var thirdPartyPeerId = new PeerId(Guid.NewGuid());
        await saturatedSeed.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(thirdPartyPeerId, new TcpPeerEndpoint("127.0.0.1", 19960)), PeerStatus.Active, CancellationToken.None);
        await saturatedSeed.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(joiner.PeerId, new TcpPeerEndpoint("127.0.0.1", 19961)), PeerStatus.Active, CancellationToken.None);
        await healthySeed.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(joiner.PeerId, new TcpPeerEndpoint("127.0.0.1", 19961)), PeerStatus.Active, CancellationToken.None);

        await joiner.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(saturatedSeed.PeerId, new TcpPeerEndpoint("127.0.0.1", 19962)), PeerStatus.Active, CancellationToken.None);
        await joiner.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(healthySeed.PeerId, new TcpPeerEndpoint("127.0.0.1", 19963)), PeerStatus.Active, CancellationToken.None);

        var busyResponsesFromSaturatedSeed = 0;

        saturatedSeed.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                var copy = payload.ToArray();
                if (target == joiner.PeerId)
                {
                    var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(copy);
                    if (string.Equals(wrapper.MessageType, "CrdtSnapshotPullRes", StringComparison.Ordinal) && wrapper.Payload != null)
                    {
                        var res = serializer.DeserializeFromBytes<CrdtSnapshotPullResponseDto>(wrapper.Payload);
                        if (res.Status == CrdtSnapshotPullStatus.Busy)
                        {
                            Interlocked.Increment(ref busyResponsesFromSaturatedSeed);
                        }
                    }

                    Task.Run(() => joiner.PayloadHandler.HandlePayloadAsync(MeshId, saturatedSeed.PeerId, copy, CancellationToken.None));
                }

                return Task.CompletedTask;
            });

        healthySeed.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                if (target == joiner.PeerId)
                {
                    var copy = payload.ToArray();
                    Task.Run(() => joiner.PayloadHandler.HandlePayloadAsync(MeshId, healthySeed.PeerId, copy, CancellationToken.None));
                }

                return Task.CompletedTask;
            });

        joiner.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                var copy = payload.ToArray();
                if (target == saturatedSeed.PeerId)
                {
                    Task.Run(() => saturatedSeed.PayloadHandler.HandlePayloadAsync(MeshId, joiner.PeerId, copy, CancellationToken.None));
                }
                else if (target == healthySeed.PeerId)
                {
                    Task.Run(() => healthySeed.PayloadHandler.HandlePayloadAsync(MeshId, joiner.PeerId, copy, CancellationToken.None));
                }

                return Task.CompletedTask;
            });

        // Hold SaturatedSeed's single serving slot open via an in-flight pull request from thirdPartyPeerId
        var blockingReq = new CrdtSnapshotPullRequestDto
        {
            CorrelationId = Guid.NewGuid(),
            RequesterReplicaId = "ThirdPartyPuller",
            ShardId = "gated-shard",
            PageCursor = 0,
            MaxDocuments = 10,
            MaxPayloadBytes = 1024 * 1024,
            IncludeStoredDemotedDocuments = true
        };
        var blockingWrapper = new CrdtMessageWrapper(
            "gated-shard",
            "CrdtSnapshotPullReq",
            serializer.SerializeToBytes(blockingReq),
            "ThirdPartyPuller");

        var inFlightBlockingTask = Task.Run(() =>
            saturatedSeed.PayloadHandler.HandlePayloadAsync(MeshId, thirdPartyPeerId, serializer.SerializeToBytes(blockingWrapper), CancellationToken.None));

        await gateEnteredTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        try
        {
            var healthyState = await healthySeed.Scope.ServiceProvider
                .GetRequiredService<IShardVersionVectorManager>()
                .GetFullSnapshotAsync(CancellationToken.None);

            var higherSaturatedState = new ShardVersionVectorMap
            {
                [Constants.SystemRegistryDocumentId] = new DottedVersionVector(
                    new Dictionary<string, long>(StringComparer.Ordinal) { ["Seed-Saturated"] = 50L, ["Seed-Available"] = 1L },
                    new Dictionary<string, ISet<long>>(StringComparer.Ordinal)),
                ["default"] = new DottedVersionVector(
                    new Dictionary<string, long>(StringComparer.Ordinal) { ["Seed-Saturated"] = 50L, ["Seed-Available"] = 1L },
                    new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
            };

            joiner.ClusterTracker.UpdatePeerState("Seed-Saturated", saturatedSeed.PeerId.Value.ToString(), higherSaturatedState);
            joiner.ClusterTracker.UpdatePeerState("Seed-Available", healthySeed.PeerId.Value.ToString(), healthyState);

            var pullCoordinator = joiner.Scope.ServiceProvider.GetRequiredService<ICrdtSnapshotPullCoordinator>();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

            // Act: Pull registry and data shard while Seed-Saturated is at MaxServingConcurrentSnapshotPulls = 1 capacity
            (await pullCoordinator.PullShardAsync(joiner.Orchestrator, Constants.SystemRegistryDocumentId, cts.Token)).ShouldBeTrue();
            (await pullCoordinator.PullShardAsync(joiner.Orchestrator, "default", cts.Token)).ShouldBeTrue();

            // Assert: Seed-Saturated rejected both pulls with real CrdtSnapshotPullStatus.Busy and Joiner failed over to Seed-Available
            Volatile.Read(ref busyResponsesFromSaturatedSeed).ShouldBe(2);
            pullCoordinator.ActivePullLeaseCount.ShouldBe(0);

            var docData = await joiner.Orchestrator.GetDocumentDataAsync<FaultIsolationDocState>("admission-doc", CancellationToken.None);
            docData.Entries.ShouldContainKeyAndValue("AdmissionKey", "ServedBySecondaryAfterBusy");
        }
        finally
        {
            releaseGateTcs.TrySetResult();
            await inFlightBlockingTask.WaitAsync(TimeSpan.FromSeconds(5));
        }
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

        services.Configure<FailureDetectorOptions>(MeshId, fd =>
        {
            fd.HeartbeatInterval = TimeSpan.FromSeconds(60);
            fd.ConsecutiveSendFailuresForSuspect = 2;
            fd.ConsecutiveSendFailuresForDead = 3;
        });
        services.AddKeyedSingleton<IFailureDetector>(MeshId, (sp, key) =>
            new TimeBasedFailureDetector(
                (string)key!,
                sp.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<FailureDetectorOptions>>(),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<TimeBasedFailureDetector>>()));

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

        services.Configure<FailureDetectorOptions>(MeshId, fd =>
        {
            fd.HeartbeatInterval = TimeSpan.FromSeconds(60);
            fd.ConsecutiveSendFailuresForSuspect = 2;
            fd.ConsecutiveSendFailuresForDead = 3;
        });
        services.AddKeyedSingleton<IFailureDetector>(MeshId, (sp, key) =>
            new TimeBasedFailureDetector(
                (string)key!,
                sp.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<FailureDetectorOptions>>(),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<TimeBasedFailureDetector>>()));

        services.AddKeyedSingleton<IPeerHealthReporter>(MeshId, (sp, key) =>
            new PeerHealthReporter(
                (string)key!,
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredKeyedService<IFailureDetector>(key),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<PeerHealthReporter>>()));

        services.AddKeyedSingleton(MeshId, (_, _) => transport);
        services.AddKeyedSingleton(MeshId, (sp, key) => new TransportRouter(sp.GetKeyedServices<ITransport>(key)));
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

    private async Task<FaultTestNode> CreatePullFaultTestNodeAsync(
        string replicaId,
        int pullTimeoutMs,
        int pageSize,
        int maxServingPulls,
        string? gatedShardId = null,
        TaskCompletionSource? gateEnteredTcs = null,
        TaskCompletionSource? releaseGateTcs = null)
    {
        var senderMock = new Mock<IDirectMessageSender>();
        var gossipMock = new Mock<IP2pAlgorithm>();
        var peerId = new PeerId(Guid.NewGuid());

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedCrdtCore(opt =>
        {
            opt.EnableSharding = false;
            opt.ActiveSyncEnabled = false;
            opt.SnapshotPullTimeoutMilliseconds = pullTimeoutMs;
            opt.SnapshotPullPageSize = pageSize;
            opt.MaxServingConcurrentSnapshotPulls = maxServingPulls;
            opt.MaxConcurrentSnapshotPulls = 2;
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

        if (!string.IsNullOrWhiteSpace(gatedShardId) && gateEnteredTcs != null && releaseGateTcs != null)
        {
            services.AddScoped<MemoryCrdtStorage>();
            services.AddScoped<IDistributedCrdtStorage>(sp =>
                new GatedSnapshotStorageDecorator(
                    sp.GetRequiredService<MemoryCrdtStorage>(),
                    gatedShardId,
                    gateEnteredTcs,
                    releaseGateTcs));
        }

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

    private sealed class GatedSnapshotStorageDecorator(
        IDistributedCrdtStorage inner,
        string gatedShardId,
        TaskCompletionSource gateEnteredTcs,
        TaskCompletionSource releaseGateTcs) : IDistributedCrdtStorage
    {
        public IDistributedCrdtReadOnlyStorage? SeedStorage => inner.SeedStorage;

        public async Task<byte[]?> LoadSerializedDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
        {
            if (string.Equals(shardId, gatedShardId, StringComparison.Ordinal))
            {
                gateEnteredTcs.TrySetResult();
                await releaseGateTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            return await inner.LoadSerializedDocumentAsync(shardId, documentId, cancellationToken).ConfigureAwait(false);
        }

        public Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
            => inner.LoadShardVersionVectorMapAsync(replicaId, cancellationToken);

        public Task SaveShardVersionVectorMapAsync(string replicaId, ShardVersionVectorMap shardVersionVectorMap, CancellationToken cancellationToken = default)
            => inner.SaveShardVersionVectorMapAsync(replicaId, shardVersionVectorMap, cancellationToken);

        public Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
            => inner.LoadClusterStateAsync(replicaId, cancellationToken);

        public Task SaveClusterStateAsync(string replicaId, ClusterStateSnapshotDto state, CancellationToken cancellationToken = default)
            => inner.SaveClusterStateAsync(replicaId, state, cancellationToken);

        public Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
            => inner.LoadDocumentAsync<TState>(shardId, documentId, cancellationToken);

        public Task<CrdtDocument<TState>?> LoadDocumentFromAnyShardAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
            => inner.LoadDocumentFromAnyShardAsync<TState>(documentId, cancellationToken);

        public Task<byte[]?> LoadSerializedDocumentFromAnyShardAsync(string documentId, CancellationToken cancellationToken = default)
            => inner.LoadSerializedDocumentFromAnyShardAsync(documentId, cancellationToken);

        public Task<CrdtDocument<TState>?> LoadOrphanedDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
            => inner.LoadOrphanedDocumentAsync<TState>(shardId, documentId, cancellationToken);

        public Task SaveDocumentAsync<TState>(string shardId, string documentId, CrdtDocument<TState> document, CancellationToken cancellationToken = default) where TState : class, new()
            => inner.SaveDocumentAsync(shardId, documentId, document, cancellationToken);

        public Task SaveSerializedDocumentAsync<TState>(string shardId, string documentId, byte[] serializedDocument, CancellationToken cancellationToken = default) where TState : class, new()
            => inner.SaveSerializedDocumentAsync<TState>(shardId, documentId, serializedDocument, cancellationToken);

        public Task SaveSerializedDocumentBatchAsync(IReadOnlyList<SerializedDocumentCheckpointDto> documents, CancellationToken cancellationToken = default)
            => inner.SaveSerializedDocumentBatchAsync(documents, cancellationToken);

        public Task DeleteDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
            => inner.DeleteDocumentAsync(shardId, documentId, cancellationToken);

        public Task<long> GetJournalCountAsync(string shardId, CancellationToken cancellationToken = default)
            => inner.GetJournalCountAsync(shardId, cancellationToken);

        public Task TrimAsync(string shardId, IReadOnlyDictionary<string, long> globalMinimumVersionVector, CancellationToken cancellationToken = default)
            => inner.TrimAsync(shardId, globalMinimumVersionVector, cancellationToken);

        public IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync(CancellationToken cancellationToken = default)
            => inner.GetAllJournaledOperationsAsync(cancellationToken);

        public Task AppendBatchAsync(IReadOnlyList<JournaledOperation> operations, CancellationToken cancellationToken = default)
            => inner.AppendBatchAsync(operations, cancellationToken);

        public void Append(IComparable documentId, IReadOnlyList<CrdtOperation> operations)
            => inner.Append(documentId, operations);

        public Task AppendAsync(IComparable documentId, IReadOnlyList<CrdtOperation> operations, CancellationToken cancellationToken = default)
            => inner.AppendAsync(documentId, operations, cancellationToken);

        public IAsyncEnumerable<JournaledOperation> GetOperationsByRangeAsync(string shardId, string originReplicaId, long minShardClock, long maxShardClock, CancellationToken cancellationToken = default)
            => inner.GetOperationsByRangeAsync(shardId, originReplicaId, minShardClock, maxShardClock, cancellationToken);

        public IAsyncEnumerable<JournaledOperation> GetOperationsByDotsAsync(string shardId, string originReplicaId, IEnumerable<long> shardClocks, CancellationToken cancellationToken = default)
            => inner.GetOperationsByDotsAsync(shardId, originReplicaId, shardClocks, cancellationToken);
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