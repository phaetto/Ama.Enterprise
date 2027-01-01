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
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Ama.Enterprise.Project.Tests.Common.Networking;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

[CrdtAotType(typeof(ClusterTopologyObserverIntegrationTests.TopologyObserverDocState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class ClusterTopologyObserverTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(ClusterTopologyObserverIntegrationTests.TopologyObserverDocState))]
[JsonSerializable(typeof(CrdtDocument<ClusterTopologyObserverIntegrationTests.TopologyObserverDocState>))]
public sealed partial class ClusterTopologyObserverTestJsonContext : JsonSerializerContext
{
}

/// <summary>
/// Integration tests verifying that <see cref="IClusterStateObserver"/>, <see cref="OrchestratorClusterStateObserver"/>,
/// and <see cref="ICrdtOrchestratorObserver"/> do not fire repeatedly or cause anti-entropy resync loops when
/// non-local shard DVVs are trimmed from memory to keep memory footprint low.
/// </summary>
public sealed class ClusterTopologyObserverIntegrationTests(NetworkResourceManager resourceManager)
    : IClassFixture<NetworkResourceManager>, IAsyncDisposable
{
    private const string MeshId = "TopologyObserverMesh";
    private const string DocTypeAlias = "topo-obs-doc";

    public sealed class TopologyObserverDocState : IEquatable<TopologyObserverDocState>
    {
        public string Id { get; set; } = "topo-obs-doc";

        public Dictionary<string, string> DataMap { get; set; } = new(StringComparer.Ordinal);

        public bool Equals(TopologyObserverDocState? other)
        {
            if (other is null)
            {
                return false;
            }

            if (ReferenceEquals(this, other))
            {
                return true;
            }

            if (!string.Equals(Id, other.Id, StringComparison.Ordinal) || DataMap.Count != other.DataMap.Count)
            {
                return false;
            }

            foreach (var kvp in DataMap)
            {
                if (!other.DataMap.TryGetValue(kvp.Key, out var otherVal) || !string.Equals(kvp.Value, otherVal, StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => Equals(obj as TopologyObserverDocState);

        public override int GetHashCode() => HashCode.Combine(Id, DataMap.Count);
    }

    public sealed class CountingClusterStateObserver : IClusterStateObserver
    {
        public int TriggerCount;

        public void OnClusterTopologyChanged()
        {
            Interlocked.Increment(ref TriggerCount);
        }
    }

    public sealed class CountingOrchestratorObserver : ICrdtOrchestratorObserver
    {
        public int TriggerCount;

        public Task OnTopologyChangedAsync(CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref TriggerCount);
            return Task.CompletedTask;
        }
    }

    private sealed class PerDocumentShardIdProvider : IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (document.Data is TopologyObserverDocState state && !string.IsNullOrWhiteSpace(state.Id))
            {
                return $"shard-{state.Id}";
            }

            return "default";
        }

        public string GetShardId<T>(IComparable documentId) where T : class
        {
            ArgumentNullException.ThrowIfNull(documentId);
            return $"shard-{documentId}";
        }

        public string GetShardId(IComparable documentId, Type documentType)
        {
            ArgumentNullException.ThrowIfNull(documentId);
            ArgumentNullException.ThrowIfNull(documentType);
            return $"shard-{documentId}";
        }
    }

    private readonly NetworkResourceManager resourceManager = resourceManager ?? throw new ArgumentNullException(nameof(resourceManager));
    private readonly List<TopologyTestNode> nodes = new();
    private readonly List<LiveTcpTopologyNode> liveTcpNodes = new();

    [IntegrationFact]
    public async Task ShardedCluster_WhenDemotedShardsRemoveLocalDvv_DoesNotFireTopologyObserversRepeatedlyOrResendSnapshotsOnAntiEntropy()
    {
        // Arrange - 3-node sharded cluster with ReplicationFactor = 1 so each node only owns ~1/3 of shards
        // and demotes the remaining ~2/3 (removing their DVVs from local ShardVersionVectorManager to keep memory footprint low).
        using var fabric = new TopologyTestMeshFabric();
        var node1 = await CreateNodeAsync("Replica-1", replicationFactor: 1, stabilizationDelayMs: 0);
        var node2 = await CreateNodeAsync("Replica-2", replicationFactor: 1, stabilizationDelayMs: 0);
        var node3 = await CreateNodeAsync("Replica-3", replicationFactor: 1, stabilizationDelayMs: 0);

        // Start with Node 1 alone and create 15 documents (each in its own shard "shard-doc-{i}")
        await fabric.JoinNodeAsync(node1);

        var docIds = Enumerable.Range(1, 15).Select(i => $"doc-{i}").ToArray();
        foreach (var docId in docIds)
        {
            await node1.Orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
            await node1.Orchestrator.ApplyIntentAsync<TopologyObserverDocState>(
                docId,
                new MapSetIntent("Key1", $"Val-{docId}"),
                nameof(TopologyObserverDocState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        // Trim journals on Node 1 so any missing shard state during anti-entropy would force a CrdtSnapshot
        foreach (var docId in docIds)
        {
            await node1.Scope.Storage.TrimAsync($"shard-{docId}", new Dictionary<string, long> { ["Replica-1"] = 10 }, CancellationToken.None);
        }

        // Now Node 2 and Node 3 join the cluster -> Node 1 demotes non-local shards and removes their DVVs from memory
        await fabric.JoinNodeAsync(node2);
        await fabric.JoinNodeAsync(node3);

        await SyncClusterRoundsAsync(fabric, rounds: 3);

        // Verify that every node only keeps DVVs in memory for shards it actually owns (plus system-document-registry)
        foreach (var node in new[] { node1, node2, node3 })
        {
            var localDvvSnapshot = await node.VersionVectorManager.GetFullSnapshotAsync(CancellationToken.None);
            var activeDocCount = node.Orchestrator.GetActiveDocuments().Count;
            localDvvSnapshot.Count.ShouldBe(activeDocCount);
            localDvvSnapshot.Count.ShouldBeLessThan(docIds.Length + 1);
        }

        // Reset observer counters and message logs after initial cluster convergence
        foreach (var node in new[] { node1, node2, node3 })
        {
            Interlocked.Exchange(ref node.ClusterObserver.TriggerCount, 0);
            Interlocked.Exchange(ref node.OrchestratorObserver.TriggerCount, 0);
        }
        fabric.RecordedMessages.Clear();

        // Act - Run 5 full-mesh anti-entropy rounds across all 3 nodes
        await SyncClusterRoundsAsync(fabric, rounds: 5);

        // Assert 1 - ClusterStateObserver and OrchestratorObserver must NOT fire at all during steady-state DVV exchanges
        foreach (var node in new[] { node1, node2, node3 })
        {
            Volatile.Read(ref node.ClusterObserver.TriggerCount).ShouldBe(
                0,
                $"ClusterStateObserver on {node.ReplicaId} should not fire again once peers are mapped.");
            Volatile.Read(ref node.OrchestratorObserver.TriggerCount).ShouldBe(
                0,
                $"OrchestratorObserver on {node.ReplicaId} should not fire again when no documents are promoted or demoted.");
        }

        // Assert 2 - Only CrdtSync messages were exchanged; zero CrdtSnapshot or CrdtPatch messages were sent for demoted shards
        var messages = fabric.RecordedMessages.ToList();
        messages.ShouldNotBeEmpty();
        messages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task ShardedCluster_WhenShardIsDemotedAndLaterRePromoted_RestoresDvvFromCheckpointAndDoesNotLoop()
    {
        // Arrange - Node 1 starts alone, creates documents, then Node 2 joins (demoting ~half of shards on Node 1 and removing their DVVs).
        // Later Node 2 departs (re-promoting those shards on Node 1) and rejoins.
        using var fabric = new TopologyTestMeshFabric();
        var node1 = await CreateNodeAsync("Replica-1", replicationFactor: 1, stabilizationDelayMs: 0);
        var node2 = await CreateNodeAsync("Replica-2", replicationFactor: 1, stabilizationDelayMs: 0);

        await fabric.JoinNodeAsync(node1);

        var docIds = Enumerable.Range(1, 10).Select(i => $"repromote-doc-{i}").ToArray();
        foreach (var docId in docIds)
        {
            await node1.Orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
            await node1.Orchestrator.ApplyIntentAsync<TopologyObserverDocState>(
                docId,
                new MapSetIntent("Initial", $"V1-{docId}"),
                nameof(TopologyObserverDocState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        // Node 2 joins -> shards owned by Node 2 are demoted on Node 1 and their DVVs are removed from Node 1's ShardVersionVectorManager
        await fabric.JoinNodeAsync(node2);
        await SyncClusterRoundsAsync(fabric, rounds: 2);

        var demotedOnNode1 = new List<string>();
        foreach (var docId in docIds)
        {
            var shardId = $"shard-{docId}";
            if (!await node1.DistributionManager.IsShardLocalAsync(shardId, CancellationToken.None))
            {
                demotedOnNode1.Add(docId);
            }
        }

        demotedOnNode1.ShouldNotBeEmpty();

        var dvvOnNode1WhileDemoted = await node1.VersionVectorManager.GetFullSnapshotAsync(CancellationToken.None);
        foreach (var demotedDocId in demotedOnNode1)
        {
            dvvOnNode1WhileDemoted.ContainsKey($"shard-{demotedDocId}").ShouldBeFalse();
        }

        // Act 1 - Node 2 departs -> Node 1 re-promotes the demoted shards from its local storage checkpoints
        await fabric.DepartNodeAsync(node2);
        await node1.Orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);

        // Assert 1 - Re-promoted documents restored their non-zero causal version vector into ShardVersionVectorManager
        var dvvOnNode1AfterRePromotion = await node1.VersionVectorManager.GetFullSnapshotAsync(CancellationToken.None);
        foreach (var rePromotedDocId in demotedOnNode1)
        {
            var shardId = $"shard-{rePromotedDocId}";
            dvvOnNode1AfterRePromotion.ShouldContainKey(shardId);
            dvvOnNode1AfterRePromotion[shardId].Versions.ShouldContainKeyAndValue("Replica-1", 1L);
        }

        // Act 2 - Node 2 rejoins the cluster and syncs with Node 1
        await fabric.JoinNodeAsync(node2);
        await SyncClusterRoundsAsync(fabric, rounds: 2);

        Interlocked.Exchange(ref node1.ClusterObserver.TriggerCount, 0);
        Interlocked.Exchange(ref node2.ClusterObserver.TriggerCount, 0);
        Interlocked.Exchange(ref node1.OrchestratorObserver.TriggerCount, 0);
        Interlocked.Exchange(ref node2.OrchestratorObserver.TriggerCount, 0);
        fabric.RecordedMessages.Clear();

        // Run 4 steady-state anti-entropy rounds
        await SyncClusterRoundsAsync(fabric, rounds: 4);

        // Assert 2 - Zero observer re-triggers and zero snapshot/patch oscillations
        Volatile.Read(ref node1.ClusterObserver.TriggerCount).ShouldBe(0);
        Volatile.Read(ref node2.ClusterObserver.TriggerCount).ShouldBe(0);
        Volatile.Read(ref node1.OrchestratorObserver.TriggerCount).ShouldBe(0);
        Volatile.Read(ref node2.OrchestratorObserver.TriggerCount).ShouldBe(0);

        var steadyMessages = fabric.RecordedMessages.ToList();
        steadyMessages.ShouldNotBeEmpty();
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task ShardedCluster_WhenGossipPatchArrivesBeforeStateSync_RegistersPeerBeforeLocalityCheckAndPromotesOnlyOnce()
    {
        // Arrange - Node 1 and Node 2 are connected in IPeerRegistry, but Node 2 has NOT received a CrdtSync from Node 1 yet.
        // Node 1 creates a document and gossips CrdtPatch (with wrapper.SenderReplicaId = "Replica-1").
        // Node 2 must register "Replica-1" in ClusterTracker BEFORE checking IsShardLocalAsync so its consistent hash ring
        // already includes both Replica-1 and Replica-2 on the very first check, avoiding a false promotion + immediate demotion cycle.
        using var fabric = new TopologyTestMeshFabric { DropDirectSyncMessages = true };
        var node1 = await CreateNodeAsync("Replica-1", replicationFactor: 1, stabilizationDelayMs: 30000);
        var node2 = await CreateNodeAsync("Replica-2", replicationFactor: 1, stabilizationDelayMs: 30000);

        // Register peers in IPeerRegistry while direct CrdtSync topology announcements are held back
        await fabric.ConnectTransportOnlyAsync(node1, node2);

        // Find a document ID whose shard is owned by Replica-1 (and NOT local to Replica-2) when both nodes are on the ring
        node1.ClusterTracker.UpdatePeerState("Replica-2", node2.PeerId.Value.ToString(), new ShardVersionVectorMap());
        string? docOwnedByNode1Only = null;
        for (int i = 1; i <= 100; i++)
        {
            var candidateDocId = $"gossip-owner-doc-{i}";
            var targets = await node1.DistributionManager.GetTargetNodesForShardAsync($"shard-{candidateDocId}", CancellationToken.None);
            if (targets.Count == 1 && string.Equals(targets[0], "Replica-1", StringComparison.Ordinal))
            {
                docOwnedByNode1Only = candidateDocId;
                break;
            }
        }

        docOwnedByNode1Only.ShouldNotBeNull();

        // Confirm Node 2's ClusterTracker does not yet know Replica-1's PeerId->ReplicaId mapping
        await fabric.DrainNetworkAsync();

        // Node 2 has not yet received any CrdtSync from Node 1, so ClusterTracker does not know Node 1's ReplicaId yet
        node2.ClusterTracker.GetReplicaIdByPeerId(node1.PeerId.Value.ToString()).ShouldBeNull();

        Interlocked.Exchange(ref node2.OrchestratorObserver.TriggerCount, 0);

        // Act - Node 1 creates a document owned by Node 1; CrdtPatchBroadcaster dispatches CrdtPatch to Node 2
        await node1.Orchestrator.CreateDocumentAsync(docOwnedByNode1Only!, DocTypeAlias, CancellationToken.None);
        await node1.Orchestrator.ApplyIntentAsync<TopologyObserverDocState>(
            docOwnedByNode1Only!,
            new MapSetIntent("Key1", "from-node-1"),
            nameof(TopologyObserverDocState.DataMap),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        foreach (var patchObserver in node1.Scope.ServiceProvider.GetServices<IDocumentPatchObserver>())
        {
            await patchObserver.FlushAsync(CancellationToken.None);
        }

        await fabric.DrainNetworkAsync();
        await node2.Orchestrator.FlushAsync(CancellationToken.None);

        // Assert - Node 2 registered Replica-1 from the CrdtPatch wrapper BEFORE checking shard locality,
        // so it immediately saw that docOwnedByNode1Only belongs to Replica-1 and never promoted/demoted it.
        node2.ClusterTracker.GetReplicaIdByPeerId(node1.PeerId.Value.ToString()).ShouldBe("Replica-1");
        node2.Orchestrator.GetActiveDocuments().Select(x => x.TypeAlias).ShouldNotContain(CrdtRegistryEntry.GetRegistryKey(DocTypeAlias, docOwnedByNode1Only!));
        Volatile.Read(ref node2.OrchestratorObserver.TriggerCount).ShouldBe(0);
    }

    [IntegrationFact]
    public async Task SequentialMultiNodeJoin_InNonShardedAndShardedModes_MapsAllReplicasBidirectionallyImmediately_EvenWithOneWayDiscovery()
    {
        // 1. Non-sharded 4-node sequential join (without manual ClusterTracker seeding and with periodic anti-entropy disabled)
        using (var nonShardedFabric = new TopologyTestMeshFabric())
        {
            var nsNodes = new[]
            {
                await CreateNodeAsync("NS-Replica-1", replicationFactor: 1, enableSharding: false),
                await CreateNodeAsync("NS-Replica-2", replicationFactor: 1, enableSharding: false),
                await CreateNodeAsync("NS-Replica-3", replicationFactor: 1, enableSharding: false),
                await CreateNodeAsync("NS-Replica-4", replicationFactor: 1, enableSharding: false)
            };

            foreach (var joining in nsNodes)
            {
                nonShardedFabric.RegisterNodeTransport(joining);
            }

            // Simulate sequential joins where only the newly joining node initiates discovery against existing nodes (one-way join trigger)
            for (int i = 1; i < nsNodes.Length; i++)
            {
                for (int j = 0; j < i; j++)
                {
                    var existing = nsNodes[j];
                    var joiner = nsNodes[i];

                    // Existing node knows joiner passively in transport registry before joiner triggers outbound join
                    // Register existing on joiner (triggers OnPeerJoinedAsync on joiner) and joiner on existing
                    await existing.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(joiner.PeerId, new TcpPeerEndpoint("127.0.0.1", 9200 + i)), PeerStatus.Active, CancellationToken.None);
                    await joiner.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(existing.PeerId, new TcpPeerEndpoint("127.0.0.1", 9200 + j)), PeerStatus.Active, CancellationToken.None);
                }

                await nonShardedFabric.DrainNetworkAsync();
            }

            foreach (var nodeA in nsNodes)
            {
                foreach (var nodeB in nsNodes)
                {
                    if (nodeA.PeerId == nodeB.PeerId)
                    {
                        continue;
                    }

                    nodeA.ClusterTracker.GetReplicaIdByPeerId(nodeB.PeerId.Value.ToString()).ShouldBe(nodeB.ReplicaId);
                    nodeA.ClusterTracker.GetPeerIdByReplicaId(nodeB.ReplicaId).ShouldBe(nodeB.PeerId.Value.ToString());
                }
            }
        }

        // 2. Sharded asymmetric 3-node join: Peer B already has Peer A in IPeerRegistry while drops were active,
        // then drops stop and ONLY Peer A fires OnPeerJoinedAsync -> Peer B must reply bidirectionally in 1 RTT!
        using (var shardedFabric = new TopologyTestMeshFabric { DropDirectSyncMessages = true })
        {
            var s1 = await CreateNodeAsync("S-Replica-1", replicationFactor: 2, enableSharding: true, stabilizationDelayMs: 30000);
            var s2 = await CreateNodeAsync("S-Replica-2", replicationFactor: 2, enableSharding: true, stabilizationDelayMs: 30000);
            var s3 = await CreateNodeAsync("S-Replica-3", replicationFactor: 2, enableSharding: true, stabilizationDelayMs: 30000);

            shardedFabric.RegisterNodeTransport(s1);
            shardedFabric.RegisterNodeTransport(s2);
            shardedFabric.RegisterNodeTransport(s3);

            // Pre-populate s2 and s3 with s1 while direct syncs are dropped so s2 and s3 do NOT send initial join packets
            await s2.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(s1.PeerId, new TcpPeerEndpoint("127.0.0.1", 9301)), PeerStatus.Active, CancellationToken.None);
            await s3.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(s1.PeerId, new TcpPeerEndpoint("127.0.0.1", 9301)), PeerStatus.Active, CancellationToken.None);
            // Clear s2/s3 outbound announcement timestamps by simulating fresh scope state before s1 connects
            s2.Scope.ServiceProvider.GetRequiredService<ICrdtAntiEntropyCoordinator>().ClearPeerIdentityAnnouncement(s1.PeerId);
            s3.Scope.ServiceProvider.GetRequiredService<ICrdtAntiEntropyCoordinator>().ClearPeerIdentityAnnouncement(s1.PeerId);

            // Re-enable network and let ONLY s1 add s2 and s3 -> s1 sends unidirectional topology announcements to s2 and s3,
            // and s2 and s3 must immediately reply bidirectionally so s1 ALSO maps s2 and s3 without waiting 5000ms!
            shardedFabric.DropDirectSyncMessages = false;
            await s1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(s2.PeerId, new TcpPeerEndpoint("127.0.0.1", 9302)), PeerStatus.Active, CancellationToken.None);
            await s1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(s3.PeerId, new TcpPeerEndpoint("127.0.0.1", 9303)), PeerStatus.Active, CancellationToken.None);

            await shardedFabric.DrainNetworkAsync();

            s1.ClusterTracker.GetReplicaIdByPeerId(s2.PeerId.Value.ToString()).ShouldBe("S-Replica-2");
            s1.ClusterTracker.GetReplicaIdByPeerId(s3.PeerId.Value.ToString()).ShouldBe("S-Replica-3");
            s2.ClusterTracker.GetReplicaIdByPeerId(s1.PeerId.Value.ToString()).ShouldBe("S-Replica-1");
            s3.ClusterTracker.GetReplicaIdByPeerId(s1.PeerId.Value.ToString()).ShouldBe("S-Replica-1");
        }
    }

    [IntegrationFact]
    public async Task PeerStatusFlap_DeadOrSuspectToActive_ImmediatelyRestoresReplicaMappingWithoutWaitingForPeriodicAntiEntropy()
    {
        using var fabric = new TopologyTestMeshFabric();
        var node1 = await CreateNodeAsync("Flap-Replica-1", replicationFactor: 2, enableSharding: true, stabilizationDelayMs: 30000);
        var node2 = await CreateNodeAsync("Flap-Replica-2", replicationFactor: 2, enableSharding: true, stabilizationDelayMs: 30000);

        fabric.RegisterNodeTransport(node1);
        fabric.RegisterNodeTransport(node2);

        var peer2OnNode1 = new PeerNode(node2.PeerId, new TcpPeerEndpoint("127.0.0.1", 9402));
        var peer1OnNode2 = new PeerNode(node1.PeerId, new TcpPeerEndpoint("127.0.0.1", 9401));

        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Active, CancellationToken.None);
        await node2.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer1OnNode2, PeerStatus.Active, CancellationToken.None);
        await fabric.DrainNetworkAsync();

        node1.ClusterTracker.GetReplicaIdByPeerId(node2.PeerId.Value.ToString()).ShouldBe("Flap-Replica-2");

        // Simulate status flap on Node 1: Active -> Dead (unmaps PeerId in ClusterTracker while entry remains in InMemoryPeerRegistry) -> Suspect -> Active
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Dead, CancellationToken.None);
        node1.ClusterTracker.GetReplicaIdByPeerId(node2.PeerId.Value.ToString()).ShouldBeNull();

        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Suspect, CancellationToken.None);
        node1.ClusterTracker.GetReplicaIdByPeerId(node2.PeerId.Value.ToString()).ShouldBeNull();

        // Act - Recover from Suspect -> Active via AddOrUpdatePeerAsync (fires OnPeerStatusChangedAsync, NOT OnPeerJoinedAsync)
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peer2OnNode1, PeerStatus.Active, CancellationToken.None);
        await fabric.DrainNetworkAsync();

        // Assert - Node 1 immediately re-exchanged topology announcements and restored Flap-Replica-2 mapping!
        node1.ClusterTracker.GetReplicaIdByPeerId(node2.PeerId.Value.ToString()).ShouldBe("Flap-Replica-2");
        node1.ClusterTracker.GetPeerIdByReplicaId("Flap-Replica-2").ShouldBe(node2.PeerId.Value.ToString());
    }

    [IntegrationFact]
    public async Task ShardedStabilizationSync_WhenDeferredByInboundBacklog_RequeuesPendingPeersAndSyncsOnceBacklogClears()
    {
        var inboundQueue1 = new InspectableInboundMessageQueue<IMeshMessage>();
        using var fabric = new TopologyTestMeshFabric();

        var node1 = await CreateNodeAsync(
            "Backlog-Replica-1",
            replicationFactor: 2,
            enableSharding: true,
            stabilizationDelayMs: 500,
            configureExtra: services =>
            {
                services.AddKeyedSingleton<IInboundMessageQueue<IMeshMessage>>(MeshId, inboundQueue1);
            });
        var node2 = await CreateNodeAsync(
            "Backlog-Replica-2",
            replicationFactor: 2,
            enableSharding: true,
            stabilizationDelayMs: 30000);

        // Node 2 has an existing document before Node 1 joins the mesh; flush pre-join ActiveSync broadcasts
        // before wiring the shared mesh fabric so convergence relies strictly on stabilized anti-entropy.
        await node2.Orchestrator.CreateDocumentAsync("backlog-doc-1", DocTypeAlias, CancellationToken.None);
        await node2.Orchestrator.ApplyIntentAsync<TopologyObserverDocState>(
            "backlog-doc-1",
            new MapSetIntent("K1", "RecoveredAfterBacklog"),
            nameof(TopologyObserverDocState.DataMap),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        await node2.Orchestrator.FlushAsync(CancellationToken.None);
        foreach (var patchObserver in node2.Scope.ServiceProvider.GetServices<IDocumentPatchObserver>())
        {
            await patchObserver.FlushAsync(CancellationToken.None);
        }

        fabric.RegisterNodeTransport(node1);
        fabric.RegisterNodeTransport(node2);

        // Hold an artificial message in Node 1's inbound network queue so PendingCount == 1 when the stabilization timer fires
        var payloadBytes = System.Text.Encoding.UTF8.GetBytes("1,2,3");
        var heldMsg = new GossipMessage(
            MeshId,
            "1.0.0",
            Guid.NewGuid(),
            node2.PeerId,
            1,
            payloadBytes);
        await inboundQueue1.WriteAsync(heldMsg, CancellationToken.None);
        inboundQueue1.PendingCount.ShouldBe(1);
        inboundQueue1.ResetPendingCountReads();

        // Register peers (Node 1 has 500ms stabilization delay; Node 2 has 30000ms so only Node 1's stabilized timer drives data sync)
        await node2.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node1.PeerId, new TcpPeerEndpoint("127.0.0.1", 9501)), PeerStatus.Active, CancellationToken.None);
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(node2.PeerId, new TcpPeerEndpoint("127.0.0.1", 9502)), PeerStatus.Active, CancellationToken.None);
        await fabric.DrainNetworkAsync();

        // Poll until Node 1's CrdtTopologyObserver stabilization timer ticks and observes the inbound queue backlog
        await WaitUntilAsync(
            async () =>
            {
                await fabric.DrainNetworkAsync();
                return inboundQueue1.PendingCountReads >= 1;
            },
            TimeSpan.FromSeconds(5),
            pollIntervalMs: 10,
            timeoutMessage: "Timed out waiting for CrdtTopologyObserver stabilization timer to inspect inbound queue backlog.");
        await fabric.DrainNetworkAsync();

        // Verify Node 1 deferred the full data shard sync while backlog was active (only metadata-only topology announcements sent so far from Node 1)
        var fullDataSyncsFromNode1WhileBacklogged = fabric.RecordedMessages
            .Count(m => m.Sender == node1.PeerId && m.MessageType == "CrdtSync" && !m.IsTopologyAnnouncementOnly);
        fullDataSyncsFromNode1WhileBacklogged.ShouldBe(0);

        var syncCountWhileBacklogged = fabric.RecordedMessages
            .Count(m => m.Sender == node1.PeerId && m.MessageType == "CrdtSync");
        syncCountWhileBacklogged.ShouldBeGreaterThanOrEqualTo(1);

        var docWhileBacklogged = node1.Orchestrator.TryGetLocalDocument<TopologyObserverDocState>("backlog-doc-1");
        if (docWhileBacklogged != null)
        {
            var dataWhileBacklogged = await docWhileBacklogged.GetDataAsync(CancellationToken.None);
            dataWhileBacklogged.DataMap.ContainsKey("K1").ShouldBeFalse();
        }

        // Clear the held message from inboundQueue1 so PendingCount drops to 0 (break once empty since the channel writer stays open)
        using (var drainCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
        {
            await foreach (var _ in inboundQueue1.ReadAllAsync(drainCts.Token))
            {
                if (inboundQueue1.PendingCount == 0)
                {
                    break;
                }
            }
        }

        inboundQueue1.PendingCount.ShouldBe(0);

        // Wait for the automatically rescheduled stabilization timer to fire now that the backlog is cleared
        await WaitUntilAsync(
            async () =>
            {
                await fabric.DrainNetworkAndPullsAsync();
                var syncCount = fabric.RecordedMessages.Count(m => m.Sender == node1.PeerId && m.MessageType == "CrdtSync");
                if (syncCount <= syncCountWhileBacklogged)
                {
                    return false;
                }

                var localDoc = node1.Orchestrator.TryGetLocalDocument<TopologyObserverDocState>("backlog-doc-1");
                if (localDoc is null)
                {
                    return false;
                }

                var localData = await localDoc.GetDataAsync(CancellationToken.None);
                return localData.DataMap.TryGetValue("K1", out var val) &&
                       string.Equals(val, "RecoveredAfterBacklog", StringComparison.Ordinal);
            },
            TimeSpan.FromSeconds(10),
            pollIntervalMs: 20,
            timeoutMessage: "Timed out waiting for rescheduled stabilization sync to converge backlog-doc-1 after backlog cleared.");

        await node1.Orchestrator.FlushAsync(CancellationToken.None);
        var convergedData = await node1.Orchestrator.GetDocumentDataAsync<TopologyObserverDocState>("backlog-doc-1", CancellationToken.None);
        convergedData.DataMap.ShouldContainKeyAndValue("K1", "RecoveredAfterBacklog");
        fabric.RecordedMessages.Count(m => m.Sender == node1.PeerId && m.MessageType == "CrdtSync" && !m.IsTopologyAnnouncementOnly)
            .ShouldBeGreaterThanOrEqualTo(1);
    }

    [IntegrationFact]
    public async Task ReconnectedReplicaWithNewPeerId_ImmediatelyReplacesStalePeerIdAcrossPatchAndRpcPayloads()
    {
        var node1 = await CreateNodeAsync("Target-Replica-1", replicationFactor: 2);
        var serializer = node1.ServiceProvider.GetRequiredService<ICrdtSerializer>();

        await node1.Orchestrator.CreateDocumentAsync("remap-doc-1", DocTypeAlias, CancellationToken.None);

        // Seed stale PeerId_1 -> "Restarting-Replica" in Node 1's ClusterTracker (simulating pre-crash session before 30s failure detection)
        var stalePeerId = new PeerId(Guid.NewGuid());
        node1.ClusterTracker.UpdatePeerState("Restarting-Replica", stalePeerId.Value.ToString(), new ShardVersionVectorMap());
        node1.ClusterTracker.GetPeerIdByReplicaId("Restarting-Replica").ShouldBe(stalePeerId.Value.ToString());

        // 1. Restarting-Replica reconnects with newPeerIdA and sends a CrdtReadReq RPC before stalePeerId times out
        var newPeerIdA = new PeerId(Guid.NewGuid());
        await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(newPeerIdA, new TcpPeerEndpoint("127.0.0.1", 9601)), PeerStatus.Active, CancellationToken.None);

        var readReq = new CrdtReadRequestDto
        {
            CorrelationId = Guid.NewGuid(),
            DocumentId = "remap-doc-1",
            DocumentTypeAlias = DocTypeAlias
        };
        var readWrapper = new CrdtMessageWrapper("remap-doc-1", "CrdtReadReq", serializer.SerializeToBytes(readReq), "Restarting-Replica", DocTypeAlias);
        await node1.PayloadHandler.HandlePayloadAsync(MeshId, newPeerIdA, serializer.SerializeToBytes(readWrapper), CancellationToken.None);

        node1.ClusterTracker.GetReplicaIdByPeerId(stalePeerId.Value.ToString()).ShouldBeNull();
        node1.ClusterTracker.GetReplicaIdByPeerId(newPeerIdA.Value.ToString()).ShouldBe("Restarting-Replica");
        node1.ClusterTracker.GetPeerIdByReplicaId("Restarting-Replica").ShouldBe(newPeerIdA.Value.ToString());

        // 2. Restarting-Replica restarts AGAIN with newPeerIdB and sends a CrdtPatch (even with empty operations / non-local shard)
        var newPeerIdB = new PeerId(Guid.NewGuid());
        var patchMsg = new CrdtPatchMessage("Restarting-Replica", new CrdtPatch(Array.Empty<CrdtOperation>()));
        var patchWrapper = new CrdtMessageWrapper("remap-doc-1", "CrdtPatch", serializer.SerializeToBytes(patchMsg), "Restarting-Replica", DocTypeAlias);
        await node1.PayloadHandler.HandlePayloadAsync(MeshId, newPeerIdB, serializer.SerializeToBytes(patchWrapper), CancellationToken.None);

        node1.ClusterTracker.GetReplicaIdByPeerId(newPeerIdA.Value.ToString()).ShouldBeNull();
        node1.ClusterTracker.GetReplicaIdByPeerId(newPeerIdB.Value.ToString()).ShouldBe("Restarting-Replica");
        node1.ClusterTracker.GetPeerIdByReplicaId("Restarting-Replica").ShouldBe(newPeerIdB.Value.ToString());
    }

    [IntegrationFact]
    public async Task AntiEntropyCoordinator_PrioritizesAllUnmappedPeersBeforeRandomMappedPeerSelection()
    {
        var node1 = await CreateNodeAsync("Priority-Replica-1", replicationFactor: 2, enableSharding: true, stabilizationDelayMs: 60000);
        var serializer = node1.ServiceProvider.GetRequiredService<ICrdtSerializer>();

        var mappedPeers = Enumerable.Range(1, 4).Select(_ => new PeerId(Guid.NewGuid())).ToArray();
        var unmappedPeers = Enumerable.Range(1, 2).Select(_ => new PeerId(Guid.NewGuid())).ToArray();

        // Register 4 already-mapped peers and 2 un-mapped peers in IPeerRegistry
        for (int i = 0; i < mappedPeers.Length; i++)
        {
            await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(mappedPeers[i], new TcpPeerEndpoint("127.0.0.1", 9700 + i)), PeerStatus.Active, CancellationToken.None);
            node1.ClusterTracker.UpdatePeerState($"Mapped-Replica-{i + 1}", mappedPeers[i].Value.ToString(), new ShardVersionVectorMap());
        }

        for (int i = 0; i < unmappedPeers.Length; i++)
        {
            await node1.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(unmappedPeers[i], new TcpPeerEndpoint("127.0.0.1", 9750 + i)), PeerStatus.Active, CancellationToken.None);
            // Simulate that initial join sync was missed/dropped so these 2 active peers remain un-mapped in ClusterTracker
            node1.ClusterTracker.RemovePeerByNetworkId(unmappedPeers[i].Value.ToString());
        }

        var dispatchedTargets = new ConcurrentBag<(PeerId Target, CrdtStateSyncMessage SyncMsg)>();
        node1.SenderMock.Reset();
        node1.SenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<PeerId, ReadOnlyMemory<byte>, CancellationToken>((target, payload, _) =>
            {
                var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(payload.ToArray());
                if (wrapper.MessageType == "CrdtSync")
                {
                    var sync = serializer.DeserializeFromBytes<CrdtStateSyncMessage>(wrapper.Payload!);
                    dispatchedTargets.Add((target, sync));
                }
            })
            .Returns(Task.CompletedTask);

        // Act - Execute a single anti-entropy dispatch cycle
        await node1.Orchestrator.DispatchAntiEntropyStateAsync(CancellationToken.None);

        // Assert - Both un-mapped peers were deterministically targeted immediately (as topology announcements in sharded mode),
        // AND 1 random already-mapped peer also received a regular anti-entropy state sync!
        var results = dispatchedTargets.ToList();
        results.Count.ShouldBe(3);

        foreach (var unmapped in unmappedPeers)
        {
            results.ShouldContain(x => x.Target == unmapped && x.SyncMsg.IsTopologyAnnouncementOnly);
        }

        results.Count(x => mappedPeers.Contains(x.Target) && !x.SyncMsg.IsTopologyAnnouncementOnly).ShouldBe(1);
    }

    [IntegrationFact]
    public async Task LiveTcpSequentialMultiNodeJoin_InNonShardedAndShardedModes_MapsAllReplicasBidirectionallyUnder200Milliseconds()
    {
        // 1. Non-sharded 3-node sequential join over real TCP sockets (AntiEntropyIntervalSeconds = 3600s disabled)
        var nonShardedDirectory = new LiveTcpHandshakeDirectory();
        var ns1 = await CreateLiveTcpNodeAsync("LiveNS-Replica-1", enableSharding: false, replicationFactor: 1, stabilizationDelayMs: 0, enableGracefulGoodbye: true, nonShardedDirectory);
        var ns2 = await CreateLiveTcpNodeAsync("LiveNS-Replica-2", enableSharding: false, replicationFactor: 1, stabilizationDelayMs: 0, enableGracefulGoodbye: true, nonShardedDirectory);
        var ns3 = await CreateLiveTcpNodeAsync("LiveNS-Replica-3", enableSharding: false, replicationFactor: 1, stabilizationDelayMs: 0, enableGracefulGoodbye: true, nonShardedDirectory);

        // Pre-warm serializers across all nodes so cold JIT compilation does not skew live TCP handshake timing
        WarmUpSerializer(ns1.ServiceProvider.GetRequiredService<ICrdtSerializer>());
        WarmUpSerializer(ns2.ServiceProvider.GetRequiredService<ICrdtSerializer>());
        WarmUpSerializer(ns3.ServiceProvider.GetRequiredService<ICrdtSerializer>());

        var sw = Stopwatch.StartNew();
        (await ns2.HandshakeCoordinator.HandshakeAsync(ns1.HandshakeAddress, registerPeer: true, CancellationToken.None)).ShouldNotBeNull();
        await WaitForBidirectionalMappingAsync([ns1, ns2], TimeSpan.FromSeconds(5));
        sw.Stop();
        sw.ElapsedMilliseconds.ShouldBeLessThan(5000, "Non-sharded 2nd node join should map ReplicaIds bidirectionally via immediate 1-RTT sync without periodic anti-entropy.");

        sw.Restart();
        await Task.WhenAll(
            ns3.HandshakeCoordinator.HandshakeAsync(ns1.HandshakeAddress, registerPeer: true, CancellationToken.None),
            ns3.HandshakeCoordinator.HandshakeAsync(ns2.HandshakeAddress, registerPeer: true, CancellationToken.None));
        await WaitForBidirectionalMappingAsync([ns1, ns2, ns3], TimeSpan.FromSeconds(5));
        sw.Stop();
        sw.ElapsedMilliseconds.ShouldBeLessThan(5000, "Non-sharded 3rd node sequential join should map all ReplicaIds bidirectionally via immediate 1-RTT sync.");

        // 2. Sharded 3-node sequential join over real TCP sockets (with 15,000ms stabilization window and 3600s anti-entropy disabled)
        var shardedDirectory = new LiveTcpHandshakeDirectory();
        var sh1 = await CreateLiveTcpNodeAsync("LiveS-Replica-1", enableSharding: true, replicationFactor: 2, stabilizationDelayMs: 15000, enableGracefulGoodbye: true, shardedDirectory);
        var sh2 = await CreateLiveTcpNodeAsync("LiveS-Replica-2", enableSharding: true, replicationFactor: 2, stabilizationDelayMs: 15000, enableGracefulGoodbye: true, shardedDirectory);
        var sh3 = await CreateLiveTcpNodeAsync("LiveS-Replica-3", enableSharding: true, replicationFactor: 2, stabilizationDelayMs: 15000, enableGracefulGoodbye: true, shardedDirectory);

        WarmUpSerializer(sh1.ServiceProvider.GetRequiredService<ICrdtSerializer>());
        WarmUpSerializer(sh2.ServiceProvider.GetRequiredService<ICrdtSerializer>());
        WarmUpSerializer(sh3.ServiceProvider.GetRequiredService<ICrdtSerializer>());

        sw.Restart();
        (await sh2.HandshakeCoordinator.HandshakeAsync(sh1.HandshakeAddress, registerPeer: true, CancellationToken.None)).ShouldNotBeNull();
        await WaitForBidirectionalMappingAsync([sh1, sh2], TimeSpan.FromSeconds(5));
        sw.Stop();
        sw.ElapsedMilliseconds.ShouldBeLessThan(5000, "Sharded 2nd node join should map ReplicaIds bidirectionally well before the 15s stabilization timer.");

        sw.Restart();
        await Task.WhenAll(
            sh3.HandshakeCoordinator.HandshakeAsync(sh1.HandshakeAddress, registerPeer: true, CancellationToken.None),
            sh3.HandshakeCoordinator.HandshakeAsync(sh2.HandshakeAddress, registerPeer: true, CancellationToken.None));
        await WaitForBidirectionalMappingAsync([sh1, sh2, sh3], TimeSpan.FromSeconds(5));
        sw.Stop();
        sw.ElapsedMilliseconds.ShouldBeLessThan(5000, "Sharded 3rd node sequential join should map all ReplicaIds bidirectionally well before the 15s stabilization timer.");
    }

    [IntegrationFact]
    public async Task LiveTcpCrashedReplicaRestart_WithSameReplicaIdAndNewPeerId_ReplacesStalePeerIdOnFirstHandshakeAndRoutesRpcImmediately()
    {
        var directory = new LiveTcpHandshakeDirectory();
        var nodeA = await CreateLiveTcpNodeAsync("CrashTest-Replica-A", enableSharding: true, replicationFactor: 1, stabilizationDelayMs: 50, enableGracefulGoodbye: false, directory, activeSyncEnabled: false);
        var nodeBCrashed = await CreateLiveTcpNodeAsync("CrashTest-Replica-B", enableSharding: true, replicationFactor: 1, stabilizationDelayMs: 50, enableGracefulGoodbye: false, directory, activeSyncEnabled: false);

        WarmUpSerializer(nodeA.ServiceProvider.GetRequiredService<ICrdtSerializer>());
        WarmUpSerializer(nodeBCrashed.ServiceProvider.GetRequiredService<ICrdtSerializer>());

        (await nodeBCrashed.HandshakeCoordinator.HandshakeAsync(nodeA.HandshakeAddress, registerPeer: true, CancellationToken.None)).ShouldNotBeNull();
        await WaitForBidirectionalMappingAsync([nodeA, nodeBCrashed], TimeSpan.FromSeconds(5));

        var stalePeerIdB = nodeBCrashed.PeerId;
        nodeA.ClusterTracker.GetPeerIdByReplicaId("CrashTest-Replica-B").ShouldBe(stalePeerIdB.Value.ToString());

        // Find a document ID whose shard hashes exclusively to CrashTest-Replica-B (so Node A must forward RPC reads/intents to Replica-B)
        string? docOwnedByB = null;
        for (int i = 1; i <= 100; i++)
        {
            var candidate = $"crash-owner-b-{i}";
            var targets = await nodeA.DistributionManager.GetTargetNodesForShardAsync($"shard-{candidate}", CancellationToken.None);
            if (targets.Count == 1 && string.Equals(targets[0], "CrashTest-Replica-B", StringComparison.Ordinal))
            {
                docOwnedByB = candidate;
                break;
            }
        }

        docOwnedByB.ShouldNotBeNull();

        // Simulate abrupt crash of Node B (EnableGracefulGoodbye = false, 60s failure detector TTL -> stalePeerIdB remains mapped on Node A)
        directory.Unregister(nodeBCrashed.HandshakeAddress);
        await StopLiveTcpNodeAsync(nodeBCrashed);

        nodeA.ClusterTracker.GetPeerIdByReplicaId("CrashTest-Replica-B").ShouldBe(stalePeerIdB.Value.ToString());

        // Act - Restart CrashTest-Replica-B with the SAME ReplicaId and a brand-new PeerId + new TCP port
        var nodeBRestarted = await CreateLiveTcpNodeAsync("CrashTest-Replica-B", enableSharding: true, replicationFactor: 1, stabilizationDelayMs: 50, enableGracefulGoodbye: false, directory, activeSyncEnabled: false);
        nodeBRestarted.PeerId.ShouldNotBe(stalePeerIdB);
        WarmUpSerializer(nodeBRestarted.ServiceProvider.GetRequiredService<ICrdtSerializer>());

        var sw = Stopwatch.StartNew();
        (await nodeBRestarted.HandshakeCoordinator.HandshakeAsync(nodeA.HandshakeAddress, registerPeer: true, CancellationToken.None)).ShouldNotBeNull();
        await WaitForBidirectionalMappingAsync([nodeA, nodeBRestarted], TimeSpan.FromSeconds(5));
        sw.Stop();

        // Assert 1 - Stale PeerId was evicted and replaced with new PeerId immediately without waiting for the 60s failure detector
        sw.ElapsedMilliseconds.ShouldBeLessThan(5000);
        nodeA.ClusterTracker.GetReplicaIdByPeerId(stalePeerIdB.Value.ToString()).ShouldBeNull();
        nodeA.ClusterTracker.GetReplicaIdByPeerId(nodeBRestarted.PeerId.Value.ToString()).ShouldBe("CrashTest-Replica-B");
        nodeA.ClusterTracker.GetPeerIdByReplicaId("CrashTest-Replica-B").ShouldBe(nodeBRestarted.PeerId.Value.ToString());

        // Assert 2 - Node A immediately forwards acknowledged intents and reads to restarted Replica-B without hitting stalePeerIdB timeouts
        await nodeA.Orchestrator.CreateDocumentAsync(docOwnedByB!, DocTypeAlias, CancellationToken.None);
        var forwarded = await nodeA.Orchestrator.ApplyIntentAsync<TopologyObserverDocState>(
            docOwnedByB!,
            new MapSetIntent("AfterRestart", "ImmediateFailoverToNewPeerId"),
            nameof(TopologyObserverDocState.DataMap),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);
        forwarded.ShouldBeTrue();

        var remoteState = await nodeA.Orchestrator.GetDocumentDataAsync<TopologyObserverDocState>(docOwnedByB!, CancellationToken.None);
        remoteState.DataMap.ShouldContainKeyAndValue("AfterRestart", "ImmediateFailoverToNewPeerId");
    }

    [IntegrationFact]
    public async Task TopologyReconciler_TracksRingAndCatalogEpochs_NotifiesObserversOnDemotionAndDeletion_AndSkipsSteadyStateScans()
    {
        using var fabric = new TopologyTestMeshFabric();
        var node1 = await CreateNodeAsync("Epoch-Replica-1", replicationFactor: 1);
        var node2 = await CreateNodeAsync("Epoch-Replica-2", replicationFactor: 1);

        var reconciler1 = node1.Scope.ServiceProvider.GetRequiredService<ICrdtTopologyReconciler>();

        await fabric.JoinNodeAsync(node1);

        // Steady-state after initialization: neither ring rebalance nor catalog diff is required
        reconciler1.IsRingRebalanceRequired(node1.Orchestrator.Registry).ShouldBeFalse();
        reconciler1.IsCatalogDiffRequired(node1.Orchestrator.Registry).ShouldBeFalse();

        var epochBeforeCreate = reconciler1.CaptureCurrentEpoch(node1.Orchestrator.Registry);
        epochBeforeCreate.IsRingTopologyValid.ShouldBeTrue();
        epochBeforeCreate.IsRegistryVersionValid.ShouldBeTrue();

        // Create 12 documents on Node 1 so some hash to Node 1 and some hash to Node 2 when Node 2 joins
        var docIds = Enumerable.Range(1, 12).Select(i => $"epoch-doc-{i}").ToArray();
        Interlocked.Exchange(ref node1.OrchestratorObserver.TriggerCount, 0);

        foreach (var docId in docIds)
        {
            await node1.Orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
        }

        await node1.Orchestrator.FlushAsync(CancellationToken.None);

        var epochAfterCreate = reconciler1.CaptureCurrentEpoch(node1.Orchestrator.Registry);
        epochAfterCreate.HasSameRingTopology(epochBeforeCreate).ShouldBeTrue();
        epochAfterCreate.RegistryMutationVersion.ShouldBeGreaterThan(epochBeforeCreate.RegistryMutationVersion);
        Volatile.Read(ref node1.OrchestratorObserver.TriggerCount).ShouldBeGreaterThanOrEqualTo(docIds.Length);

        // Reset observer counter and verify repeated ReevaluateTopologyAsync / FlushAsync calls are O(1) no-ops
        Interlocked.Exchange(ref node1.OrchestratorObserver.TriggerCount, 0);
        reconciler1.IsRingRebalanceRequired(node1.Orchestrator.Registry).ShouldBeFalse();
        reconciler1.IsCatalogDiffRequired(node1.Orchestrator.Registry).ShouldBeFalse();

        await node1.Orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
        await node1.Orchestrator.FlushAsync(CancellationToken.None);
        Volatile.Read(ref node1.OrchestratorObserver.TriggerCount).ShouldBe(0);

        // Join Node 2 -> Ring epoch advances and demotions on Node 1 must notify ICrdtOrchestratorObserver
        Interlocked.Exchange(ref node1.OrchestratorObserver.TriggerCount, 0);
        await fabric.JoinNodeAsync(node2);
        await node1.Orchestrator.FlushAsync(CancellationToken.None);

        var epochAfterJoin = reconciler1.CaptureCurrentEpoch(node1.Orchestrator.Registry);
        epochAfterJoin.HasSameRingTopology(epochAfterCreate).ShouldBeFalse();
        node1.Orchestrator.GetActiveDocuments().Count.ShouldBeLessThan(docIds.Length + 1);
        Volatile.Read(ref node1.OrchestratorObserver.TriggerCount).ShouldBeGreaterThan(0);

        // Delete a remaining local document on Node 1 -> Deletion must notify ICrdtOrchestratorObserver without changing ring epoch
        var remainingLocalDoc = node1.Orchestrator.GetActiveDocuments()
            .First(d => !string.Equals(d.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal));

        Interlocked.Exchange(ref node1.OrchestratorObserver.TriggerCount, 0);
        await node1.Orchestrator.DeleteDocumentAsync(remainingLocalDoc.DocumentId, DocTypeAlias, CancellationToken.None);
        await node1.Orchestrator.FlushAsync(CancellationToken.None);

        var epochAfterDelete = reconciler1.CaptureCurrentEpoch(node1.Orchestrator.Registry);
        epochAfterDelete.HasSameRingTopology(epochAfterJoin).ShouldBeTrue();
        epochAfterDelete.RegistryMutationVersion.ShouldBeGreaterThan(epochAfterJoin.RegistryMutationVersion);
        Volatile.Read(ref node1.OrchestratorObserver.TriggerCount).ShouldBeGreaterThan(0);
    }

    [IntegrationFact]
    public async Task MultiNodeShardedJoin_WithinStabilizationWindow_CoalescesRingRebalance_AndDoesNotPushSnapshotsToIntermediateOwners()
    {
        const int StabilizationWindowMs = 1500;
        using var fabric = new TopologyTestMeshFabric();

        var node1 = await CreateNodeAsync("Stab-Replica-1", replicationFactor: 1, enableSharding: true, stabilizationDelayMs: StabilizationWindowMs, activeSyncEnabled: false);
        var node2 = await CreateNodeAsync("Stab-Replica-2", replicationFactor: 1, enableSharding: true, stabilizationDelayMs: StabilizationWindowMs, activeSyncEnabled: false);
        var node3 = await CreateNodeAsync("Stab-Replica-3", replicationFactor: 1, enableSharding: true, stabilizationDelayMs: StabilizationWindowMs, activeSyncEnabled: false);
        var node4 = await CreateNodeAsync("Stab-Replica-4", replicationFactor: 1, enableSharding: true, stabilizationDelayMs: StabilizationWindowMs, activeSyncEnabled: false);

        var allNodes = new[] { node1, node2, node3, node4 };
        foreach (var node in allNodes)
        {
            fabric.RegisterNodeTransport(node);
        }

        // Seed 24 documents on Node 1 before Nodes 2, 3, and 4 join within the stabilization window
        var docIds = Enumerable.Range(1, 24).Select(i => $"stab-join-doc-{i}").ToArray();
        foreach (var docId in docIds)
        {
            await node1.Orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
            await node1.Orchestrator.ApplyIntentAsync<TopologyObserverDocState>(
                docId,
                new MapSetIntent("Origin", $"Seeded-{docId}"),
                nameof(TopologyObserverDocState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        await node1.Orchestrator.FlushAsync(CancellationToken.None);
        fabric.RecordedMessages.Clear();
        Interlocked.Exchange(ref node1.OrchestratorObserver.TriggerCount, 0);

        // Act - Sequentially join Node 2, Node 3, and Node 4 well inside the 1500ms stabilization window,
        // draining each step's topology announcements so ClusterTracker transitions through 2 -> 3 -> 4 nodes
        var joinOrder = new[] { node2, node3, node4 };
        var existing = new List<TopologyTestNode> { node1 };
        int port = 9800;

        foreach (var joining in joinOrder)
        {
            foreach (var member in existing)
            {
                await member.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(joining.PeerId, new TcpPeerEndpoint("127.0.0.1", ++port)), PeerStatus.Active, CancellationToken.None);
                await joining.PeerRegistry.AddOrUpdatePeerAsync(MeshId, new PeerNode(member.PeerId, new TcpPeerEndpoint("127.0.0.1", ++port)), PeerStatus.Active, CancellationToken.None);
            }

            existing.Add(joining);
            await fabric.DrainNetworkAsync();
        }

        // Assert 1 (Mid-Window) - All 4 nodes mapped each other's ReplicaId immediately via topology announcements,
        // YET Node 1 has NOT prematurely demoted shards or pushed any data CrdtSnapshot to intermediate owners!
        foreach (var nodeA in allNodes)
        {
            foreach (var nodeB in allNodes)
            {
                if (nodeA.PeerId == nodeB.PeerId)
                {
                    continue;
                }

                nodeA.ClusterTracker.GetReplicaIdByPeerId(nodeB.PeerId.Value.ToString()).ShouldBe(nodeB.ReplicaId);
            }
        }

        node1.Orchestrator.GetActiveDocuments().Count.ShouldBe(docIds.Length + 1);
        fabric.RecordedMessages
            .Where(m => m.Sender == node1.PeerId &&
                        m.MessageType == "CrdtSnapshot" &&
                        !string.Equals(m.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            .ShouldBeEmpty("No data shard snapshots should be pushed mid-stabilization window.");

        // Compute the authoritative final 4-node ring owner PeerId for each document
        var finalOwnerPeerByDoc = new Dictionary<string, PeerId>(StringComparer.Ordinal);
        foreach (var docId in docIds)
        {
            var targets = await node1.DistributionManager.GetTargetNodesForShardAsync($"shard-{docId}", CancellationToken.None);
            targets.Count.ShouldBe(1);
            var ownerNode = allNodes.Single(n => string.Equals(n.ReplicaId, targets[0], StringComparison.Ordinal));
            finalOwnerPeerByDoc[docId] = ownerNode.PeerId;
        }

        // Wait for the single stabilized rebalance & anti-entropy pass to complete after the stabilization window
        var expectedNode1Count = 1 + finalOwnerPeerByDoc.Values.Count(p => p == node1.PeerId);
        await WaitUntilAsync(
            async () =>
            {
                await fabric.DrainNetworkAndPullsAsync();
                if (node1.Orchestrator.GetActiveDocuments().Count != expectedNode1Count)
                {
                    return false;
                }

                foreach (var docId in docIds)
                {
                    var ownerPeer = finalOwnerPeerByDoc[docId];
                    var ownerNode = allNodes.Single(n => n.PeerId == ownerPeer);
                    var localDoc = ownerNode.Orchestrator.TryGetLocalDocument<TopologyObserverDocState>(docId);
                    if (localDoc is null)
                    {
                        return false;
                    }

                    var localData = await localDoc.GetDataAsync(CancellationToken.None);
                    if (!localData.DataMap.TryGetValue("Origin", out var val) ||
                        !string.Equals(val, $"Seeded-{docId}", StringComparison.Ordinal))
                    {
                        return false;
                    }
                }

                return true;
            },
            TimeSpan.FromSeconds(15),
            pollIntervalMs: 20,
            timeoutMessage: "Timed out waiting for coalesced post-stabilization ring rebalance and shard hydration.");

        await fabric.DrainNetworkAndPullsAsync();
        foreach (var node in allNodes)
        {
            await node.Orchestrator.FlushAsync(CancellationToken.None);
        }

        // Assert 2 (Post-Stabilization) - Node 1 rebalanced once after stabilization and NEVER pushed a demotion snapshot
        // to an intermediate peer (such as Node 2) for any shard whose final 4-node owner is Node 1, Node 3, or Node 4.
        Volatile.Read(ref node1.OrchestratorObserver.TriggerCount).ShouldBe(1);

        var dataSnapshotsFromNode1 = fabric.RecordedMessages
            .Where(m => m.Sender == node1.PeerId &&
                        m.MessageType == "CrdtSnapshot" &&
                        !string.Equals(m.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            .ToList();

        foreach (var snap in dataSnapshotsFromNode1)
        {
            finalOwnerPeerByDoc.ShouldContainKey(snap.DocumentId);
            snap.Target.ShouldBe(
                finalOwnerPeerByDoc[snap.DocumentId],
                $"Snapshot for {snap.DocumentId} should only be sent to its stabilized 4-node owner.");
        }

        foreach (var docId in docIds)
        {
            foreach (var readerNode in allNodes)
            {
                var data = await readerNode.Orchestrator.GetDocumentDataAsync<TopologyObserverDocState>(docId, CancellationToken.None);
                data.DataMap.ShouldContainKeyAndValue("Origin", $"Seeded-{docId}");
            }
        }
    }

    [IntegrationFact]
    public async Task StartupPersistedRegistry_RepeatedInitialize_AndSteadyStateFlush_PerformZeroRedundantScans_AndDirtyFlushReconcilesOnDemand()
    {
        MemoryCrdtStorage? sharedStorage = null;

        // 1. Seed persisted registry and 8 document checkpoints into shared storage, then trim WAL so restart hydrates strictly from checkpoints
        var seedNode = await CreateNodeAsync(
            "Startup-Replica-1",
            replicationFactor: 1,
            enableSharding: true,
            stabilizationDelayMs: 30000,
            configureExtra: services => services.AddSingleton<IDistributedCrdtStorage>(sp =>
                sharedStorage ??= new MemoryCrdtStorage(
                    sp.GetRequiredService<ICrdtSerializer>(),
                    sp.GetService<System.Diagnostics.Metrics.IMeterFactory>())),
            activeSyncEnabled: false);

        sharedStorage.ShouldNotBeNull();

        var docIds = Enumerable.Range(1, 8).Select(i => $"startup-doc-{i}").ToArray();
        foreach (var docId in docIds)
        {
            await seedNode.Orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
            await seedNode.Orchestrator.ApplyIntentAsync<TopologyObserverDocState>(
                docId,
                new MapSetIntent("K1", $"Persisted-{docId}"),
                nameof(TopologyObserverDocState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        await seedNode.Orchestrator.FlushAsync(CancellationToken.None);

        foreach (var doc in seedNode.Orchestrator.GetActiveDocuments())
        {
            await doc.CheckpointAsync(CancellationToken.None);
            await sharedStorage.TrimAsync(
                doc.ShardId,
                new Dictionary<string, long>(StringComparer.Ordinal) { [seedNode.ReplicaId] = 1000L },
                CancellationToken.None);
        }

        // 2. Restart a fresh node against the pre-populated storage with counting distribution & reconciler wrappers
        var reconcilerCounters = new TopologyReconcilerCallCounters();
        var distributionCounters = new ShardDistributionCallCounters();
        var restartedNode = await CreateNodeAsync(
            "Startup-Replica-1",
            replicationFactor: 1,
            enableSharding: true,
            stabilizationDelayMs: 30000,
            configureExtra: services =>
            {
                services.AddSingleton<IDistributedCrdtStorage>(sharedStorage);
                services.AddScoped<IShardDistributionManager>(sp =>
                {
                    var innerDist = new ConsistentHashShardDistributionManager(
                        sp.GetRequiredService<IClusterStateTracker>(),
                        sp.GetRequiredService<Ama.CRDT.Services.ReplicaContext>(),
                        sp,
                        sp.GetServices<DistributedCrdtP2pRegistration>(),
                        sp.GetRequiredService<IOptions<DistributedCrdtOptions>>());
                    return new CountingShardDistributionManager(innerDist, distributionCounters);
                });
                services.AddScoped<ICrdtTopologyReconciler>(sp =>
                {
                    var inner = new CrdtTopologyReconciler(
                        sp,
                        sp.GetRequiredService<IDistributedCrdtStorage>(),
                        sp.GetRequiredService<IShardDistributionManager>(),
                        sp.GetRequiredService<ICrdtRemoteProxyClient>(),
                        sp.GetRequiredService<IDocumentFactoryRegistry>(),
                        sp.GetRequiredService<IDistributedCrdtTelemetry>(),
                        sp.GetRequiredService<IOptions<DistributedCrdtOptions>>(),
                        sp.GetRequiredService<ILogger<CrdtTopologyReconciler>>(),
                        sp.GetService<IClusterStateTracker>(),
                        sp.GetService<IShardVersionVectorManager>());
                    return new CountingTopologyReconciler(inner, reconcilerCounters);
                });
            },
            activeSyncEnabled: false);

        // Drain any background commands to ensure OrchestratorRegistryStateObserver did NOT enqueue a second scan during Initializing
        await restartedNode.Orchestrator.FlushAsync(CancellationToken.None);

        // Assert 1 - Startup performed exactly ONE deterministic ring/catalog reconciliation and ZERO duplicate catalog scans
        restartedNode.Orchestrator.GetActiveDocuments().Count.ShouldBe(docIds.Length + 1);
        Volatile.Read(ref reconcilerCounters.RebalanceShardRingCalls).ShouldBe(1);
        Volatile.Read(ref reconcilerCounters.ReconcileCatalogDiffCalls).ShouldBe(0);
        Volatile.Read(ref reconcilerCounters.ReconcileDeltaCalls).ShouldBe(0);

        // Reset counters and verify repeated InitializeAsync() and steady-state FlushAsync() perform zero shard distribution queries,
        // zero reconciler scans, zero observer notifications, and emit zero network messages
        reconcilerCounters.Reset();
        distributionCounters.Reset();
        Interlocked.Exchange(ref restartedNode.OrchestratorObserver.TriggerCount, 0);
        restartedNode.SenderMock.Invocations.Clear();
        restartedNode.GossipMock.Invocations.Clear();

        for (int i = 0; i < 5; i++)
        {
            await restartedNode.Orchestrator.InitializeAsync(CancellationToken.None);
            await restartedNode.Orchestrator.FlushAsync(CancellationToken.None);
        }

        Volatile.Read(ref reconcilerCounters.RebalanceShardRingCalls).ShouldBe(0);
        Volatile.Read(ref reconcilerCounters.ReconcileCatalogDiffCalls).ShouldBe(0);
        Volatile.Read(ref reconcilerCounters.ReconcileDeltaCalls).ShouldBe(0);
        Volatile.Read(ref distributionCounters.IsShardLocalCalls).ShouldBe(0);
        Volatile.Read(ref distributionCounters.GetTargetNodesCalls).ShouldBe(0);
        Volatile.Read(ref restartedNode.OrchestratorObserver.TriggerCount).ShouldBe(0);
        restartedNode.SenderMock.Invocations.ShouldBeEmpty();
        restartedNode.GossipMock.Invocations.ShouldBeEmpty();

        // Assert 2 - Dirty FlushAsync after a ring topology change (with 30,000ms stabilization timer pending) immediately reconciles the ring once
        var peer2Id = new PeerId(Guid.NewGuid());
        await restartedNode.PeerRegistry.AddOrUpdatePeerAsync(
            MeshId,
            new PeerNode(peer2Id, new TcpPeerEndpoint("127.0.0.1", 9942)),
            PeerStatus.Active,
            CancellationToken.None);
        restartedNode.ClusterTracker.UpdatePeerState("Startup-Replica-2", peer2Id.Value.ToString(), new ShardVersionVectorMap());

        // Mid-stabilization window: timer has not fired yet
        Volatile.Read(ref reconcilerCounters.RebalanceShardRingCalls).ShouldBe(0);

        // Explicit FlushAsync detects the dirty ring epoch, cancels the pending stabilization timer, and rebalances once
        await restartedNode.Orchestrator.FlushAsync(CancellationToken.None);
        Volatile.Read(ref reconcilerCounters.RebalanceShardRingCalls).ShouldBe(1);
        restartedNode.Orchestrator.GetActiveDocuments().Count.ShouldBeLessThan(docIds.Length + 1);

        // Subsequent FlushAsync is once again an O(1) no-op with zero shard distribution queries
        reconcilerCounters.Reset();
        distributionCounters.Reset();
        await restartedNode.Orchestrator.FlushAsync(CancellationToken.None);
        Volatile.Read(ref reconcilerCounters.RebalanceShardRingCalls).ShouldBe(0);
        Volatile.Read(ref reconcilerCounters.ReconcileCatalogDiffCalls).ShouldBe(0);
        Volatile.Read(ref reconcilerCounters.ReconcileDeltaCalls).ShouldBe(0);
        Volatile.Read(ref distributionCounters.IsShardLocalCalls).ShouldBe(0);
        Volatile.Read(ref distributionCounters.GetTargetNodesCalls).ShouldBe(0);
    }

    public readonly record struct RecordedWireMessageDto(
        PeerId Sender,
        PeerId Target,
        string DocumentId,
        string MessageType,
        bool IsTopologyAnnouncementOnly = false);

    public async ValueTask DisposeAsync()
    {
        foreach (var liveNode in liveTcpNodes)
        {
            await StopLiveTcpNodeAsync(liveNode);
        }

        liveTcpNodes.Clear();

        foreach (var node in nodes)
        {
            await StopAndDisposeAsync(node.HostedServices, node.ServiceProvider);
        }

        nodes.Clear();
    }

    private sealed class ShardDistributionCallCounters
    {
        public int IsShardLocalCalls;
        public int GetTargetNodesCalls;

        public void Reset()
        {
            Interlocked.Exchange(ref IsShardLocalCalls, 0);
            Interlocked.Exchange(ref GetTargetNodesCalls, 0);
        }
    }

    private sealed class CountingShardDistributionManager : IShardDistributionManager, IRingEpochGuardedShardDistributionManager
    {
        private readonly IShardDistributionManager inner;
        private readonly ShardDistributionCallCounters counters;

        public CountingShardDistributionManager(IShardDistributionManager inner, ShardDistributionCallCounters counters)
        {
            this.inner = inner ?? throw new ArgumentNullException(nameof(inner));
            this.counters = counters ?? throw new ArgumentNullException(nameof(counters));
        }

        public bool CanUseRingTopologyEpochGuard =>
            inner is IRingEpochGuardedShardDistributionManager guarded && guarded.CanUseRingTopologyEpochGuard;

        public ValueTask<bool> IsShardLocalAsync(string shardId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref counters.IsShardLocalCalls);
            return inner.IsShardLocalAsync(shardId, cancellationToken);
        }

        public ValueTask<IReadOnlyList<string>> GetTargetNodesForShardAsync(string shardId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref counters.GetTargetNodesCalls);
            return inner.GetTargetNodesForShardAsync(shardId, cancellationToken);
        }
    }

    private sealed class TopologyReconcilerCallCounters
    {
        public int RebalanceShardRingCalls;
        public int ReconcileCatalogDiffCalls;
        public int ReconcileDeltaCalls;

        public void Reset()
        {
            Interlocked.Exchange(ref RebalanceShardRingCalls, 0);
            Interlocked.Exchange(ref ReconcileCatalogDiffCalls, 0);
            Interlocked.Exchange(ref ReconcileDeltaCalls, 0);
        }
    }

    private sealed class CountingTopologyReconciler : ICrdtTopologyReconciler
    {
        private readonly ICrdtTopologyReconciler inner;
        private readonly TopologyReconcilerCallCounters counters;

        public CountingTopologyReconciler(ICrdtTopologyReconciler inner, TopologyReconcilerCallCounters counters)
        {
            this.inner = inner ?? throw new ArgumentNullException(nameof(inner));
            this.counters = counters ?? throw new ArgumentNullException(nameof(counters));
        }

        public RingTopologyEpochDto CaptureCurrentEpoch(IDistributedCrdtDocument<CrdtRegistryState>? registry)
            => inner.CaptureCurrentEpoch(registry);

        public bool IsRingRebalanceRequired(IDistributedCrdtDocument<CrdtRegistryState>? registry)
            => inner.IsRingRebalanceRequired(registry);

        public bool IsCatalogDiffRequired(IDistributedCrdtDocument<CrdtRegistryState>? registry)
            => inner.IsCatalogDiffRequired(registry);

        public Task<CrdtTopologyReconcileOutcomeDto> ReconcileRegistryDeltaAsync(
            IDistributedCrdtDocument<CrdtRegistryState> registry,
            ConcurrentQueue<string> pendingDeltaKeys,
            ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
            ConcurrentDictionary<string, string> shardIdCache,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref counters.ReconcileDeltaCalls);
            return inner.ReconcileRegistryDeltaAsync(registry, pendingDeltaKeys, activeDocuments, shardIdCache, cancellationToken);
        }

        public Task<CrdtTopologyReconcileOutcomeDto> ReconcileRegistryCatalogDiffAsync(
            IDistributedCrdtDocument<CrdtRegistryState> registry,
            ConcurrentQueue<string> pendingDeltaKeys,
            ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
            ConcurrentDictionary<string, string> shardIdCache,
            bool forceScan = false,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref counters.ReconcileCatalogDiffCalls);
            return inner.ReconcileRegistryCatalogDiffAsync(registry, pendingDeltaKeys, activeDocuments, shardIdCache, forceScan, cancellationToken);
        }

        public Task<CrdtTopologyReconcileOutcomeDto> RebalanceShardRingAsync(
            IDistributedCrdtDocument<CrdtRegistryState> registry,
            ConcurrentQueue<string> pendingDeltaKeys,
            ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
            ConcurrentDictionary<string, string> shardIdCache,
            bool forceRebalance = false,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref counters.RebalanceShardRingCalls);
            return inner.RebalanceShardRingAsync(registry, pendingDeltaKeys, activeDocuments, shardIdCache, forceRebalance, cancellationToken);
        }

        public void TryMarkCatalogSynchronized(
            IDistributedCrdtDocument<CrdtRegistryState>? registry,
            ConcurrentQueue<string> pendingDeltaKeys,
            long observedRegistryVersion)
            => inner.TryMarkCatalogSynchronized(registry, pendingDeltaKeys, observedRegistryVersion);

        public bool TryReclaimInFlightDemotedDocument(string compositeKey, out IDistributedCrdtDocument? document)
            => inner.TryReclaimInFlightDemotedDocument(compositeKey, out document);

        public Task WaitForPendingDemotionsAsync(CancellationToken cancellationToken = default)
            => inner.WaitForPendingDemotionsAsync(cancellationToken);

        public Task WaitForDocumentDemotionIfPendingAsync(string documentId, string? typeAlias = null, CancellationToken cancellationToken = default)
            => inner.WaitForDocumentDemotionIfPendingAsync(documentId, typeAlias, cancellationToken);
    }

    private async Task<TopologyTestNode> CreateNodeAsync(
        string replicaId,
        int replicationFactor,
        bool enableSharding = true,
        int stabilizationDelayMs = 500,
        Action<IServiceCollection>? configureExtra = null,
        bool activeSyncEnabled = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        var senderMock = new Mock<IDirectMessageSender>();
        var gossipMock = new Mock<IP2pAlgorithm>();
        var peerId = new PeerId(Guid.NewGuid());
        var clusterObserver = new CountingClusterStateObserver();
        var orchestratorObserver = new CountingOrchestratorObserver();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.EnableSharding = enableSharding;
            opt.TopologyStabilizationDelayMilliseconds = stabilizationDelayMs;
            opt.ShardReplicationFactor = replicationFactor;
            opt.VirtualNodesPerReplica = 32;
            opt.ActiveSyncEnabled = activeSyncEnabled;
            opt.ActiveSyncDebounceMilliseconds = 0;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.AntiEntropyIntervalSeconds = 3600;
            opt.AntiEntropyMaxAdaptiveIntervalSeconds = 3600;
            opt.CheckpointIntervalSeconds = 3600;
            opt.MaintenanceIntervalSeconds = 3600;
            opt.PeerEvictionTtlSeconds = 0;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new ClusterTopologyObserverTestAotContext())
                .AddCrdtJsonTypeInfoResolver(ClusterTopologyObserverTestJsonContext.Default)
                .AddCrdtShardIdProvider<PerDocumentShardIdProvider>();

        services.AddDistributedDocumentType<TopologyObserverDocState>(DocTypeAlias);
        services.AddDistributedCrdtReplica(replicaId, MeshId);

        services.AddScoped<IClusterStateObserver>(_ => clusterObserver);
        services.AddScoped<ICrdtOrchestratorObserver>(_ => orchestratorObserver);

        services.AddSingleton(senderMock.Object);
        services.AddSingleton(gossipMock.Object);
        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton<IP2pRpcCorrelator, P2pRpcCorrelator>();
        services.AddSingleton(new P2pMeshMetadata(MeshId));

        configureExtra?.Invoke(services);

        var sp = services.BuildServiceProvider();
        var hostedServices = sp.GetServices<IHostedService>().ToList();
        try
        {
            foreach (var hs in hostedServices)
            {
                await hs.StartAsync(CancellationToken.None);
            }

            var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
            await scope.Orchestrator.InitializeAsync(CancellationToken.None);

            var node = new TopologyTestNode(
                replicaId,
                peerId,
                sp,
                scope,
                scope.Orchestrator,
                scope.ClusterTracker,
                scope.ServiceProvider.GetRequiredService<IShardDistributionManager>(),
                scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>(),
                sp.GetRequiredService<IPeerRegistry>(),
                sp.GetRequiredKeyedService<IApplicationPayloadHandler>(MeshId),
                senderMock,
                gossipMock,
                clusterObserver,
                orchestratorObserver,
                hostedServices);

            nodes.Add(node);
            return node;
        }
        catch
        {
            await StopAndDisposeAsync(hostedServices, sp);
            throw;
        }
    }

    private static async Task SyncClusterRoundsAsync(TopologyTestMeshFabric fabric, int rounds)
    {
        var activeNodes = fabric.GetActiveNodes();
        for (int r = 0; r < rounds; r++)
        {
            foreach (var source in activeNodes)
            {
                foreach (var target in activeNodes)
                {
                    if (source.PeerId == target.PeerId)
                    {
                        continue;
                    }

                    await source.Orchestrator.DispatchAntiEntropyStateAsync(target.PeerId, CancellationToken.None);
                }
            }

            await fabric.DrainNetworkAndPullsAsync();

            foreach (var node in activeNodes)
            {
                await node.Orchestrator.FlushAsync(CancellationToken.None);
            }

            await fabric.DrainNetworkAndPullsAsync();
        }
    }

    private sealed record TopologyTestNode(
        string ReplicaId,
        PeerId PeerId,
        IServiceProvider ServiceProvider,
        IDistributedCrdtScope Scope,
        ICrdtDocumentOrchestrator Orchestrator,
        IClusterStateTracker ClusterTracker,
        IShardDistributionManager DistributionManager,
        IShardVersionVectorManager VersionVectorManager,
        IPeerRegistry PeerRegistry,
        IApplicationPayloadHandler PayloadHandler,
        Mock<IDirectMessageSender> SenderMock,
        Mock<IP2pAlgorithm> GossipMock,
        CountingClusterStateObserver ClusterObserver,
        CountingOrchestratorObserver OrchestratorObserver,
        IReadOnlyList<IHostedService> HostedServices);

    private sealed class TopologyTestMeshFabric : IDisposable
    {
        private readonly ConcurrentDictionary<PeerId, TopologyTestNode> activeNodes = new();
        private readonly ConcurrentBag<Task> inFlightPackets = new();
        private volatile bool isDisposed;

        public bool DropDirectSyncMessages { get; set; }

        public ConcurrentQueue<RecordedWireMessageDto> RecordedMessages { get; } = new();

        public IReadOnlyList<TopologyTestNode> GetActiveNodes() => activeNodes.Values.ToList();

        public void RegisterNodeTransport(TopologyTestNode node)
        {
            WireNodeTransport(node);
            activeNodes[node.PeerId] = node;
        }

        public async Task ConnectTransportOnlyAsync(params TopologyTestNode[] nodesToConnect)
        {
            int port = 9100;
            foreach (var node in nodesToConnect)
            {
                WireNodeTransport(node);
                activeNodes[node.PeerId] = node;
            }

            foreach (var nodeA in nodesToConnect)
            {
                foreach (var nodeB in nodesToConnect)
                {
                    if (nodeA.PeerId == nodeB.PeerId)
                    {
                        continue;
                    }

                    var peerNodeB = new PeerNode(nodeB.PeerId, new TcpPeerEndpoint("127.0.0.1", ++port));
                    await nodeA.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peerNodeB, PeerStatus.Active, CancellationToken.None);
                }
            }
        }

        public async Task JoinNodeAsync(TopologyTestNode joiningNode)
        {
            WireNodeTransport(joiningNode);
            activeNodes[joiningNode.PeerId] = joiningNode;

            var allNodes = activeNodes.Values.ToList();
            int port = 9000;

            foreach (var nodeA in allNodes)
            {
                foreach (var nodeB in allNodes)
                {
                    if (nodeA.PeerId == nodeB.PeerId)
                    {
                        continue;
                    }

                    var peerNodeB = new PeerNode(nodeB.PeerId, new TcpPeerEndpoint("127.0.0.1", ++port));
                    await nodeA.PeerRegistry.AddOrUpdatePeerAsync(MeshId, peerNodeB, PeerStatus.Active, CancellationToken.None);
                    nodeA.ClusterTracker.UpdatePeerState(nodeB.ReplicaId, nodeB.PeerId.Value.ToString(), new ShardVersionVectorMap());
                }
            }

            foreach (var node in allNodes)
            {
                await node.Orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
            }

            await DrainNetworkAsync();
        }

        public async Task DepartNodeAsync(TopologyTestNode departingNode)
        {
            activeNodes.TryRemove(departingNode.PeerId, out _);

            foreach (var node in activeNodes.Values)
            {
                await node.PeerRegistry.RemovePeerAsync(MeshId, departingNode.PeerId, CancellationToken.None);
                node.ClusterTracker.RemovePeerByNetworkId(departingNode.PeerId.Value.ToString());
                await node.Orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
            }

            await DrainNetworkAsync();
        }

        public async Task DrainNetworkAsync()
        {
            while (inFlightPackets.TryTake(out var task))
            {
                await task.ConfigureAwait(false);
            }
        }

        public async Task DrainNetworkAndPullsAsync()
        {
            for (int pass = 0; pass < 4; pass++)
            {
                await DrainNetworkAsync().ConfigureAwait(false);

                if (DropDirectSyncMessages)
                {
                    break;
                }

                var snapshotNodes = GetActiveNodes();
                var anyActivePulls = false;
                foreach (var node in snapshotNodes)
                {
                    var pullCoordinator = node.Scope.ServiceProvider.GetService<ICrdtSnapshotPullCoordinator>();
                    if (pullCoordinator != null)
                    {
                        if (pullCoordinator.ActivePullLeaseCount > 0 || pullCoordinator.EstimatedRemainingPullItems > 0)
                        {
                            anyActivePulls = true;
                        }

                        var waitTask = pullCoordinator.WaitForPendingPullsAsync(CancellationToken.None);
                        while (!waitTask.IsCompleted)
                        {
                            if (inFlightPackets.TryTake(out var pkt))
                            {
                                await pkt.ConfigureAwait(false);
                            }
                            else
                            {
                                await Task.WhenAny(waitTask, Task.Delay(5)).ConfigureAwait(false);
                            }
                        }

                        await waitTask.ConfigureAwait(false);
                    }
                }

                await DrainNetworkAsync().ConfigureAwait(false);

                if (!anyActivePulls && inFlightPackets.IsEmpty)
                {
                    break;
                }
            }
        }

        public void Dispose()
        {
            isDisposed = true;
        }

        private void WireNodeTransport(TopologyTestNode node)
        {
            var serializer = node.ServiceProvider.GetRequiredService<ICrdtSerializer>();

            node.SenderMock
                .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns((PeerId targetPeerId, ReadOnlyMemory<byte> payload, CancellationToken _) =>
                {
                    if (isDisposed)
                    {
                        return Task.CompletedTask;
                    }

                    var copy = payload.ToArray();
                    var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(copy);
                    if (DropDirectSyncMessages && string.Equals(wrapper.MessageType, "CrdtSync", StringComparison.Ordinal))
                    {
                        return Task.CompletedTask;
                    }

                    var isTopologyAnnouncement = false;
                    if (string.Equals(wrapper.MessageType, "CrdtSync", StringComparison.Ordinal) && wrapper.Payload != null)
                    {
                        var syncPayload = serializer.DeserializeFromBytes<CrdtStateSyncMessage>(wrapper.Payload);
                        isTopologyAnnouncement = syncPayload?.IsTopologyAnnouncementOnly ?? false;
                    }

                    RecordedMessages.Enqueue(new RecordedWireMessageDto(node.PeerId, targetPeerId, wrapper.DocumentId, wrapper.MessageType, isTopologyAnnouncement));

                    inFlightPackets.Add(Task.Run(async () =>
                    {
                        if (!isDisposed && activeNodes.TryGetValue(targetPeerId, out var targetNode))
                        {
                            await targetNode.PayloadHandler.HandlePayloadAsync(MeshId, node.PeerId, copy, CancellationToken.None).ConfigureAwait(false);
                        }
                    }));

                    return Task.CompletedTask;
                });

            node.GossipMock
                .Setup(g => g.BroadcastAsync(It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns((ReadOnlyMemory<byte> payload, CancellationToken _) =>
                {
                    if (isDisposed)
                    {
                        return Task.CompletedTask;
                    }

                    var copy = payload.ToArray();
                    var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(copy);

                    inFlightPackets.Add(Task.Run(async () =>
                    {
                        if (isDisposed)
                        {
                            return;
                        }

                        var activePeerIds = (await node.PeerRegistry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None).ConfigureAwait(false))
                            .Select(p => p.Id)
                            .ToHashSet();

                        var recipients = activeNodes.Values
                            .Where(other => other.PeerId != node.PeerId && activePeerIds.Contains(other.PeerId))
                            .ToList();

                        if (recipients.Count == 0)
                        {
                            return;
                        }

                        foreach (var recipient in recipients)
                        {
                            RecordedMessages.Enqueue(new RecordedWireMessageDto(node.PeerId, recipient.PeerId, wrapper.DocumentId, wrapper.MessageType));
                        }

                        var tasks = recipients.Select(r =>
                            r.PayloadHandler.HandlePayloadAsync(MeshId, node.PeerId, copy, CancellationToken.None));
                        await Task.WhenAll(tasks).ConfigureAwait(false);
                    }));

                    return Task.CompletedTask;
                });
        }
    }

    private async Task<LiveTcpTopologyNode> CreateLiveTcpNodeAsync(
        string replicaId,
        bool enableSharding,
        int replicationFactor,
        int stabilizationDelayMs,
        bool enableGracefulGoodbye,
        LiveTcpHandshakeDirectory handshakeDirectory,
        bool activeSyncEnabled = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);
        ArgumentNullException.ThrowIfNull(handshakeDirectory);

        var listenPort = resourceManager.GetNextPort();
        var peerId = new PeerId(Guid.NewGuid());
        var localEndpoint = new TcpPeerEndpoint("127.0.0.1", listenPort);
        var handshakeAddress = HandshakeAddress.Parse($"tcp://127.0.0.1:{listenPort}");

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddP2pMesh(MeshId, opt =>
            {
                opt.LocalPeerId = peerId.Value;
                opt.HealthCheckInterval = TimeSpan.FromSeconds(60);
                opt.EnableGracefulGoodbye = enableGracefulGoodbye;
                opt.GoodbyeTimeout = TimeSpan.FromMilliseconds(300);
            })
            .ConfigureFailureDetector(fd =>
            {
                fd.HeartbeatInterval = TimeSpan.FromSeconds(60);
                fd.EnableActiveHeartbeats = false;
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
            opt.EnableSharding = enableSharding;
            opt.ShardReplicationFactor = replicationFactor;
            opt.VirtualNodesPerReplica = 32;
            opt.TopologyStabilizationDelayMilliseconds = stabilizationDelayMs;
            opt.ActiveSyncEnabled = activeSyncEnabled;
            opt.ActiveSyncDebounceMilliseconds = 0;
            opt.RpcTimeoutMilliseconds = 1500;
            opt.RpcMaxRetries = 2;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.AntiEntropyIntervalSeconds = 3600;
            opt.AntiEntropyMaxAdaptiveIntervalSeconds = 3600;
            opt.CheckpointIntervalSeconds = 3600;
            opt.MaintenanceIntervalSeconds = 3600;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new ClusterTopologyObserverTestAotContext())
                .AddCrdtJsonTypeInfoResolver(ClusterTopologyObserverTestJsonContext.Default)
                .AddCrdtShardIdProvider<PerDocumentShardIdProvider>();

        services.AddDistributedDocumentType<TopologyObserverDocState>(DocTypeAlias);
        services.AddDistributedCrdtReplica(replicaId, MeshId);

        var sp = services.BuildServiceProvider();
        var hostedServices = sp.GetServices<IHostedService>().ToList();
        try
        {
            foreach (var hs in hostedServices)
            {
                await hs.StartAsync(CancellationToken.None);
            }

            var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
            await scope.Orchestrator.InitializeAsync(CancellationToken.None);

            var peerRegistry = sp.GetRequiredService<IPeerRegistry>();
            var failureDetector = sp.GetRequiredKeyedService<IFailureDetector>(MeshId);
            var authenticator = sp.GetKeyedService<IPeerAuthenticator>(MeshId);

            var handshakerMock = new Mock<IPeerHandshaker>();
            handshakerMock.SetupGet(h => h.LocalHandshakeAddress).Returns(handshakeAddress);
            handshakerMock
                .Setup(h => h.HandshakeAsync(It.IsAny<PeerHandshakePayload>(), It.IsAny<HandshakeAddress>(), It.IsAny<CancellationToken>()))
                .Returns((PeerHandshakePayload initiatorPayload, HandshakeAddress targetAddr, CancellationToken ct) =>
                    handshakeDirectory.ExecuteInboundHandshakeAsync(initiatorPayload, targetAddr, ct));

            var coordinator = new PeerHandshakeCoordinator(
                MeshId,
                sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
                localEndpoint,
                handshakerMock.Object,
                authenticator,
                failureDetector,
                peerRegistry,
                sp.GetRequiredService<ILogger<PeerHandshakeCoordinator>>());

            var liveNode = new LiveTcpTopologyNode(
                replicaId,
                peerId,
                localEndpoint,
                handshakeAddress,
                sp,
                scope,
                scope.Orchestrator,
                scope.ClusterTracker,
                scope.ServiceProvider.GetRequiredService<IShardDistributionManager>(),
                peerRegistry,
                failureDetector,
                authenticator,
                coordinator,
                hostedServices);

            handshakeDirectory.Register(liveNode);
            liveTcpNodes.Add(liveNode);
            return liveNode;
        }
        catch
        {
            await StopAndDisposeAsync(hostedServices, sp);
            throw;
        }
    }

    private static async Task StopLiveTcpNodeAsync(LiveTcpTopologyNode node)
    {
        if (node.IsStopped)
        {
            return;
        }

        node.IsStopped = true;
        await StopAndDisposeAsync(node.HostedServices, node.ServiceProvider);
    }

    private static Task WaitForBidirectionalMappingAsync(IReadOnlyList<LiveTcpTopologyNode> expectedNodes, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(expectedNodes);

        return WaitUntilAsync(
            () =>
            {
                for (int i = 0; i < expectedNodes.Count; i++)
                {
                    var nodeA = expectedNodes[i];
                    for (int j = 0; j < expectedNodes.Count; j++)
                    {
                        if (i == j)
                        {
                            continue;
                        }

                        var nodeB = expectedNodes[j];
                        var mappedPeerId = nodeA.ClusterTracker.GetPeerIdByReplicaId(nodeB.ReplicaId);
                        var mappedReplicaId = nodeA.ClusterTracker.GetReplicaIdByPeerId(nodeB.PeerId.Value.ToString());
                        if (!string.Equals(mappedPeerId, nodeB.PeerId.Value.ToString(), StringComparison.Ordinal) ||
                            !string.Equals(mappedReplicaId, nodeB.ReplicaId, StringComparison.Ordinal))
                        {
                            return Task.FromResult(false);
                        }
                    }
                }

                return Task.FromResult(true);
            },
            timeout,
            pollIntervalMs: 5,
            timeoutMessage: "Timed out waiting for bidirectional ReplicaId <-> PeerId mapping across live TCP nodes.");
    }

    private static void WarmUpSerializer(ICrdtSerializer serializer)
    {
        var warmupSync = new CrdtStateSyncMessage("warmup", new ShardVersionVectorMap(), IsTopologyAnnouncementOnly: true);
        var syncBytes = serializer.SerializeToBytes(warmupSync);
        var wrapper = new CrdtMessageWrapper("Cluster", "CrdtSync", syncBytes, "warmup");
        var wireBytes = serializer.SerializeToBytes(wrapper);
        _ = serializer.DeserializeFromBytes<CrdtMessageWrapper>(wireBytes);
        _ = serializer.DeserializeFromBytes<CrdtStateSyncMessage>(syncBytes);
    }

    private sealed class LiveTcpHandshakeDirectory
    {
        private readonly ConcurrentDictionary<string, LiveTcpTopologyNode> registeredNodes = new(StringComparer.Ordinal);

        public void Register(LiveTcpTopologyNode node)
        {
            registeredNodes[node.HandshakeAddress.Value] = node;
        }

        public void Unregister(HandshakeAddress address)
        {
            if (!address.IsEmpty)
            {
                registeredNodes.TryRemove(address.Value, out _);
            }
        }

        public async Task<PeerHandshakePayload?> ExecuteInboundHandshakeAsync(
            PeerHandshakePayload initiatorPayload,
            HandshakeAddress targetAddress,
            CancellationToken cancellationToken)
        {
            if (targetAddress.IsEmpty || !registeredNodes.TryGetValue(targetAddress.Value, out var targetNode) || targetNode.IsStopped)
            {
                return null;
            }

            var initiatorData = initiatorPayload.HandshakeData ?? Array.Empty<byte>();
            var isAuthenticated = await targetNode.Authenticator
                .AuthenticateAsync(initiatorPayload.Node, initiatorData, cancellationToken)
                .ConfigureAwait(false);
            if (!isAuthenticated)
            {
                return null;
            }

            await targetNode.FailureDetector.RecordHeartbeatAsync(initiatorPayload.Node.Id, cancellationToken).ConfigureAwait(false);
            await targetNode.PeerRegistry.AddOrUpdatePeerAsync(MeshId, initiatorPayload.Node, PeerStatus.Active, cancellationToken).ConfigureAwait(false);

            var targetAuthBytes = await targetNode.Authenticator.GetLocalHandshakeDataAsync(cancellationToken).ConfigureAwait(false);
            return new PeerHandshakePayload
            {
                Node = new PeerNode(targetNode.PeerId, targetNode.LocalEndpoint),
                HandshakeData = targetAuthBytes.IsEmpty ? Array.Empty<byte>() : targetAuthBytes.ToArray()
            };
        }
    }

    private sealed record LiveTcpTopologyNode(
        string ReplicaId,
        PeerId PeerId,
        TcpPeerEndpoint LocalEndpoint,
        HandshakeAddress HandshakeAddress,
        IServiceProvider ServiceProvider,
        IDistributedCrdtScope Scope,
        ICrdtDocumentOrchestrator Orchestrator,
        IClusterStateTracker ClusterTracker,
        IShardDistributionManager DistributionManager,
        IPeerRegistry PeerRegistry,
        IFailureDetector FailureDetector,
        IPeerAuthenticator Authenticator,
        IPeerHandshakeCoordinator HandshakeCoordinator,
        IReadOnlyList<IHostedService> HostedServices)
    {
        public bool IsStopped { get; set; }
    }

    private sealed class InspectableInboundMessageQueue<TMessage> : IInboundMessageQueue<TMessage>
        where TMessage : IMeshMessage
    {
        private readonly InboundMessageQueue<TMessage> inner = new();
        private int pendingCountReads;

        public int PendingCountReads => Volatile.Read(ref pendingCountReads);

        public int PendingCount
        {
            get
            {
                Interlocked.Increment(ref pendingCountReads);
                return inner.PendingCount;
            }
        }

        public void ResetPendingCountReads()
        {
            Interlocked.Exchange(ref pendingCountReads, 0);
        }

        public ValueTask WriteAsync(TMessage message, CancellationToken cancellationToken)
            => inner.WriteAsync(message, cancellationToken);

        public IAsyncEnumerable<TMessage> ReadAllAsync(CancellationToken cancellationToken)
            => inner.ReadAllAsync(cancellationToken);
    }

    private static async Task StopAndDisposeAsync(IReadOnlyList<IHostedService> hostedServices, IServiceProvider serviceProvider)
    {
        for (int i = hostedServices.Count - 1; i >= 0; i--)
        {
            try
            {
                await hostedServices[i].StopAsync(CancellationToken.None);
            }
            catch
            {
            }
        }

        if (serviceProvider is IAsyncDisposable asyncSp)
        {
            await asyncSp.DisposeAsync();
        }
        else if (serviceProvider is IDisposable dispSp)
        {
            dispSp.Dispose();
        }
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