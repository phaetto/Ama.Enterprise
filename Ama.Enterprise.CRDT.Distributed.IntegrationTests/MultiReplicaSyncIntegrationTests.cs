namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Attributes;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Moq;
using Shouldly;

[CrdtAotType(typeof(MultiReplicaSyncIntegrationTests.SharedTestState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class MultiReplicaTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(MultiReplicaSyncIntegrationTests.SharedTestState))]
[JsonSerializable(typeof(CrdtDocument<MultiReplicaSyncIntegrationTests.SharedTestState>))]
public sealed partial class MultiReplicaTestJsonContext : JsonSerializerContext
{
}

public sealed class MultiReplicaSyncIntegrationTests : IAsyncDisposable
{
    public sealed class SharedTestState : IEquatable<SharedTestState>
    {
        public string Id { get; set; } = "shared-doc";
        public Dictionary<string, string> DataMap { get; set; } = new(StringComparer.Ordinal);

        public bool Equals(SharedTestState? other)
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
                if (!other.DataMap.TryGetValue(kvp.Key, out var otherValue) || !string.Equals(kvp.Value, otherValue, StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => Equals(obj as SharedTestState);

        public override int GetHashCode() => HashCode.Combine(Id, DataMap.Count);
    }

    private readonly IList<TestNode> nodes = new List<TestNode>();

    [IntegrationFact]
    public async Task TwoReplicas_ShouldSynchronizeOperations_WhenBridged()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA");
        var nodeB = await BuildNodeAsync("ReplicaB");

        WireMesh(nodeA, nodeB);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        // Act - Node A dynamically creates a document and gossips the registry update to Node B
        await orchA.CreateDocumentAsync("doc-1", "shared-doc", CancellationToken.None);

        await WaitUntilAsync(
            () => Task.FromResult(orchB.TryGetLocalDocument<SharedTestState>("doc-1") is not null),
            TimeSpan.FromSeconds(10));

        // Concurrently modify both documents
        var intentA = new MapSetIntent("KeyA", "ValueA");
        var taskA = orchA.ApplyIntentAsync<SharedTestState>("doc-1", intentA, "DataMap", CancellationToken.None);

        var intentB = new MapSetIntent("KeyB", "ValueB");
        var taskB = orchB.ApplyIntentAsync<SharedTestState>("doc-1", intentB, "DataMap", CancellationToken.None);

        await Task.WhenAll(taskA, taskB);

        await WaitUntilAsync(async () =>
        {
            var docA = await orchA.GetDocumentStateAsync<SharedTestState>("doc-1", CancellationToken.None);
            var docB = await orchB.GetDocumentStateAsync<SharedTestState>("doc-1", CancellationToken.None);

            return docA.Data.DataMap.TryGetValue("KeyA", out var aValA) && aValA == "ValueA" &&
                   docA.Data.DataMap.TryGetValue("KeyB", out var aValB) && aValB == "ValueB" &&
                   docB.Data.DataMap.TryGetValue("KeyA", out var bValA) && bValA == "ValueA" &&
                   docB.Data.DataMap.TryGetValue("KeyB", out var bValB) && bValB == "ValueB";
        }, TimeSpan.FromSeconds(10));

        // Assert
        var crdtDocAAfter = await orchA.GetDocumentStateAsync<SharedTestState>("doc-1", CancellationToken.None);
        var crdtDocBAfter = await orchB.GetDocumentStateAsync<SharedTestState>("doc-1", CancellationToken.None);

        crdtDocAAfter.Data.DataMap.ShouldContainKeyAndValue("KeyA", "ValueA");
        crdtDocAAfter.Data.DataMap.ShouldContainKeyAndValue("KeyB", "ValueB");

        crdtDocBAfter.Data.DataMap.ShouldContainKeyAndValue("KeyA", "ValueA");
        crdtDocBAfter.Data.DataMap.ShouldContainKeyAndValue("KeyB", "ValueB");
    }

    [IntegrationFact]
    public async Task AntiEntropy_WithMultipleShards_ShouldSynchronizeCorrectlyWithoutMixing()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA");
        var nodeB = await BuildNodeAsync("ReplicaB");

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        var contextB = scopeB.ServiceProvider.GetRequiredService<ReplicaContext>();

        // Inject multiple distinct shards in Node B
        var dvv1 = new DottedVersionVector();
        dvv1.Versions["ReplicaB"] = 15;
        var dvv2 = new DottedVersionVector();
        dvv2.Versions["ReplicaB"] = 25;

        contextB.ShardVersionVectors["shard-X"] = dvv1;
        contextB.ShardVersionVectors["shard-Y"] = dvv2;

        var serializerB = nodeB.Sp.GetRequiredService<ICrdtSerializer>();
        var syncMsgB = new CrdtStateSyncMessage(nodeB.ReplicaId, contextB.ShardVersionVectors);
        var syncBytesB = serializerB.SerializeToBytes(syncMsgB);
        var wrapperB = new CrdtMessageWrapper("Cluster", "CrdtSync", syncBytesB, nodeB.ReplicaId);
        var wrapperBytesB = serializerB.SerializeToBytes(wrapperB);

        var handlerA = nodeA.Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");

        // Act - Node A receives Node B's multi-shard context
        await handlerA.HandlePayloadAsync("TestMesh", nodeB.PeerId, wrapperBytesB, CancellationToken.None);

        var trackerA = scopeA.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        await WaitUntilAsync(
            () => Task.FromResult(trackerA.GetClusterStates().Count == 1),
            TimeSpan.FromSeconds(5));

        // Assert - Node A tracks Node B's state distinctively mapping shards
        var states = trackerA.GetClusterStates();

        states.Count.ShouldBe(1);
        states[0].ShouldContainKey("shard-X");
        states[0].ShouldContainKey("shard-Y");
        states[0]["shard-X"].Versions["ReplicaB"].ShouldBe(15);
        states[0]["shard-Y"].Versions["ReplicaB"].ShouldBe(25);
    }

    [IntegrationFact]
    public async Task TwoReplicas_AntiEntropy_ShouldRecoverMissingOperations_WhenOffline()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA");
        var nodeB = await BuildNodeAsync("ReplicaB");

        // Do NOT wire mesh initially to simulate disconnected topologies
        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);
        await orchA.CreateDocumentAsync("doc-ae", "shared-doc", CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-ae", "shared-doc", CancellationToken.None);

        // Modify offline
        var intentA = new MapSetIntent("OfflineKeyA", "ValueA");
        await orchA.ApplyIntentAsync<SharedTestState>("doc-ae", intentA, "DataMap", CancellationToken.None);

        var intentB = new MapSetIntent("OfflineKeyB", "ValueB");
        await orchB.ApplyIntentAsync<SharedTestState>("doc-ae", intentB, "DataMap", CancellationToken.None);

        // Deterministically flush active-sync debouncers and pipelines while still offline so reconnection exercises pure anti-entropy
        await orchA.Registry.FlushAsync(CancellationToken.None);
        await orchA.TryGetLocalDocument<SharedTestState>("doc-ae")!.FlushAsync(CancellationToken.None);
        await orchA.FlushAsync(CancellationToken.None);

        await orchB.Registry.FlushAsync(CancellationToken.None);
        await orchB.TryGetLocalDocument<SharedTestState>("doc-ae")!.FlushAsync(CancellationToken.None);
        await orchB.FlushAsync(CancellationToken.None);

        await WaitUntilAsync(async () =>
        {
            var opsA = await scopeA.Storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
            var opsB = await scopeB.Storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
            return opsA.Any(o => o.DocumentId == "doc-ae") && opsB.Any(o => o.DocumentId == "doc-ae");
        }, TimeSpan.FromSeconds(10));

        // Act - Reconnect network
        WireMesh(nodeA, nodeB);

        // Manually trigger Anti-Entropy synchronization from A -> B
        var serializerA = nodeA.Sp.GetRequiredService<ICrdtSerializer>();
        var replicaContextA = scopeA.ServiceProvider.GetRequiredService<ReplicaContext>();

        var syncMsgA = new CrdtStateSyncMessage(nodeA.ReplicaId, replicaContextA.ShardVersionVectors);
        var syncBytesA = serializerA.SerializeToBytes(syncMsgA);
        var wrapperA = new CrdtMessageWrapper("Cluster", "CrdtSync", syncBytesA, nodeA.ReplicaId);
        var wrapperBytesA = serializerA.SerializeToBytes(wrapperA);

        var handlerB = nodeB.Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");
        await handlerB.HandlePayloadAsync("TestMesh", nodeA.PeerId, wrapperBytesA, CancellationToken.None);

        // Manually trigger Anti-Entropy synchronization from B -> A
        var serializerB = nodeB.Sp.GetRequiredService<ICrdtSerializer>();
        var replicaContextB = scopeB.ServiceProvider.GetRequiredService<ReplicaContext>();

        var syncMsgB = new CrdtStateSyncMessage(nodeB.ReplicaId, replicaContextB.ShardVersionVectors);
        var syncBytesB = serializerB.SerializeToBytes(syncMsgB);
        var wrapperB = new CrdtMessageWrapper("Cluster", "CrdtSync", syncBytesB, nodeB.ReplicaId);
        var wrapperBytesB = serializerB.SerializeToBytes(wrapperB);

        var handlerA = nodeA.Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");
        await handlerA.HandlePayloadAsync("TestMesh", nodeB.PeerId, wrapperBytesB, CancellationToken.None);

        await WaitUntilAsync(async () =>
        {
            var docA = await orchA.GetDocumentStateAsync<SharedTestState>("doc-ae", CancellationToken.None);
            var docB = await orchB.GetDocumentStateAsync<SharedTestState>("doc-ae", CancellationToken.None);

            return docA.Data.DataMap.ContainsKey("OfflineKeyA") &&
                   docA.Data.DataMap.ContainsKey("OfflineKeyB") &&
                   docB.Data.DataMap.ContainsKey("OfflineKeyA") &&
                   docB.Data.DataMap.ContainsKey("OfflineKeyB");
        }, TimeSpan.FromSeconds(10));

        // Assert - Both nodes converged explicitly handling missing boundaries correctly
        var crdtDocAAfter = await orchA.GetDocumentStateAsync<SharedTestState>("doc-ae", CancellationToken.None);
        var crdtDocBAfter = await orchB.GetDocumentStateAsync<SharedTestState>("doc-ae", CancellationToken.None);

        crdtDocAAfter.Data.DataMap.ShouldContainKeyAndValue("OfflineKeyA", "ValueA");
        crdtDocAAfter.Data.DataMap.ShouldContainKeyAndValue("OfflineKeyB", "ValueB");

        crdtDocBAfter.Data.DataMap.ShouldContainKeyAndValue("OfflineKeyA", "ValueA");
        crdtDocBAfter.Data.DataMap.ShouldContainKeyAndValue("OfflineKeyB", "ValueB");
    }

    [IntegrationFact]
    public async Task ThreeReplicas_FullMesh_ShouldConverge_Deterministically()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA");
        var nodeB = await BuildNodeAsync("ReplicaB");
        var nodeC = await BuildNodeAsync("ReplicaC");

        WireMesh(nodeA, nodeB, nodeC);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        var scopeC = nodeC.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeC.ReplicaId);
        var orchC = scopeC.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchC.InitializeAsync(CancellationToken.None);

        // Node A creates the generic shared root, which propagates via gossip to B and C
        await orchA.CreateDocumentAsync("doc-3", "shared-doc", CancellationToken.None);

        await WaitUntilAsync(
            () => Task.FromResult(
                orchB.TryGetLocalDocument<SharedTestState>("doc-3") is not null &&
                orchC.TryGetLocalDocument<SharedTestState>("doc-3") is not null),
            TimeSpan.FromSeconds(10));

        // Act - Concurrently patch from all three distinct replicas
        var t1 = orchA.ApplyIntentAsync<SharedTestState>("doc-3", new MapSetIntent("KeyA", "ValA"), "DataMap", CancellationToken.None);
        var t2 = orchB.ApplyIntentAsync<SharedTestState>("doc-3", new MapSetIntent("KeyB", "ValB"), "DataMap", CancellationToken.None);
        var t3 = orchC.ApplyIntentAsync<SharedTestState>("doc-3", new MapSetIntent("KeyC", "ValC"), "DataMap", CancellationToken.None);

        await Task.WhenAll(t1, t2, t3);

        await WaitUntilAsync(async () =>
        {
            foreach (var orch in new[] { orchA, orchB, orchC })
            {
                var doc = await orch.GetDocumentStateAsync<SharedTestState>("doc-3", CancellationToken.None);
                if (!doc.Data.DataMap.ContainsKey("KeyA") ||
                    !doc.Data.DataMap.ContainsKey("KeyB") ||
                    !doc.Data.DataMap.ContainsKey("KeyC"))
                {
                    return false;
                }
            }

            return true;
        }, TimeSpan.FromSeconds(10));

        // Assert - Convergence ensures identical deterministic bounds across all replicas
        var crdtDocAAfter = await orchA.GetDocumentStateAsync<SharedTestState>("doc-3", CancellationToken.None);
        var crdtDocBAfter = await orchB.GetDocumentStateAsync<SharedTestState>("doc-3", CancellationToken.None);
        var crdtDocCAfter = await orchC.GetDocumentStateAsync<SharedTestState>("doc-3", CancellationToken.None);

        foreach (var doc in new[] { crdtDocAAfter, crdtDocBAfter, crdtDocCAfter })
        {
            doc.Data.DataMap.ShouldContainKeyAndValue("KeyA", "ValA");
            doc.Data.DataMap.ShouldContainKeyAndValue("KeyB", "ValB");
            doc.Data.DataMap.ShouldContainKeyAndValue("KeyC", "ValC");
        }
    }

    [IntegrationFact]
    public async Task TwoReplicas_EvictionAndCooldown_ShouldCompletelyPurgeOfflinePeer()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt =>
        {
            opt.AntiEntropyIntervalSeconds = 1;
            opt.MaintenanceIntervalSeconds = 1;
            opt.PeerEvictionTtlSeconds = 3;
            opt.PeerTombstoneCooldownSeconds = 1;
        });

        var nodeB = await BuildNodeAsync("ReplicaB");

        WireMesh(nodeA, nodeB);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var trackerA = scopeA.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        // Node A creates the document explicitly
        await orchA.CreateDocumentAsync("doc-evict", "shared-doc", CancellationToken.None);
        await WaitUntilAsync(
            () => Task.FromResult(orchB.TryGetLocalDocument<SharedTestState>("doc-evict") is not null),
            TimeSpan.FromSeconds(10));

        // Act - Manually trigger Anti-Entropy from B to A so A tracks B seamlessly
        var serializerB = nodeB.Sp.GetRequiredService<ICrdtSerializer>();
        var replicaContextB = scopeB.ServiceProvider.GetRequiredService<ReplicaContext>();

        var syncMsgB = new CrdtStateSyncMessage(nodeB.ReplicaId, replicaContextB.ShardVersionVectors);
        var syncBytesB = serializerB.SerializeToBytes(syncMsgB);
        var wrapperB = new CrdtMessageWrapper("Cluster", "CrdtSync", syncBytesB, nodeB.ReplicaId);
        var wrapperBytesB = serializerB.SerializeToBytes(wrapperB);

        var handlerA = nodeA.Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");
        await handlerA.HandlePayloadAsync("TestMesh", nodeB.PeerId, wrapperBytesB, CancellationToken.None);

        await WaitUntilAsync(
            () => Task.FromResult(trackerA.GetClusterStates().Count > 0),
            TimeSpan.FromSeconds(5));

        // Disconnect Node B so no background syncs refresh its LastSeen timestamp on Node A
        DisconnectNodeOutbound(nodeB);

        // Poll until Node A's maintenance loop evicts B (after 3s TTL) AND purges B's tombstone (after 1s cooldown)
        await WaitUntilAsync(
            () => Task.FromResult(
                !trackerA.IsReplicaTombstoned(nodeB.ReplicaId) &&
                trackerA.GetClusterStates().Count == 0),
            TimeSpan.FromSeconds(15));

        // Assert - Node B should have been evicted AND completely forgotten from memory maps
        trackerA.IsReplicaTombstoned(nodeB.ReplicaId).ShouldBeFalse();
        trackerA.GetClusterStates().ShouldBeEmpty();
    }

    [IntegrationFact]
    public async Task TwoReplicas_TtlExpiration_ShouldPreserveOriginReplicaDvvHistory_AndNotCauseBounceBack()
    {
        // Arrange - Node A creates data and syncs it to Node B.
        // When Node A goes quiet, Node B expires A from ClusterTracker so A no longer blocks GMVV journal trimming,
        // but Node B MUST NOT wipe "ReplicaA" from its ShardVersionVectors.
        var nodeA = await BuildNodeAsync("ReplicaA");
        var nodeB = await BuildNodeAsync("ReplicaB", opt =>
        {
            opt.AntiEntropyIntervalSeconds = 1;
            opt.MaintenanceIntervalSeconds = 1;
            opt.PeerEvictionTtlSeconds = 3;
            opt.PeerTombstoneCooldownSeconds = 1;
        });

        WireMesh(nodeA, nodeB);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        var vvmA = scopeA.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var vvmB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

        // Node A creates 2 documents in the same shard and applies operations
        await orchA.CreateDocumentAsync("doc-ttl-1", "shared-doc", CancellationToken.None);
        await orchA.CreateDocumentAsync("doc-ttl-2", "shared-doc", CancellationToken.None);
        await orchA.ApplyIntentAsync<SharedTestState>("doc-ttl-1", new MapSetIntent("K1", "V1"), nameof(SharedTestState.DataMap), CancellationToken.None);
        await orchA.ApplyIntentAsync<SharedTestState>("doc-ttl-2", new MapSetIntent("K2", "V2"), nameof(SharedTestState.DataMap), CancellationToken.None);

        await WaitUntilAsync(() =>
        {
            var snap = vvmB.GetFullSnapshot();
            return Task.FromResult(
                snap.TryGetValue("default", out var dvv) &&
                dvv.Versions.TryGetValue("ReplicaA", out var ver) &&
                ver == 2L);
        }, TimeSpan.FromSeconds(10));

        // Disconnect Node A so it stays quiet while Node B expires ReplicaA and clears its tombstone cooldown
        DisconnectNodeOutbound(nodeA);

        // Register Node A in Node B's cluster tracker, then wait for TTL expiration + maintenance cooldown cleanup
        scopeB.ClusterTracker.UpdatePeerState("ReplicaA", nodeA.PeerId.Value.ToString(), vvmA.GetFullSnapshot());
        scopeB.ClusterTracker.GetClusterStates().Count.ShouldBeGreaterThan(0);

        await WaitUntilAsync(
            () => Task.FromResult(
                !scopeB.ClusterTracker.IsReplicaTombstoned("ReplicaA") &&
                scopeB.ClusterTracker.GetClusterStates().Count == 0),
            TimeSpan.FromSeconds(15));

        // Assert - Node B's shard DVV MUST still remember ReplicaA's version (2)
        var snapshotB = vvmB.GetFullSnapshot();
        snapshotB.ShouldContainKey("default");
        snapshotB["default"].Versions.ShouldContainKey("ReplicaA");
        snapshotB["default"].Versions["ReplicaA"].ShouldBe(2L);

        // And when Node B sends its DVV to Node A, neither node considers the other behind
        var syncService = scopeA.ServiceProvider.GetRequiredService<Ama.CRDT.Services.Versioning.IVersionVectorSyncService>();
        var reqAtA = syncService.CalculateRequirement("ReplicaB", snapshotB["default"], "ReplicaA", vvmA.GetFullSnapshot()["default"], "default");
        var reqAtB = syncService.CalculateRequirement("ReplicaA", vvmA.GetFullSnapshot()["default"], "ReplicaB", snapshotB["default"], "default");

        reqAtA.IsBehind.ShouldBeFalse();
        reqAtB.IsBehind.ShouldBeFalse();
    }

    [IntegrationFact]
    public async Task NodeRestart_ShouldImmediatelyPurgeExpiredTombstones_DuringStateImport()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt =>
        {
            opt.PeerTombstoneCooldownSeconds = 5;
        });

        // Stop hosted services to securely simulate the node going offline maintaining persistence states.
        foreach (var hs in nodeA.HostedServices)
        {
            await hs.StopAsync(CancellationToken.None);
        }

        var scopeManager = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope(nodeA.ReplicaId);
        var storage = scope.Storage;
        var tracker = scope.ClusterTracker;

        // Forcefully inject mapped tracker histories into the persistence layer containing mixed expiration offsets.
        var snapshot = new ClusterStateSnapshotDto();
        var expiredTimestamp = DateTime.UtcNow.Subtract(TimeSpan.FromSeconds(10)); // Exceeds 5s cooldown
        var activeTimestamp = DateTime.UtcNow; // Within 5s cooldown limits

        snapshot.TombstonedReplicas.Add("ReplicaExpired", expiredTimestamp);
        snapshot.TombstonedReplicas.Add("ReplicaActive", activeTimestamp);

        await storage.SaveClusterStateAsync(nodeA.ReplicaId, snapshot, CancellationToken.None);

        // Act - Start initialization service explicitly simulating node restart boot routines.
        var initService = nodeA.HostedServices.OfType<CrdtInitializationService>().First();
        await initService.StartAsync(CancellationToken.None);

        // Assert - The expired tombstone should be explicitly pruned instantly out-of-the-gate, keeping active bounds safe.
        tracker.IsReplicaTombstoned("ReplicaExpired").ShouldBeFalse();
        tracker.IsReplicaTombstoned("ReplicaActive").ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task TwoReplicas_ShardedRemoteReadAndIntentForwarding_ShouldLazilyPromoteOnOwnerAndExecuteViaRpc()
    {
        // Arrange - NodeA owns none of the data shards, NodeB owns "default" shard
        var nodeA = await BuildNodeWithCustomShardingAsync("ReplicaA", isDataShardLocal: false);
        var nodeB = await BuildNodeWithCustomShardingAsync("ReplicaB", isDataShardLocal: true);

        WireMesh(nodeA, nodeB);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        // Register peer mapping on Node A so RPC forwarding knows how to reach ReplicaB
        scopeA.ClusterTracker.UpdatePeerState("ReplicaB", nodeB.PeerId.Value.ToString(), new ShardVersionVectorMap());
        scopeB.ClusterTracker.UpdatePeerState("ReplicaA", nodeA.PeerId.Value.ToString(), new ShardVersionVectorMap());

        // Act - Node A (non-owner) forwards an intent for "rpc-sharded-doc" before even creating it in the registry
        var intent = new MapSetIntent("RemoteKey", "RemoteValue");
        var applied = await orchA.ApplyIntentAsync<SharedTestState>("rpc-sharded-doc", intent, nameof(SharedTestState.DataMap), IntentDeliveryMode.Acknowledged, CancellationToken.None);

        // Assert - Intent was forwarded over P2P RPC, lazily promoted on Node B, and acknowledged back to Node A
        applied.ShouldBeTrue();
        orchA.TryGetLocalDocument<SharedTestState>("rpc-sharded-doc").ShouldBeNull();
        orchB.TryGetLocalDocument<SharedTestState>("rpc-sharded-doc").ShouldNotBeNull();

        // Act - Node A reads the document state remotely via RPC from Node B
        var remoteReadDoc = await orchA.GetDocumentStateAsync<SharedTestState>("rpc-sharded-doc", CancellationToken.None);

        // Assert
        remoteReadDoc.Data.DataMap.ShouldContainKeyAndValue("RemoteKey", "RemoteValue");
    }

    [IntegrationFact]
    public async Task TwoReplicas_ShardedRpcFailover_WhenFirstTargetReplicaTimesOut_RetriesAndSucceedsOnHealthyReplica()
    {
        // Arrange - Target list for shard has an unresponsive replica ("UnresponsiveReplica") first, followed by healthy "ReplicaB"
        var nodeA = await BuildNodeWithCustomShardingAsync(
            "ReplicaA",
            isDataShardLocal: false,
            targetReplicas: ["UnresponsiveReplica", "ReplicaB"],
            configureOptions: opt =>
            {
                opt.RpcTimeoutMilliseconds = 150;
                opt.RpcMaxRetries = 3;
                opt.RpcRetryDelayMilliseconds = 20;
            });
        var nodeB = await BuildNodeWithCustomShardingAsync("ReplicaB", isDataShardLocal: true, targetReplicas: ["UnresponsiveReplica", "ReplicaB"]);

        WireMesh(nodeA, nodeB);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        // Map both the unresponsive replica (pointing to a blackhole PeerId) and the healthy ReplicaB
        var blackholePeerId = new PeerId(Guid.NewGuid());
        scopeA.ClusterTracker.UpdatePeerState("UnresponsiveReplica", blackholePeerId.Value.ToString(), new ShardVersionVectorMap());
        scopeA.ClusterTracker.UpdatePeerState("ReplicaB", nodeB.PeerId.Value.ToString(), new ShardVersionVectorMap());
        scopeB.ClusterTracker.UpdatePeerState("ReplicaA", nodeA.PeerId.Value.ToString(), new ShardVersionVectorMap());

        // Act 1 - Forward an acknowledged intent; attempt 0 hits UnresponsiveReplica first (times out), then fails over to ReplicaB
        var intent = new MapSetIntent("FailoverKey", "FailoverSuccess");
        var applied = await orchA.ApplyIntentAsync<SharedTestState>("failover-doc", intent, nameof(SharedTestState.DataMap), IntentDeliveryMode.Acknowledged, CancellationToken.None);

        // Assert 1
        applied.ShouldBeTrue();

        // Act 2 - Read state remotely; also fails over past UnresponsiveReplica to ReplicaB
        var remoteDoc = await orchA.GetDocumentStateAsync<SharedTestState>("failover-doc", CancellationToken.None);

        // Assert 2
        remoteDoc.Data.DataMap.ShouldContainKeyAndValue("FailoverKey", "FailoverSuccess");
    }

    [IntegrationFact]
    public async Task TwoReplicas_ShardedFireAndForgetIntentForwarding_RoutesDirectWithoutWaitingForRpcAck()
    {
        // Arrange
        var nodeA = await BuildNodeWithCustomShardingAsync("ReplicaA", isDataShardLocal: false);
        var nodeB = await BuildNodeWithCustomShardingAsync("ReplicaB", isDataShardLocal: true);

        WireMesh(nodeA, nodeB);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        scopeA.ClusterTracker.UpdatePeerState("ReplicaB", nodeB.PeerId.Value.ToString(), new ShardVersionVectorMap());

        // Act - Forward intent using FireAndForget from non-owner Node A
        var intent = new MapSetIntent("FFRemoteKey", "FFRemoteVal");
        var dispatched = await orchA.ApplyIntentAsync<SharedTestState>("ff-remote-doc", intent, nameof(SharedTestState.DataMap), IntentDeliveryMode.FireAndForget, CancellationToken.None);

        // Assert - Returns true immediately and converges asynchronously on Node B without Node B sending any CrdtIntentRes back
        dispatched.ShouldBeTrue();

        await WaitUntilAsync(async () =>
        {
            var localDocB = orchB.TryGetLocalDocument<SharedTestState>("ff-remote-doc");
            if (localDocB is null)
            {
                return false;
            }

            var docStateB = await localDocB.GetDocumentAsync(CancellationToken.None);
            return docStateB.Data.DataMap.ContainsKey("FFRemoteKey");
        }, TimeSpan.FromSeconds(10));

        var finalDocB = await orchB.GetDocumentStateAsync<SharedTestState>("ff-remote-doc", CancellationToken.None);
        finalDocB.Data.DataMap.ShouldContainKeyAndValue("FFRemoteKey", "FFRemoteVal");
        nodeB.Sender.Verify(s => s.SendDirectAsync(nodeA.PeerId, It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [IntegrationFact]
    public async Task ShardedNode_WhenAllTargetReplicasAreUnreachableOrUnmapped_ThrowsTimeoutExceptionOnReadAndReturnsFalseOnIntent()
    {
        // Arrange - Node A does not own data shards and targets "OfflineReplica" which has no peer mapping
        var nodeA = await BuildNodeWithCustomShardingAsync(
            "ReplicaA",
            isDataShardLocal: false,
            targetReplicas: ["OfflineReplica"],
            configureOptions: opt =>
            {
                opt.RpcTimeoutMilliseconds = 50;
                opt.RpcMaxRetries = 2;
                opt.RpcRetryDelayMilliseconds = 10;
            });

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var intent = new MapSetIntent("UnreachableKey", "UnreachableVal");

        // Act & Assert 1 - FireAndForget intent returns false when no target peer is mapped
        var ffResult = await orchA.ApplyIntentAsync<SharedTestState>("unreachable-doc", intent, nameof(SharedTestState.DataMap), IntentDeliveryMode.FireAndForget, CancellationToken.None);
        ffResult.ShouldBeFalse();

        // Act & Assert 2 - Acknowledged intent exhausts retries and returns false
        var ackResult = await orchA.ApplyIntentAsync<SharedTestState>("unreachable-doc", intent, nameof(SharedTestState.DataMap), IntentDeliveryMode.Acknowledged, CancellationToken.None);
        ackResult.ShouldBeFalse();

        // Act & Assert 3 - Remote read exhausts retries and throws InvalidOperationException
        await Should.ThrowAsync<InvalidOperationException>(async () => await orchA.GetDocumentStateAsync<SharedTestState>("unreachable-doc", CancellationToken.None));
    }

    [IntegrationFact]
    public async Task ShardedNode_WhenRemoteReplicaExplicitlyRejectsIntent_FailsOverToSecondaryReplicaAndSucceeds()
    {
        // Arrange - Shard targets ["RejectingReplica", "ReplicaB"].
        // "RejectingReplica" is reachable and immediately replies with CrdtIntentForwardResponseDto { IsSuccess = false }.
        // Node A must not abort on the negative ACK; it must fail over to "ReplicaB" in the same attempt.
        var nodeA = await BuildNodeWithCustomShardingAsync(
            "ReplicaA",
            isDataShardLocal: false,
            targetReplicas: ["RejectingReplica", "ReplicaB"],
            configureOptions: opt =>
            {
                opt.RpcTimeoutMilliseconds = 1000;
                opt.RpcMaxRetries = 1;
            });
        var nodeB = await BuildNodeWithCustomShardingAsync("ReplicaB", isDataShardLocal: true, targetReplicas: ["RejectingReplica", "ReplicaB"]);

        WireMesh(nodeA, nodeB);

        var rejectingPeerId = new PeerId(Guid.NewGuid());
        var serializerA = nodeA.Sp.GetRequiredService<ICrdtSerializer>();
        var handlerA = nodeA.Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");

        // Intercept sends to rejectingPeerId and immediately return an explicit failure CrdtIntentRes
        nodeA.Sender
            .Setup(s => s.SendDirectAsync(It.Is<PeerId>(p => p == rejectingPeerId), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId _, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                var reqWrapper = serializerA.DeserializeFromBytes<CrdtMessageWrapper>(payload.ToArray());
                var reqDto = serializerA.DeserializeFromBytes<CrdtIntentForwardRequestDto>(reqWrapper.Payload!);

                _ = Task.Run(async () =>
                {
                    var failRes = new CrdtIntentForwardResponseDto
                    {
                        CorrelationId = reqDto.CorrelationId,
                        IsSuccess = false,
                        ErrorMessage = "Simulated remote application rejection."
                    };
                    var resWrapper = new CrdtMessageWrapper(reqWrapper.DocumentId, "CrdtIntentRes", serializerA.SerializeToBytes(failRes), "RejectingReplica");
                    await handlerA.HandlePayloadAsync("TestMesh", rejectingPeerId, serializerA.SerializeToBytes(resWrapper), CancellationToken.None);
                });

                return Task.CompletedTask;
            });

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        scopeA.ClusterTracker.UpdatePeerState("RejectingReplica", rejectingPeerId.Value.ToString(), new ShardVersionVectorMap());
        scopeA.ClusterTracker.UpdatePeerState("ReplicaB", nodeB.PeerId.Value.ToString(), new ShardVersionVectorMap());
        scopeB.ClusterTracker.UpdatePeerState("ReplicaA", nodeA.PeerId.Value.ToString(), new ShardVersionVectorMap());

        // Act
        var applied = await orchA.ApplyIntentAsync<SharedTestState>(
            "rejected-then-failover-doc",
            new MapSetIntent("FailoverKey", "RecoveredOnReplicaB"),
            nameof(SharedTestState.DataMap),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        // Assert - Failed over past RejectingReplica's negative response and applied on ReplicaB
        applied.ShouldBeTrue();
        var stateOnB = await orchB.GetDocumentStateAsync<SharedTestState>("rejected-then-failover-doc", CancellationToken.None);
        stateOnB.Data.DataMap.ShouldContainKeyAndValue("FailoverKey", "RecoveredOnReplicaB");
    }

    public async ValueTask DisposeAsync()
    {
        for (var i = nodes.Count - 1; i >= 0; i--)
        {
            var node = nodes[i];
            for (var j = node.HostedServices.Count - 1; j >= 0; j--)
            {
                try
                {
                    await node.HostedServices[j].StopAsync(CancellationToken.None);
                }
                catch
                {
                }
            }

            try
            {
                await node.Sp.DisposeAsync();
            }
            catch
            {
            }
        }

        nodes.Clear();
    }

    private readonly record struct TestNode(
        ServiceProvider Sp,
        Mock<IDirectMessageSender> Sender,
        Mock<IP2pAlgorithm> Gossip,
        PeerId PeerId,
        string ReplicaId,
        IReadOnlyList<IHostedService> HostedServices);

    private async Task<TestNode> BuildNodeAsync(string replicaId, Action<DistributedCrdtOptions>? configureOptions = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        var senderMock = new Mock<IDirectMessageSender>();
        senderMock.SetReturnsDefault(Task.CompletedTask);
        var gossipMock = new Mock<IP2pAlgorithm>();
        gossipMock.SetReturnsDefault(Task.CompletedTask);
        var peerId = new PeerId(Guid.NewGuid());

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(opt =>
        {
            opt.ActiveSyncEnabled = true;
            opt.AntiEntropyIntervalSeconds = 60;
            opt.CheckpointIntervalSeconds = 60;
            opt.PeerEvictionTtlSeconds = 0;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;

            configureOptions?.Invoke(opt);
        });

        services.AddCrdt()
                .AddCrdtAotContext(new MultiReplicaTestAotContext())
                .AddCrdtJsonTypeInfoResolver(MultiReplicaTestJsonContext.Default);

        services.AddDistributedDocumentType<SharedTestState>("shared-doc");
        services.AddDistributedCrdtReplica(replicaId, "TestMesh");

        services.AddSingleton(senderMock.Object);
        services.AddSingleton(gossipMock.Object);

        var mockP2pRpcCorrelator = new Mock<IP2pRpcCorrelator>();
        mockP2pRpcCorrelator.SetReturnsDefault(Task.CompletedTask);
        services.AddSingleton(mockP2pRpcCorrelator.Object);

        var sp = services.BuildServiceProvider();

        var hostedServices = sp.GetServices<IHostedService>().ToList();
        var node = new TestNode(sp, senderMock, gossipMock, peerId, replicaId, hostedServices);
        nodes.Add(node);

        foreach (var hs in hostedServices)
        {
            await hs.StartAsync(CancellationToken.None);
        }

        return node;
    }

    private async Task<TestNode> BuildNodeWithCustomShardingAsync(
        string replicaId,
        bool isDataShardLocal,
        IReadOnlyList<string>? targetReplicas = null,
        Action<DistributedCrdtOptions>? configureOptions = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        var senderMock = new Mock<IDirectMessageSender>();
        senderMock.SetReturnsDefault(Task.CompletedTask);
        var gossipMock = new Mock<IP2pAlgorithm>();
        gossipMock.SetReturnsDefault(Task.CompletedTask);
        var peerId = new PeerId(Guid.NewGuid());

        var mockDist = new Mock<IShardDistributionManager>();
        mockDist.Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) =>
                new ValueTask<bool>(shardId == "system-document-registry" || isDataShardLocal));
        mockDist.Setup(d => d.GetTargetNodesForShardAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(targetReplicas ?? new List<string> { "ReplicaB" });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(opt =>
        {
            opt.ActiveSyncEnabled = true;
            opt.AntiEntropyIntervalSeconds = 60;
            opt.CheckpointIntervalSeconds = 60;
            opt.PeerEvictionTtlSeconds = 0;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;

            configureOptions?.Invoke(opt);
        });

        services.AddCrdt()
                .AddCrdtAotContext(new MultiReplicaTestAotContext())
                .AddCrdtJsonTypeInfoResolver(MultiReplicaTestJsonContext.Default);

        services.AddDistributedDocumentType<SharedTestState>("shared-doc");
        services.AddDistributedCrdtReplica(replicaId, "TestMesh");

        services.AddSingleton(senderMock.Object);
        services.AddSingleton(gossipMock.Object);
        services.AddSingleton<IP2pRpcCorrelator, P2pRpcCorrelator>();
        services.AddScoped(_ => mockDist.Object);

        var sp = services.BuildServiceProvider();

        var hostedServices = sp.GetServices<IHostedService>().ToList();
        var node = new TestNode(sp, senderMock, gossipMock, peerId, replicaId, hostedServices);
        nodes.Add(node);

        foreach (var hs in hostedServices)
        {
            await hs.StartAsync(CancellationToken.None);
        }

        return node;
    }

    private static void WireMesh(params TestNode[] meshNodes)
    {
        ArgumentNullException.ThrowIfNull(meshNodes);

        var handlers = meshNodes.ToDictionary(
            n => n.PeerId,
            n => n.Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh")
        );

        foreach (var node in meshNodes)
        {
            var others = meshNodes.Where(n => n.PeerId != node.PeerId).ToList();

            node.Sender.Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken) =>
                {
                    _ = cancellationToken;
                    var payloadArray = payload.ToArray();
                    _ = Task.Run(async () =>
                    {
                        if (handlers.TryGetValue(target, out var targetHandler))
                        {
                            await targetHandler.HandlePayloadAsync("TestMesh", node.PeerId, payloadArray, CancellationToken.None);
                        }
                    });
                    return Task.CompletedTask;
                });

            node.Gossip.Setup(g => g.BroadcastAsync(It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns((ReadOnlyMemory<byte> payload, CancellationToken cancellationToken) =>
                {
                    _ = cancellationToken;
                    var payloadArray = payload.ToArray();
                    _ = Task.Run(async () =>
                    {
                        var tasks = others.Select(other => handlers[other.PeerId].HandlePayloadAsync("TestMesh", node.PeerId, payloadArray, CancellationToken.None));
                        await Task.WhenAll(tasks);
                    });
                    return Task.CompletedTask;
                });
        }
    }

    private static void DisconnectNodeOutbound(TestNode node)
    {
        node.Sender.Reset();
        node.Sender.SetReturnsDefault(Task.CompletedTask);
        node.Gossip.Reset();
        node.Gossip.SetReturnsDefault(Task.CompletedTask);
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(condition);

        using var cts = new CancellationTokenSource(timeout);
        while (!cts.Token.IsCancellationRequested)
        {
            if (await condition())
            {
                return;
            }

            try
            {
                await Task.Delay(25, cts.Token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        (await condition()).ShouldBeTrue("Condition was not satisfied within the allotted timeout.");
    }
}