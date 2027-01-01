namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Concurrent;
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
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Moq;
using Shouldly;

[CrdtAotType(typeof(DvvExchangeAndOscillationIntegrationTests.DvvTestState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class DvvExchangeTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(DvvExchangeAndOscillationIntegrationTests.DvvTestState))]
[JsonSerializable(typeof(CrdtDocument<DvvExchangeAndOscillationIntegrationTests.DvvTestState>))]
public sealed partial class DvvExchangeTestJsonContext : JsonSerializerContext
{
}

public sealed class DvvExchangeAndOscillationIntegrationTests : IAsyncDisposable
{
    public sealed class DvvTestState : IEquatable<DvvTestState>
    {
        public string Id { get; set; } = "dvv-doc";
        public Dictionary<string, string> DataMap { get; set; } = new(StringComparer.Ordinal);

        public bool Equals(DvvTestState? other)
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

        public override bool Equals(object? obj) => Equals(obj as DvvTestState);

        public override int GetHashCode() => HashCode.Combine(Id, DataMap.Count);
    }

    private readonly IList<TestNode> nodes = new List<TestNode>();

    [IntegrationFact]
    public async Task TwoReplicas_DvvExchange_ShouldConvergeMonotonically_WithoutOscillations()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerA = scopeA.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchB.InitializeAsync(CancellationToken.None);

        await orchA.CreateDocumentAsync("doc-dvv-1", "dvv-doc", CancellationToken.None);
        await orchA.CreateDocumentAsync("doc-dvv-2", "dvv-doc", CancellationToken.None);

        await orchB.CreateDocumentAsync("doc-dvv-1", "dvv-doc", CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-dvv-2", "dvv-doc", CancellationToken.None);

        // Apply distinct mutations on both nodes while relying solely on DVV anti-entropy
        await orchA.ApplyIntentAsync<DvvTestState>("doc-dvv-1", new MapSetIntent("A1", "ValA1"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-dvv-2", new MapSetIntent("A2", "ValA2"), "DataMap", CancellationToken.None);

        await orchB.ApplyIntentAsync<DvvTestState>("doc-dvv-1", new MapSetIntent("B1", "ValB1"), "DataMap", CancellationToken.None);
        await orchB.ApplyIntentAsync<DvvTestState>("doc-dvv-2", new MapSetIntent("B2", "ValB2"), "DataMap", CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Act - Round 1: Exchange DVVs in both directions and allow patches to be applied
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            var docA1 = await orchA.GetDocumentStateAsync<DvvTestState>("doc-dvv-1", CancellationToken.None);
            var docA2 = await orchA.GetDocumentStateAsync<DvvTestState>("doc-dvv-2", CancellationToken.None);
            var docB1 = await orchB.GetDocumentStateAsync<DvvTestState>("doc-dvv-1", CancellationToken.None);
            var docB2 = await orchB.GetDocumentStateAsync<DvvTestState>("doc-dvv-2", CancellationToken.None);

            return docA1.Data.DataMap.ContainsKey("B1") &&
                   docA2.Data.DataMap.ContainsKey("B2") &&
                   docB1.Data.DataMap.ContainsKey("A1") &&
                   docB2.Data.DataMap.ContainsKey("A2");
        }, TimeSpan.FromSeconds(5));

        var snapshotA = await dvvManagerA.GetFullSnapshotAsync(CancellationToken.None);
        var snapshotB = await dvvManagerB.GetFullSnapshotAsync(CancellationToken.None);

        snapshotA["default"].Versions["ReplicaA"].ShouldBe(2);
        snapshotA["default"].Versions["ReplicaB"].ShouldBe(2);
        snapshotB["default"].Versions["ReplicaA"].ShouldBe(2);
        snapshotB["default"].Versions["ReplicaB"].ShouldBe(2);

        // Ensure registry shards are also converged before testing steady-state exchanges
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        // Clear recorded messages after initial convergence to verify zero oscillations in subsequent exchanges
        recordedMessages.Clear();

        // Act - Execute 5 consecutive bidirectional DVV exchange rounds
        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        // Assert - Only CrdtSync messages were sent; zero CrdtPatch or CrdtSnapshot messages were triggered
        var postConvergenceMessages = recordedMessages.ToList();
        postConvergenceMessages.Count.ShouldBe(10);
        postConvergenceMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");

        var finalSnapshotA = await dvvManagerA.GetFullSnapshotAsync(CancellationToken.None);
        var finalSnapshotB = await dvvManagerB.GetFullSnapshotAsync(CancellationToken.None);
        finalSnapshotA["default"].Versions["ReplicaA"].ShouldBe(2);
        finalSnapshotA["default"].Versions["ReplicaB"].ShouldBe(2);
        finalSnapshotB["default"].Versions["ReplicaA"].ShouldBe(2);
        finalSnapshotB["default"].Versions["ReplicaB"].ShouldBe(2);
    }

    [IntegrationFact]
    public async Task TwoReplicas_MultiDocumentShardSnapshotFallback_ShouldNotAdvanceDvvPrematurely_OrOscillate()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var storageA = scopeA.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchB.InitializeAsync(CancellationToken.None);

        // Both nodes know about the two documents in the "default" shard
        await orchA.CreateDocumentAsync("doc-snap-1", "dvv-doc", CancellationToken.None);
        await orchA.CreateDocumentAsync("doc-snap-2", "dvv-doc", CancellationToken.None);

        await orchB.CreateDocumentAsync("doc-snap-1", "dvv-doc", CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-snap-2", "dvv-doc", CancellationToken.None);

        // Node A applies mutations to both documents on shard "default"
        await orchA.ApplyIntentAsync<DvvTestState>("doc-snap-1", new MapSetIntent("K1", "SnapVal1"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-snap-2", new MapSetIntent("K2", "SnapVal2"), "DataMap", CancellationToken.None);

        // Trim Node A's journal for shard "default" so anti-entropy must fall back to full document snapshots
        await storageA.TrimAsync("default", new Dictionary<string, long> { { "ReplicaA", 10 } }, CancellationToken.None);

        // Step 1: Verify that merging only the first document's snapshot on Node B does NOT prematurely advance Node B's shard DVV
        var docA1 = orchA.TryGetLocalDocument<DvvTestState>("doc-snap-1")!;
        var docA2 = orchA.TryGetLocalDocument<DvvTestState>("doc-snap-2")!;
        var snap1 = await docA1.GetSnapshotDataAsync(CancellationToken.None);
        var snap2 = await docA2.GetSnapshotDataAsync(CancellationToken.None);

        var docB1 = orchB.TryGetLocalDocument<DvvTestState>("doc-snap-1")!;
        var docB2 = orchB.TryGetLocalDocument<DvvTestState>("doc-snap-2")!;

        await docB1.MergeSnapshotAsync(
            snap1.SnapshotData,
            snap1.GlobalState,
            ["dvv-doc:doc-snap-1", "dvv-doc:doc-snap-2"], // Use multi-document batch barrier
            cancellationToken: CancellationToken.None
        );

        var partialDvvB = dvvManagerB.GetShardSnapshot("default");
        partialDvvB["default"].Versions.ContainsKey("ReplicaA").ShouldBeFalse();

        // Step 2: Merge the second document's snapshot on Node B; now all active documents in the shard have merged snapshots
        await docB2.MergeSnapshotAsync(
            snap2.SnapshotData,
            snap2.GlobalState,
            ["dvv-doc:doc-snap-1", "dvv-doc:doc-snap-2"], // Use multi-document batch barrier
            cancellationToken: CancellationToken.None);

        var completeDvvB = dvvManagerB.GetShardSnapshot("default");
        completeDvvB["default"].Versions.ShouldContainKeyAndValue("ReplicaA", 2);

        // Step 3: Wire mesh and run multiple bidirectional DVV exchanges to prove zero snapshot or patch oscillation
        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Let registry sync first if needed
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        recordedMessages.Clear();

        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        // Assert - Neither node requests or dispatches any further snapshots or patches for the shard
        var messagesAfterSync = recordedMessages.ToList();
        messagesAfterSync.ShouldNotBeEmpty();
        messagesAfterSync.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task TwoReplicas_ConcurrentIntentsAndDvvExchanges_ShouldNeverTriggerFalseSnapshots_OrOscillate()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        await orchA.CreateDocumentAsync("doc-conc-1", "dvv-doc", CancellationToken.None);
        await orchA.CreateDocumentAsync("doc-conc-2", "dvv-doc", CancellationToken.None);

        await orchB.CreateDocumentAsync("doc-conc-1", "dvv-doc", CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-conc-2", "dvv-doc", CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Synchronize initial registry state before starting concurrent writers
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        using var syncLoopCts = new CancellationTokenSource();

        // Continuously exchange DVVs while operations are in-flight
        var continuousSyncTask = Task.Run(async () =>
        {
            while (!syncLoopCts.Token.IsCancellationRequested)
            {
                await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
                await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
                try
                {
                    await Task.Delay(20, syncLoopCts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        // Act - Concurrently apply intents on both nodes across both documents in the same shard
        var writerATask = Task.Run(async () =>
        {
            for (int i = 0; i < 20; i++)
            {
                var docId = i % 2 == 0 ? "doc-conc-1" : "doc-conc-2";
                await orchA.ApplyIntentAsync<DvvTestState>(docId, new MapSetIntent($"KeyA_{i}", $"ValA_{i}"), "DataMap", CancellationToken.None);
            }
        });

        var writerBTask = Task.Run(async () =>
        {
            for (int i = 0; i < 20; i++)
            {
                var docId = i % 2 == 0 ? "doc-conc-1" : "doc-conc-2";
                await orchB.ApplyIntentAsync<DvvTestState>(docId, new MapSetIntent($"KeyB_{i}", $"ValB_{i}"), "DataMap", CancellationToken.None);
            }
        });

        await Task.WhenAll(writerATask, writerBTask);
        await syncLoopCts.CancelAsync();
        await continuousSyncTask;
        await network.DrainAsync();

        // Final settling anti-entropy exchange
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            var docA1 = await orchA.GetDocumentStateAsync<DvvTestState>("doc-conc-1", CancellationToken.None);
            var docA2 = await orchA.GetDocumentStateAsync<DvvTestState>("doc-conc-2", CancellationToken.None);
            var docB1 = await orchB.GetDocumentStateAsync<DvvTestState>("doc-conc-1", CancellationToken.None);
            var docB2 = await orchB.GetDocumentStateAsync<DvvTestState>("doc-conc-2", CancellationToken.None);

            return docA1.Data.DataMap.Count == 20 &&
                   docA2.Data.DataMap.Count == 20 &&
                   docB1.Data.DataMap.Count == 20 &&
                   docB2.Data.DataMap.Count == 20;
        }, TimeSpan.FromSeconds(5));

        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        // Assert 1 - No false-positive CrdtSnapshot was ever triggered by in-flight DVV reads
        recordedMessages.ShouldNotContain(m => m.MessageType == "CrdtSnapshot");

        // Assert 2 - Subsequent DVV exchanges produce zero CrdtPatch or CrdtSnapshot oscillations
        recordedMessages.Clear();

        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var steadyStateMessages = recordedMessages.ToList();
        steadyStateMessages.Count.ShouldBe(10);
        steadyStateMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task ThreeReplicas_TransitiveRingAndMeshDvvExchange_ShouldConvergeMonotonically_WithoutOscillations()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);
        var nodeC = await BuildNodeAsync("ReplicaC", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerA = scopeA.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchB.InitializeAsync(CancellationToken.None);

        var scopeC = nodeC.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeC.ReplicaId);
        var orchC = scopeC.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerC = scopeC.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchC.InitializeAsync(CancellationToken.None);

        foreach (var orch in new[] { orchA, orchB, orchC })
        {
            await orch.CreateDocumentAsync("doc-ring-1", "dvv-doc", CancellationToken.None);
            await orch.CreateDocumentAsync("doc-ring-2", "dvv-doc", CancellationToken.None);
        }

        // Each node applies local mutations across both documents
        await orchA.ApplyIntentAsync<DvvTestState>("doc-ring-1", new MapSetIntent("KA1", "VA1"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-ring-2", new MapSetIntent("KA2", "VA2"), "DataMap", CancellationToken.None);

        await orchB.ApplyIntentAsync<DvvTestState>("doc-ring-1", new MapSetIntent("KB1", "VB1"), "DataMap", CancellationToken.None);
        await orchB.ApplyIntentAsync<DvvTestState>("doc-ring-2", new MapSetIntent("KB2", "VB2"), "DataMap", CancellationToken.None);

        await orchC.ApplyIntentAsync<DvvTestState>("doc-ring-1", new MapSetIntent("KC1", "VC1"), "DataMap", CancellationToken.None);
        await orchC.ApplyIntentAsync<DvvTestState>("doc-ring-2", new MapSetIntent("KC2", "VC2"), "DataMap", CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB, nodeC);

        // Act - Perform directed ring DVV exchanges (A -> B -> C -> A -> B)
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await orchB.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
        await orchC.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await orchC.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await orchA.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            foreach (var orch in new[] { orchA, orchB, orchC })
            {
                var d1 = await orch.GetDocumentStateAsync<DvvTestState>("doc-ring-1", CancellationToken.None);
                var d2 = await orch.GetDocumentStateAsync<DvvTestState>("doc-ring-2", CancellationToken.None);
                if (d1.Data.DataMap.Count < 3 || d2.Data.DataMap.Count < 3)
                {
                    return false;
                }
            }

            return true;
        }, TimeSpan.FromSeconds(5));

        foreach (var dvvManager in new[] { dvvManagerA, dvvManagerB, dvvManagerC })
        {
            var snap = await dvvManager.GetFullSnapshotAsync(CancellationToken.None);
            snap["default"].Versions["ReplicaA"].ShouldBe(2);
            snap["default"].Versions["ReplicaB"].ShouldBe(2);
            snap["default"].Versions["ReplicaC"].ShouldBe(2);
            snap["default"].Dots.Values.ShouldAllBe(dots => dots.Count == 0);
        }

        // Clear recorded messages and verify 5 full-mesh rounds of DVV exchanges produce zero patches/snapshots
        recordedMessages.Clear();

        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchA.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        // Assert - 5 rounds * 6 directed pairs = 30 CrdtSync messages, 0 CrdtPatch, 0 CrdtSnapshot
        var postConvergenceMessages = recordedMessages.ToList();
        postConvergenceMessages.Count.ShouldBe(30);
        postConvergenceMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task TwoReplicas_OutOfOrderDotsInDvv_ShouldFillGapCollapseDots_AndNeverOscillate()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var storageA = scopeA.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchB.InitializeAsync(CancellationToken.None);

        await orchA.CreateDocumentAsync("doc-dots", "dvv-doc", CancellationToken.None);

        await orchB.CreateDocumentAsync("doc-dots", "dvv-doc", CancellationToken.None);

        // Node A generates 3 sequential operations on shard "default" (clocks 1, 2, 3)
        await orchA.ApplyIntentAsync<DvvTestState>("doc-dots", new MapSetIntent("Op1", "V1"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-dots", new MapSetIntent("Op2", "V2"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-dots", new MapSetIntent("Op3", "V3"), "DataMap", CancellationToken.None);

        var allJournalOpsA = await storageA.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        var docDotsOps = allJournalOpsA
            .Where(o => o.DocumentId == "doc-dots")
            .OrderBy(o => o.Operation.ShardClock)
            .Select(o => o.Operation)
            .ToList();

        docDotsOps.Count.ShouldBe(3);

        // Deliver Op 1 (clock 1) and Op 3 (clock 3) out-of-order to Node B, skipping Op 2 (clock 2)
        var docB = orchB.TryGetLocalDocument<DvvTestState>("doc-dots")!;
        await docB.ApplyRemotePatchAsync(new CrdtPatch([docDotsOps[0], docDotsOps[2]]), CancellationToken.None);

        // Verify Node B has contiguous version 1 and an isolated dot at 3
        var gappedDvvB = dvvManagerB.GetShardSnapshot("default")["default"];
        gappedDvvB.Versions["ReplicaA"].ShouldBe(1);
        gappedDvvB.Dots["ReplicaA"].ShouldContain(3L);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Act - Node B sends its gapped DVV to Node A
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            var stateB = await orchB.GetDocumentStateAsync<DvvTestState>("doc-dots", CancellationToken.None);
            return stateB.Data.DataMap.ContainsKey("Op1") &&
                   stateB.Data.DataMap.ContainsKey("Op2") &&
                   stateB.Data.DataMap.ContainsKey("Op3");
        }, TimeSpan.FromSeconds(5));

        // Assert - Dot 3 collapsed into contiguous version 3 after Op 2 arrived
        var healedDvvB = dvvManagerB.GetShardSnapshot("default")["default"];
        healedDvvB.Versions["ReplicaA"].ShouldBe(3);
        (healedDvvB.Dots.TryGetValue("ReplicaA", out var remainingDots) ? remainingDots.Count : 0).ShouldBe(0);

        // Sync A -> B as well so both sides have identical registry & shard states
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        recordedMessages.Clear();

        // Execute 5 more bidirectional DVV exchanges to prove zero oscillations
        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(10);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task TwoReplicas_DocumentDeletionWithinSharedShard_ShouldKeepRemainingDocumentsDvvIntact_WithoutOscillations()
    {
        // Arrange - Both alpha-1 and alpha-2 share "shard-alpha" via PrefixShardIdProvider
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false, usePrefixShardProvider: true);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false, usePrefixShardProvider: true);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerA = scopeA.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchB.InitializeAsync(CancellationToken.None);

        foreach (var orch in new[] { orchA, orchB })
        {
            await orch.CreateDocumentAsync("alpha-1", "dvv-doc", CancellationToken.None);
            await orch.CreateDocumentAsync("alpha-2", "dvv-doc", CancellationToken.None);
        }

        await orchA.ApplyIntentAsync<DvvTestState>("alpha-1", new MapSetIntent("K1", "V1"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("alpha-2", new MapSetIntent("K2", "V2"), "DataMap", CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Initial convergence
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            var b1 = await orchB.GetDocumentStateAsync<DvvTestState>("alpha-1", CancellationToken.None);
            var b2 = await orchB.GetDocumentStateAsync<DvvTestState>("alpha-2", CancellationToken.None);
            return b1.Data.DataMap.ContainsKey("K1") && b2.Data.DataMap.ContainsKey("K2");
        }, TimeSpan.FromSeconds(5));

        // Act - Delete alpha-1 on Node A while alpha-2 remains active in "shard-alpha"
        await orchA.DeleteDocumentAsync("alpha-1", CancellationToken.None);

        // Mutate the remaining document alpha-2 on Node A
        await orchA.ApplyIntentAsync<DvvTestState>("alpha-2", new MapSetIntent("K2_Next", "V2_Next"), "DataMap", CancellationToken.None);

        // Verify "shard-alpha" DVV was NOT wiped out when alpha-1 was deleted
        var snapAfterDeleteA = await dvvManagerA.GetFullSnapshotAsync(CancellationToken.None);
        snapAfterDeleteA.ShouldContainKey("shard-alpha");
        snapAfterDeleteA["shard-alpha"].Versions["ReplicaA"].ShouldBe(3);

        // Sync deletion and new mutation to Node B
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            var deletedOnB = orchB.TryGetLocalDocument<DvvTestState>("alpha-1");
            var b2 = await orchB.GetDocumentStateAsync<DvvTestState>("alpha-2", CancellationToken.None);
            return deletedOnB == null && b2.Data.DataMap.ContainsKey("K2_Next");
        }, TimeSpan.FromSeconds(5));

        var snapAfterDeleteB = await dvvManagerB.GetFullSnapshotAsync(CancellationToken.None);
        snapAfterDeleteB.ShouldContainKey("shard-alpha");
        snapAfterDeleteB["shard-alpha"].Versions["ReplicaA"].ShouldBe(3);

        // Assert - No false-positive snapshots and zero oscillations on subsequent DVV exchanges
        recordedMessages.ShouldNotContain(m => m.MessageType == "CrdtSnapshot");
        recordedMessages.Clear();

        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(10);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task TwoReplicas_LateJoinerEmptyNode_ShouldDiscoverRegistryFirst_ThenConvergeDataShards_WithoutOscillations()
    {
        // Arrange - Node A initializes, creates documents, mutates them, and trims one shard before Node B even knows the documents exist
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false, usePrefixShardProvider: true);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false, usePrefixShardProvider: true);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var storageA = scopeA.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        // Only Node A creates the documents initially
        await orchA.CreateDocumentAsync("alpha-late", "dvv-doc", CancellationToken.None);
        await orchA.CreateDocumentAsync("beta-late", "dvv-doc", CancellationToken.None);
        // This is here for sync wait
        await orchA.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);

        await orchA.ApplyIntentAsync<DvvTestState>("alpha-late", new MapSetIntent("LateA", "ValA"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("beta-late", new MapSetIntent("LateB", "ValB"), "DataMap", CancellationToken.None);

        // Trim shard-alpha on Node A so late joiner must recover alpha-late via snapshot and beta-late via journal patch
        await storageA.TrimAsync("shard-alpha", new Dictionary<string, long> { { "ReplicaA", 10 } }, CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Act - Bidirectional DVV exchange allows Node B to learn registry first, instantiate documents, and pull data on subsequent sync
        for (int round = 0; round < 3; round++)
        {
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            // This is here for sync wait
            await orchB.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
            await network.DrainAsync();
        }

        await WaitForConvergenceAsync(async () =>
        {
            var localAlphaB = orchB.TryGetLocalDocument<DvvTestState>("alpha-late");
            var localBetaB = orchB.TryGetLocalDocument<DvvTestState>("beta-late");
            if (localAlphaB == null || localBetaB == null)
            {
                return false;
            }

            var docAlphaB = await localAlphaB.GetDocumentAsync(CancellationToken.None);
            var docBetaB = await localBetaB.GetDocumentAsync(CancellationToken.None);
            return docAlphaB.Data.DataMap.ContainsKey("LateA") && docBetaB.Data.DataMap.ContainsKey("LateB");
        }, TimeSpan.FromSeconds(5));

        // Clear recorded messages and verify steady-state DVV exchanges produce zero oscillations
        recordedMessages.Clear();

        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(10);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task ThreeReplicas_PeerEvictionAndAmnesiaReboot_ShouldConvergeUnderNewIdentity_WithoutOscillations()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);
        var nodeC = await BuildNodeAsync("ReplicaC", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var evictionA = scopeA.ServiceProvider.GetRequiredService<ICrdtEvictionService>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var evictionB = scopeB.ServiceProvider.GetRequiredService<ICrdtEvictionService>();
        await orchB.InitializeAsync(CancellationToken.None);

        var scopeC = nodeC.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeC.ReplicaId);
        var orchC = scopeC.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var contextC = scopeC.ServiceProvider.GetRequiredService<ReplicaContext>();
        await orchC.InitializeAsync(CancellationToken.None);

        foreach (var orch in new[] { orchA, orchB, orchC })
        {
            await orch.CreateDocumentAsync("doc-evict-dvv", "dvv-doc", CancellationToken.None);
        }

        await orchA.ApplyIntentAsync<DvvTestState>("doc-evict-dvv", new MapSetIntent("KA", "VA"), "DataMap", CancellationToken.None);
        await orchB.ApplyIntentAsync<DvvTestState>("doc-evict-dvv", new MapSetIntent("KB", "VB"), "DataMap", CancellationToken.None);
        await orchC.ApplyIntentAsync<DvvTestState>("doc-evict-dvv", new MapSetIntent("KC_Old", "VC_Old"), "DataMap", CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB, nodeC);

        // Initial convergence across A, B, C
        for (int round = 0; round < 2; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchA.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        // Act - Node A and Node B tombstone and evict ReplicaC
        scopeA.ClusterTracker.TombstoneReplica("ReplicaC");
        scopeB.ClusterTracker.TombstoneReplica("ReplicaC");
        await evictionA.EvictPeersAsync(["ReplicaC"], CancellationToken.None);
        await evictionB.EvictPeersAsync(["ReplicaC"], CancellationToken.None);

        // Node C (unaware it was evicted) sends a DVV sync to Node A -> Node A broadcasts CrdtEviction -> Node C reboots its identity
        await orchC.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        await WaitForConvergenceAsync(
            () => Task.FromResult(!string.Equals(contextC.ReplicaId, "ReplicaC", StringComparison.Ordinal)),
            TimeSpan.FromSeconds(5));

        var newReplicaIdC = contextC.ReplicaId;
        newReplicaIdC.ShouldStartWith("ReplicaC_");

        // Re-bootstrapped Node C applies a new operation under its new identity and syncs with the cluster
        await orchC.ApplyIntentAsync<DvvTestState>("doc-evict-dvv", new MapSetIntent("KC_New", "VC_New"), "DataMap", CancellationToken.None);

        for (int round = 0; round < 3; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchA.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var dvvManagerA = scopeA.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var dvvManagerC = scopeC.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

        await WaitForConvergenceAsync(async () =>
        {
            foreach (var orch in new[] { orchA, orchB, orchC })
            {
                var doc = await orch.GetDocumentStateAsync<DvvTestState>("doc-evict-dvv", CancellationToken.None);
                if (!doc.Data.DataMap.ContainsKey("KA") ||
                    !doc.Data.DataMap.ContainsKey("KB") ||
                    !doc.Data.DataMap.ContainsKey("KC_New"))
                {
                    return false;
                }
            }

            foreach (var vvm in new[] { dvvManagerA, dvvManagerB, dvvManagerC })
            {
                var snap = await vvm.GetFullSnapshotAsync(CancellationToken.None);
                if (!snap.TryGetValue(Constants.SystemRegistryDocumentId, out var regDvv) ||
                    !regDvv.Versions.TryGetValue("ReplicaA", out var verA) || verA < 1 ||
                    !regDvv.Versions.TryGetValue("ReplicaB", out var verB) || verB < 1)
                {
                    return false;
                }
            }

            return true;
        }, TimeSpan.FromSeconds(5));

        await network.DrainAsync();

        // Assert - Clear recorded messages and verify 4 full-mesh DVV exchange rounds produce zero oscillations
        recordedMessages.Clear();

        for (int round = 0; round < 4; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchA.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeC.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await orchC.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(24);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task TwoReplicas_DuplicateAndStalePatchDelivery_ShouldBeIdempotent_AndNeverRegressDvvOrOscillate()
    {
        // Arrange
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var storageA = scopeA.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchB.InitializeAsync(CancellationToken.None);

        await orchA.CreateDocumentAsync("doc-dup", "dvv-doc", CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-dup", "dvv-doc", CancellationToken.None);

        await orchA.ApplyIntentAsync<DvvTestState>("doc-dup", new MapSetIntent("Key1", "FirstValue"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-dup", new MapSetIntent("Key1", "SecondWinningValue"), "DataMap", CancellationToken.None);

        var opsA = (await storageA.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync())
            .Where(o => o.DocumentId == "doc-dup")
            .OrderBy(o => o.Operation.ShardClock)
            .Select(o => o.Operation)
            .ToArray();

        opsA.Length.ShouldBe(2);

        var docB = orchB.TryGetLocalDocument<DvvTestState>("doc-dup")!;

        // Act - Apply full patch, then re-apply the stale first op and duplicate full patch multiple times
        await docB.ApplyRemotePatchAsync(new CrdtPatch(opsA), CancellationToken.None);
        await docB.ApplyRemotePatchAsync(new CrdtPatch([opsA[0]]), CancellationToken.None);
        await docB.ApplyRemotePatchAsync(new CrdtPatch(opsA), CancellationToken.None);

        // Assert - State on B retains the winning value and DVV remains at clock 2 with zero dots
        var stateB = await orchB.GetDocumentStateAsync<DvvTestState>("doc-dup", CancellationToken.None);
        stateB.Data.DataMap["Key1"].ShouldBe("SecondWinningValue");

        var dvvB = dvvManagerB.GetShardSnapshot("default")["default"];
        dvvB.Versions["ReplicaA"].ShouldBe(2);
        (dvvB.Dots.TryGetValue("ReplicaA", out var dots) ? dots.Count : 0).ShouldBe(0);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Sync registry first
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();

        recordedMessages.Clear();

        for (int round = 0; round < 4; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(8);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task TwoReplicas_AmnesiaRestartWithTrimmedRemoteJournal_ShouldRestoreOwnDvvFromSnapshot_AndNeverOscillateSnapshots()
    {
        // Arrange - Node A and Node B exchange operations so Node B records ReplicaA's version in its DVV,
        // then Node B trims its journal and Node A suffers amnesia (wipes local state and restarts with same ReplicaA ID).
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerA = scopeA.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var storageA = scopeA.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerB = scopeB.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var storageB = scopeB.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
        await orchB.InitializeAsync(CancellationToken.None);

        await orchA.CreateDocumentAsync("doc-amnesia-snap", "dvv-doc", CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-amnesia-snap", "dvv-doc", CancellationToken.None);

        // Node A generates 3 mutations (ReplicaA clock = 3) and Node B generates 2 mutations (ReplicaB clock = 2)
        await orchA.ApplyIntentAsync<DvvTestState>("doc-amnesia-snap", new MapSetIntent("KA1", "VA1"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-amnesia-snap", new MapSetIntent("KA2", "VA2"), "DataMap", CancellationToken.None);
        await orchA.ApplyIntentAsync<DvvTestState>("doc-amnesia-snap", new MapSetIntent("KA3", "VA3"), "DataMap", CancellationToken.None);

        await orchB.ApplyIntentAsync<DvvTestState>("doc-amnesia-snap", new MapSetIntent("KB1", "VB1"), "DataMap", CancellationToken.None);
        await orchB.ApplyIntentAsync<DvvTestState>("doc-amnesia-snap", new MapSetIntent("KB2", "VB2"), "DataMap", CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Converge both nodes initially so Node B's DVV has { ReplicaA: 3, ReplicaB: 2 }
        for (int round = 0; round < 2; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        await WaitForConvergenceAsync(async () =>
        {
            var docB = await orchB.GetDocumentStateAsync<DvvTestState>("doc-amnesia-snap", CancellationToken.None);
            return docB.Data.DataMap.Count == 5;
        }, TimeSpan.FromSeconds(5));

        var preCrashSnapB = await dvvManagerB.GetFullSnapshotAsync(CancellationToken.None);
        preCrashSnapB["default"].Versions["ReplicaA"].ShouldBe(3);
        preCrashSnapB["default"].Versions["ReplicaB"].ShouldBe(2);

        // Trim Node B's journal so any missing operations for "default" require a full CrdtSnapshot
        await storageB.TrimAsync("default", new Dictionary<string, long> { { "ReplicaA", 10 }, { "ReplicaB", 10 } }, CancellationToken.None);

        // Simulate Node A restarting with amnesia (its local DVV for "default" resets to empty/0 while keeping ReplicaA identity)
        var docA = orchA.TryGetLocalDocument<DvvTestState>("doc-amnesia-snap")!;
        await docA.ResetLocalStateAsync("ReplicaA", CancellationToken.None);
        dvvManagerA.RemoveShard("default");
        dvvManagerA.EnsureShardRegistered("default");
        await storageA.TrimAsync("default", new Dictionary<string, long> { { "ReplicaA", 10 }, { "ReplicaB", 10 } }, CancellationToken.None);

        dvvManagerA.GetShardSnapshot("default")["default"].Versions.ContainsKey("ReplicaA").ShouldBeFalse();

        // Act - Node A dispatches its empty DVV to Node B -> Node B sends CrdtSnapshot -> Node A merges snapshot and restores its own ReplicaA: 3 clock
        recordedMessages.Clear();
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await network.DrainAsync();
        await orchB.FlushAsync(CancellationToken.None);
        await network.DrainAsync();
        await orchA.FlushAsync(CancellationToken.None);

        await WaitForConvergenceAsync(async () =>
        {
            var stateA = await orchA.GetDocumentStateAsync<DvvTestState>("doc-amnesia-snap", CancellationToken.None);
            return stateA.Data.DataMap.Count == 5;
        }, TimeSpan.FromSeconds(15));

        // Verify Node A restored its own ReplicaA version (3) as well as ReplicaB (2) in its DVV
        var recoveredSnapA = await dvvManagerA.GetFullSnapshotAsync(CancellationToken.None);
        recoveredSnapA["default"].Versions.ShouldContainKeyAndValue("ReplicaA", 3);
        recoveredSnapA["default"].Versions.ShouldContainKeyAndValue("ReplicaB", 2);

        // Ensure Node A recovered via exactly 1 receiver-driven snapshot pull with zero unsolicited CrdtSnapshot pushes
        recordedMessages.ShouldNotContain(m => m.MessageType == "CrdtSnapshot");
        recordedMessages.Count(m => m.MessageType == "CrdtSnapshotPullReq" && m.DocumentId == "default").ShouldBe(1);
        recordedMessages.Count(m => m.MessageType == "CrdtSnapshotPullRes" && m.DocumentId == "default").ShouldBe(1);

        // Clear recorded messages and run 5 subsequent bidirectional DVV exchange rounds
        recordedMessages.Clear();

        for (int round = 0; round < 5; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        // Assert - Zero additional CrdtSnapshot or CrdtPatch messages are sent because Node A knows its own DVV is at 3
        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(10);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task TwoReplicas_WhenRemotePeerHasHigherContiguousVersionForLocalReplicaOnLiveNode_SanitizesLocalReplicaEntryDuringSnapshotMerge()
    {
        // Arrange - Node A is live (NOT at version 0; it is at version 1 for ReplicaA).
        // A misconfigured or stale snapshot arrives claiming ReplicaA is at version 500 and ReplicaB is at version 2.
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManagerA = scopeA.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchA.InitializeAsync(CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        await orchA.CreateDocumentAsync("doc-sanitize", "dvv-doc", CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-sanitize", "dvv-doc", CancellationToken.None);

        // Node A has already generated 1 local operation (so ReplicaA is at 1, NOT 0/amnesia)
        await orchA.ApplyIntentAsync<DvvTestState>("doc-sanitize", new MapSetIntent("LocalK1", "LocalV1"), "DataMap", CancellationToken.None);
        await orchB.ApplyIntentAsync<DvvTestState>("doc-sanitize", new MapSetIntent("RemoteK1", "RemoteV1"), "DataMap", CancellationToken.None);
        await orchB.ApplyIntentAsync<DvvTestState>("doc-sanitize", new MapSetIntent("RemoteK2", "RemoteV2"), "DataMap", CancellationToken.None);

        var docB = orchB.TryGetLocalDocument<DvvTestState>("doc-sanitize")!;
        var snapB = await docB.GetSnapshotDataAsync(CancellationToken.None);

        // Inject a bogus inflated version (500) and dot (505) for "ReplicaA" into the incoming snapshot's GlobalState
        var forgedGlobalState = new ShardVersionVectorMap(snapB.GlobalState);
        forgedGlobalState["default"].Versions["ReplicaA"] = 500;
        forgedGlobalState["default"].Add("ReplicaA", 505);

        var docA = orchA.TryGetLocalDocument<DvvTestState>("doc-sanitize")!;

        // Act - Merge the snapshot onto live Node A (where localVersion for ReplicaA is 1 > 0)
        await docA.MergeSnapshotAsync(snapB.SnapshotData, forgedGlobalState, CancellationToken.None);

        // Assert - ReplicaB's version (2) was merged, but ReplicaA's own causal clock remained at 1 (not jumped to 500)
        var dvvAfterMerge = dvvManagerA.GetShardSnapshot("default")["default"];
        dvvAfterMerge.Versions["ReplicaA"].ShouldBe(1);
        dvvAfterMerge.Dots.ContainsKey("ReplicaA").ShouldBeFalse();
        dvvAfterMerge.Versions["ReplicaB"].ShouldBe(2);

        // Node A's next local mutation increments cleanly to clock 2
        await orchA.ApplyIntentAsync<DvvTestState>("doc-sanitize", new MapSetIntent("LocalK2", "LocalV2"), "DataMap", CancellationToken.None);
        dvvManagerA.GetShardSnapshot("default")["default"].Versions["ReplicaA"].ShouldBe(2);
    }

    [IntegrationFact]
    public async Task MultiServer_GossipItemCreation_FollowedByFullMeshSync_ShouldNotSendSnapshotsBackToCreatorOrBounce()
    {
        // Arrange - 5 servers with ActiveSync (gossip) enabled, simulating a cluster where Node A creates an item
        // and gossips it to all peers, followed by anti-entropy sync rounds across all servers.
        var clusterNodes = new TestNode[5];
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            clusterNodes[i] = await BuildNodeAsync($"Replica-{i + 1}", opt =>
            {
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 0;
            }, usePrefixShardProvider: true);
        }

        var orchestrators = new ICrdtDocumentOrchestrator[clusterNodes.Length];
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            var scope = clusterNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(clusterNodes[i].ReplicaId);
            orchestrators[i] = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            await orchestrators[i].InitializeAsync(CancellationToken.None);
        }

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, clusterNodes);

        // Act 1 - Server 1 creates a new document and adds an item, gossiping both to the other 4 servers
        var creatorNode = clusterNodes[0];
        var creatorOrch = orchestrators[0];

        await creatorOrch.CreateDocumentAsync("alpha-gossip-item", "dvv-doc", CancellationToken.None);
        await creatorOrch.ApplyIntentAsync<DvvTestState>(
            "alpha-gossip-item",
            new MapSetIntent("CreatedKey", "CreatedValue"),
            nameof(DvvTestState.DataMap),
            CancellationToken.None);

        await network.DrainAsync();

        // Ensure all 5 servers promoted the document and applied the gossiped item
        for (int i = 0; i < orchestrators.Length; i++)
        {
            await orchestrators[i].ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
        }
        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            for (int i = 0; i < orchestrators.Length; i++)
            {
                if (!orchestrators[i].Registry.ReadData().Documents.ContainsKey("dvv-doc:alpha-gossip-item"))
                {
                    return false;
                }

                var localDoc = orchestrators[i].TryGetLocalDocument<DvvTestState>("alpha-gossip-item");
                if (localDoc == null)
                {
                    return false;
                }

                var doc = await localDoc.GetDocumentAsync(CancellationToken.None);
                if (!doc.Data.DataMap.TryGetValue("CreatedKey", out var val) || val != "CreatedValue")
                {
                    return false;
                }
            }

            return true;
        }, TimeSpan.FromSeconds(5));

        await network.DrainAsync();
        recordedMessages.Clear();

        // Act 2 - All 5 servers exchange anti-entropy CrdtSync messages with each other across multiple rounds
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < clusterNodes.Length; i++)
            {
                for (int j = 0; j < clusterNodes.Length; j++)
                {
                    if (i == j)
                    {
                        continue;
                    }

                    await orchestrators[i].DispatchAntiEntropyStateAsync(clusterNodes[j].PeerId, CancellationToken.None);
                }
            }

            await network.DrainAsync();
        }

        // Assert - Because all peers already received the gossiped item and their DVVs / journals are aligned,
        // no peer should send a CrdtSnapshot or CrdtPatch back to the creator (or to any other peer).
        var messagesDuringSync = recordedMessages.ToList();
        messagesDuringSync.ShouldNotBeEmpty();

        var snapshotsSentToCreator = messagesDuringSync
            .Where(m => m.Target == creatorNode.PeerId && m.MessageType == "CrdtSnapshot")
            .ToList();
        snapshotsSentToCreator.ShouldBeEmpty("No peer should send a CrdtSnapshot back to the node that created and gossiped the item.");

        var anySnapshots = messagesDuringSync.Where(m => m.MessageType == "CrdtSnapshot").ToList();
        anySnapshots.ShouldBeEmpty("No CrdtSnapshot messages should be triggered after gossip convergence.");

        var anyPatches = messagesDuringSync.Where(m => m.MessageType == "CrdtPatch").ToList();
        anyPatches.ShouldBeEmpty("No CrdtPatch messages should bounce between servers after gossip convergence.");
    }

    [IntegrationFact]
    public async Task MultiServer_GossipDocumentCreationOutracingChildPatch_OrAggressivePeerTrim_ShouldNotCauseInfiniteSnapshotBouncing()
    {
        // Arrange - 5 servers with ActiveSync enabled AND aggressive journal trimming (JournalHardTrimThreshold = 1)
        // on peers so that receiving a gossiped operation immediately checkpoints and trims the peer's journal.
        // If a peer's DVV or journal evaluation falsely considers the creator (or another peer) behind,
        // it will send a CrdtSnapshot back and cause an infinite snapshot bounce storm across the 5 servers.
        var clusterNodes = new TestNode[5];
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            clusterNodes[i] = await BuildNodeAsync($"Replica-{i + 1}", opt =>
            {
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 0;
                opt.JournalHardTrimThreshold = 1;
                opt.JournalSoftTrimThreshold = 1;
            }, usePrefixShardProvider: true);
        }

        var orchestrators = new ICrdtDocumentOrchestrator[clusterNodes.Length];
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            var scope = clusterNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(clusterNodes[i].ReplicaId);
            orchestrators[i] = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            await orchestrators[i].InitializeAsync(CancellationToken.None);
        }

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, clusterNodes);

        // Pre-seed ClusterTracker on all nodes so GMVV calculation can trim journals as soon as DVVs advance
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            var scopeI = clusterNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(clusterNodes[i].ReplicaId);
            for (int j = 0; j < clusterNodes.Length; j++)
            {
                if (i == j)
                {
                    continue;
                }

                scopeI.ClusterTracker.UpdatePeerState(
                    clusterNodes[j].ReplicaId,
                    clusterNodes[j].PeerId.Value.ToString(),
                    new ShardVersionVectorMap());
            }
        }

        // Act 1 - Each of the 5 servers creates an item in the shared shard "shard-alpha" and gossips it
        await orchestrators[0].CreateDocumentAsync("alpha-shared", "dvv-doc", CancellationToken.None);
        await network.DrainAsync();

        for (int i = 0; i < clusterNodes.Length; i++)
        {
            await orchestrators[i].ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
            await orchestrators[i].ApplyIntentAsync<DvvTestState>(
                "alpha-shared",
                new MapSetIntent($"KeyFromReplica_{i + 1}", $"Val_{i + 1}"),
                nameof(DvvTestState.DataMap),
                CancellationToken.None);
        }

        await WaitForConvergenceAsync(async () =>
        {
            for (int i = 0; i < orchestrators.Length; i++)
            {
                var localDoc = orchestrators[i].TryGetLocalDocument<DvvTestState>("alpha-shared");
                if (localDoc == null)
                {
                    return false;
                }

                var doc = await localDoc.GetDocumentAsync(CancellationToken.None);
                if (doc.Data.DataMap.Count < clusterNodes.Length)
                {
                    return false;
                }
            }

            return true;
        }, TimeSpan.FromSeconds(5));

        await network.DrainAsync();

        // Allow one initial round of anti-entropy so all ClusterTrackers learn everyone's latest DVV and trim journals
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            for (int j = 0; j < clusterNodes.Length; j++)
            {
                if (i == j)
                {
                    continue;
                }

                await orchestrators[i].DispatchAntiEntropyStateAsync(clusterNodes[j].PeerId, CancellationToken.None);
            }
        }
        await network.DrainAsync();

        // Force journal trimming on all 5 servers to simulate trimmed journals in a long-running multi-server cluster
        var trimVector = new Dictionary<string, long>(StringComparer.Ordinal);
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            trimVector[clusterNodes[i].ReplicaId] = 100;
        }

        for (int i = 0; i < clusterNodes.Length; i++)
        {
            var scope = clusterNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(clusterNodes[i].ReplicaId);
            await scope.Storage.TrimAsync("shard-alpha", trimVector, CancellationToken.None);
            await scope.Storage.TrimAsync(Constants.SystemRegistryDocumentId, trimVector, CancellationToken.None);
        }

        // Now Server 1 creates one more item and gossips it while all journals have historical operations trimmed
        await orchestrators[0].ApplyIntentAsync<DvvTestState>(
            "alpha-shared",
            new MapSetIntent("PostTrimKey", "PostTrimVal"),
            nameof(DvvTestState.DataMap),
            CancellationToken.None);

        await WaitForConvergenceAsync(async () =>
        {
            for (int i = 0; i < orchestrators.Length; i++)
            {
                var localDoc = orchestrators[i].TryGetLocalDocument<DvvTestState>("alpha-shared");
                if (localDoc == null)
                {
                    return false;
                }

                var doc = await localDoc.GetDocumentAsync(CancellationToken.None);
                if (!doc.Data.DataMap.TryGetValue("PostTrimKey", out var val) || val != "PostTrimVal")
                {
                    return false;
                }
            }

            return true;
        }, TimeSpan.FromSeconds(5));

        await network.DrainAsync();
        recordedMessages.Clear();

        // Act 2 - Execute 4 full-mesh anti-entropy rounds across all 5 servers (4 * 20 = 80 CrdtSync exchanges)
        for (int round = 0; round < 4; round++)
        {
            for (int i = 0; i < clusterNodes.Length; i++)
            {
                for (int j = 0; j < clusterNodes.Length; j++)
                {
                    if (i == j)
                    {
                        continue;
                    }

                    await orchestrators[i].DispatchAntiEntropyStateAsync(clusterNodes[j].PeerId, CancellationToken.None);
                }
            }

            await network.DrainAsync();
        }

        // Assert - Zero CrdtSnapshot or CrdtPatch messages should bounce between the 5 servers
        var steadyStateMessages = recordedMessages.ToList();
        steadyStateMessages.Count.ShouldBe(80);
        steadyStateMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task MultiServer_ShardedDemotionAndPromotion_ShouldNotCauseEndlessSnapshotPingPongBetweenNodes()
    {
        // Arrange - 6 servers with EnableSharding = true and ReplicationFactor = 2.
        // Tests whether shard topology re-evaluations or demotion snapshot pushes cause nodes to endlessly
        // bounce CrdtSnapshot messages back and forth across the cluster.
        var peerIds = Enumerable.Range(0, 6).Select(_ => new PeerId(Guid.NewGuid())).ToArray();
        var clusterNodes = new TestNode[6];
        var orchestrators = new ICrdtDocumentOrchestrator[6];

        for (int i = 0; i < 6; i++)
        {
            var replicaId = $"Replica-{i + 1}";
            clusterNodes[i] = await BuildNodeAsync(replicaId, opt =>
            {
                opt.EnableSharding = true;
                opt.ShardReplicationFactor = 2;
                opt.VirtualNodesPerReplica = 32;
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 0;
            }, usePrefixShardProvider: true, explicitPeerId: peerIds[i]);

            var scope = clusterNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
            orchestrators[i] = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            await orchestrators[i].InitializeAsync(CancellationToken.None);
        }

        // Register all 6 peers as Active in each node's IPeerRegistry and ClusterTracker
        for (int i = 0; i < 6; i++)
        {
            var peerRegistry = clusterNodes[i].Sp.GetRequiredService<IPeerRegistry>();
            var scope = clusterNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(clusterNodes[i].ReplicaId);

            for (int j = 0; j < 6; j++)
            {
                if (i == j)
                {
                    continue;
                }

                var peerNode = new PeerNode(clusterNodes[j].PeerId, new P2p.Models.Transports.TcpPeerEndpoint("127.0.0.1", 8000 + j));
                await peerRegistry.AddOrUpdatePeerAsync("TestMesh", peerNode, PeerStatus.Active, CancellationToken.None);
                scope.ClusterTracker.UpdatePeerState(clusterNodes[j].ReplicaId, clusterNodes[j].PeerId.Value.ToString(), new ShardVersionVectorMap());
            }
        }

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, clusterNodes);

        // Act 1 - Node 1 creates a document and mutates it (Note: "shard-alpha" may or may not be owned by Node 1 on the 6-node ring)
        await orchestrators[0].CreateDocumentAsync("alpha-sharded-item", "dvv-doc", CancellationToken.None);
        await orchestrators[0].ApplyIntentAsync<DvvTestState>(
            "alpha-sharded-item",
            new MapSetIntent("Item1", "Value1"),
            nameof(DvvTestState.DataMap),
            CancellationToken.None);

        await network.DrainAsync();

        // Allow topology reevaluation and anti-entropy across all 6 nodes to settle initial shard placement
        for (int round = 0; round < 2; round++)
        {
            for (int i = 0; i < 6; i++)
            {
                await orchestrators[i].ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
                for (int j = 0; j < 6; j++)
                {
                    if (i != j)
                    {
                        await orchestrators[i].DispatchAntiEntropyStateAsync(clusterNodes[j].PeerId, CancellationToken.None);
                    }
                }
            }

            await network.DrainAsync();
        }

        recordedMessages.Clear();

        // Act 2 - Run 3 full-mesh anti-entropy and topology evaluation rounds across all 6 servers
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 6; i++)
            {
                await orchestrators[i].ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
                for (int j = 0; j < 6; j++)
                {
                    if (i != j)
                    {
                        await orchestrators[i].DispatchAntiEntropyStateAsync(clusterNodes[j].PeerId, CancellationToken.None);
                    }
                }
            }

            await network.DrainAsync();
        }

        // Assert - Once converged, zero CrdtSnapshot or CrdtPatch messages should bounce between the 6 servers
        var postSettleMessages = recordedMessages.ToList();
        postSettleMessages.ShouldNotBeEmpty();

        var bouncingSnapshots = postSettleMessages.Where(m => m.MessageType == "CrdtSnapshot").ToList();
        bouncingSnapshots.ShouldBeEmpty("Snapshots should not bounce between servers after initial shard placement settles.");

        var bouncingPatches = postSettleMessages.Where(m => m.MessageType == "CrdtPatch").ToList();
        bouncingPatches.ShouldBeEmpty("Patches should not bounce between servers after initial shard placement settles.");
    }

    [IntegrationFact]
    public async Task MultiServer_GossipItemCreation_WhenThirdPeerSendsStaleSyncToRecipientBeforeCreatorSyncs_ShouldNotSendSnapshotOrBounce()
    {
        // Arrange - 5 servers with ActiveSync (gossip) enabled.
        // Reproduces the exact multi-server race condition:
        // 1. Server 1 creates an item (Replica-1 clock = 1) and gossips CrdtPatch to Servers 2..5.
        // 2. Server 2 applies the gossiped patch (so Server 2's DVV has { Replica-1: 1 }).
        // 3. Before Server 1 or Server 3 has processed the latest state, Server 3 (or even Server 1 with a pre-mutation CrdtSync in flight)
        //    sends a CrdtSync to Server 2 where Replica-1 is missing or 0.
        // 4. Previously, because apply of remote gossip patches bypassed JournalingPatcherDecorator (so Server 2's journal didn't have Replica-1's op),
        //    Server 2's EvaluateJournalCompletionAsync saw 0 journal ops for Replica-1 (1..1), declared SnapshotRequired = true,
        //    and sent a full CrdtSnapshot! In a N-server cluster, every recipient sent snapshots to every other server and saved checkpoints endlessly.
        var clusterNodes = new TestNode[5];
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            clusterNodes[i] = await BuildNodeAsync($"Replica-{i + 1}", opt =>
            {
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 0;
            }, usePrefixShardProvider: true);
        }

        var orchestrators = new ICrdtDocumentOrchestrator[clusterNodes.Length];
        for (int i = 0; i < clusterNodes.Length; i++)
        {
            var scope = clusterNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(clusterNodes[i].ReplicaId);
            orchestrators[i] = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            await orchestrators[i].InitializeAsync(CancellationToken.None);
        }

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, clusterNodes);

        // Server 1 creates the document and gossips it
        var creatorOrch = orchestrators[0];
        await creatorOrch.CreateDocumentAsync("alpha-race-doc", "dvv-doc", CancellationToken.None);
        await network.DrainAsync();

        for (int i = 0; i < orchestrators.Length; i++)
        {
            await orchestrators[i].ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);
        }

        // Capture a "pre-item-creation" CrdtSync snapshot from Server 3 (where Replica-1 is still at 0 on shard-alpha)
        var staleSyncFromServer3 = new CrdtStateSyncMessage(
            clusterNodes[2].ReplicaId,
            new ShardVersionVectorMap
            {
                ["shard-alpha"] = new DottedVersionVector(),
                [Constants.SystemRegistryDocumentId] = (await clusterNodes[2].Sp.GetRequiredService<DistributedCrdtScopeManager>()
                    .GetOrCreateScope(clusterNodes[2].ReplicaId).ServiceProvider
                    .GetRequiredService<IShardVersionVectorManager>().GetFullSnapshotAsync(CancellationToken.None))[Constants.SystemRegistryDocumentId]
            });

        // Now Server 1 creates an item and gossips CrdtPatch to all servers
        await creatorOrch.ApplyIntentAsync<DvvTestState>(
            "alpha-race-doc",
            new MapSetIntent("GossipKey", "GossipVal"),
            nameof(DvvTestState.DataMap),
            CancellationToken.None);

        await network.DrainAsync();

        await WaitForConvergenceAsync(async () =>
        {
            for (int i = 0; i < orchestrators.Length; i++)
            {
                var doc = orchestrators[i].TryGetLocalDocument<DvvTestState>("alpha-race-doc");
                if (doc == null) return false;
                var state = await doc.GetDocumentAsync(CancellationToken.None);
                if (!state.Data.DataMap.ContainsKey("GossipKey")) return false;
            }
            return true;
        }, TimeSpan.FromSeconds(5));

        recordedMessages.Clear();

        // Act - Deliver the in-flight stale CrdtSync from Server 3 to Server 2 (a gossip recipient, NOT the creator!)
        var serializer = clusterNodes[1].Sp.GetRequiredService<ICrdtSerializer>();
        var syncWrapper = new CrdtMessageWrapper("Cluster", "CrdtSync", serializer.SerializeToBytes(staleSyncFromServer3), clusterNodes[2].ReplicaId);
        var handlerServer2 = clusterNodes[1].Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");

        await handlerServer2.HandlePayloadAsync("TestMesh", clusterNodes[2].PeerId, serializer.SerializeToBytes(syncWrapper), CancellationToken.None);
        await network.DrainAsync();

        // Assert - Server 2 has the gossiped operation in its local journal, so it NEVER falls back to sending a CrdtSnapshot!
        var messagesTriggered = recordedMessages.ToList();
        messagesTriggered.Where(m => m.MessageType == "CrdtSnapshot").ShouldBeEmpty(
            "A gossip recipient must journal applied remote patches so it never falls back to sending false CrdtSnapshots when a peer sends an older CrdtSync.");
    }

    [IntegrationFact]
    public async Task AllReplicas_ExplicitZeroVersionDvvEntries_ShouldNeverTriggerSnapshotsPatchesOrOscillate()
    {
        // Arrange - 3 nodes where all shard DVVs have explicit { ReplicaA: 0, ReplicaB: 0, ReplicaC: 0 } entries
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);
        var nodeC = await BuildNodeAsync("ReplicaC", opt => opt.ActiveSyncEnabled = false);

        var allNodes = new[] { nodeA, nodeB, nodeC };
        var orchestrators = new ICrdtDocumentOrchestrator[allNodes.Length];
        var dvvManagers = new IShardVersionVectorManager[allNodes.Length];

        for (int i = 0; i < allNodes.Length; i++)
        {
            var scope = allNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(allNodes[i].ReplicaId);
            orchestrators[i] = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            dvvManagers[i] = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
            await orchestrators[i].InitializeAsync(CancellationToken.None);

            // Create the same document on all nodes so "default" shard is active and non-empty in the registry
            await orchestrators[i].CreateDocumentAsync("doc-zero-dvv", "dvv-doc", CancellationToken.None);
        }

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, allNodes);

        // Converge initial registry creation across all 3 nodes first
        for (int round = 0; round < 5; round++)
        {
            for (int i = 0; i < allNodes.Length; i++)
            {
                for (int j = 0; j < allNodes.Length; j++)
                {
                    if (i != j)
                    {
                        await orchestrators[i].DispatchAntiEntropyStateAsync(allNodes[j].PeerId, CancellationToken.None);
                    }
                }
            }

            await network.DrainAsync();
        }

        // Explicitly seed { ReplicaA: 0, ReplicaB: 0, ReplicaC: 0 } into the "default" data shard on all 3 nodes
        var explicitZeroDvv = new DottedVersionVector(
            new Dictionary<string, long>(StringComparer.Ordinal)
            {
                ["ReplicaA"] = 0L,
                ["ReplicaB"] = 0L,
                ["ReplicaC"] = 0L
            },
            new Dictionary<string, ISet<long>>(StringComparer.Ordinal)
            {
                ["ReplicaA"] = new HashSet<long>(),
                ["ReplicaB"] = new HashSet<long>(),
                ["ReplicaC"] = new HashSet<long>()
            });

        var explicitZeroMap = new ShardVersionVectorMap
        {
            ["default"] = explicitZeroDvv
        };

        for (int i = 0; i < dvvManagers.Length; i++)
        {
            dvvManagers[i].RemoveShard("default");
            dvvManagers[i].EnsureShardRegistered("default");
            dvvManagers[i].MergeShardState("default", explicitZeroMap);
        }

        recordedMessages.Clear();

        // Act - Execute 5 full-mesh bidirectional DVV exchange rounds (5 * 6 = 30 CrdtSync messages)
        for (int round = 0; round < 5; round++)
        {
            for (int i = 0; i < allNodes.Length; i++)
            {
                for (int j = 0; j < allNodes.Length; j++)
                {
                    if (i != j)
                    {
                        await orchestrators[i].DispatchAntiEntropyStateAsync(allNodes[j].PeerId, CancellationToken.None);
                    }
                }
            }

            await network.DrainAsync();
        }

        // Assert - Zero CrdtSnapshot or CrdtPatch messages are triggered when all replicas are at 0
        var messages = recordedMessages.ToList();
        messages.Count.ShouldBe(30);
        messages.ShouldAllBe(m => m.MessageType == "CrdtSync");

        for (int i = 0; i < dvvManagers.Length; i++)
        {
            var snap = await dvvManagers[i].GetFullSnapshotAsync(CancellationToken.None);
            snap.ShouldContainKey("default");
            foreach (var v in snap["default"].Versions.Values)
            {
                v.ShouldBe(0L);
            }
        }
    }

    [IntegrationFact]
    public async Task AllReplicas_ExplicitZeroVersionDvvEntries_VsEmptyDvvAndTopologyAnnouncements_ShouldNotOscillate()
    {
        // Arrange - Tests mixed representations of zero causal history:
        // Node A has explicit { ReplicaA: 0, ReplicaB: 0, ReplicaC: 0 } in both its data shard and registry shard,
        // Node B has an empty DottedVersionVector() (no keys in Versions),
        // Node C sends both topology announcements (IsTopologyAnnouncementOnly: true) and full anti-entropy syncs with { ReplicaA: 0, ReplicaB: 0, ReplicaC: 0 }.
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);
        var nodeC = await BuildNodeAsync("ReplicaC", opt => opt.ActiveSyncEnabled = false);

        var allNodes = new[] { nodeA, nodeB, nodeC };
        var orchestrators = new ICrdtDocumentOrchestrator[allNodes.Length];
        var dvvManagers = new IShardVersionVectorManager[allNodes.Length];

        for (int i = 0; i < allNodes.Length; i++)
        {
            var scope = allNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(allNodes[i].ReplicaId);
            orchestrators[i] = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            dvvManagers[i] = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
            await orchestrators[i].InitializeAsync(CancellationToken.None);
            dvvManagers[i].EnsureShardRegistered("default");
        }

        // Seed Node A and Node C with explicit 0 versions for all replicas on both "default" and the registry shard,
        // while leaving Node B with empty version dictionaries.
        var explicitZeroDvv = new DottedVersionVector(
            new Dictionary<string, long>(StringComparer.Ordinal)
            {
                ["ReplicaA"] = 0L,
                ["ReplicaB"] = 0L,
                ["ReplicaC"] = 0L
            },
            new Dictionary<string, ISet<long>>(StringComparer.Ordinal));

        var explicitZeroFullMap = new ShardVersionVectorMap
        {
            ["default"] = explicitZeroDvv,
            [Constants.SystemRegistryDocumentId] = explicitZeroDvv
        };

        dvvManagers[0].MergeShardState("default", explicitZeroFullMap);
        dvvManagers[0].MergeShardState(Constants.SystemRegistryDocumentId, explicitZeroFullMap);

        dvvManagers[2].MergeShardState("default", explicitZeroFullMap);
        dvvManagers[2].MergeShardState(Constants.SystemRegistryDocumentId, explicitZeroFullMap);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, allNodes);

        // Act - Interleave topology announcements and full DVV anti-entropy exchanges across all 3 nodes for 5 rounds
        for (int round = 0; round < 5; round++)
        {
            for (int i = 0; i < allNodes.Length; i++)
            {
                for (int j = 0; j < allNodes.Length; j++)
                {
                    if (i != j)
                    {
                        await orchestrators[i].DispatchTopologyAnnouncementAsync(allNodes[j].PeerId, CancellationToken.None);
                        await orchestrators[i].DispatchAntiEntropyStateAsync(allNodes[j].PeerId, CancellationToken.None);
                    }
                }
            }

            await network.DrainAsync();
        }

        // Assert - Neither explicit { replica: 0 } nor empty DVV nor topology announcements trigger any snapshot or patch oscillation
        var messages = recordedMessages.ToList();
        messages.Count.ShouldBe(60);
        messages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task AllReplicas_ExplicitZeroDvvForUnmutatedReplicas_WhenOneReplicaAdvances_ConvergesAndNeverOscillatesForZeroReplicas()
    {
        // Arrange - 3 nodes where ReplicaA, ReplicaB, and ReplicaC are all explicitly initialized to 0 in the shard DVV.
        // Only ReplicaA performs a mutation (advancing ReplicaA to 1 while ReplicaB: 0 and ReplicaC: 0 remain in the DVV).
        // Even if journals are trimmed afterwards, the presence of ReplicaB: 0 and ReplicaC: 0 must never trick nodes into thinking
        // anyone is behind on ReplicaB or ReplicaC.
        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false);
        var nodeC = await BuildNodeAsync("ReplicaC", opt => opt.ActiveSyncEnabled = false);

        var allNodes = new[] { nodeA, nodeB, nodeC };
        var orchestrators = new ICrdtDocumentOrchestrator[allNodes.Length];
        var dvvManagers = new IShardVersionVectorManager[allNodes.Length];
        var storages = new IDistributedCrdtStorage[allNodes.Length];

        for (int i = 0; i < allNodes.Length; i++)
        {
            var scope = allNodes[i].Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(allNodes[i].ReplicaId);
            orchestrators[i] = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            dvvManagers[i] = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
            storages[i] = scope.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
            await orchestrators[i].InitializeAsync(CancellationToken.None);
            await orchestrators[i].CreateDocumentAsync("doc-partial-zero", "dvv-doc", CancellationToken.None);
        }

        var explicitZeroMap = new ShardVersionVectorMap
        {
            ["default"] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal)
                {
                    ["ReplicaA"] = 0L,
                    ["ReplicaB"] = 0L,
                    ["ReplicaC"] = 0L
                },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
        };

        for (int i = 0; i < dvvManagers.Length; i++)
        {
            dvvManagers[i].MergeShardState("default", explicitZeroMap);
        }

        // ReplicaA mutates the document so its DVV becomes { ReplicaA: 1, ReplicaB: 0, ReplicaC: 0 }
        await orchestrators[0].ApplyIntentAsync<DvvTestState>(
            "doc-partial-zero",
            new MapSetIntent("KeyA", "ValA"),
            nameof(DvvTestState.DataMap),
            CancellationToken.None);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, allNodes);

        // Converge all 3 nodes
        for (int round = 0; round < 2; round++)
        {
            for (int i = 0; i < allNodes.Length; i++)
            {
                for (int j = 0; j < allNodes.Length; j++)
                {
                    if (i != j)
                    {
                        await orchestrators[i].DispatchAntiEntropyStateAsync(allNodes[j].PeerId, CancellationToken.None);
                    }
                }
            }

            await network.DrainAsync();
        }

        await WaitForConvergenceAsync(async () =>
        {
            for (int i = 0; i < orchestrators.Length; i++)
            {
                var doc = await orchestrators[i].GetDocumentStateAsync<DvvTestState>("doc-partial-zero", CancellationToken.None);
                if (!doc.Data.DataMap.ContainsKey("KeyA"))
                {
                    return false;
                }
            }

            return true;
        }, TimeSpan.FromSeconds(10));

        // Trim journals on all nodes while re-merging explicit ReplicaB: 0 and ReplicaC: 0 into all DVVs
        for (int i = 0; i < allNodes.Length; i++)
        {
            await storages[i].TrimAsync("default", new Dictionary<string, long> { ["ReplicaA"] = 10, ["ReplicaB"] = 10, ["ReplicaC"] = 10 }, CancellationToken.None);
            dvvManagers[i].MergeShardState("default", explicitZeroMap);
        }

        recordedMessages.Clear();

        // Act - Execute 5 full-mesh anti-entropy rounds
        for (int round = 0; round < 5; round++)
        {
            for (int i = 0; i < allNodes.Length; i++)
            {
                for (int j = 0; j < allNodes.Length; j++)
                {
                    if (i != j)
                    {
                        await orchestrators[i].DispatchAntiEntropyStateAsync(allNodes[j].PeerId, CancellationToken.None);
                    }
                }
            }

            await network.DrainAsync();
        }

        // Assert - Zero CrdtSnapshot or CrdtPatch messages are sent
        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(30);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
    }

    [IntegrationFact]
    public async Task AllReplicas_IncomingSnapshotWithAllZeroDvvEntries_ShouldNotMarkDocumentDirtyOrTriggerStateChangedOrOscillate()
    {
        // Arrange - Tests that if a CrdtSnapshot message arrives whose document metadata VersionVector AND
        // incoming GlobalState shard DVV both contain only 0-version entries ({ ReplicaA: 0, ReplicaB: 0 }),
        // MergeSnapshotAsync treats it as a no-op (does not mark the document dirty, does not fire state observers,
        // and does not trigger any subsequent anti-entropy oscillation).
        var stateChangedNotifications = 0;
        var mockStateObserver = new Mock<IDocumentStateObserver<DvvTestState>>();
        mockStateObserver
            .Setup(o => o.OnStateChangedAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback(() => Interlocked.Increment(ref stateChangedNotifications))
            .Returns(Task.CompletedTask);

        var nodeA = await BuildNodeAsync("ReplicaA", opt => opt.ActiveSyncEnabled = false);
        var nodeB = await BuildNodeAsync("ReplicaB", opt => opt.ActiveSyncEnabled = false, configureExtra: services =>
        {
            services.AddSingleton(mockStateObserver.Object);
        });

        var scopeA = nodeA.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeA.ReplicaId);
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);
        await orchA.CreateDocumentAsync("doc-zero-snap", "dvv-doc", CancellationToken.None);

        var scopeB = nodeB.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(nodeB.ReplicaId);
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);
        await orchB.CreateDocumentAsync("doc-zero-snap", "dvv-doc", CancellationToken.None);

        var docA = orchA.TryGetLocalDocument<DvvTestState>("doc-zero-snap")!;
        var docB = orchB.TryGetLocalDocument<DvvTestState>("doc-zero-snap")!;

        // Checkpoint docB so its dirty flag is cleared and reset notification count
        await docB.CheckpointAsync(CancellationToken.None);
        Volatile.Write(ref stateChangedNotifications, 0);

        // Build a snapshot from docA where both document Metadata.VersionVector and GlobalState have explicit 0 entries
        var serializer = nodeA.Sp.GetRequiredService<ICrdtSerializer>();
        var rawSnapA = await docA.GetSnapshotDataAsync(CancellationToken.None);
        var snapDocA = serializer.DeserializeFromBytes<CrdtDocument<DvvTestState>>(rawSnapA.SnapshotData);
        snapDocA.Metadata!.VersionVector["ReplicaA"] = 0L;
        snapDocA.Metadata.VersionVector["ReplicaB"] = 0L;

        var zeroGlobalState = new ShardVersionVectorMap
        {
            ["default"] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal)
                {
                    ["ReplicaA"] = 0L,
                    ["ReplicaB"] = 0L
                },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
        };

        // Act - Merge the all-zero snapshot into docB (whose own document DVV is also all-zero)
        await docB.MergeSnapshotAsync(
            serializer.SerializeToBytes(snapDocA),
            zeroGlobalState,
            CancellationToken.None);

        // Assert - Because both local and incoming document & shard DVVs are all 0, HasIncomingSnapshotAdvance
        // returned false: state observer was NOT fired and subsequent DVV exchanges do not oscillate
        Volatile.Read(ref stateChangedNotifications).ShouldBe(0);

        var recordedMessages = new ConcurrentQueue<CapturedMessageDto>();
        using var network = WireMeshWithInspection(recordedMessages, nodeA, nodeB);

        // Sync registry once, then clear and verify steady-state exchanges
        await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
        await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
        await network.DrainAsync();
        recordedMessages.Clear();

        for (int round = 0; round < 3; round++)
        {
            await orchA.DispatchAntiEntropyStateAsync(nodeB.PeerId, CancellationToken.None);
            await orchB.DispatchAntiEntropyStateAsync(nodeA.PeerId, CancellationToken.None);
            await network.DrainAsync();
        }

        var steadyMessages = recordedMessages.ToList();
        steadyMessages.Count.ShouldBe(6);
        steadyMessages.ShouldAllBe(m => m.MessageType == "CrdtSync");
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

    private sealed class PrefixShardIdProvider : IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (document.Data is DvvTestState state)
            {
                return ResolveByDocumentId(state.Id);
            }

            return "default";
        }

        public string GetShardId<T>(IComparable documentId) where T : class
        {
            ArgumentNullException.ThrowIfNull(documentId);

            return ResolveByDocumentId(documentId.ToString() ?? string.Empty);
        }

        public string GetShardId(IComparable documentId, Type documentType)
        {
            ArgumentNullException.ThrowIfNull(documentId);
            ArgumentNullException.ThrowIfNull(documentType);

            return ResolveByDocumentId(documentId.ToString() ?? string.Empty);
        }

        private static string ResolveByDocumentId(string docId)
        {
            if (docId.StartsWith("alpha-", StringComparison.Ordinal))
            {
                return "shard-alpha";
            }

            if (docId.StartsWith("beta-", StringComparison.Ordinal))
            {
                return "shard-beta";
            }

            return "default";
        }
    }

    private readonly record struct CapturedMessageDto(PeerId Sender, PeerId Target, string DocumentId, string MessageType);

    private readonly record struct TestNode(
        ServiceProvider Sp,
        Mock<IDirectMessageSender> Sender,
        Mock<IP2pAlgorithm> Gossip,
        PeerId PeerId,
        string ReplicaId,
        IReadOnlyList<IHostedService> HostedServices);

    private async Task<TestNode> BuildNodeAsync(
        string replicaId,
        Action<DistributedCrdtOptions>? configureOptions = null,
        bool usePrefixShardProvider = false,
        PeerId? explicitPeerId = null,
        Action<IServiceCollection>? configureExtra = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        var senderMock = new Mock<IDirectMessageSender>();
        senderMock.SetReturnsDefault(Task.CompletedTask);
        var gossipMock = new Mock<IP2pAlgorithm>();
        gossipMock.SetReturnsDefault(Task.CompletedTask);
        var peerId = explicitPeerId ?? new PeerId(Guid.NewGuid());

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(opt =>
        {
            opt.ActiveSyncEnabled = false;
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

            configureOptions?.Invoke(opt);
        });
        services.AddDistributedCrdtReplica(replicaId);

        var crdtBuilder = services.AddCrdt()
                .AddCrdtAotContext(new DvvExchangeTestAotContext())
                .AddCrdtJsonTypeInfoResolver(DvvExchangeTestJsonContext.Default);

        if (usePrefixShardProvider)
        {
            crdtBuilder.AddCrdtShardIdProvider<PrefixShardIdProvider>();
        }

        services.AddDistributedDocumentType<DvvTestState>("dvv-doc");
        services.AddDistributedCrdtReplica(replicaId, "TestMesh");

        services.AddSingleton(senderMock.Object);
        services.AddSingleton(gossipMock.Object);

        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton<IP2pRpcCorrelator, P2pRpcCorrelator>();
        services.AddSingleton(new P2pMeshMetadata("TestMesh"));

        configureExtra?.Invoke(services);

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

    private sealed class NetworkSimulationTracker(IReadOnlyList<ICrdtDocumentOrchestrator> orchestrators) : IDisposable
    {
        private readonly ConcurrentBag<Task> inFlightTasks = new();
        private volatile bool isDisposed;

        public void Track(Func<Task> work)
        {
            if (isDisposed)
            {
                return;
            }

            var task = Task.Run(async () =>
            {
                if (isDisposed)
                {
                    return;
                }

                await work().ConfigureAwait(false);
            });

            inFlightTasks.Add(task);
        }

        public async Task DrainAsync()
        {
            for (int pass = 0; pass < 4; pass++)
            {
                while (inFlightTasks.TryTake(out var task))
                {
                    await task.ConfigureAwait(false);
                }

                for (int i = 0; i < orchestrators.Count; i++)
                {
                    if (orchestrators[i].InitializationStage == OrchestratorInitializationStage.Initialized)
                    {
                        await orchestrators[i].FlushAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                }

                if (inFlightTasks.IsEmpty)
                {
                    break;
                }
            }
        }

        public void Dispose()
        {
            isDisposed = true;
        }
    }

    private static NetworkSimulationTracker WireMeshWithInspection(ConcurrentQueue<CapturedMessageDto> recordedMessages, params TestNode[] meshNodes)
    {
        ArgumentNullException.ThrowIfNull(recordedMessages);
        ArgumentNullException.ThrowIfNull(meshNodes);

        var orchestrators = meshNodes
            .Select(n => n.Sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(n.ReplicaId).Orchestrator)
            .ToArray();
        var tracker = new NetworkSimulationTracker(orchestrators);
        var handlers = meshNodes.ToDictionary(
            n => n.PeerId,
            n => n.Sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh")
        );

        foreach (var node in meshNodes)
        {
            var serializer = node.Sp.GetRequiredService<ICrdtSerializer>();
            var others = meshNodes.Where(n => n.PeerId != node.PeerId).ToList();

            node.Sender.Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns((PeerId target, ReadOnlyMemory<byte> payload, CancellationToken ct) =>
                {
                    var payloadArray = payload.ToArray();
                    var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(payloadArray);
                    recordedMessages.Enqueue(new CapturedMessageDto(node.PeerId, target, wrapper.DocumentId, wrapper.MessageType));

                    tracker.Track(async () =>
                    {
                        if (handlers.TryGetValue(target, out var targetHandler))
                        {
                            await targetHandler.HandlePayloadAsync("TestMesh", node.PeerId, payloadArray, CancellationToken.None);
                        }
                    });
                    return Task.CompletedTask;
                });

            node.Gossip.Setup(g => g.BroadcastAsync(It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
                .Returns((ReadOnlyMemory<byte> payload, CancellationToken ct) =>
                {
                    var payloadArray = payload.ToArray();
                    var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(payloadArray);
                    foreach (var other in others)
                    {
                        recordedMessages.Enqueue(new CapturedMessageDto(node.PeerId, other.PeerId, wrapper.DocumentId, wrapper.MessageType));
                    }

                    tracker.Track(async () =>
                    {
                        var tasks = others.Select(other => handlers[other.PeerId].HandlePayloadAsync("TestMesh", node.PeerId, payloadArray, CancellationToken.None));
                        await Task.WhenAll(tasks);
                    });
                    return Task.CompletedTask;
                });
        }

        return tracker;
    }

    private static Task WaitForConvergenceAsync(Func<Task<bool>> condition, TimeSpan timeout) =>
        WaitUntilAsync(condition, timeout);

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

        (await condition()).ShouldBeTrue("Nodes failed to converge within the allotted timeout.");
    }
}