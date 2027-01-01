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
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Moq;
using Shouldly;
using Microsoft.Extensions.Hosting;

[CrdtAotType(typeof(ConcurrencyIntegrationTests.ConcurrencyTestState))]
public sealed partial class ConcurrencyTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(ConcurrencyIntegrationTests.ConcurrencyTestState))]
[JsonSerializable(typeof(CrdtDocument<ConcurrencyIntegrationTests.ConcurrencyTestState>))]
public sealed partial class ConcurrencyTestJsonContext : JsonSerializerContext
{
}

public sealed class ConcurrencyIntegrationTests : IAsyncDisposable
{
    private readonly IList<ServiceProvider> serviceProviders = new List<ServiceProvider>();
    private readonly IList<IHostedService> startedHostedServices = new List<IHostedService>();

    public sealed class ConcurrencyTestState : IEquatable<ConcurrencyTestState>
    {
        public string Id { get; set; } = "concurrent-doc";
        public string Data { get; set; } = string.Empty;

        public bool Equals(ConcurrencyTestState? other)
        {
            if (other is null) return false;
            if (ReferenceEquals(this, other)) return true;
            return Id == other.Id && Data == other.Data;
        }

        public override bool Equals(object? obj) => Equals(obj as ConcurrencyTestState);
        public override int GetHashCode() => HashCode.Combine(Id, Data);
    }

    [IntegrationFact]
    public async Task MemoryCrdtStorage_ConcurrentAppends_ShouldIsolateShards_WithoutMixing()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scope = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("Replica1");
        var storage = scope.ServiceProvider.GetRequiredService<MemoryCrdtStorage>();
        const int TaskCount = 100;
        const string ShardA = "shard-A";
        const string ShardB = "shard-B";

        // Act - Concurrently inject array mappings tracking bounds cleanly isolated by target shards
        var tasks = Enumerable.Range(0, TaskCount).Select(i => Task.Run(async () =>
        {
            var shardId = i % 2 == 0 ? ShardA : ShardB;
            var op = default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "Replica1", ShardClock = i, ShardId = shardId };
            await storage.AppendAsync("doc-id", new[] { op }, CancellationToken.None);
        })).ToArray();

        await Task.WhenAll(tasks);

        // Assert - Evaluates execution lists retaining completely isolated limits dynamically natively
        var allOps = await storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        allOps.Count.ShouldBe(TaskCount);

        var opsA = allOps.Where(o => o.Operation.ShardId == ShardA).ToList();
        var opsB = allOps.Where(o => o.Operation.ShardId == ShardB).ToList();

        opsA.Count.ShouldBe(TaskCount / 2);
        opsB.Count.ShouldBe(TaskCount / 2);

        opsA.Any(o => o.Operation.ShardId == ShardB).ShouldBeFalse();
        opsB.Any(o => o.Operation.ShardId == ShardA).ShouldBeFalse();
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_ProcessConcurrentCommands_WithoutDeadlockOrCorruption()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        const int DocumentCount = 100;

        // Act - Concurrent Document Creations
        var createTasks = Enumerable.Range(0, DocumentCount).Select(i => 
            Task.Run(async () =>
            {
                await orchestrator.CreateDocumentAsync($"doc-{i}", "concurrent-doc", CancellationToken.None);
            })
        ).ToArray();

        await Task.WhenAll(createTasks);

        // Assert - Validating thread-safe channel queueing captured all creations
        var activeDocuments = orchestrator.GetActiveDocuments();
        activeDocuments.Count.ShouldBe(DocumentCount + 1); // +1 accounts for the Registry document

        for (var i = 0; i < DocumentCount; i++)
        {
            var doc = orchestrator.TryGetLocalDocument<ConcurrencyTestState>($"doc-{i}");
            doc.ShouldNotBeNull();
        }

        // Act - Concurrent Deletions Interleaved with Syncs
        var mixedTasks = Enumerable.Range(0, DocumentCount).Select(i => 
            Task.Run(async () =>
            {
                // Deletions executed completely asynchronously
                await orchestrator.DeleteDocumentAsync($"doc-{i}", CancellationToken.None);
            })
        ).ToArray();

        await Task.WhenAll(mixedTasks);

        // Assert
        var remainingDocuments = orchestrator.GetActiveDocuments();
        
        // Only the core CrdtRegistryState document should remain
        remainingDocuments.Count.ShouldBe(1);
        remainingDocuments[0].DocumentId.ShouldBe("system-document-registry");
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_ConcurrentMessageDispatching_EvaluatesWithoutBlocking()
    {
        // Arrange
        var mockP2p = new Mock<IP2pAlgorithm>();
        var mockSender = new Mock<IDirectMessageSender>();

        var serviceProvider = BuildNode("Replica1", services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockP2p.Object));
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var clusterTracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        await orchestrator.InitializeAsync(CancellationToken.None);
        
        // Map an initial target document natively
        await orchestrator.CreateDocumentAsync("doc-msg-1", "concurrent-doc", CancellationToken.None);
        
        var targetDoc = orchestrator.TryGetLocalDocument<ConcurrencyTestState>("doc-msg-1");
        targetDoc.ShouldNotBeNull();

        var targetPeerId = new PeerId(Guid.NewGuid());
        const int TotalTasks = 600;

        // Register the target peer in the cluster tracker so DispatchAntiEntropyStateAsync actually routes targeted messages natively
        clusterTracker.UpdatePeerState("RemoteRep", targetPeerId.ToString(), new ShardVersionVectorMap());

        // Drain the orchestrator and document pipelines so the CreateDocumentAsync registry patch broadcast
        // and peer update topology re-evaluation have completely settled before resetting mock invocations.
        await orchestrator.FlushAsync(CancellationToken.None);
        await Task.Delay(50);
        mockP2p.Invocations.Clear();
        mockSender.Invocations.Clear();

        // Act - Flood orchestrator channel with distinct network bound intent messages
        var broadcastTasks = Enumerable.Range(0, TotalTasks).Select(i => Task.Run(async () =>
        {
            // Evenly distribute 3 distinct concurrent pipeline commands
            if (i % 3 == 0)
            {
                var dummyOp = default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "Replica1", JsonPath = "$.data" };
                await orchestrator.ApplyPatchAsync<ConcurrencyTestState>("doc-msg-1", new CrdtPatch(new[] { dummyOp }), CancellationToken.None);
            }
            else if (i % 3 == 1)
            {
                await orchestrator.ProvideSnapshotAsync("doc-msg-1", "RemoteRep", targetPeerId, CancellationToken.None);
            }
            else
            {
                await orchestrator.DispatchAntiEntropyStateAsync(CancellationToken.None);
            }
        })).ToArray();

        await Task.WhenAll(broadcastTasks);

        // CrdtPatchBroadcaster dispatches outbound patches on an asynchronous background channel;
        // wait briefly for the last enqueued items to be consumed by ProcessBroadcastChannelAsync.
        var expectedCount = TotalTasks / 3;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!cts.Token.IsCancellationRequested)
        {
            if (mockP2p.Invocations.Count >= expectedCount && mockSender.Invocations.Count >= expectedCount)
            {
                break;
            }
            await Task.Delay(25);
        }

        await orchestrator.FlushAsync(CancellationToken.None);
        var patchBroadcaster = scope.ServiceProvider.GetServices<Services.Observers.IDocumentPatchObserver>().FirstOrDefault();
        if (patchBroadcaster != null)
        {
            await patchBroadcaster.FlushAsync(CancellationToken.None);
        }

        // Assert - The single reader should process all network constraints without dropping or blocking
        // Note: CrdtPatchBroadcaster coalesces rapid concurrent patches for the same document in flight
        mockP2p.Verify(x => x.BroadcastAsync(It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Between(1, expectedCount, Moq.Range.Inclusive));
        
        // Direct sender is actively bounded by ProvideSnapshot and DispatchAntiEntropyState ensuring direct point-to-point payload pushes avoiding Thundering Herd
        mockSender.Verify(x => x.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Exactly(expectedCount));
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_CommandCancellation_SafelyDropsCancelledCommands()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        using var preCancelledTokenSource = new CancellationTokenSource();
        preCancelledTokenSource.Cancel();

        // Act - Pass a cancelled token enforcing Task exceptions mapping through the IValueTaskSource natively
        var exception = await Record.ExceptionAsync(() =>
            orchestrator.CreateDocumentAsync("cancel-doc", "concurrent-doc", preCancelledTokenSource.Token));

        // Assert - Specific invocation correctly throws
        exception.ShouldNotBeNull();
        exception.ShouldBeAssignableTo<OperationCanceledException>();

        // Act - Prove the overarching long-lived channel processor loop did NOT crash
        await orchestrator.CreateDocumentAsync("success-doc", "concurrent-doc", CancellationToken.None);

        // Assert - Subsequent command succeeds securely
        var successDoc = orchestrator.TryGetLocalDocument<ConcurrencyTestState>("success-doc");
        successDoc.ShouldNotBeNull();
        successDoc!.DocumentId.ShouldBe("success-doc");
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_HeavyMixedOperations_MaintainsStableChannelState()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        const int BatchSize = 150;
        var peerId = new PeerId(Guid.NewGuid());

        // Phase 1: Establish baseline generic array concurrently
        var setupTasks = Enumerable.Range(0, BatchSize).Select(i => 
            orchestrator.CreateDocumentAsync($"heavy-doc-{i}", "concurrent-doc", CancellationToken.None)
        ).ToArray();
        
        await Task.WhenAll(setupTasks);

        // Assert Phase 1 completeness
        orchestrator.GetActiveDocuments().Count.ShouldBe(BatchSize + 1);

        // Phase 2: High contention distinct operations hitting single multiplexer sequentially correctly gracefully
        var heavyTasks = new List<Task>();
        for (var i = 0; i < BatchSize; i++)
        {
            var currentIndex = i;
            heavyTasks.Add(Task.Run(async () =>
            {
                // Dispatch network payload
                await orchestrator.ProvideSnapshotAsync($"heavy-doc-{currentIndex}", "TargetReplica", peerId, CancellationToken.None);
                
                // Immediately delete the mapping
                await orchestrator.DeleteDocumentAsync($"heavy-doc-{currentIndex}", CancellationToken.None);
            }));
        }

        // Act
        await Task.WhenAll(heavyTasks);

        // Assert - Cleanly deleted documents securely despite aggressive parallel processing overlaps
        var finalDocs = orchestrator.GetActiveDocuments();
        finalDocs.Count.ShouldBe(1);
        finalDocs[0].DocumentId.ShouldBe("system-document-registry");
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_ConcurrentFireAndForgetAndAcknowledgedIntents_ShouldConvergeWithoutDroppingOperations()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");

        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        const int DocCount = 10;
        const int OpsPerDoc = 20;

        for (int d = 0; d < DocCount; d++)
        {
            await orchestrator.CreateDocumentAsync($"ff-doc-{d}", "concurrent-doc", CancellationToken.None);
        }

        // Act - Mix FireAndForget and Acknowledged intents concurrently across all documents sharing the "default" shard
        var tasks = new List<Task>();
        for (int d = 0; d < DocCount; d++)
        {
            var docId = $"ff-doc-{d}";
            for (int op = 0; op < OpsPerDoc; op++)
            {
                var currentOp = op;
                tasks.Add(Task.Run(async () =>
                {
                    var mode = currentOp % 2 == 0
                        ? Models.IntentDeliveryMode.FireAndForget
                        : Models.IntentDeliveryMode.Acknowledged;

                    var intent = new SetIntent($"Val_{currentOp}");
                    await orchestrator.ApplyIntentAsync<ConcurrencyTestState>(docId, intent, nameof(ConcurrencyTestState.Data), mode, CancellationToken.None);
                }));
            }
        }

        await Task.WhenAll(tasks);

        // Flush each document queue with a final Acknowledged intent so all preceding FireAndForget commands have drained
        for (int d = 0; d < DocCount; d++)
        {
            var finalIntent = new SetIntent($"Final_{d}");
            await orchestrator.ApplyIntentAsync<ConcurrencyTestState>(
                $"ff-doc-{d}",
                finalIntent,
                nameof(ConcurrencyTestState.Data),
                Models.IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        // Assert - Every single operation incremented the shard clock contiguously with zero gaps or lost dots
        var expectedTotalOps = (DocCount * OpsPerDoc) + DocCount;
        var shardSnapshot = await dvvManager.GetFullSnapshotAsync(CancellationToken.None);

        shardSnapshot.ShouldContainKey("default");
        shardSnapshot["default"].Versions["Replica1"].ShouldBe(expectedTotalOps);
        (shardSnapshot["default"].Dots.TryGetValue("Replica1", out var dots) ? dots.Count : 0).ShouldBe(0);
    }

    [IntegrationFact]
    public async Task DistributedCrdtDocument_SmallBoundedChannelCapacity_AppliesBackpressureWithoutDroppingOperationsOrDeadlocking()
    {
        // Arrange - Set a very small bounded channel capacity (4) to force BoundedChannelFullMode.Wait backpressure
        var serviceProvider = BuildNode("Replica1", services =>
        {
            services.Configure<Models.DistributedCrdtOptions>(opt =>
            {
                opt.ChannelCapacity = 4;
            });
        });

        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        await orchestrator.CreateDocumentAsync("bounded-doc", "concurrent-doc", CancellationToken.None);

        const int TotalWriters = 80;

        // Act - 80 concurrent writers flood a channel of capacity 4 with mixed intents, snapshots, and checkpoints
        var tasks = Enumerable.Range(0, TotalWriters).Select(i => Task.Run(async () =>
        {
            var mode = i % 3 == 0
                ? Models.IntentDeliveryMode.FireAndForget
                : Models.IntentDeliveryMode.Acknowledged;

            var intent = new SetIntent($"Backpressure_{i}");
            await orchestrator.ApplyIntentAsync<ConcurrencyTestState>("bounded-doc", intent, nameof(ConcurrencyTestState.Data), mode, CancellationToken.None);

            if (i % 10 == 0)
            {
                var doc = orchestrator.TryGetLocalDocument<ConcurrencyTestState>("bounded-doc")!;
                _ = await doc.GetSnapshotDataAsync(CancellationToken.None);
                await doc.CheckpointAsync(CancellationToken.None);
            }
        })).ToArray();

        await Task.WhenAll(tasks);

        // Drain any remaining FireAndForget commands with one final Acknowledged intent
        await orchestrator.ApplyIntentAsync<ConcurrencyTestState>(
            "bounded-doc",
            new SetIntent("FinalDrain"),
            nameof(ConcurrencyTestState.Data),
            Models.IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        // Assert - All 80 + 1 operations were processed without loss
        var dvv = await dvvManager.GetFullSnapshotAsync(CancellationToken.None);
        dvv["default"].Versions["Replica1"].ShouldBe(TotalWriters + 1);
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_ConcurrentLazyPromotionFromMultipleThreads_InstantiatesSingleDocumentAndAppliesAllIntents()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        // Verify document is not yet in activeDocuments or Registry
        orchestrator.TryGetLocalDocument<ConcurrencyTestState>("race-promote-doc").ShouldBeNull();

        const int ConcurrentCallers = 50;

        // Act - 50 concurrent threads simultaneously trigger lazy promotion and intent application on the same uncreated document
        var tasks = Enumerable.Range(0, ConcurrentCallers).Select(i => Task.Run(async () =>
        {
            var intent = new SetIntent($"RaceVal_{i}");
            return await orchestrator.ApplyIntentAsync<ConcurrencyTestState>(
                "race-promote-doc",
                intent,
                nameof(ConcurrencyTestState.Data),
                Models.IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        })).ToArray();

        var results = await Task.WhenAll(tasks);

        // Assert - Every caller succeeded, only 1 instance exists, and the shard clock advanced exactly 50 times
        results.ShouldAllBe(r => r);

        var activeDocs = orchestrator.GetActiveDocuments().Where(d => d.DocumentId == "race-promote-doc").ToList();
        activeDocs.Count.ShouldBe(1);

        var dvv = await dvvManager.GetFullSnapshotAsync(CancellationToken.None);
        dvv["default"].Versions["Replica1"].ShouldBe(ConcurrentCallers);
    }

    [IntegrationFact]
    public async Task DistributedCrdtDocument_AfterFlushAsync_DrainsPendingCommandsAndContinuesAcceptingSubsequentCommands()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var commandPipeline = scope.ServiceProvider.GetRequiredService<IDocumentCommandPipeline>();
        var patcher = scope.ServiceProvider.GetRequiredService<Ama.CRDT.Services.IAsyncCrdtPatcher>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        await orchestrator.CreateDocumentAsync("post-flush-doc", "concurrent-doc", CancellationToken.None);
        var doc = orchestrator.TryGetLocalDocument<ConcurrencyTestState>("post-flush-doc")!;

        // Act 1 - Enqueue a FireAndForget intent and flush the pipeline using the non-destructive FlushBarrier
        await doc.ApplyRemoteIntentAsync(
            new SetIntent("BeforeFlushFF"),
            nameof(ConcurrencyTestState.Data),
            patcher,
            Models.IntentDeliveryMode.FireAndForget,
            CancellationToken.None);

        await commandPipeline.FlushAsync(CancellationToken.None);

        var stateAfterFlush = await doc.GetDocumentAsync(CancellationToken.None);
        stateAfterFlush.Data.Data.ShouldBe("BeforeFlushFF");

        // Act 2 - Enqueue subsequent FireAndForget and Acknowledged intents after the flush barrier
        await doc.ApplyRemoteIntentAsync(
            new SetIntent("AfterFlushFF"),
            nameof(ConcurrencyTestState.Data),
            patcher,
            Models.IntentDeliveryMode.FireAndForget,
            CancellationToken.None);

        var ackApplied = await doc.ApplyRemoteIntentAsync(
            new SetIntent("AfterFlushAck"),
            nameof(ConcurrencyTestState.Data),
            patcher,
            Models.IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        // Assert - Pipeline remains open and processes subsequent commands
        ackApplied.ShouldBeTrue();
        var finalState = await doc.GetDocumentAsync(CancellationToken.None);
        finalState.Data.Data.ShouldBe("AfterFlushAck");
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_RapidFireAndForgetReevaluateTopologyCalls_CoalescesRedundantPendingSyncsAndAppliesFinalState()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        const int BurstCount = 50;

        // Act - Concurrently create documents via FireAndForget while flooding ReevaluateTopologyAsync(FireAndForget)
        var tasks = new List<Task>(BurstCount * 2);
        for (int i = 0; i < BurstCount; i++)
        {
            var docId = $"coalesce-doc-{i}";
            tasks.Add(Task.Run(async () =>
            {
                await orchestrator.CreateDocumentAsync(docId, "concurrent-doc", Models.IntentDeliveryMode.FireAndForget, CancellationToken.None);
                await orchestrator.ReevaluateTopologyAsync(Models.IntentDeliveryMode.FireAndForget, CancellationToken.None);
            }));
        }

        await Task.WhenAll(tasks);

        // Drain the document command pipeline (so all FireAndForget registry MapSetIntents have applied)
        // and then run a single Acknowledged topology reevaluation to settle any coalesced syncs.
        var commandPipeline = scope.ServiceProvider.GetRequiredService<IDocumentCommandPipeline>();
        await orchestrator.ApplyIntentAsync<Models.CrdtRegistryState>(
            orchestrator.Registry.DocumentId,
            new MapSetIntent(
                Models.CrdtRegistryEntry.GetRegistryKey("concurrent-doc", "coalesce-doc-final"),
                new Models.CrdtRegistryEntry("coalesce-doc-final", "concurrent-doc", false)),
            nameof(Models.CrdtRegistryState.Documents),
            Models.IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        // Assert - All 50 + 1 documents were promoted without deadlocking or losing registry entries
        for (int i = 0; i < BurstCount; i++)
        {
            orchestrator.TryGetLocalDocument<ConcurrencyTestState>($"coalesce-doc-{i}").ShouldNotBeNull();
        }
        orchestrator.TryGetLocalDocument<ConcurrencyTestState>("coalesce-doc-final").ShouldNotBeNull();
    }

    [IntegrationFact]
    public async Task CrdtDocumentOrchestrator_CreateDocumentAsyncBurstExceedingChannelCapacity_DoesNotDeadlockAndPromotesAllDocuments()
    {
        // Arrange - Set a small ChannelCapacity (16) and fire a concurrent burst (100 > 16) of CreateDocumentAsync
        // to exercise cross-channel saturation between DocumentCommandPipeline and CrdtDocumentOrchestrator.
        const int ChannelCapacity = 16;
        const int DocumentBurstCount = 100;

        var serviceProvider = BuildNode("Replica1", services =>
        {
            services.Configure<Models.DistributedCrdtOptions>(opt =>
            {
                opt.ChannelCapacity = ChannelCapacity;
            });
        });

        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));

        // Act - Enqueue all FireAndForget document creations in a single batch exceeding ChannelCapacity
        var createTasks = new List<Task>(DocumentBurstCount);
        for (int i = 1; i <= DocumentBurstCount; i++)
        {
            var docId = $"burst-doc-{i}";
            createTasks.Add(orchestrator.CreateDocumentAsync(
                docId,
                "concurrent-doc",
                Models.IntentDeliveryMode.FireAndForget,
                timeoutCts.Token));
        }

        await Task.WhenAll(createTasks).WaitAsync(timeoutCts.Token);
        await orchestrator.FlushAsync(timeoutCts.Token);

        // Assert - All documents were registered and promoted into active memory without deadlocking
        for (int i = 1; i <= DocumentBurstCount; i++)
        {
            var docId = $"burst-doc-{i}";
            var exists = await orchestrator.DocumentExistsAsync(docId, "concurrent-doc", timeoutCts.Token);
            exists.ShouldBeTrue();

            var localDoc = orchestrator.TryGetLocalDocument<ConcurrencyTestState>(docId);
            localDoc.ShouldNotBeNull();
        }

        // Total active documents = DocumentBurstCount + 1 (for system-document-registry)
        orchestrator.GetActiveDocuments().Count.ShouldBe(DocumentBurstCount + 1);
    }

    [IntegrationFact]
    public async Task DocumentCommandStripePool_ConcurrentMultiScopeDocumentMutations_RoutesDeterministicallyAndFlushesAcrossStripes()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1");
        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var stripePool = serviceProvider.GetRequiredService<IDocumentCommandStripePool>();

        stripePool.StripeCount.ShouldBeGreaterThanOrEqualTo(4);

        const int ScopeCount = 12;
        const int DocsPerScope = 6;
        const int OpsPerDoc = 15;

        var scopes = new IDistributedCrdtScope[ScopeCount];
        for (int s = 0; s < ScopeCount; s++)
        {
            scopes[s] = await scopeManager.GetOrCreateScopeAsync($"user-stripe-{s}", "Replica1", CancellationToken.None);
            var orchestrator = scopes[s].ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            for (int d = 0; d < DocsPerScope; d++)
            {
                await orchestrator.CreateDocumentAsync($"doc-{d}", "concurrent-doc", CancellationToken.None);
            }
        }

        // Act - Fire concurrent Acknowledged and FireAndForget mutations across all dynamic user scopes and documents
        var mutationTasks = new List<Task>(ScopeCount * DocsPerScope * OpsPerDoc);
        for (int s = 0; s < ScopeCount; s++)
        {
            var currentScope = scopes[s];
            var orchestrator = currentScope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

            for (int d = 0; d < DocsPerScope; d++)
            {
                var docId = $"doc-{d}";
                for (int op = 0; op < OpsPerDoc; op++)
                {
                    var currentOp = op;
                    mutationTasks.Add(Task.Run(async () =>
                    {
                        var mode = currentOp % 2 == 0
                            ? Models.IntentDeliveryMode.FireAndForget
                            : Models.IntentDeliveryMode.Acknowledged;

                        await orchestrator.ApplyIntentAsync<ConcurrencyTestState>(
                            docId,
                            new SetIntent($"ScopeVal_{currentOp}"),
                            nameof(ConcurrencyTestState.Data),
                            mode,
                            CancellationToken.None);
                    }));
                }
            }
        }

        await Task.WhenAll(mutationTasks);

        // Flush all scopes concurrently through the shared stripe pool
        await Task.WhenAll(scopes.Select(s =>
            s.ServiceProvider.GetRequiredService<IDocumentCommandPipeline>().FlushAsync(CancellationToken.None)));

        // Assert - Each scope's shard clock reflects every single operation across its documents with zero gaps
        var expectedOpsPerScope = DocsPerScope * OpsPerDoc;
        for (int s = 0; s < ScopeCount; s++)
        {
            var dvvManager = scopes[s].ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
            var snapshot = await dvvManager.GetFullSnapshotAsync(CancellationToken.None);

            snapshot.ShouldContainKey("default");
            snapshot["default"].Versions[scopes[s].ReplicaId].ShouldBe(expectedOpsPerScope);
            (snapshot["default"].Dots.TryGetValue(scopes[s].ReplicaId, out var dots) ? dots.Count : 0).ShouldBe(0);
        }
    }

    [IntegrationFact]
    public async Task DocumentCommandStripePool_PriorityPreemption_HighAndNormalCommandsPreemptBacklogOf5000LowPriorityCommands()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1", services =>
        {
            services.Configure<Models.DistributedCrdtOptions>(opt =>
            {
                opt.ChannelCapacity = 10_000;
            });
        });
        var stripePool = serviceProvider.GetRequiredService<IDocumentCommandStripePool>();

        var executionOrder = new List<(Models.CrdtCommandPriority Priority, int Index)>(5050);
        var executionLock = new object();
        var holdGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workerBlockedOnGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var target = new PriorityPreemptionProbeTarget(
            "Replica1",
            "preempt-shard-0",
            async cmd =>
            {
                if (cmd.Type == Models.DocumentCommandType.Initialize && cmd.OldReplicaId == "GATE_HOLD")
                {
                    workerBlockedOnGate.TrySetResult();
                    await holdGate.Task.ConfigureAwait(false);
                    return;
                }

                var index = int.TryParse(cmd.OldReplicaId, out var parsedIdx) ? parsedIdx : -1;
                lock (executionLock)
                {
                    executionOrder.Add((cmd.EffectivePriority, index));
                }
            });

        // 1. Hold the shard stripe worker inside an initial command so we can build a deterministic 5,000-command Low backlog
        var holdCmd = stripePool.RentCommand();
        holdCmd.Target = target;
        holdCmd.Type = Models.DocumentCommandType.Initialize;
        holdCmd.OldReplicaId = "GATE_HOLD";
        var holdTask = stripePool.EnqueueAndWaitAsync(holdCmd, CancellationToken.None).AsTask();

        await workerBlockedOnGate.Task;

        // 2. Enqueue 5,000 Low-priority commands (CompactMetadata / MergeSnapshot) onto the same shard stripe
        const int LowBacklogCount = 5000;
        const int NormalBurstCount = 25;
        const int HighBurstCount = 15;

        for (int i = 0; i < LowBacklogCount; i++)
        {
            var lowCmd = stripePool.RentCommand();
            lowCmd.Target = target;
            lowCmd.Type = i % 2 == 0 ? Models.DocumentCommandType.CompactMetadata : Models.DocumentCommandType.MergeSnapshot;
            lowCmd.OldReplicaId = i.ToString();
            lowCmd.IsFireAndForget = true;
            stripePool.TryEnqueueFireAndForget(lowCmd).ShouldBeTrue();
        }

        // 3. Enqueue 25 Normal-priority commands (live intents/patches) and 15 High-priority commands (topology/snapshots)
        for (int i = 0; i < NormalBurstCount; i++)
        {
            var normalCmd = stripePool.RentCommand();
            normalCmd.Target = target;
            normalCmd.Type = Models.DocumentCommandType.ApplyRemoteIntent;
            normalCmd.OldReplicaId = i.ToString();
            normalCmd.IsFireAndForget = true;
            stripePool.TryEnqueueFireAndForget(normalCmd).ShouldBeTrue();
        }

        for (int i = 0; i < HighBurstCount; i++)
        {
            var highCmd = stripePool.RentCommand();
            highCmd.Target = target;
            highCmd.Type = Models.DocumentCommandType.ReevaluateTopology;
            highCmd.OldReplicaId = i.ToString();
            highCmd.IsFireAndForget = true;
            stripePool.TryEnqueueFireAndForget(highCmd).ShouldBeTrue();
        }

        // Act - Release the stripe worker and flush the entire backlog
        holdGate.TrySetResult();
        await holdTask;
        stripePool.ReturnCommand(holdCmd);

        await stripePool.FlushScopeAsync("Replica1", CancellationToken.None);

        // Assert
        executionOrder.Count.ShouldBe(LowBacklogCount + NormalBurstCount + HighBurstCount);

        // 1. Every High-priority command must execute before ANY Normal or Low command
        for (int i = 0; i < HighBurstCount; i++)
        {
            executionOrder[i].Priority.ShouldBe(Models.CrdtCommandPriority.High);
            executionOrder[i].Index.ShouldBe(i);
        }

        // 2. With 15 High commands followed by 25 Normal commands (40 > 32 fairness quota),
        // the first 17 Normal commands execute immediately (reaching the 32 consecutive High/Normal quota),
        // then 1 Low command is serviced to prevent starvation, followed by the remaining 8 Normal commands,
        // and finally the remaining 4,999 Low commands in strict FIFO order.
        const int NormalBeforeQuota = 32 - HighBurstCount; // 17
        for (int i = 0; i < NormalBeforeQuota; i++)
        {
            executionOrder[HighBurstCount + i].Priority.ShouldBe(Models.CrdtCommandPriority.Normal);
            executionOrder[HighBurstCount + i].Index.ShouldBe(i);
        }

        executionOrder[32].Priority.ShouldBe(Models.CrdtCommandPriority.Low);
        executionOrder[32].Index.ShouldBe(0);

        for (int i = NormalBeforeQuota; i < NormalBurstCount; i++)
        {
            var pos = HighBurstCount + 1 + i;
            executionOrder[pos].Priority.ShouldBe(Models.CrdtCommandPriority.Normal);
            executionOrder[pos].Index.ShouldBe(i);
        }

        // 3. The remaining 4,999 Low-priority commands execute in FIFO order afterwards without starvation
        for (int i = 1; i < LowBacklogCount; i++)
        {
            executionOrder[HighBurstCount + NormalBurstCount + i].Priority.ShouldBe(Models.CrdtCommandPriority.Low);
            executionOrder[HighBurstCount + NormalBurstCount + i].Index.ShouldBe(i);
        }
    }

    [IntegrationFact]
    public async Task DocumentCommandStripePool_20000ConcurrentOperationsAcrossShardsAndDocuments_CompletesWithZeroDeadlocksOrRaceConditions()
    {
        // Arrange
        var serviceProvider = BuildNode("Replica1", services =>
        {
            services.AddSingleton<Ama.CRDT.Services.Providers.IShardIdProvider, MultiShardConcurrencyProvider>();
        });

        var scopeManager = serviceProvider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        const int ShardCount = 8;
        const int DocsPerShard = 5;
        const int TotalDocs = ShardCount * DocsPerShard; // 40 documents across 8 shards
        const int OpsPerDoc = 500; // 40 * 500 = 20,000 operations

        for (int d = 0; d < TotalDocs; d++)
        {
            await orchestrator.CreateDocumentAsync($"stress-doc-{d}", "concurrent-doc", CancellationToken.None);
        }

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        // Act - Dispatch 20,000 concurrent operations across 40 documents and 8 shards
        var workerTasks = Enumerable.Range(0, TotalDocs).Select(docIndex => Task.Run(async () =>
        {
            var docId = $"stress-doc-{docIndex}";
            for (int op = 0; op < OpsPerDoc; op++)
            {
                var deliveryMode = op % 4 == 0
                    ? Models.IntentDeliveryMode.Acknowledged
                    : Models.IntentDeliveryMode.FireAndForget;

                await orchestrator.ApplyIntentAsync<ConcurrencyTestState>(
                    docId,
                    new SetIntent($"v-{docIndex}-{op}"),
                    nameof(ConcurrencyTestState.Data),
                    deliveryMode,
                    cts.Token);
            }
        }, cts.Token)).ToArray();

        await Task.WhenAll(workerTasks).WaitAsync(cts.Token);
        await orchestrator.FlushAsync(cts.Token);

        // Assert - Each of the 8 shards processed exactly (DocsPerShard * OpsPerDoc) = 2,500 operations with contiguous DVV clocks and 0 gaps
        var dvvSnapshot = await dvvManager.GetFullSnapshotAsync(cts.Token);
        const long ExpectedOpsPerShard = DocsPerShard * OpsPerDoc;

        for (int s = 0; s < ShardCount; s++)
        {
            var shardId = $"stress-shard-{s}";
            dvvSnapshot.ShouldContainKey(shardId);
            dvvSnapshot[shardId].Versions["Replica1"].ShouldBe(ExpectedOpsPerShard);
            (dvvSnapshot[shardId].Dots.TryGetValue("Replica1", out var dots) ? dots.Count : 0).ShouldBe(0);
        }
    }

    public async ValueTask DisposeAsync()
    {
        for (var i = startedHostedServices.Count - 1; i >= 0; i--)
        {
            var hostedService = startedHostedServices[i];
            try
            {
                await hostedService.StopAsync(CancellationToken.None);
            }
            catch
            {
            }

            if (hostedService is IAsyncDisposable asyncDisposableService)
            {
                try
                {
                    await asyncDisposableService.DisposeAsync();
                }
                catch
                {
                }
            }
            else if (hostedService is IDisposable disposableService)
            {
                try
                {
                    disposableService.Dispose();
                }
                catch
                {
                }
            }
        }

        startedHostedServices.Clear();

        for (var i = serviceProviders.Count - 1; i >= 0; i--)
        {
            var provider = serviceProviders[i];
            try
            {
                await provider.DisposeAsync();
            }
            catch
            {
            }
        }

        serviceProviders.Clear();
    }

    private ServiceProvider BuildNode(string replicaId, Action<IServiceCollection>? configureExtra = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.CheckpointIntervalSeconds = 30;
            opt.AntiEntropyIntervalSeconds = 15;
            opt.ActiveSyncEnabled = true;
            opt.ActiveSyncDebounceMilliseconds = 0; // Disable debouncing for immediate observer broadcast tracking in tests
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddDistributedCrdtReplica(replicaId);

        services.AddCrdt()
                .AddCrdtAotContext(new ConcurrencyTestAotContext())
                .AddCrdtJsonTypeInfoResolver(ConcurrencyTestJsonContext.Default);

        services.AddDistributedDocumentType<ConcurrencyTestState>("concurrent-doc");
        services.AddDistributedCrdtReplica(replicaId, "TestMesh");

        services.AddSingleton(Mock.Of<IP2pAlgorithm>());
        services.AddSingleton(Mock.Of<IDirectMessageSender>());

        configureExtra?.Invoke(services);

        var provider = services.BuildServiceProvider();
        serviceProviders.Add(provider);
        return provider;
    }

    private sealed class PriorityPreemptionProbeTarget : IDocumentCommandTarget
    {
        private readonly Func<Models.PooledDocumentCommand, Task> handler;

        public PriorityPreemptionProbeTarget(
            string scopeReplicaId,
            string shardId,
            Func<Models.PooledDocumentCommand, Task> handler)
        {
            ScopeReplicaId = scopeReplicaId;
            ShardId = shardId;
            DocumentId = shardId;
            this.handler = handler;
        }

        public string ScopeReplicaId { get; }

        public string DocumentId { get; }

        public string ShardId { get; }

        public bool IsInitialized => true;

        public ValueTask WaitForInitializationGateAsync() => ValueTask.CompletedTask;

        public Task ExecuteCommandInternalAsync(Models.PooledDocumentCommand cmd) => handler(cmd);
    }

    private sealed class MultiShardConcurrencyProvider : Ama.CRDT.Services.Providers.IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (typeof(T) == typeof(Models.CrdtRegistryState) || document.Data is Models.CrdtRegistryState)
            {
                return Constants.SystemRegistryDocumentId;
            }

            if (document.Data is ConcurrencyTestState state && !string.IsNullOrEmpty(state.Id))
            {
                return ResolveShard(state.Id);
            }

            return "stress-shard-0";
        }

        public string GetShardId<T>(IComparable documentId) where T : class
        {
            if (typeof(T) == typeof(Models.CrdtRegistryState))
            {
                return Constants.SystemRegistryDocumentId;
            }

            return ResolveShard(documentId?.ToString() ?? string.Empty);
        }

        public string GetShardId(IComparable documentId, Type documentType)
        {
            if (documentType == typeof(Models.CrdtRegistryState) || documentType == typeof(Models.CrdtRegistryEntry))
            {
                return Constants.SystemRegistryDocumentId;
            }

            return ResolveShard(documentId?.ToString() ?? string.Empty);
        }

        private static string ResolveShard(string docId)
        {
            if (string.Equals(docId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            {
                return Constants.SystemRegistryDocumentId;
            }

            var dashIndex = docId.LastIndexOf('-');
            if (dashIndex >= 0 && int.TryParse(docId.AsSpan(dashIndex + 1), out var num))
            {
                return $"stress-shard-{num % 8}";
            }

            return "stress-shard-0";
        }
    }
}