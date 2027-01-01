namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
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
using Ama.CRDT.Services.Journaling;
using Ama.CRDT.Services.Serialization;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Moq;
using Shouldly;

[CrdtAotType(typeof(JournalingAndSnapshottingIntegrationTests.JournalTestState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class JournalTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(JournalingAndSnapshottingIntegrationTests.JournalTestState))]
[JsonSerializable(typeof(CrdtDocument<JournalingAndSnapshottingIntegrationTests.JournalTestState>))]
public sealed partial class JournalTestJsonContext : JsonSerializerContext
{
}

public sealed class JournalingAndSnapshottingIntegrationTests : IAsyncDisposable
{
    private readonly IList<ServiceProvider> serviceProviders = new List<ServiceProvider>();
    private readonly IList<IHostedService> startedHostedServices = new List<IHostedService>();

    public sealed class JournalTestState
    {
        public string Id { get; set; } = "journal-doc";
        public Dictionary<string, string> DataMap { get; set; } = new(StringComparer.Ordinal);
    }

    [IntegrationFact]
    public async Task MemoryCrdtStorage_ShouldAppendRetrieveAndTrim()
    {
        // Arrange
        var sp = BuildNode("ReplicaA");
        using var storage = ActivatorUtilities.CreateInstance<MemoryCrdtStorage>(sp);
        var op1Id = Guid.NewGuid();
        var op2Id = Guid.NewGuid();
        var op3Id = Guid.NewGuid();

        var ops = new List<CrdtOperation>
        {
            default(CrdtOperation) with { Id = op1Id, ReplicaId = "ReplicaA", ShardClock = 1, ShardId = "default" },
            default(CrdtOperation) with { Id = op2Id, ReplicaId = "ReplicaA", ShardClock = 2, ShardId = "default" },
            default(CrdtOperation) with { Id = op3Id, ReplicaId = "ReplicaB", ShardClock = 1, ShardId = "default" }
        };

        // Act - Append
        await storage.AppendAsync("journal-doc", ops, CancellationToken.None);

        // Assert
        var allOps = await storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        allOps.Count.ShouldBe(3);

        // Act - Trim based on Global Minimum Version Vector (GMVV) bounds
        var gmvv = new Dictionary<string, long>
        {
            { "ReplicaA", 1 }, // ReplicaA up to 1 is known by all, so op1 can be trimmed
            { "ReplicaB", 0 }  // ReplicaB 1 is not known by everyone, so op3 must be kept
        };
        await storage.TrimAsync("default", gmvv, CancellationToken.None);

        // Assert
        var postTrimOps = await storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        postTrimOps.Count.ShouldBe(2);
        postTrimOps.Any(o => o.Operation.Id == op1Id).ShouldBeFalse();
        postTrimOps.Any(o => o.Operation.Id == op2Id).ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task MemoryCrdtStorage_TrimAsync_ShouldOnlyTrimTargetShard_WithoutMixing()
    {
        // Arrange
        var sp = BuildNode("ReplicaA");
        using var storage = ActivatorUtilities.CreateInstance<MemoryCrdtStorage>(sp);
        var op1Id = Guid.NewGuid();
        var op2Id = Guid.NewGuid();

        var opsA = new List<CrdtOperation>
        {
            default(CrdtOperation) with { Id = op1Id, ReplicaId = "ReplicaA", ShardClock = 1, ShardId = "shard-A" }
        };

        var opsB = new List<CrdtOperation>
        {
            default(CrdtOperation) with { Id = op2Id, ReplicaId = "ReplicaA", ShardClock = 1, ShardId = "shard-B" }
        };

        await storage.AppendAsync("doc-A", opsA, CancellationToken.None);
        await storage.AppendAsync("doc-B", opsB, CancellationToken.None);

        var gmvv = new Dictionary<string, long> { { "ReplicaA", 1 } };

        // Act - Trim only shard-A resolving tracking dependencies securely
        await storage.TrimAsync("shard-A", gmvv, CancellationToken.None);

        // Assert
        var allOps = await storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        allOps.Count.ShouldBe(1);

        allOps.Any(o => o.Operation.Id == op1Id).ShouldBeFalse(); // Trimmed
        allOps.Any(o => o.Operation.Id == op2Id).ShouldBeTrue();  // Intact ensuring generic target bounds are safely mapped correctly
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_Executes_SavingBounds()
    {
        // Arrange
        var savedDocumentIds = new List<string>();
        var dvvSaveCount = 0;
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        mockStorage.Setup(s => s.SaveSerializedDocumentBatchAsync(It.IsAny<IReadOnlyList<SerializedDocumentCheckpointDto>>(), It.IsAny<CancellationToken>()))
            .Callback<IReadOnlyList<SerializedDocumentCheckpointDto>, CancellationToken>((items, _) =>
            {
                lock (savedDocumentIds)
                {
                    foreach (var item in items)
                    {
                        savedDocumentIds.Add(item.DocumentId);
                    }
                }
            })
            .Returns(Task.CompletedTask);
        mockStorage.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
            .Callback(() => Interlocked.Increment(ref dvvSaveCount))
            .Returns(Task.CompletedTask);

        var sp = BuildNode("Replica1", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.CheckpointIntervalSeconds = 1;
            });
            services.Replace(ServiceDescriptor.Singleton(mockStorage.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("journal-doc", "journal-doc", CancellationToken.None);

        var intent = new MapSetIntent("testKey", "DirtyData");
        await orchestrator.ApplyIntentAsync<JournalTestState>("journal-doc", intent, "DataMap", CancellationToken.None);

        var checkpointService = sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First();

        // Act
        await StartHostedServiceAsync(checkpointService);
        await WaitUntilAsync(
            () =>
            {
                if (Volatile.Read(ref dvvSaveCount) == 0)
                {
                    return false;
                }

                lock (savedDocumentIds)
                {
                    return savedDocumentIds.Any(id => id.Contains("journal-doc", StringComparison.Ordinal));
                }
            },
            TimeSpan.FromSeconds(5));
        await checkpointService.StopAsync(CancellationToken.None);

        // Assert
        mockStorage.Verify(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()), Times.AtLeastOnce);
        mockStorage.Verify(s => s.SaveSerializedDocumentBatchAsync(
            It.IsAny<IReadOnlyList<SerializedDocumentCheckpointDto>>(),
            It.IsAny<CancellationToken>()), Times.AtLeastOnce);
        lock (savedDocumentIds)
        {
            savedDocumentIds.Any(id => id.Contains("journal-doc", StringComparison.Ordinal)).ShouldBeTrue();
        }
    }

    [IntegrationFact]
    public async Task DistributedCrdtDocument_InitializeAndSnapshot_SendsDirectMessage()
    {
        // Arrange
        var mockSender = new Mock<IDirectMessageSender>();
        var sp = BuildNode("Replica1", services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockSender.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        
        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("journal-doc", "journal-doc", CancellationToken.None);

        var docManager = orchestrator.TryGetLocalDocument<JournalTestState>("journal-doc")!;

        // Act
        await docManager.InitializeAsync(CancellationToken.None);

        // Assert
        docManager.DocumentId.ShouldBe("journal-doc");

        // Act
        await orchestrator.ProvideSnapshotAsync("journal-doc", "RemoteReplica2", new PeerId(Guid.NewGuid()), CancellationToken.None);

        // Assert
        mockSender.Verify(p => p.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Once());
    }

    [IntegrationFact]
    public async Task CrdtGossipHandler_ProcessSnapshot_ShouldMerge_ResolvingGaps()
    {
        // Arrange
        var mockP2p = new Mock<IP2pAlgorithm>();
        var sp = BuildNode("Replica1", services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockP2p.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        
        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("journal-doc", "journal-doc", CancellationToken.None);

        var handler = sp.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");
        var serializer = sp.GetRequiredService<ICrdtSerializer>();
        
        var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
        var globalDvv = new DottedVersionVector();
        globalDvv.Versions["RemoteA"] = 10;
        
        var globalMap = new ShardVersionVectorMap { { "default", globalDvv } };
        
        var metadataManager = scope.ServiceProvider.GetRequiredService<ICrdtMetadataManager>();
        
        var snapshotState = new JournalTestState { Id = "journal-doc" };
        snapshotState.DataMap["Field"] = "SnapshotData";

        var metadata = metadataManager.Initialize(snapshotState);
        var snapshotDoc = new CrdtDocument<JournalTestState>(snapshotState, metadata);
        var snapshotBytes = serializer.SerializeToBytes(snapshotDoc);
        
        var snapshotMsg = new CrdtSnapshotMessage("RemoteA", snapshotBytes, globalMap);
        var payloadBytes = serializer.SerializeToBytes(snapshotMsg);
        var wrapper = new CrdtMessageWrapper("journal-doc", "CrdtSnapshot", payloadBytes, "RemoteA");
        var wrapperBytes = serializer.SerializeToBytes(wrapper);
        
        var gossipMsg = new GossipMessage("TestMesh", Guid.NewGuid(), new PeerId(Guid.NewGuid()), 10, wrapperBytes);

        // Act
        await handler.HandlePayloadAsync(gossipMsg.MeshId, gossipMsg.SenderId, gossipMsg.Payload, CancellationToken.None);

        // Assert
        var crdtDoc = await orchestrator.GetDocumentStateAsync<JournalTestState>("journal-doc", CancellationToken.None);
        crdtDoc.Data.DataMap.ShouldContainKeyAndValue("Field", "SnapshotData");
        context.ShardVersionVectors["default"].Versions["RemoteA"].ShouldBe(10);
    }

    [IntegrationFact]
    public async Task Orchestrator_CreateDocument_ShouldJournalRegistryOperations()
    {
        // Arrange
        var sp = BuildNode("ReplicaA");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var storage = scope.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        // Act
        await orchestrator.CreateDocumentAsync("brand-new-doc", "journal-doc", CancellationToken.None);
        
        // Assert
        var allOps = await storage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        var registryOps = allOps.Where(o => o.DocumentId == orchestrator.Registry.DocumentId).ToList();
        
        registryOps.ShouldNotBeEmpty();
        registryOps.Any(o => o.Operation.JsonPath.Contains("brand-new-doc") || 
                            (o.Operation.Value != null && o.Operation.Value.ToString()!.Contains("brand-new-doc")))
                   .ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task EvaluateJournalCompletion_ShouldReturnOperations_WhenJournalIsIntact()
    {
        // Arrange
        var sp = BuildNode("ReplicaA");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var syncService = scope.ServiceProvider.GetRequiredService<IVersionVectorSyncService>();
        var journalManager = scope.ServiceProvider.GetRequiredService<IJournalManager>();
        var replicaContext = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
        
        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("journal-doc", "journal-doc", CancellationToken.None);

        var intent = new MapSetIntent("testKey", "Updated");
        await orchestrator.ApplyIntentAsync<JournalTestState>("journal-doc", intent, "DataMap", CancellationToken.None);

        var remoteDvv = new DottedVersionVector();

        var targetVector = replicaContext.ShardVersionVectors.TryGetValue("default", out var t) ? t : new DottedVersionVector();

        // Act
        var requirement = syncService.CalculateRequirement("ReplicaB", remoteDvv, replicaContext.ReplicaId, targetVector, "journal-doc");
        var missingOpsStream = journalManager.GetMissingOperationsAsync("default", requirement, CancellationToken.None);
        var result = await syncService.EvaluateJournalCompletionAsync(missingOpsStream, requirement, CancellationToken.None);

        // Assert
        result.SnapshotRequired.ShouldBeFalse();
        result.Operations.Count.ShouldBeGreaterThan(0);
        result.Operations.Any(o => o.Operation.JsonPath.Contains("dataMap")).ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task EvaluateJournalCompletion_ShouldReturnSnapshotRequired_WhenJournalIsTrimmed()
    {
        // Arrange
        var sp = BuildNode("ReplicaA");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var storage = scope.ServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
        var syncService = scope.ServiceProvider.GetRequiredService<IVersionVectorSyncService>();
        var journalManager = scope.ServiceProvider.GetRequiredService<IJournalManager>();
        var replicaContext = scope.ServiceProvider.GetRequiredService<ReplicaContext>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("journal-doc", "journal-doc", CancellationToken.None);

        var intent = new MapSetIntent("testKey", "Updated");
        await orchestrator.ApplyIntentAsync<JournalTestState>("journal-doc", intent, "DataMap", CancellationToken.None);

        var gmvv = new Dictionary<string, long> { { "ReplicaA", 10 } }; 
        await storage.TrimAsync("default", gmvv, CancellationToken.None);

        var remoteDvv = new DottedVersionVector();
        
        var targetVector = replicaContext.ShardVersionVectors.TryGetValue("default", out var t) ? t : new DottedVersionVector();

        // Act
        var requirement = syncService.CalculateRequirement("ReplicaB", remoteDvv, replicaContext.ReplicaId, targetVector, "journal-doc");
        var missingOpsStream = journalManager.GetMissingOperationsAsync("default", requirement, CancellationToken.None);
        var result = await syncService.EvaluateJournalCompletionAsync(missingOpsStream, requirement, CancellationToken.None);

        // Assert
        result.SnapshotRequired.ShouldBeTrue();
        result.Operations.ShouldBeEmpty();
    }

    [IntegrationFact]
    public async Task MergeSnapshot_ShouldExecuteTrueStateMerge_UnioningData()
    {
        // Arrange
        var patchObserverMock = new Mock<IDocumentPatchObserver>();
        
        var sp = BuildNode("ReplicaA", services =>
        {
            services.AddSingleton(patchObserverMock.Object);
        });
        
        var serializer = sp.GetRequiredService<ICrdtSerializer>();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var metadataManager = scope.ServiceProvider.GetRequiredService<ICrdtMetadataManager>();
        var patcher = scope.ServiceProvider.GetRequiredService<IAsyncCrdtPatcher>();
        var applicator = scope.ServiceProvider.GetRequiredService<IAsyncCrdtApplicator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("journal-doc", "journal-doc", CancellationToken.None);

        var localIntent = new MapSetIntent("LocalKey", "LocalValue");
        await orchestrator.ApplyIntentAsync<JournalTestState>("journal-doc", localIntent, "DataMap", CancellationToken.None);

        var remoteState = new JournalTestState { Id = "journal-doc" };
        var remoteMetadata = metadataManager.Initialize(remoteState);
        var remoteDoc = new CrdtDocument<JournalTestState>(remoteState, remoteMetadata);
        
        var remoteIntent = new MapSetIntent("RemoteKey", "RemoteValue");
        var remoteOp = await patcher.GenerateOperationAsync(remoteDoc, x => x.DataMap, remoteIntent, CancellationToken.None);
        var remoteAppliedDoc = await applicator.ApplyPatchAsync(remoteDoc, new CrdtPatch(new[] { remoteOp }));
        
        var globalDvv = new DottedVersionVector();
        globalDvv.Versions["ReplicaB"] = 15;
        
        var globalMap = new ShardVersionVectorMap { { "default", globalDvv } };

        var snapshotBytes = serializer.SerializeToBytes(remoteAppliedDoc.Document);

        patchObserverMock.Invocations.Clear();

        var docA = orchestrator.TryGetLocalDocument<JournalTestState>("journal-doc")!;

        // Act
        await docA.MergeSnapshotAsync(snapshotBytes, globalMap, CancellationToken.None);
        await docA.FlushAsync(CancellationToken.None);
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert
        // In a true state CRDT merge, it shouldn't generate diff patches as it directly merges state in place natively
        patchObserverMock.Verify(x => x.OnPatchGeneratedAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CrdtPatch>(), It.IsAny<CancellationToken>()), Times.Never);

        // Both keys should exist as a true state merge unions divergent mapped states logically
        var crdtDocAAfter = await orchestrator.GetDocumentStateAsync<JournalTestState>("journal-doc", CancellationToken.None);
        crdtDocAAfter.Data.DataMap.ShouldContainKeyAndValue("LocalKey", "LocalValue");
        crdtDocAAfter.Data.DataMap.ShouldContainKeyAndValue("RemoteKey", "RemoteValue");

        var replicaContext = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
        replicaContext.ShardVersionVectors["default"].Versions["ReplicaB"].ShouldBe(15);
    }

    [IntegrationFact]
    public async Task CrdtInitializationService_ShouldReplayJournaledOperations_OnStartup()
    {
        // Arrange - Node 1
        var sp1 = BuildNode("Replica1", services =>
        {
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp1.GetRequiredService<MemoryCrdtStorage>();

        var scopeManager1 = sp1.GetRequiredService<DistributedCrdtScopeManager>();
        var scope1 = scopeManager1.GetOrCreateScope("Replica1");
        var orchestrator1 = scope1.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator1.InitializeAsync(CancellationToken.None);
        await orchestrator1.CreateDocumentAsync("test-replayed-doc", "journal-doc", CancellationToken.None);

        await orchestrator1.ApplyIntentAsync<JournalTestState>("test-replayed-doc", new MapSetIntent("key1", "ReplayedData1"), "DataMap", CancellationToken.None);
        await orchestrator1.ApplyIntentAsync<JournalTestState>("test-replayed-doc", new MapSetIntent("key2", "ReplayedData2"), "DataMap", CancellationToken.None);

        var journalOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        journalOps.Count.ShouldBeGreaterThan(2);

        // Act - Node 2
        var sp2 = BuildNode("Replica1", services =>
        {
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(sharedStorage));
        });

        var initService = sp2.GetServices<IHostedService>().OfType<CrdtInitializationService>().First();
        await StartHostedServiceAsync(initService);

        // Assert
        var scopeManager2 = sp2.GetRequiredService<DistributedCrdtScopeManager>();
        var scope2 = scopeManager2.GetOrCreateScope("Replica1");
        var orchestrator2 = scope2.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        var doc2 = orchestrator2.TryGetLocalDocument<JournalTestState>("test-replayed-doc");

        doc2.ShouldNotBeNull();
        doc2!.DocumentId.ShouldBe("test-replayed-doc");

        var crdtDoc2 = await orchestrator2.GetDocumentStateAsync<JournalTestState>("test-replayed-doc", CancellationToken.None);
        crdtDoc2.Data.DataMap.ShouldContainKeyAndValue("key1", "ReplayedData1");
        crdtDoc2.Data.DataMap.ShouldContainKeyAndValue("key2", "ReplayedData2");
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_ShouldAggressivelyTrimJournal_WhenThresholdIsExceeded()
    {
        // Arrange
        var sp = BuildNode("Replica1", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.CheckpointIntervalSeconds = 1;
                opt.MaintenanceIntervalSeconds = 1;
                // Keep soft threshold disabled during initial setup so StorageJournalForwarder does not reactively trim during the loop
                opt.JournalSoftTrimThreshold = 0;
            });
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("trim-test-doc", "journal-doc", CancellationToken.None);

        for (int i = 0; i < 10; i++)
        {
            var intent = new MapSetIntent($"key{i}", $"value{i}");
            await orchestrator.ApplyIntentAsync<JournalTestState>("trim-test-doc", intent, "DataMap", CancellationToken.None);
        }

        var initialJournalOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        initialJournalOps.Count.ShouldBeGreaterThan(10);

        // Enable the soft trim threshold before starting CrdtMaintenanceService
        var options = sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<DistributedCrdtOptions>>().Value;
        options.JournalSoftTrimThreshold = 5;

        var maintenanceService = sp.GetServices<IHostedService>().OfType<CrdtMaintenanceService>().First();

        // Act
        await StartHostedServiceAsync(maintenanceService);
        await WaitUntilAsync(
            async () =>
            {
                var currentOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
                return currentOps.Count <= 5;
            },
            TimeSpan.FromSeconds(5));
        await maintenanceService.StopAsync(CancellationToken.None);

        // Assert
        var trimmedJournalOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();

        trimmedJournalOps.Count.ShouldBeLessThan(initialJournalOps.Count);
        trimmedJournalOps.Count.ShouldBeLessThanOrEqualTo(5);
    }

    [IntegrationFact]
    public async Task StorageJournalForwarder_WhenHardThresholdExceededDuringBurst_TriggersImmediateBackgroundAggressiveTrim()
    {
        // Arrange
        var sp = BuildNode("Replica1", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.JournalHardTrimThreshold = 5;
                opt.MaintenanceIntervalSeconds = 3600; // Disable periodic maintenance so only StorageJournalForwarder can trim
            });
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("hard-trim-doc", "journal-doc", CancellationToken.None);

        // Act - Apply 8 intents to exceed the hard threshold of 5 on shard "default"
        for (int i = 0; i < 8; i++)
        {
            var intent = new MapSetIntent($"k{i}", $"v{i}");
            await orchestrator.ApplyIntentAsync<JournalTestState>("hard-trim-doc", intent, "DataMap", CancellationToken.None);
        }

        // Assert - Shard "default" journal was aggressively trimmed inline without needing background polling or CrdtMaintenanceService
        var remainingCount = await sharedStorage.GetJournalCountAsync("default", CancellationToken.None);
        remainingCount.ShouldBeLessThan(5);
    }

    [IntegrationFact]
    public async Task DistributedCrdtDocument_InitializeAsync_ShouldFallbackToOrphanedDocument_WhenPrimaryStorageReturnsNull()
    {
        // Arrange
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        mockStorage.SetReturnsDefault(Task.CompletedTask);

        var sp = BuildNode("Replica1", services =>
        {
            services.Replace(ServiceDescriptor.Singleton(mockStorage.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var metadataManager = scope.ServiceProvider.GetRequiredService<ICrdtMetadataManager>();

        var orphanedState = new JournalTestState { Id = "orphaned-doc" };
        orphanedState.DataMap["RecoveredKey"] = "RecoveredValue";
        var orphanedDoc = new CrdtDocument<JournalTestState>(orphanedState, metadataManager.Initialize(orphanedState));

        mockStorage.Setup(s => s.LoadDocumentAsync<JournalTestState>("default", "orphaned-doc", It.IsAny<CancellationToken>()))
            .ReturnsAsync((CrdtDocument<JournalTestState>?)null);

        mockStorage.Setup(s => s.LoadOrphanedDocumentAsync<JournalTestState>("default", "orphaned-doc", It.IsAny<CancellationToken>()))
            .ReturnsAsync(orphanedDoc);

        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        // Act
        await orchestrator.CreateDocumentAsync("orphaned-doc", "journal-doc", CancellationToken.None);

        // Assert
        var loadedDoc = await orchestrator.GetDocumentStateAsync<JournalTestState>("orphaned-doc", CancellationToken.None);
        loadedDoc.Data.DataMap.ShouldContainKeyAndValue("RecoveredKey", "RecoveredValue");
        mockStorage.Verify(s => s.LoadOrphanedDocumentAsync<JournalTestState>("default", "orphaned-doc", It.IsAny<CancellationToken>()), Times.Once);
    }

    [IntegrationFact]
    public async Task CrdtP2pPayloadHandler_ProcessSnapshot_WhenRegistrySnapshotMerged_AutomaticallySyncsAndPromotesDiscoveredDocuments()
    {
        // Arrange - Node A creates documents in its registry and generates a registry snapshot
        var spA = BuildNode("ReplicaA");
        var scopeA = spA.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaA");
        var orchA = scopeA.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchA.InitializeAsync(CancellationToken.None);

        await orchA.CreateDocumentAsync("snap-discovered-1", "journal-doc", CancellationToken.None);
        await orchA.CreateDocumentAsync("snap-discovered-2", "journal-doc", CancellationToken.None);

        var registrySnapshotDto = await orchA.Registry.GetSnapshotDataAsync(CancellationToken.None);

        // Node B starts completely empty
        var spB = BuildNode("ReplicaB");
        var scopeB = spB.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaB");
        var orchB = scopeB.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchB.InitializeAsync(CancellationToken.None);

        orchB.TryGetLocalDocument<JournalTestState>("snap-discovered-1").ShouldBeNull();
        orchB.TryGetLocalDocument<JournalTestState>("snap-discovered-2").ShouldBeNull();

        var serializer = spB.GetRequiredService<ICrdtSerializer>();
        var handlerB = spB.GetRequiredKeyedService<IApplicationPayloadHandler>("TestMesh");

        var snapshotMsg = new CrdtSnapshotMessage("ReplicaA", registrySnapshotDto.SnapshotData, registrySnapshotDto.GlobalState);
        var wrapper = new CrdtMessageWrapper(orchB.Registry.DocumentId, "CrdtSnapshot", serializer.SerializeToBytes(snapshotMsg), "ReplicaA");
        var wrapperBytes = serializer.SerializeToBytes(wrapper);

        // Act - Deliver the registry CrdtSnapshot to Node B
        await handlerB.HandlePayloadAsync("TestMesh", new PeerId(Guid.NewGuid()), wrapperBytes, CancellationToken.None);

        // This is here for sync wait
        await orchB.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);

        // Assert - ProcessSnapshotAsync merged the registry and automatically triggered SyncDocumentsAsync to promote both documents
        orchB.TryGetLocalDocument<JournalTestState>("snap-discovered-1").ShouldNotBeNull();
        orchB.TryGetLocalDocument<JournalTestState>("snap-discovered-2").ShouldNotBeNull();
    }

    [IntegrationFact]
    public async Task CrdtInitializationService_WhenZeroDocumentCheckpointsSaved_ReconstructsRegistryAndChildDocumentsSolelyFromWalJournal()
    {
        // Arrange - Node 1 applies registry creation and document mutations, but NEVER runs CrdtCheckpointService
        var sp1 = BuildNode("ReplicaWal", services =>
        {
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var walOnlyStorage = sp1.GetRequiredService<MemoryCrdtStorage>();

        var scope1 = sp1.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaWal");
        var orch1 = scope1.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orch1.InitializeAsync(CancellationToken.None);

        await orch1.CreateDocumentAsync("wal-only-doc", "journal-doc", CancellationToken.None);
        await orch1.ApplyIntentAsync<JournalTestState>("wal-only-doc", new MapSetIntent("WalKey", "WalValue"), nameof(JournalTestState.DataMap), CancellationToken.None);

        // Confirm no document checkpoint exists in storage before restart
        var savedDocCheckpoint = await walOnlyStorage.LoadDocumentAsync<JournalTestState>("default", "wal-only-doc", CancellationToken.None);
        savedDocCheckpoint.ShouldBeNull();

        // Act - Cold-boot Node 2 against the WAL-only storage
        var sp2 = BuildNode("ReplicaWal", services =>
        {
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(walOnlyStorage));
        });

        var initService = sp2.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single();
        await StartHostedServiceAsync(initService);

        // Assert - Registry WAL ops were replayed first, child document was promoted, and child WAL ops were replayed onto it
        var scope2 = sp2.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaWal");
        var orch2 = scope2.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        var recoveredDoc = orch2.TryGetLocalDocument<JournalTestState>("wal-only-doc");
        recoveredDoc.ShouldNotBeNull();

        var state = await recoveredDoc!.GetDocumentAsync(CancellationToken.None);
        state.Data.DataMap.ShouldContainKeyAndValue("WalKey", "WalValue");
    }

    [IntegrationFact]
    public async Task BufferedStorageDecorator_InMemoryBuffer_SupportsReadYourOwnWritesBeforeFlush_AndFlushesInBackground()
    {
        // Arrange
        var sp = BuildNode("ReplicaBuf", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.JournalMode = CrdtJournalMode.InMemoryBuffer;
                opt.WalFlushIntervalMilliseconds = 50;
                opt.WalMaxBatchSize = 100;
            });
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(provider =>
                new BufferedDistributedCrdtStorageDecorator(
                    provider.GetRequiredService<MemoryCrdtStorage>(),
                    ActivatorUtilities.CreateInstance<InMemoryWriteAheadBuffer>(provider))));
        });

        var innerStorage = sp.GetRequiredService<MemoryCrdtStorage>();

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaBuf");
        var orch = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orch.InitializeAsync(CancellationToken.None);
        await orch.CreateDocumentAsync("buf-doc", "journal-doc", CancellationToken.None);

        // Act - Apply intent WITHOUT starting CrdtJournalFlushService yet
        await orch.ApplyIntentAsync<JournalTestState>("buf-doc", new MapSetIntent("BufferedKey", "BufferedVal"), nameof(JournalTestState.DataMap), CancellationToken.None);

        // Assert - Inner storage has 0 operations, but decorator exposes them via In-Flight Staging Index
        var innerCountBeforeFlush = await innerStorage.GetJournalCountAsync("default", CancellationToken.None);
        innerCountBeforeFlush.ShouldBe(0);

        var decoratorCountBeforeFlush = await scope.Storage.GetJournalCountAsync("default", CancellationToken.None);
        decoratorCountBeforeFlush.ShouldBeGreaterThan(0);

        var rangeOps = await scope.Storage.GetOperationsByRangeAsync("default", "ReplicaBuf", 0, 100, CancellationToken.None).ToListAsync();
        rangeOps.ShouldNotBeEmpty();

        // Act - Start CrdtJournalFlushService and wait for background flush
        var flushService = sp.GetServices<IHostedService>().OfType<CrdtJournalFlushService>().Single();
        await StartHostedServiceAsync(flushService);

        await WaitUntilAsync(
            async () => await innerStorage.GetJournalCountAsync("default", CancellationToken.None) > 0,
            TimeSpan.FromSeconds(5));

        await flushService.StopAsync(CancellationToken.None);

        // Assert - Inner storage now contains the flushed batch
        var innerCountAfterFlush = await innerStorage.GetJournalCountAsync("default", CancellationToken.None);
        innerCountAfterFlush.ShouldBeGreaterThan(0);
    }

    [IntegrationFact]
    public async Task BufferedStorageDecorator_TrimBeforeFlush_DropsTrimmedOperationsFromFlushBatch()
    {
        // Arrange
        var sp = BuildNode("ReplicaTrimRace", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.JournalMode = CrdtJournalMode.InMemoryBuffer;
            });
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(provider =>
                new BufferedDistributedCrdtStorageDecorator(
                    provider.GetRequiredService<MemoryCrdtStorage>(),
                    ActivatorUtilities.CreateInstance<InMemoryWriteAheadBuffer>(provider))));
        });

        var innerStorage = sp.GetRequiredService<MemoryCrdtStorage>();

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaTrimRace");
        var decorator = (BufferedDistributedCrdtStorageDecorator)scope.Storage;

        var op1 = default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaTrimRace", ShardClock = 1, ShardId = "default" };
        var op2 = default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaTrimRace", ShardClock = 2, ShardId = "default" };

        await decorator.AppendAsync("doc-1", new[] { op1, op2 }, CancellationToken.None);

        // Act - Trim up to clock 1 BEFORE flushing the buffer to innerStorage
        await decorator.TrimAsync("default", new Dictionary<string, long> { { "ReplicaTrimRace", 1 } }, CancellationToken.None);
        await decorator.DrainAsync(100, CancellationToken.None);

        // Assert - Only op2 (clock 2) was written to innerStorage; op1 (clock 1) was dropped prior to flush
        var persistedOps = await innerStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        persistedOps.Count.ShouldBe(1);
        persistedOps[0].Operation.Id.ShouldBe(op2.Id);
    }

    [IntegrationFact]
    public async Task DiskWriteAheadBuffer_WhenCrashOccursBeforeFlush_RecoversOperationsFromDiskWalOnStartup()
    {
        // Arrange
        var walDir = Path.Combine(Path.GetTempPath(), $"ama-wal-test-{Guid.NewGuid():N}");

        try
        {
            await using var sp1 = BuildNode("ReplicaDiskWal", services =>
            {
                services.Configure<DistributedCrdtOptions>(opt =>
                {
                    opt.JournalMode = CrdtJournalMode.DiskWal;
                    opt.WalDirectoryPath = walDir;
                });
                services.AddSingleton<MemoryCrdtStorage>();
                services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(provider =>
                    new BufferedDistributedCrdtStorageDecorator(
                        provider.GetRequiredService<MemoryCrdtStorage>(),
                        ActivatorUtilities.CreateInstance<DiskWriteAheadBuffer>(provider))));
            });

            var crashedInnerStorage = sp1.GetRequiredService<MemoryCrdtStorage>();

            var scope1 = sp1.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaDiskWal");
            var orch1 = scope1.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            await orch1.InitializeAsync(CancellationToken.None);
            await orch1.CreateDocumentAsync("disk-wal-doc", "journal-doc", CancellationToken.None);
            await orch1.ApplyIntentAsync<JournalTestState>("disk-wal-doc", new MapSetIntent("DiskKey", "DiskValue"), nameof(JournalTestState.DataMap), CancellationToken.None);

            // Verify nothing was flushed to crashedInnerStorage (simulating crash before CrdtJournalFlushService runs)
            (await crashedInnerStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync()).ShouldBeEmpty();

            // Dispose scope1 file handles without draining to simulate abrupt termination
            await ((IAsyncDisposable)scope1.Storage).DisposeAsync();

            // Act - Boot Node 2 pointing to the same WAL directory and an empty recoveredInnerStorage
            await using var sp2 = BuildNode("ReplicaDiskWal", services =>
            {
                services.Configure<DistributedCrdtOptions>(opt =>
                {
                    opt.JournalMode = CrdtJournalMode.DiskWal;
                    opt.WalDirectoryPath = walDir;
                });
                services.AddSingleton<MemoryCrdtStorage>();
                services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(provider =>
                    new BufferedDistributedCrdtStorageDecorator(
                        provider.GetRequiredService<MemoryCrdtStorage>(),
                        ActivatorUtilities.CreateInstance<DiskWriteAheadBuffer>(provider))));
            });

            var recoveredInnerStorage = sp2.GetRequiredService<MemoryCrdtStorage>();

            var initService = sp2.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single();
            await StartHostedServiceAsync(initService);

            // Assert - WAL segments were recovered into recoveredInnerStorage and replayed to reconstruct document state
            var recoveredOps = await recoveredInnerStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
            recoveredOps.ShouldNotBeEmpty();

            var scope2 = sp2.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaDiskWal");
            var orch2 = scope2.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            var doc2 = orch2.TryGetLocalDocument<JournalTestState>("disk-wal-doc");
            doc2.ShouldNotBeNull();

            var state2 = await doc2!.GetDocumentAsync(CancellationToken.None);
            state2.Data.DataMap.ShouldContainKeyAndValue("DiskKey", "DiskValue");

            await initService.StopAsync(CancellationToken.None);
        }
        finally
        {
            if (Directory.Exists(walDir))
            {
                try { Directory.Delete(walDir, recursive: true); } catch { }
            }
        }
    }

    [IntegrationFact]
    public async Task StorageJournalForwarder_WhenJournalContainsMultiDocumentShard_RefreshesDvvAndCheckpointsAllDocumentsBeforeTrimming()
    {
        // Arrange - Both doc-1 and doc-2 share the "default" shard.
        // Verify that when aggressive trimming is triggered, StorageJournalForwarder checkpoints BOTH documents
        // and persists the latest shard DVV before deleting journal entries.
        var savedDocumentKeys = new List<string>();
        ShardVersionVectorMap? savedDvvBeforeTrim = null;
        var dvvSavedBeforeTrim = false;
        var docsSavedCountBeforeTrim = 0;

        var helperSp = BuildNode("ReplicaOrderHelper");
        using var innerStorage = ActivatorUtilities.CreateInstance<MemoryCrdtStorage>(helperSp);
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        mockStorage.SetReturnsDefault(Task.CompletedTask);

        mockStorage.Setup(s => s.AppendAsync(It.IsAny<IComparable>(), It.IsAny<IReadOnlyList<CrdtOperation>>(), It.IsAny<CancellationToken>()))
            .Returns((IComparable docId, IReadOnlyList<CrdtOperation> ops, CancellationToken ct) => innerStorage.AppendAsync(docId, ops, ct));

        mockStorage.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken ct) => innerStorage.GetJournalCountAsync(shardId, ct));

        mockStorage.Setup(s => s.SaveSerializedDocumentBatchAsync(It.IsAny<IReadOnlyList<SerializedDocumentCheckpointDto>>(), It.IsAny<CancellationToken>()))
            .Callback<IReadOnlyList<SerializedDocumentCheckpointDto>, CancellationToken>((items, _) =>
            {
                lock (savedDocumentKeys)
                {
                    foreach (var item in items)
                    {
                        savedDocumentKeys.Add(item.DocumentId);
                    }
                }
            })
            .Returns((IReadOnlyList<SerializedDocumentCheckpointDto> items, CancellationToken ct) =>
                innerStorage.SaveSerializedDocumentBatchAsync(items, ct));

        mockStorage.Setup(s => s.SaveSerializedDocumentAsync<JournalTestState>(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<byte[]>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, byte[], CancellationToken>((_, docKey, _, _) =>
            {
                lock (savedDocumentKeys)
                {
                    savedDocumentKeys.Add(docKey);
                }
            })
            .Returns((string shardId, string docKey, byte[] bytes, CancellationToken ct) =>
                innerStorage.SaveSerializedDocumentAsync<JournalTestState>(shardId, docKey, bytes, ct));

        mockStorage.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
            .Callback<string, ShardVersionVectorMap, CancellationToken>((_, map, _) =>
            {
                Volatile.Write(ref savedDvvBeforeTrim, map);
            })
            .Returns((string repId, ShardVersionVectorMap map, CancellationToken ct) =>
                innerStorage.SaveShardVersionVectorMapAsync(repId, map, ct));

        mockStorage.Setup(s => s.TrimAsync(It.Is<string>(id => id != "default"), It.IsAny<IReadOnlyDictionary<string, long>>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, IReadOnlyDictionary<string, long> gmvv, CancellationToken ct) =>
                innerStorage.TrimAsync(shardId, gmvv, ct));

        mockStorage.Setup(s => s.TrimAsync("default", It.IsAny<IReadOnlyDictionary<string, long>>(), It.IsAny<CancellationToken>()))
            .Callback(() =>
            {
                lock (savedDocumentKeys)
                {
                    Volatile.Write(ref docsSavedCountBeforeTrim, savedDocumentKeys.Count);
                }

                var latestSavedDvv = Volatile.Read(ref savedDvvBeforeTrim);
                Volatile.Write(
                    ref dvvSavedBeforeTrim,
                    latestSavedDvv != null &&
                    latestSavedDvv.TryGetValue("default", out var dvv) &&
                    dvv.Versions.TryGetValue("ReplicaOrder", out var v) &&
                    v >= 5);
            })
            .Returns((string shardId, IReadOnlyDictionary<string, long> gmvv, CancellationToken ct) =>
                innerStorage.TrimAsync(shardId, gmvv, ct));

        var sp = BuildNode("ReplicaOrder", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                // 2 registry creation ops + 6 "default" shard ops = 8 journaled operations
                opt.JournalHardTrimThreshold = 8;
                opt.CheckpointIntervalSeconds = 3600;
                opt.MaintenanceIntervalSeconds = 3600;
            });
            services.Replace(ServiceDescriptor.Scoped(_ => mockStorage.Object));
        });

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ReplicaOrder");
        var orch = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orch.InitializeAsync(CancellationToken.None);

        await orch.CreateDocumentAsync("shared-shard-doc-1", "journal-doc", CancellationToken.None);
        await orch.CreateDocumentAsync("shared-shard-doc-2", "journal-doc", CancellationToken.None);

        // Act - Apply 3 operations to doc-1 and 3 operations to doc-2 (6 total > hard threshold 5)
        for (int i = 0; i < 3; i++)
        {
            await orch.ApplyIntentAsync<JournalTestState>("shared-shard-doc-1", new MapSetIntent($"K1_{i}", $"V1_{i}"), nameof(JournalTestState.DataMap), CancellationToken.None);
            await orch.ApplyIntentAsync<JournalTestState>("shared-shard-doc-2", new MapSetIntent($"K2_{i}", $"V2_{i}"), nameof(JournalTestState.DataMap), CancellationToken.None);
        }

        await WaitUntilAsync(
            async () => await innerStorage.GetJournalCountAsync("default", CancellationToken.None) == 0 &&
                        Volatile.Read(ref dvvSavedBeforeTrim),
            TimeSpan.FromSeconds(5));

        // Assert - Both documents in the "default" shard were checkpointed and the up-to-date DVV was persisted BEFORE TrimAsync executed
        Volatile.Read(ref dvvSavedBeforeTrim).ShouldBeTrue();
        Volatile.Read(ref docsSavedCountBeforeTrim).ShouldBeGreaterThanOrEqualTo(2);
        lock (savedDocumentKeys)
        {
            savedDocumentKeys.ShouldContain(CrdtRegistryEntry.GetRegistryKey("journal-doc", "shared-shard-doc-1"));
            savedDocumentKeys.ShouldContain(CrdtRegistryEntry.GetRegistryKey("journal-doc", "shared-shard-doc-2"));
        }
    }

    [IntegrationFact]
    public async Task RestartAfterFullClusterSync_WithMultipleDocumentsInSameShard_DoesNotCorruptDocumentClocksOrRetriggerSync()
    {
        // Arrange: Shared persistent storage across reboot for two documents that map to the SAME shard ("default")
        const string replicaId = "reboot-node-1";
        const string sharedShardId = "default";

        var serializerSp = BuildNode(replicaId);
        using var sharedStorage = ActivatorUtilities.CreateInstance<MemoryCrdtStorage>(serializerSp);

        // Phase 1: Boot node, create 2 documents in the same shard, apply 3 intents to each (ShardClock 1..6, DocA Clock 1..3, DocB Clock 1..3),
        // and gracefully shut down (persisting checkpoints and GlobalDvv while leaving journal operations intact).
        {
            await using var sp1 = BuildNode(replicaId, services =>
            {
                services.Configure<DistributedCrdtOptions>(o =>
                {
                    o.EnableSharding = false;
                    o.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
                });
                services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(sharedStorage));
            });

            var init1 = sp1.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single();
            var shutdown1 = sp1.GetRequiredService<ICrdtShutdownCoordinator>();

            await StartHostedServiceAsync(init1);

            var scope1 = sp1.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
            await scope1.Orchestrator.CreateDocumentAsync("doc-a", "journal-doc", CancellationToken.None);
            await scope1.Orchestrator.CreateDocumentAsync("doc-b", "journal-doc", CancellationToken.None);

            for (int i = 0; i < 3; i++)
            {
                await scope1.Orchestrator.ApplyIntentAsync<JournalTestState>("doc-a", new MapSetIntent($"k{i}", $"va{i}"), nameof(JournalTestState.DataMap), CancellationToken.None);
                await scope1.Orchestrator.ApplyIntentAsync<JournalTestState>("doc-b", new MapSetIntent($"k{i}", $"vb{i}"), nameof(JournalTestState.DataMap), CancellationToken.None);
            }

            await shutdown1.FlushAllScopesAsync("Phase1Shutdown", CancellationToken.None);
            await init1.StopAsync(CancellationToken.None);
        }

        var dvvBeforeReboot = await sharedStorage.LoadShardVersionVectorMapAsync(replicaId, CancellationToken.None);
        dvvBeforeReboot.ShouldNotBeNull();
        dvvBeforeReboot[sharedShardId].Versions[replicaId].ShouldBe(6L);

        // Phase 2: Reboot node from the same storage. CrdtInitializationService loads checkpoints and replays the journal.
        {
            await using var sp2 = BuildNode(replicaId, services =>
            {
                services.Configure<DistributedCrdtOptions>(o =>
                {
                    o.EnableSharding = false;
                });
                services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(sharedStorage));
            });

            var init2 = sp2.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single();
            await StartHostedServiceAsync(init2);

            var scope2 = sp2.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(replicaId);
            var vvm2 = scope2.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

            var docA = await scope2.Orchestrator.GetDocumentStateAsync<JournalTestState>("doc-a", CancellationToken.None);
            var docB = await scope2.Orchestrator.GetDocumentStateAsync<JournalTestState>("doc-b", CancellationToken.None);

            // Document values and document-level clocks must NOT be corrupted by ShardClock vs DocumentClock mismatch
            docA.Data.DataMap.Count.ShouldBe(3);
            docB.Data.DataMap.Count.ShouldBe(3);
            docA.Metadata.VersionVector[replicaId].ShouldBe(3L);
            docB.Metadata.VersionVector[replicaId].ShouldBe(3L);

            // Shard DVV must remain at 6 (not inflated to 9 or reset to 3) so a synced peer at 6 needs 0 operations
            var dvvAfterReboot = vvm2.GetFullSnapshot();
            dvvAfterReboot[sharedShardId].Versions[replicaId].ShouldBe(6L);
            (dvvAfterReboot[sharedShardId].Dots == null ||
             !dvvAfterReboot[sharedShardId].Dots.TryGetValue(replicaId, out var dots) ||
             dots.Count == 0).ShouldBeTrue();

            var syncService = scope2.ServiceProvider.GetRequiredService<IVersionVectorSyncService>();
            var requirement = syncService.CalculateRequirement(
                "peer-node-2",
                dvvBeforeReboot[sharedShardId],
                replicaId,
                dvvAfterReboot[sharedShardId],
                sharedShardId);
            requirement.IsBehind.ShouldBeFalse();

            await init2.StopAsync(CancellationToken.None);
        }
    }

    [IntegrationFact]
    public async Task MultiScopeJournaling_WithDiskWalAndIdleEviction_FlushesPendingWalEntriesAndReleasesHandlesBeforeEviction()
    {
        // Arrange
        var walDir = Path.Combine(Path.GetTempPath(), $"ama-multi-scope-wal-{Guid.NewGuid():N}");
        var persistentBackings = new System.Collections.Concurrent.ConcurrentDictionary<string, MemoryCrdtStorage>(StringComparer.Ordinal);

        try
        {
            await using var sp = BuildNode("HostWalNode", services =>
            {
                services.Configure<DistributedCrdtOptions>(opt =>
                {
                    opt.JournalMode = CrdtJournalMode.DiskWal;
                    opt.WalDirectoryPath = walDir;
                    opt.WalFlushIntervalMilliseconds = 25;
                    opt.DynamicScopeIdleTtlSeconds = 1;
                });

                services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(provider =>
                {
                    var ctx = provider.GetRequiredService<CrdtScopeContext>();
                    var backing = persistentBackings.GetOrAdd(ctx.ReplicaId, _ => ActivatorUtilities.CreateInstance<MemoryCrdtStorage>(provider));
                    return new BufferedDistributedCrdtStorageDecorator(
                        backing,
                        provider.GetRequiredService<DiskWriteAheadBuffer>());
                }));
            });

            var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();

            // Act 1 - Initialize 10 dynamic user scopes concurrently and enqueue WAL mutations
            var scopeIds = Enumerable.Range(1, 10).Select(i => $"wal-user-{i}").ToArray();
            await Parallel.ForEachAsync(scopeIds, async (scopeId, ct) =>
            {
                var scope = await scopeManager.GetOrCreateScopeAsync(scopeId, "HostWalNode", ct);
                await scope.Orchestrator.CreateDocumentAsync($"doc-{scopeId}", "journal-doc", ct);
                await scope.Orchestrator.ApplyIntentAsync<JournalTestState>(
                    $"doc-{scopeId}",
                    new MapSetIntent("UserKey", $"Val-{scopeId}"),
                    nameof(JournalTestState.DataMap),
                    ct);
            });

            // Act 2 - Poll deterministically until all dynamic scopes exceed the idle TTL, then trigger eviction
            var idleTtl = TimeSpan.FromMilliseconds(50);
            await WaitUntilAsync(
                () => scopeManager.GetActiveScopes()
                    .Where(s => !s.IsPinnedHostScope)
                    .All(s => Stopwatch.GetElapsedTime(s.LastActivityTimestamp) > idleTtl),
                TimeSpan.FromSeconds(5));
            var evictedCount = await scopeManager.EvictIdleDynamicScopesAsync(idleTtl, CancellationToken.None);

            // Assert - All 10 dynamic user scopes were evicted, their WAL buffers were flushed to backing storage, and WAL segment files were cleaned up
            evictedCount.ShouldBe(10);

            foreach (var scopeId in scopeIds)
            {
                var compositeId = $"HostWalNode@{scopeId}";
                scopeManager.TryGetScope(scopeId, out _).ShouldBeFalse();
                persistentBackings.TryGetValue(compositeId, out var backing).ShouldBeTrue();

                var flushedOps = await backing!.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
                flushedOps.ShouldNotBeEmpty();
                flushedOps.Any(o => o.DocumentId.ToString()!.Contains($"doc-{scopeId}", StringComparison.Ordinal)).ShouldBeTrue();
            }

            var leftoverWalFiles = Directory.Exists(walDir) ? Directory.GetFiles(walDir, "*.log") : Array.Empty<string>();
            leftoverWalFiles.ShouldBeEmpty();
        }
        finally
        {
            foreach (var backing in persistentBackings.Values)
            {
                backing.Dispose();
            }

            if (Directory.Exists(walDir))
            {
                try { Directory.Delete(walDir, recursive: true); } catch { }
            }
        }
    }

    [IntegrationFact]
    public async Task StorageJournalForwarder_WhenHotOperationsRapidlyCrossSoftAndHardThresholdsWithLaggingPeerAndWal_AggressivelyTrimsJournalWithoutStarvation()
    {
        // Arrange - Simulate a hot operation burst (like gen-fleets / hammer) where:
        // 1. Both soft (50) and hard (100) thresholds are configured and crossed in rapid succession via FireAndForget intents.
        // 2. A known peer exists in ClusterStateTracker whose reported DVV lags behind at 0 (so GMVV is 0).
        // 3. Buffered WAL storage is active with CrdtJournalFlushService flushing batches concurrently.
        // 4. CrdtMaintenanceService is disabled (3600s) so ONLY StorageJournalForwarder can trim the journal.
        var walDir = Path.Combine(Path.GetTempPath(), $"ama-hot-trim-wal-{Guid.NewGuid():N}");

        try
        {
            await using var sp = BuildNode("HotNodeA", services =>
            {
                services.Configure<DistributedCrdtOptions>(opt =>
                {
                    opt.JournalSoftTrimThreshold = 50;
                    opt.JournalHardTrimThreshold = 100;
                    opt.JournalMode = CrdtJournalMode.DiskWal;
                    opt.WalDirectoryPath = walDir;
                    opt.WalFlushIntervalMilliseconds = 10;
                    opt.WalMaxBatchSize = 500;
                    opt.MaintenanceIntervalSeconds = 3600;
                    opt.CheckpointIntervalSeconds = 3600;
                });

                services.AddSingleton<MemoryCrdtStorage>();
                services.Replace(ServiceDescriptor.Scoped<IDistributedCrdtStorage>(provider =>
                    new BufferedDistributedCrdtStorageDecorator(
                        provider.GetRequiredService<MemoryCrdtStorage>(),
                        provider.GetRequiredService<DiskWriteAheadBuffer>())));
            });

            var backingStorage = sp.GetRequiredService<MemoryCrdtStorage>();

            var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("HotNodeA");
            var orchestrator = scope.Orchestrator;
            await orchestrator.InitializeAsync(CancellationToken.None);

            // Register a lagging remote peer at DVV clock 0 in ClusterStateTracker so GMVV across the cluster is 0
            var laggingPeerMap = new ShardVersionVectorMap
            {
                ["default"] = new DottedVersionVector()
            };
            scope.ClusterTracker.UpdatePeerState("LaggingPeerNetId", "LaggingNodeB", laggingPeerMap);

            var flushService = sp.GetServices<IHostedService>().OfType<CrdtJournalFlushService>().Single();
            await StartHostedServiceAsync(flushService);

            await orchestrator.CreateDocumentAsync("hot-burst-doc", "journal-doc", IntentDeliveryMode.FireAndForget, CancellationToken.None);
            await orchestrator.FlushAsync(CancellationToken.None);

            // Act - Pump 300 hot FireAndForget operations in tight succession, crossing both Soft (50) and Hard (100) thresholds multiple times
            const int totalHotOps = 300;
            var fireTasks = new List<Task>(totalHotOps);
            for (int i = 0; i < totalHotOps; i++)
            {
                var intent = new MapSetIntent($"hot-key-{i % 25}", $"hot-val-{i}");
                fireTasks.Add(orchestrator.ApplyIntentAsync<JournalTestState>(
                    "hot-burst-doc",
                    intent,
                    nameof(JournalTestState.DataMap),
                    IntentDeliveryMode.FireAndForget,
                    CancellationToken.None));
            }

            await Task.WhenAll(fireTasks);
            await orchestrator.FlushAsync(CancellationToken.None);

            // Wait for StorageJournalForwarder's background trim and WAL flush to settle
            await WaitUntilAsync(
                async () =>
                {
                    var currentJournalCount = await scope.Storage.GetJournalCountAsync("default", CancellationToken.None);
                    var backingCount = await backingStorage.GetJournalCountAsync("default", CancellationToken.None);
                    return currentJournalCount < 50 && backingCount < 50;
                },
                TimeSpan.FromSeconds(10));

            await flushService.StopAsync(CancellationToken.None);

            // Assert - StorageJournalForwarder was NOT starved by soft-to-hard threshold cancellation or blocked by lagging peer GMVV=0
            var finalDecoratorCount = await scope.Storage.GetJournalCountAsync("default", CancellationToken.None);
            var finalBackingCount = await backingStorage.GetJournalCountAsync("default", CancellationToken.None);

            finalDecoratorCount.ShouldBeLessThan(50);
            finalBackingCount.ShouldBeLessThan(50);

            var finalDoc = await orchestrator.GetDocumentStateAsync<JournalTestState>("hot-burst-doc", CancellationToken.None);
            finalDoc.Data.DataMap.Count.ShouldBe(25);
        }
        finally
        {
            if (Directory.Exists(walDir))
            {
                try { Directory.Delete(walDir, recursive: true); } catch { }
            }
        }
    }

    public sealed class CustomTenShardIdProvider : Ama.CRDT.Services.Providers.IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class => "custom-shard-0";

        public string GetShardId<T>(IComparable documentId) where T : class => "custom-shard-0";

        public string GetShardId(IComparable documentId, Type documentType) => "custom-shard-0";
    }

    [IntegrationFact]
    public async Task ShardingEnabled_WithCustomShardIdProviderRegisteredAfterAddDistributedCrdtCore_TrimsSystemRegistryShardJournal()
    {
        // Arrange - Simulate the Showcase DI registration order where AddCrdtShardIdProvider<CustomShardIdProvider>()
        // is called AFTER AddDistributedCrdtCore() with EnableSharding = true.
        var sp = BuildNode("ShardedNode1", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.EnableSharding = true;
                opt.JournalSoftTrimThreshold = 5;
                opt.JournalHardTrimThreshold = 10;
                opt.MaintenanceIntervalSeconds = 3600;
            });

            // Registered AFTER AddDistributedCrdtCore (just like ShowCase/Program.cs)
            services.AddCrdtShardIdProvider<CustomTenShardIdProvider>();

            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ShardedNode1");
        var orchestrator = scope.Orchestrator;

        await orchestrator.InitializeAsync(CancellationToken.None);

        // Act - Create 15 documents so the system registry shard ("system-document-registry") generates 15 journaled operations,
        // crossing both the soft (5) and hard (10) trim thresholds.
        for (int i = 0; i < 15; i++)
        {
            await orchestrator.CreateDocumentAsync($"sharded-doc-{i}", "journal-doc", CancellationToken.None);
        }

        // Assert - The custom provider resolved from the scope must be decorated by SystemRegistryShardIdProviderDecorator
        var resolvedShardProvider = scope.ServiceProvider.GetRequiredService<Ama.CRDT.Services.Providers.IShardIdProvider>();
        resolvedShardProvider.ShouldBeOfType<SystemRegistryShardIdProviderDecorator>();
        resolvedShardProvider.GetShardId<CrdtRegistryState>(Constants.SystemRegistryDocumentId).ShouldBe(Constants.SystemRegistryDocumentId);
        resolvedShardProvider.GetShardId<JournalTestState>("sharded-doc-0").ShouldBe("custom-shard-0");

        // Assert - The system registry operations were assigned to Constants.SystemRegistryDocumentId (NOT "custom-shard-0")
        // and the system registry journal was trimmed inline below the hard threshold (10).
        var finalRegistryJournalCount = await sharedStorage.GetJournalCountAsync(Constants.SystemRegistryDocumentId, CancellationToken.None);
        var finalCustomShardJournalCount = await sharedStorage.GetJournalCountAsync("custom-shard-0", CancellationToken.None);

        finalRegistryJournalCount.ShouldBeLessThan(10);
        finalCustomShardJournalCount.ShouldBe(0);
    }

    public sealed class DeterministicHashTenShardIdProvider : Ama.CRDT.Services.Providers.IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (document.Data is JournalTestState state && !string.IsNullOrWhiteSpace(state.Id))
            {
                return ComputeShardId(state.Id);
            }
            return "shard-0";
        }

        public string GetShardId<T>(IComparable documentId) where T : class => ComputeShardId(documentId?.ToString());

        public string GetShardId(IComparable documentId, Type documentType) => ComputeShardId(documentId?.ToString());

        private static string ComputeShardId(string? id)
        {
            if (string.IsNullOrWhiteSpace(id)) return "shard-0";
            uint hash = 2166136261u;
            for (int i = 0; i < id.Length; i++)
            {
                hash ^= id[i];
                hash *= 16777619u;
            }
            return $"shard-{hash % 10}";
        }
    }

    [IntegrationFact]
    public async Task ShardingEnabled_WithHashBasedShardIdProviderAndRemotePatches_RoutesOperationsToConsistentShardAndTrimsJournal()
    {
        // Arrange - Verify that when a hash-based IShardIdProvider (like ShowCaseShardIdProvider) is used:
        // 1. IAsyncCrdtPatcher resolved from scope.ServiceProvider (which receives property type Dictionary<string, CrdtRegistryEntry>
        //    or composite document IDs) still routes system-document-registry to Constants.SystemRegistryDocumentId
        //    and domain documents to the exact same shard as DocumentFactory.GetShardId(rawDocId).
        // 2. Remote patches applied via ProcessApplyRemotePatchInternalAsync go through ICrdtOperationJournal (StorageJournalForwarder)
        //    and trigger reactive journal trimming when crossing thresholds.
        var sp = BuildNode("HashShardNode1", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.EnableSharding = true;
                opt.JournalSoftTrimThreshold = 5;
                opt.JournalHardTrimThreshold = 10;
                opt.MaintenanceIntervalSeconds = 3600;
            });

            services.AddCrdtShardIdProvider<DeterministicHashTenShardIdProvider>();

            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("HashShardNode1");
        var orchestrator = scope.Orchestrator;

        await orchestrator.InitializeAsync(CancellationToken.None);

        await orchestrator.CreateDocumentAsync("auto-fleet-1", "journal-doc", CancellationToken.None);
        var localDoc = orchestrator.TryGetLocalDocument<JournalTestState>("auto-fleet-1");
        localDoc.ShouldNotBeNull();

        // Simulate 15 remote patch operations arriving on the document to cross the hard threshold (10)
        for (int i = 1; i <= 15; i++)
        {
            var remoteOp = default(CrdtOperation) with
            {
                Id = Guid.NewGuid(),
                ReplicaId = "RemotePeerB",
                Clock = i,
                ShardClock = i,
                ShardId = localDoc!.ShardId,
                Type = OperationType.Upsert,
                JsonPath = $"$.dataMap['dev-{i}']",
                Value = $"online-{i}"
            };

            await localDoc.ApplyRemotePatchAsync(new CrdtPatch([remoteOp]), CancellationToken.None);
        }

        // Wait for StorageJournalForwarder's reactive background trim to complete
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!cts.Token.IsCancellationRequested)
        {
            var allOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
            if (allOps.Count < 5)
            {
                break;
            }
            await Task.Delay(30);
        }

        // Assert - Every shard in storage (including system-document-registry and the document's hash shard) was trimmed
        var remainingOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        remainingOps.Count.ShouldBeLessThan(5);
    }

    [IntegrationFact]
    public async Task ShardingEnabled_WithSyncPatcherAndHashShardIdProvider_ResetsJournalCountAfterTrimWithoutInfiniteLoop()
    {
        // Arrange - Reproduce the exact condition where ICrdtPatcher (sync fast-path in ProcessApplyRemoteIntentInternalAsync)
        // generates operations whose ShardId must be normalized to the document's ShardId, and StorageJournalForwarder
        // must trim all observed journal shards and reset estimatedJournalCount without looping infinitely in ReevaluateThresholdAfterTrimCompletion.
        var sp = BuildNode("SyncPatcherShardNode", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.EnableSharding = true;
                opt.JournalSoftTrimThreshold = 5;
                opt.JournalHardTrimThreshold = 10;
                opt.MaintenanceIntervalSeconds = 3600;
                opt.CheckpointIntervalSeconds = 3600;
            });

            services.AddCrdtShardIdProvider<DeterministicHashTenShardIdProvider>();

            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("SyncPatcherShardNode");
        var orchestrator = scope.Orchestrator;

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("fleet-loop-test", "journal-doc", CancellationToken.None);

        // Act - Apply 12 acknowledged local intents (which use the ICrdtPatcher sync fast-path) to cross both soft (5) and hard (10) thresholds
        for (int i = 0; i < 12; i++)
        {
            await orchestrator.ApplyIntentAsync<JournalTestState>(
                "fleet-loop-test",
                new MapSetIntent($"device-{i}", $"online-{i}"),
                nameof(JournalTestState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert - Both the system registry shard and the document's hash shard were trimmed to 0 and estimatedJournalCount was reset
        var remainingOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        remainingOps.Count.ShouldBeLessThan(5);
    }

    [IntegrationFact]
    public async Task StorageJournalForwarder_WhenHardThresholdExceededOnSingleReaderChannel_ExecutesInlineHardTrimSynchronouslyWithoutDeadlock()
    {
        // Arrange - Configure hard trim threshold = 5 (with soft threshold = 0) so only hard trim triggers.
        // Because hard trim is now decoupled from single-reader channels and shard locks,
        // the 5th acknowledged operation must block inline on the document stripe worker until the trim completes,
        // meaning the journal count is ALREADY < 5 immediately when the 5th ApplyIntentAsync returns (zero polling needed).
        var sp = BuildNode("InlineHardTrimNode", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.JournalSoftTrimThreshold = 0;
                opt.JournalHardTrimThreshold = 5;
                opt.MaintenanceIntervalSeconds = 3600;
                opt.CheckpointIntervalSeconds = 3600;
            });

            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("InlineHardTrimNode");
        var orchestrator = scope.Orchestrator;

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("inline-hard-doc", "journal-doc", CancellationToken.None);

        // Act - Apply 6 operations sequentially (1 registry op + 5 document ops >= hard threshold 5)
        for (int i = 0; i < 6; i++)
        {
            await orchestrator.ApplyIntentAsync<JournalTestState>(
                "inline-hard-doc",
                new MapSetIntent($"inline-k-{i}", $"inline-v-{i}"),
                nameof(JournalTestState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        // Assert - Without any Task.Delay or polling loop, the journal has already been trimmed inline
        var countImmediatelyAfterWrite = await sharedStorage.GetJournalCountAsync("default", CancellationToken.None);
        countImmediatelyAfterWrite.ShouldBeLessThan(5);
    }

    public sealed class UnwrappedObjectFallbackShardIdProvider : Ama.CRDT.Services.Providers.IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (document.Data is JournalTestState state && !string.IsNullOrWhiteSpace(state.Id))
            {
                return ComputeShardId(state.Id);
            }

            return "shard-fallback";
        }

        public string GetShardId<T>(IComparable documentId) where T : class => ComputeShardId(documentId?.ToString());

        public string GetShardId(IComparable documentId, Type documentType) => ComputeShardId(documentId?.ToString());

        private static string ComputeShardId(string? id)
        {
            if (string.IsNullOrWhiteSpace(id)) return "shard-0";
            uint hash = 2166136261u;
            for (int i = 0; i < id.Length; i++)
            {
                hash ^= id[i];
                hash *= 16777619u;
            }
            return $"shard-{hash % 10}";
        }
    }

    [IntegrationFact]
    public async Task StorageJournalForwarder_WhenSyncPatcherPassesBoxedObjectDocumentToCustomShardProvider_UpdatesRealShardDvvAndTrimsWithoutLoop()
    {
        // Arrange - In Ama.CRDT, CrdtPatcher calls IShardIdProvider.GetShardId<object>(CrdtDocument<object>).
        // If a custom IShardIdProvider checks `if (typeof(T) == typeof(JournalTestState))` or `document.Data is ...`
        // and returns a fallback shard during GenerateOperation, CrdtPatcher increments ReplicaContext.ShardVersionVectors["shard-fallback"]
        // instead of the document's actual ShardId ("shard-X").
        // Verify that DistributedCrdtDocument and StorageJournalForwarder synchronize the actual shard DVV and observed shard clocks
        // so soft/hard trims delete the journaled operations and reset estimatedJournalCount instead of looping in ReevaluateThresholdAfterTrimCompletion.
        var sp = BuildNode("BoxedShardNode", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.EnableSharding = true;
                opt.JournalSoftTrimThreshold = 5;
                opt.JournalHardTrimThreshold = 10;
                opt.MaintenanceIntervalSeconds = 3600;
                opt.CheckpointIntervalSeconds = 3600;
            });

            // Replace IShardIdProvider directly without SystemRegistryShardIdProviderDecorator to simulate an undecorated custom provider
            services.Replace(ServiceDescriptor.Singleton<Ama.CRDT.Services.Providers.IShardIdProvider, UnwrappedObjectFallbackShardIdProvider>());

            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("BoxedShardNode");
        var orchestrator = scope.Orchestrator;

        await orchestrator.InitializeAsync(CancellationToken.None);

        for (int i = 0; i < 12; i++)
        {
            await orchestrator.CreateDocumentAsync($"boxed-doc-{i}", "journal-doc", CancellationToken.None);
            await orchestrator.ApplyIntentAsync<JournalTestState>(
                $"boxed-doc-{i}",
                new MapSetIntent($"k-{i}", $"v-{i}"),
                nameof(JournalTestState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        await orchestrator.FlushAsync(CancellationToken.None);

        var remainingOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        remainingOps.Count.ShouldBeLessThan(5);
    }

    public sealed class TypeParameterOnlyTenShardIdProvider : Ama.CRDT.Services.Providers.IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            // Buggy pattern in custom providers: checking typeof(T) == typeof(JournalTestState)
            // When Ama.CRDT's CrdtPatcher calls GetShardId<object>(CrdtDocument<object>), typeof(T) is object,
            // so without synchronization or decorator resolution this would route all stripe workers into "shard-0"!
            if (typeof(T) == typeof(JournalTestState) && document.Data is JournalTestState state)
            {
                return ComputeShardId(state.Id);
            }

            return "shard-0";
        }

        public string GetShardId<T>(IComparable documentId) where T : class => ComputeShardId(documentId?.ToString());

        public string GetShardId(IComparable documentId, Type documentType) => ComputeShardId(documentId?.ToString());

        private static string ComputeShardId(string? id)
        {
            if (string.IsNullOrWhiteSpace(id)) return "shard-0";
            uint hash = 2166136261u;
            for (int i = 0; i < id.Length; i++)
            {
                hash ^= id[i];
                hash *= 16777619u;
            }
            return $"shard-{hash % 10}";
        }
    }

    [IntegrationFact]
    public async Task ConcurrentMultiShardWritesAndSoftTrims_WhenPatcherCallsBoxedGetShardId_NeverCorruptsCompactDictionaryOrThrowsCollectionModified()
    {
        // Arrange - Reproduces the exact two exceptions from the 100k fleets showcase run:
        // 1. Multiple worker stripes (shard-0 .. shard-9) concurrently executing CrdtPatcher.GenerateOperation and CrdtApplicator.ApplyPatch
        //    which directly mutate ReplicaContext.ShardVersionVectors (CompactDictionary) and DottedVersionVector.Dots (HashSet)
        //    without acquiring ShardVersionVectorManager.SyncRoot.
        // 2. A custom IShardIdProvider that checks `typeof(T) == typeof(JournalTestState)` inside `GetShardId<T>(CrdtDocument<T>)`,
        //    causing CrdtPatcher's `GetShardId<object>` call to collide on `"shard-0"` across different worker stripes!
        // 3. Concurrent soft/hard journal trims calling `GetFullSnapshot()` and `MergeActiveDocumentVersionVectors` while writes are in flight.
        using var sp = (ServiceProvider)BuildNode("ConcurrentDvvNode", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.EnableSharding = true;
                opt.JournalSoftTrimThreshold = 20;
                opt.JournalHardTrimThreshold = 80;
                opt.MaintenanceIntervalSeconds = 3600;
                opt.CheckpointIntervalSeconds = 3600;
            });

            services.AddCrdtShardIdProvider<TypeParameterOnlyTenShardIdProvider>();

            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("ConcurrentDvvNode");
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(CancellationToken.None);

        const int docCount = 60;
        for (int i = 1; i <= docCount; i++)
        {
            await orchestrator.CreateDocumentAsync($"auto-fleet-{i}", "journal-doc", IntentDeliveryMode.FireAndForget, CancellationToken.None);
        }

        await orchestrator.FlushAsync(CancellationToken.None);

        // Act - Concurrently pump fire-and-forget + acknowledged intents and out-of-order remote patches across all 10 shards
        // while soft trims and full DVV snapshots execute concurrently.
        var tasks = new List<Task>(docCount * 4);
        for (int round = 1; round <= 4; round++)
        {
            for (int i = 1; i <= docCount; i++)
            {
                var docId = $"auto-fleet-{i}";
                var r = round;
                tasks.Add(Task.Run(async () =>
                {
                    await orchestrator.ApplyIntentAsync<JournalTestState>(
                        docId,
                        new MapSetIntent($"dev-{r}", $"status-{r}"),
                        nameof(JournalTestState.DataMap),
                        r % 2 == 0 ? IntentDeliveryMode.Acknowledged : IntentDeliveryMode.FireAndForget,
                        CancellationToken.None);

                    var doc = orchestrator.TryGetLocalDocument<JournalTestState>(docId);
                    if (doc != null)
                    {
                        // Out-of-order ShardClock (r + 10) populates DottedVersionVector.Dots (HashSet<long>) to exercise CloneDvv
                        var dotOp = default(CrdtOperation) with
                        {
                            Id = Guid.NewGuid(),
                            ReplicaId = "RemotePeerDot",
                            Clock = r + 10,
                            ShardClock = r + 10,
                            ShardId = doc.ShardId,
                            Type = OperationType.Upsert,
                            JsonPath = $"$.dataMap['remote-dot-{r}']",
                            Value = $"dot-val-{r}"
                        };
                        await doc.ApplyRemotePatchAsync(new CrdtPatch([dotOp]), IntentDeliveryMode.FireAndForget, CancellationToken.None);
                    }
                }));
            }
        }

        await Task.WhenAll(tasks);
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert - All documents converged cleanly with zero IndexOutOfRangeException or InvalidOperationException
        for (int i = 1; i <= docCount; i++)
        {
            var data = await orchestrator.GetDocumentDataAsync<JournalTestState>($"auto-fleet-{i}", CancellationToken.None);
            data.DataMap.Count.ShouldBeGreaterThanOrEqualTo(4);
        }
    }

    public sealed class ReadOnlySeedMemoryStorageAdapter(IDistributedCrdtReadOnlyStorage sourceStorage, string sourceReplicaId) : IDistributedCrdtReadOnlyStorage
    {
        public Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
            => sourceStorage.LoadShardVersionVectorMapAsync(sourceReplicaId, cancellationToken);

        public Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
            => sourceStorage.LoadClusterStateAsync(sourceReplicaId, cancellationToken);

        public Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
            => sourceStorage.LoadDocumentAsync<TState>(shardId, documentId, cancellationToken);

        public Task<CrdtDocument<TState>?> LoadDocumentFromAnyShardAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
            => sourceStorage.LoadDocumentFromAnyShardAsync<TState>(documentId, cancellationToken);

        public Task<byte[]?> LoadSerializedDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
            => sourceStorage.LoadSerializedDocumentAsync(shardId, documentId, cancellationToken);

        public Task<byte[]?> LoadSerializedDocumentFromAnyShardAsync(string documentId, CancellationToken cancellationToken = default)
            => sourceStorage.LoadSerializedDocumentFromAnyShardAsync(documentId, cancellationToken);

        public IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync(CancellationToken cancellationToken = default)
            => sourceStorage.GetAllJournaledOperationsAsync(cancellationToken);
    }

    [IntegrationFact]
    public async Task CrdtInitializationService_WhenPrimaryStorageIsEmpty_HydratesFromReadOnlySeedStorageAndPersistsToPrimaryStorage()
    {
        // Arrange - Populate a seed database on SeedNode with both checkpointed state and uncheckpointed journal operations
        using var seedSp = (ServiceProvider)BuildNode("SeedReplica", services =>
        {
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var seedDb = seedSp.GetRequiredService<MemoryCrdtStorage>();
        var seedScope = seedSp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("SeedReplica");
        await seedScope.Orchestrator.InitializeAsync(CancellationToken.None);

        await seedScope.Orchestrator.CreateDocumentAsync("seeded-doc-1", "journal-doc", CancellationToken.None);
        await seedScope.Orchestrator.ApplyIntentAsync<JournalTestState>(
            "seeded-doc-1",
            new MapSetIntent("CheckpointedKey", "CheckpointedVal"),
            nameof(JournalTestState.DataMap),
            CancellationToken.None);

        // Save checkpoints and DVV to seedDb
        await seedScope.Orchestrator.Registry.CheckpointAsync(CancellationToken.None);
        var seedDoc1 = seedScope.Orchestrator.TryGetLocalDocument<JournalTestState>("seeded-doc-1")!;
        await seedDoc1.CheckpointAsync(CancellationToken.None);

        var seedVvm = seedScope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        await seedDb.SaveShardVersionVectorMapAsync("SeedReplica", seedVvm.GetFullSnapshot(), CancellationToken.None);

        // Add one more mutation that only exists in the seed journal (uncheckpointed)
        await seedScope.Orchestrator.ApplyIntentAsync<JournalTestState>(
            "seeded-doc-1",
            new MapSetIntent("UncheckpointedJournalKey", "JournalVal"),
            nameof(JournalTestState.DataMap),
            CancellationToken.None);

        // Act - Boot a brand-new node ("NewReplica") with its own empty primary MemoryCrdtStorage and the read-only seed adapter
        MemoryCrdtStorage? newPrimaryStorage = null;
        using var newNodeSp = (ServiceProvider)BuildNode("NewReplica", services =>
        {
            services.AddDistributedCrdtStorage<MemoryCrdtStorage>();
            services.AddScoped<IDistributedCrdtReadOnlyStorage>(_ => new ReadOnlySeedMemoryStorageAdapter(seedDb, "SeedReplica"));
        });

        var initService = newNodeSp.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single();
        await StartHostedServiceAsync(initService);

        var newScope = newNodeSp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("NewReplica");
        newPrimaryStorage = newScope.ServiceProvider.GetRequiredService<MemoryCrdtStorage>();

        // Assert 1 - NewReplica hydrated both checkpointed data and uncheckpointed journal operations from the read-only seed storage
        var hydratedDoc = await newScope.Orchestrator.GetDocumentStateAsync<JournalTestState>("seeded-doc-1", CancellationToken.None);
        hydratedDoc.Data.DataMap.ShouldContainKeyAndValue("CheckpointedKey", "CheckpointedVal");
        hydratedDoc.Data.DataMap.ShouldContainKeyAndValue("UncheckpointedJournalKey", "JournalVal");

        // Assert 2 - CrdtInitializationService automatically persisted the hydrated checkpoints and DVV into NewReplica's primary storage
        var primarySavedDoc = await newPrimaryStorage.LoadDocumentAsync<JournalTestState>(
            "default",
            CrdtRegistryEntry.GetRegistryKey("journal-doc", "seeded-doc-1"),
            CancellationToken.None);
        primarySavedDoc.ShouldNotBeNull();
        primarySavedDoc.Value.Data.DataMap.ShouldContainKeyAndValue("CheckpointedKey", "CheckpointedVal");
        primarySavedDoc.Value.Data.DataMap.ShouldContainKeyAndValue("UncheckpointedJournalKey", "JournalVal");

        var primarySavedDvv = await newPrimaryStorage.LoadShardVersionVectorMapAsync("NewReplica", CancellationToken.None);
        primarySavedDvv.ShouldNotBeNull();
        primarySavedDvv["default"].Versions.ShouldContainKey("SeedReplica");

        // Assert 3 - Subsequent writes on NewReplica do NOT mutate the read-only seed database
        await newScope.Orchestrator.ApplyIntentAsync<JournalTestState>(
            "seeded-doc-1",
            new MapSetIntent("NewNodeOnlyKey", "NewNodeVal"),
            nameof(JournalTestState.DataMap),
            CancellationToken.None);
        await newScope.Orchestrator.TryGetLocalDocument<JournalTestState>("seeded-doc-1")!.CheckpointAsync(CancellationToken.None);

        var seedDocAfterNewNodeWrite = await seedDb.LoadDocumentAsync<JournalTestState>(
            "default",
            CrdtRegistryEntry.GetRegistryKey("journal-doc", "seeded-doc-1"),
            CancellationToken.None);
        seedDocAfterNewNodeWrite.ShouldNotBeNull();
        seedDocAfterNewNodeWrite.Value.Data.DataMap.ShouldNotContainKey("NewNodeOnlyKey");
    }

    [IntegrationFact]
    public async Task DistributedCrdtStorageExtensions_IsPureMemoryStorage_UnwrapsAllDecorators_AndCheckpointServiceSkipsSeededMemoryStorage()
    {
        // Arrange
        await using var sp = BuildNode("SeededMemNode", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.CheckpointIntervalSeconds = 1;
                opt.JournalMode = CrdtJournalMode.InMemoryBuffer;
            });
            services.AddDistributedCrdtStorage<MemoryCrdtStorage>();
            services.AddDistributedCrdtSeedStorage<ReadOnlyEmptySeedStorage>();
        });

        var serializer = sp.GetRequiredService<ICrdtSerializer>();
        using var rawMemory = new MemoryCrdtStorage(serializer);
        var seedAdapter = new ReadOnlyEmptySeedStorage();
        using var seededMemory = new SeedFallbackDistributedCrdtStorageDecorator(rawMemory, seedAdapter);
        using var walBuffer = new InMemoryWriteAheadBuffer(
            Microsoft.Extensions.Options.Options.Create(new DistributedCrdtOptions()));
        using var bufferedSeededMemory = new BufferedDistributedCrdtStorageDecorator(seededMemory, walBuffer);
        var mockDurable = Mock.Of<IDistributedCrdtStorage>();
        using var seededDurable = new SeedFallbackDistributedCrdtStorageDecorator(mockDurable, seedAdapter);

        // Assert - Extension unwraps every combination of Buffered and SeedFallback decorators accurately
        ((IDistributedCrdtStorage?)null).IsPureMemoryStorage().ShouldBeFalse();
        rawMemory.IsPureMemoryStorage().ShouldBeTrue();
        seededMemory.IsPureMemoryStorage().ShouldBeTrue();
        bufferedSeededMemory.IsPureMemoryStorage().ShouldBeTrue();
        mockDurable.IsPureMemoryStorage().ShouldBeFalse();
        seededDurable.IsPureMemoryStorage().ShouldBeFalse();

        var observedCheckpointCycles = 0;
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (string.Equals(instrument.Meter.Name, "Ama.Enterprise.CRDT.Distributed.CrdtCheckpointService", StringComparison.Ordinal) &&
                string.Equals(instrument.Name, "crdt.checkpoint.cycles", StringComparison.Ordinal))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            for (int i = 0; i < tags.Length; i++)
            {
                if (string.Equals(tags[i].Key, "replica_id", StringComparison.Ordinal) &&
                    string.Equals(tags[i].Value as string, "SeededMemNode", StringComparison.Ordinal))
                {
                    Interlocked.Add(ref observedCheckpointCycles, (int)measurement);
                }
            }
        });
        meterListener.Start();

        // Act - Boot a node using MemoryCrdtStorage paired with read-only seed storage and run CrdtCheckpointService
        var initService = sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single();
        await StartHostedServiceAsync(initService);

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("SeededMemNode");
        scope.Storage.IsPureMemoryStorage().ShouldBeTrue();

        await scope.Orchestrator.CreateDocumentAsync("ephemeral-seeded-doc", "journal-doc", CancellationToken.None);
        await scope.Orchestrator.ApplyIntentAsync<JournalTestState>(
            "ephemeral-seeded-doc",
            new MapSetIntent("k1", "v1"),
            nameof(JournalTestState.DataMap),
            CancellationToken.None);

        var checkpointService = sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().Single();
        await StartHostedServiceAsync(checkpointService);
        await WaitUntilAsync(() => Volatile.Read(ref observedCheckpointCycles) >= 1, TimeSpan.FromSeconds(5));
        await checkpointService.StopAsync(CancellationToken.None);

        // Assert - Checkpoint service recognized the seeded MemoryCrdtStorage as ephemeral RAM and did not serialize duplicate checkpoints into it
        var primaryMemory = scope.ServiceProvider.GetRequiredService<MemoryCrdtStorage>();
        var savedBytes = await primaryMemory.LoadSerializedDocumentAsync(
            "default",
            CrdtRegistryEntry.GetRegistryKey("journal-doc", "ephemeral-seeded-doc"),
            CancellationToken.None);
        savedBytes.ShouldBeNull();
    }

    [IntegrationFact]
    public async Task CrdtWalCapacityLimiter_IsolatesWalCapacityAcrossIndependentHosts()
    {
        // Arrange - Two independent DI hosts with identical WalChannelCapacity = 2
        using var hostA = (ServiceProvider)BuildNode("HostWalA", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.JournalMode = CrdtJournalMode.InMemoryBuffer;
                opt.WalChannelCapacity = 2;
            });
        });

        using var hostB = (ServiceProvider)BuildNode("HostWalB", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.JournalMode = CrdtJournalMode.InMemoryBuffer;
                opt.WalChannelCapacity = 2;
            });
        });

        var scopeA = hostA.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("HostWalA");
        var scopeB = hostB.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("HostWalB");

        using var bufferA = scopeA.ServiceProvider.GetRequiredService<InMemoryWriteAheadBuffer>();
        using var bufferB = scopeB.ServiceProvider.GetRequiredService<InMemoryWriteAheadBuffer>();

        var opsA = new[]
        {
            new JournaledOperation("doc-a", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "HostWalA", ShardId = "default", ShardClock = 1 }),
            new JournaledOperation("doc-a", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "HostWalA", ShardId = "default", ShardClock = 2 })
        };

        var opsB = new[]
        {
            new JournaledOperation("doc-b", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "HostWalB", ShardId = "default", ShardClock = 1 }),
            new JournaledOperation("doc-b", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "HostWalB", ShardId = "default", ShardClock = 2 })
        };

        // Act - Fill Host A's WAL capacity completely (2 / 2 permits consumed)
        await bufferA.EnqueueAsync(opsA, CancellationToken.None);
        bufferA.PendingCount.ShouldBe(2);

        // Act - Host B must still be able to enqueue immediately without blocking on Host A's exhausted limiter
        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await bufferB.EnqueueAsync(opsB, timeoutCts.Token);

        // Assert
        bufferB.PendingCount.ShouldBe(2);
    }

    [IntegrationFact]
    public async Task StorageJournalForwarder_UnifiedGmvvTrim_IgnoresTopologyExcludedPeersAndPreservesOfflinePeerDeltaOps()
    {
        // Arrange - Local node has 6 operations on "default" with soft threshold = 5 and hard threshold = 100.
        // An excluded peer (denied by IScopeTopologyProvider) lags at v0, while an authorized offline peer is at v3.
        // With unified ICrdtJournalTrimService:
        // - The excluded peer at v0 is ignored (otherwise GMVV would be 0 and force aggressive local trim to 0 remaining!).
        // - The authorized offline peer at v3 sets GMVV = 3, trimming ops 1..3 and leaving ops 4..6 (count = 3 < soft threshold 5) intact!
        var excludedPeerNetworkId = Guid.NewGuid().ToString();
        var offlineAuthorizedPeerNetworkId = Guid.NewGuid().ToString();

        var topologyProviderMock = new Mock<Ama.Enterprise.CRDT.Distributed.Services.Sharding.IScopeTopologyProvider>();
        topologyProviderMock
            .Setup(p => p.CanAcceptScopeFromPeerAsync(It.IsAny<ScopeAccessContext>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
        topologyProviderMock
            .Setup(p => p.CanReplicateScopeToPeerAsync(It.IsAny<ScopeAccessContext>(), It.IsAny<CancellationToken>()))
            .Returns((ScopeAccessContext ctx, CancellationToken _) =>
                new ValueTask<bool>(!string.Equals(ctx.PeerNetworkId, excludedPeerNetworkId, StringComparison.Ordinal)));

        using var sp = (ServiceProvider)BuildNode("UnifiedTrimNode", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.ActiveSyncEnabled = false;
                opt.JournalSoftTrimThreshold = 5;
                opt.JournalHardTrimThreshold = 100;
                opt.MaintenanceIntervalSeconds = 3600;
                opt.CheckpointIntervalSeconds = 3600;
                opt.PeerEvictionTtlSeconds = 0;
            });

            services.Replace(ServiceDescriptor.Scoped(_ => topologyProviderMock.Object));
            services.AddSingleton<MemoryCrdtStorage>();
            services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
        });

        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("UnifiedTrimNode");
        await scope.Orchestrator.InitializeAsync(CancellationToken.None);
        await scope.Orchestrator.CreateDocumentAsync("unified-trim-doc", "journal-doc", CancellationToken.None);

        // Register excluded connected peer at v0 and authorized offline peer at v3
        scope.ClusterTracker.UpdatePeerState(
            "ExcludedPeer",
            excludedPeerNetworkId,
            new ShardVersionVectorMap { ["default"] = new DottedVersionVector() });

        scope.ClusterTracker.UpdatePeerState(
            "OfflineAuthorizedPeer",
            offlineAuthorizedPeerNetworkId,
            new ShardVersionVectorMap
            {
                ["default"] = new DottedVersionVector(
                    new Dictionary<string, long> { ["UnifiedTrimNode"] = 3 },
                    new Dictionary<string, ISet<long>>())
            });
        scope.ClusterTracker.RemovePeerByNetworkId(offlineAuthorizedPeerNetworkId);

        // Act - Apply 6 operations to cross the soft threshold (5) and trigger StorageJournalForwarder's unified GMVV trim
        for (int i = 1; i <= 6; i++)
        {
            await scope.Orchestrator.ApplyIntentAsync<JournalTestState>(
                "unified-trim-doc",
                new MapSetIntent($"k-{i}", $"v-{i}"),
                nameof(JournalTestState.DataMap),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        // Wait for background soft trim to complete
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!cts.IsCancellationRequested)
        {
            if (await sharedStorage.GetJournalCountAsync("default", CancellationToken.None) == 3L)
            {
                break;
            }

            await Task.Delay(25);
        }

        // Assert - Ops 1..3 were trimmed by GMVV=3, while ops 4..6 remain preserved for OfflineAuthorizedPeer
        var remainingOps = await sharedStorage.GetOperationsByRangeAsync("default", "UnifiedTrimNode", 0, 100, CancellationToken.None).ToListAsync();
        remainingOps.Count.ShouldBe(3);
        remainingOps.Select(o => o.Operation.ShardClock).ShouldBe([4L, 5L, 6L]);
    }

    [IntegrationFact]
    public async Task MemoryCrdtStorage_PartitionedClockOrderedJournal_SupportsOutOfOrderInsertsRangeDotsTrimWrapAroundAndDocumentDeletion()
    {
        // Arrange
        using var sp = (ServiceProvider)BuildNode("PartitionReplicaA");
        using var storage = ActivatorUtilities.CreateInstance<MemoryCrdtStorage>(sp);

        var duplicateId = Guid.NewGuid();
        var batch = new List<JournaledOperation>
        {
            // Out-of-order and duplicate-clock operations for ReplicaA on shard-1 across two documents
            new("journal-doc:doc-1", default(CrdtOperation) with { Id = duplicateId, ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 5, Clock = 5 }),
            new("journal-doc:doc-1", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 1, Clock = 1 }),
            new("journal-doc:doc-2", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 3, Clock = 3 }),
            new("journal-doc:doc-2", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 3, Clock = 4 }),
            new("journal-doc:doc-1", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 2, Clock = 2 }),
            new("journal-doc:doc-1", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 4, Clock = 4 }),
            // Duplicate operation ID should be ignored
            new("journal-doc:doc-1", default(CrdtOperation) with { Id = duplicateId, ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 5, Clock = 5 }),
            // Operations from ReplicaB on shard-1 and ReplicaA on shard-2 must remain strictly isolated
            new("journal-doc:doc-1", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaB", ShardId = "shard-1", ShardClock = 2, Clock = 1 }),
            new("journal-doc:doc-1", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaB", ShardId = "shard-1", ShardClock = 4, Clock = 2 }),
            new("journal-doc:doc-3", default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-2", ShardClock = 2, Clock = 1 })
        };

        // Act 1 - Append out-of-order batch
        await storage.AppendBatchAsync(batch, CancellationToken.None);

        // Assert 1 - Deduplicated count and clock-ordered range query (minShardClock, maxShardClock]
        (await storage.GetJournalCountAsync("shard-1", CancellationToken.None)).ShouldBe(8L);
        (await storage.GetJournalCountAsync("shard-2", CancellationToken.None)).ShouldBe(1L);

        var rangeOps = await storage.GetOperationsByRangeAsync("shard-1", "ReplicaA", 1, 4, CancellationToken.None).ToListAsync();
        rangeOps.Select(o => o.Operation.ShardClock).ShouldBe([2L, 3L, 3L, 4L]);
        rangeOps.All(o => o.Operation.ReplicaId == "ReplicaA").ShouldBeTrue();

        var emptyBoundaryRange = await storage.GetOperationsByRangeAsync("shard-1", "ReplicaA", 4, 4, CancellationToken.None).ToListAsync();
        emptyBoundaryRange.ShouldBeEmpty();

        // Assert 2 - Unsorted/duplicate dots lookup returns matching operations in ascending clock order without duplicates
        var dotOps = await storage.GetOperationsByDotsAsync("shard-1", "ReplicaA", [5L, 3L, 99L, 3L, 0L, 1L], CancellationToken.None).ToListAsync();
        dotOps.Select(o => o.Operation.ShardClock).ShouldBe([1L, 3L, 3L, 5L]);
        dotOps[1].Operation.Clock.ShouldBe(3L);
        dotOps[2].Operation.Clock.ShouldBe(4L);

        // Act 2 - Exercise ring-buffer growth, wrap-around front trimming, out-of-order insertion after wrap-around, and shrinking
        var burstOps = new List<CrdtOperation>(120);
        for (long clock = 6; clock <= 125; clock++)
        {
            burstOps.Add(default(CrdtOperation) with
            {
                Id = Guid.NewGuid(),
                ReplicaId = "ReplicaA",
                ShardId = "shard-1",
                ShardClock = clock,
                Clock = clock
            });
        }

        await storage.AppendAsync("doc-1", burstOps, CancellationToken.None);
        await storage.TrimAsync("shard-1", new Dictionary<string, long> { ["ReplicaA"] = 100 }, CancellationToken.None);

        // Append more items and an out-of-order item while head is wrapped mid-buffer
        await storage.AppendAsync(
            "doc-1",
            [
                default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 130, Clock = 130 },
                default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 112, Clock = 999 }
            ],
            CancellationToken.None);

        var wrappedRange = await storage.GetOperationsByRangeAsync("shard-1", "ReplicaA", 110, 114, CancellationToken.None).ToListAsync();
        wrappedRange.Select(o => o.Operation.ShardClock).ShouldBe([111L, 112L, 112L, 113L, 114L]);

        // Act 3 - Delete doc-1 from shard-1 (leaving ReplicaA ops for doc-2 had they not been trimmed; add one doc-2 op first to verify compaction order)
        await storage.AppendAsync(
            "journal-doc:doc-2",
            [
                default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 105, Clock = 105 },
                default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", ShardId = "shard-1", ShardClock = 128, Clock = 128 }
            ],
            CancellationToken.None);

        await storage.DeleteDocumentAsync("shard-1", "journal-doc:doc-1", CancellationToken.None);

        // Assert 3 - Only doc-2 operations remain on shard-1 in ascending clock order, and shard-2 remains untouched
        var survivingShard1Ops = await storage.GetOperationsByRangeAsync("shard-1", "ReplicaA", 0, 200, CancellationToken.None).ToListAsync();
        survivingShard1Ops.Select(o => o.Operation.ShardClock).ShouldBe([105L, 128L]);
        (await storage.GetJournalCountAsync("shard-1", CancellationToken.None)).ShouldBe(2L);
        (await storage.GetJournalCountAsync("shard-2", CancellationToken.None)).ShouldBe(1L);
    }

    public async ValueTask DisposeAsync()
    {
        List<IHostedService> servicesToStop;
        lock (startedHostedServices)
        {
            servicesToStop = startedHostedServices.ToList();
            startedHostedServices.Clear();
        }

        for (var i = servicesToStop.Count - 1; i >= 0; i--)
        {
            var hostedService = servicesToStop[i];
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

        List<ServiceProvider> providersToDispose;
        lock (serviceProviders)
        {
            providersToDispose = serviceProviders.ToList();
            serviceProviders.Clear();
        }

        for (var i = providersToDispose.Count - 1; i >= 0; i--)
        {
            var provider = providersToDispose[i];
            try
            {
                await provider.DisposeAsync();
            }
            catch
            {
            }
        }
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
            opt.ActiveSyncDebounceMilliseconds = 0;
            opt.MaintenanceIntervalSeconds = 120;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddDistributedCrdtReplica(replicaId);

        services.AddCrdt()
                .AddCrdtAotContext(new JournalTestAotContext())
                .AddCrdtJsonTypeInfoResolver(JournalTestJsonContext.Default);

        services.AddDistributedDocumentType<JournalTestState>("journal-doc");
        services.AddDistributedCrdtReplica(replicaId, "TestMesh");
        services.AddSingleton(Mock.Of<IP2pAlgorithm>());

        configureExtra?.Invoke(services);

        var provider = services.BuildServiceProvider();
        lock (serviceProviders)
        {
            serviceProviders.Add(provider);
        }

        return provider;
    }

    private async Task StartHostedServiceAsync(IHostedService hostedService)
    {
        ArgumentNullException.ThrowIfNull(hostedService);

        await hostedService.StartAsync(CancellationToken.None);
        lock (startedHostedServices)
        {
            startedHostedServices.Add(hostedService);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout, int pollIntervalMilliseconds = 15)
    {
        ArgumentNullException.ThrowIfNull(condition);

        using var cts = new CancellationTokenSource(timeout);
        while (!cts.IsCancellationRequested)
        {
            if (condition())
            {
                return;
            }

            try
            {
                await Task.Delay(pollIntervalMilliseconds, cts.Token);
            }
            catch (OperationCanceledException) when (cts.IsCancellationRequested)
            {
                break;
            }
        }

        condition().ShouldBeTrue($"Condition was not met within {timeout.TotalMilliseconds}ms.");
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout, int pollIntervalMilliseconds = 15)
    {
        ArgumentNullException.ThrowIfNull(condition);

        using var cts = new CancellationTokenSource(timeout);
        while (!cts.IsCancellationRequested)
        {
            if (await condition())
            {
                return;
            }

            try
            {
                await Task.Delay(pollIntervalMilliseconds, cts.Token);
            }
            catch (OperationCanceledException) when (cts.IsCancellationRequested)
            {
                break;
            }
        }

        (await condition()).ShouldBeTrue($"Condition was not met within {timeout.TotalMilliseconds}ms.");
    }

    private sealed class ReadOnlyEmptySeedStorage : IDistributedCrdtReadOnlyStorage
    {
        public Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
            => Task.FromResult<ShardVersionVectorMap?>(null);

        public Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
            => Task.FromResult<ClusterStateSnapshotDto?>(null);

        public Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default)
            where TState : class, new()
            => Task.FromResult<CrdtDocument<TState>?>(null);

        public async IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }
}