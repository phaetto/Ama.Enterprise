namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using Ama.CRDT.Attributes;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;

[CrdtAotType(typeof(DocumentOrchestratorIntegrationTests.DynamicTestState))]
[CrdtAotType(typeof(DocumentOrchestratorIntegrationTests.AlternateTestState))]
public sealed partial class DynamicTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(DocumentOrchestratorIntegrationTests.DynamicTestState))]
[JsonSerializable(typeof(CrdtDocument<DocumentOrchestratorIntegrationTests.DynamicTestState>))]
[JsonSerializable(typeof(DocumentOrchestratorIntegrationTests.AlternateTestState))]
[JsonSerializable(typeof(CrdtDocument<DocumentOrchestratorIntegrationTests.AlternateTestState>))]
public sealed partial class DynamicTestJsonContext : JsonSerializerContext
{
}

public sealed class DocumentOrchestratorIntegrationTests : IAsyncDisposable
{
    private readonly IList<ServiceProvider> serviceProviders = new List<ServiceProvider>();
    private readonly IList<IHostedService> startedHostedServices = new List<IHostedService>();

    public sealed class DynamicTestState : IEquatable<DynamicTestState>
    {
        public string Id { get; set; } = "default";
        public int Value { get; set; }

        public bool Equals(DynamicTestState? other)
        {
            if (other is null)
            {
                return false;
            }

            if (ReferenceEquals(this, other))
            {
                return true;
            }

            return string.Equals(Id, other.Id, StringComparison.Ordinal) && Value == other.Value;
        }

        public override bool Equals(object? obj) => Equals(obj as DynamicTestState);

        public override int GetHashCode() => HashCode.Combine(Id, Value);
    }

    public sealed class AlternateTestState : IEquatable<AlternateTestState>
    {
        public string Id { get; set; } = "default";
        public string Label { get; set; } = string.Empty;

        public bool Equals(AlternateTestState? other)
        {
            if (other is null)
            {
                return false;
            }

            if (ReferenceEquals(this, other))
            {
                return true;
            }

            return string.Equals(Id, other.Id, StringComparison.Ordinal) &&
                   string.Equals(Label, other.Label, StringComparison.Ordinal);
        }

        public override bool Equals(object? obj) => Equals(obj as AlternateTestState);

        public override int GetHashCode() => HashCode.Combine(Id, Label);
    }

    [IntegrationFact]
    public async Task Orchestrator_ShouldIsolateShards_WhenDeletingDocuments()
    {
        // Arrange
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        var sp = BuildNode(s => 
        {
            s.Replace(ServiceDescriptor.Singleton(mockStorage.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        await orchestrator.CreateDocumentAsync("doc-shard-1", "dynamic-type", CancellationToken.None);
        await orchestrator.CreateDocumentAsync("doc-shard-2", "dynamic-type", CancellationToken.None);

        // Act - Assume document Id represents its default shard isolation mapping bounds
        await orchestrator.DeleteDocumentAsync("doc-shard-1", CancellationToken.None);

        // Assert - Validates ShardID properties route target structures properly natively 
        mockStorage.Verify(x => x.DeleteDocumentAsync(It.IsAny<string>(), "doc-shard-1", It.IsAny<CancellationToken>()), Times.Once);
        mockStorage.Verify(x => x.DeleteDocumentAsync(It.IsAny<string>(), "doc-shard-2", It.IsAny<CancellationToken>()), Times.Never);
        
        var remainingDocs = orchestrator.GetActiveDocuments();
        remainingDocs.Any(d => d.DocumentId == "doc-shard-1").ShouldBeFalse();
        remainingDocs.Any(d => d.DocumentId == "doc-shard-2").ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task Orchestrator_ShouldDynamicallyCreateAndTrackDocuments()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        // Act
        await orchestrator.CreateDocumentAsync("dynamic-doc-1", "dynamic-type", CancellationToken.None);

        // Assert
        var doc = orchestrator.TryGetLocalDocument<DynamicTestState>("dynamic-doc-1");
        doc.ShouldNotBeNull();
        doc!.DocumentId.ShouldBe("dynamic-doc-1");

        var allDocs = orchestrator.GetActiveDocuments();
        allDocs.Any(d => d.DocumentId == "dynamic-doc-1").ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task Orchestrator_ShouldTombstoneAndDeleteDocuments_AcrossStorage()
    {
        // Arrange
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        var sp = BuildNode(s => 
        {
            s.Replace(ServiceDescriptor.Singleton(mockStorage.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        await orchestrator.CreateDocumentAsync("doc-to-delete", "dynamic-type", CancellationToken.None);
        
        orchestrator.TryGetLocalDocument<DynamicTestState>("doc-to-delete").ShouldNotBeNull();

        // Act
        await orchestrator.DeleteDocumentAsync("doc-to-delete", CancellationToken.None);

        // Assert
        var deletedDoc = orchestrator.TryGetLocalDocument<DynamicTestState>("doc-to-delete");
        deletedDoc.ShouldBeNull();
        
        var registryDocs = (await orchestrator.Registry.GetDocumentAsync()).Data!.Documents;
        registryDocs.TryGetValue(CrdtRegistryEntry.GetRegistryKey("dynamic-type", "doc-to-delete"), out var entry).ShouldBeTrue();
        entry!.IsDeleted.ShouldBeTrue();

        mockStorage.Verify(x => x.DeleteDocumentAsync(It.IsAny<string>(), "doc-to-delete", It.IsAny<CancellationToken>()), Times.Once);
    }

    [IntegrationFact]
    public async Task Orchestrator_ShouldIsolateSameDocumentId_AcrossDifferentDocumentTypes()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        const string sharedId = "shared-doc-id";

        // Act - Create two documents with the exact same ID but different types
        await orchestrator.CreateDocumentAsync(sharedId, "dynamic-type", CancellationToken.None);
        await orchestrator.CreateDocumentAsync(sharedId, "alternate-type", CancellationToken.None);

        await orchestrator.ApplyIntentAsync<DynamicTestState>(sharedId, new Ama.CRDT.Models.Intents.SetIntent(42), nameof(DynamicTestState.Value), CancellationToken.None);
        await orchestrator.ApplyIntentAsync<AlternateTestState>(sharedId, new Ama.CRDT.Models.Intents.SetIntent("hello-world"), nameof(AlternateTestState.Label), CancellationToken.None);

        // Assert - Both documents exist simultaneously without colliding
        var dynamicDoc = orchestrator.TryGetLocalDocument<DynamicTestState>(sharedId);
        var alternateDoc = orchestrator.TryGetLocalDocument<AlternateTestState>(sharedId);

        dynamicDoc.ShouldNotBeNull();
        alternateDoc.ShouldNotBeNull();
        dynamicDoc!.TypeAlias.ShouldBe("dynamic-type");
        alternateDoc!.TypeAlias.ShouldBe("alternate-type");

        var dynamicState = await orchestrator.GetDocumentStateAsync<DynamicTestState>(sharedId, CancellationToken.None);
        var alternateState = await orchestrator.GetDocumentStateAsync<AlternateTestState>(sharedId, CancellationToken.None);

        dynamicState.Data.Value.ShouldBe(42);
        alternateState.Data.Label.ShouldBe("hello-world");

        // Act 2 - Delete only the DynamicTestState document with sharedId
        await orchestrator.DeleteDocumentAsync(sharedId, "dynamic-type", CancellationToken.None);

        // Assert 2 - DynamicTestState is deleted while AlternateTestState remains intact
        orchestrator.TryGetLocalDocument<DynamicTestState>(sharedId).ShouldBeNull();
        orchestrator.TryGetLocalDocument<AlternateTestState>(sharedId).ShouldNotBeNull();
    }

    [IntegrationFact]
    public async Task Orchestrator_ShouldIgnoreUnmappedTypeAliases_WithoutCrashing()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        // Act
        await orchestrator.CreateDocumentAsync("unknown-doc", "missing-type", CancellationToken.None);

        // Assert
        var doc = orchestrator.GetActiveDocuments().FirstOrDefault(d => d.DocumentId == "unknown-doc");
        doc.ShouldBeNull(); // It should ignore unmapped aliases without application faults.
    }

    [IntegrationFact]
    public async Task Orchestrator_ResolveOrPromoteLocalDocumentAsync_ShouldRefusePromotionForTombstonedDocument()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("tombstoned-doc", "dynamic-type", CancellationToken.None);

        await orchestrator.DeleteDocumentAsync("tombstoned-doc", CancellationToken.None);

        // Act - Attempt to lazily promote a document that was already deleted in the registry
        var promoted = await orchestrator.ResolveOrPromoteLocalDocumentAsync("tombstoned-doc", "dynamic-type", CancellationToken.None);

        // Assert
        promoted.ShouldBeNull();
        orchestrator.TryGetLocalDocument<DynamicTestState>("tombstoned-doc").ShouldBeNull();
    }

    [IntegrationFact]
    public async Task Orchestrator_ReevaluateTopologyAsync_ShouldDemoteNonLocalDocuments_WhilePreservingSharedLocalShardDvv()
    {
        // Arrange
        var mockDistribution = new Mock<IShardDistributionManager>();
        bool shardRemoteIsLocal = true;

        mockDistribution.Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) =>
            {
                if (shardId == "remote-shard")
                {
                    return new ValueTask<bool>(shardRemoteIsLocal);
                }
                return new ValueTask<bool>(true);
            });

        var mockShardIdProvider = new Mock<Ama.CRDT.Services.Providers.IShardIdProvider>();
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<CrdtRegistryState>>()))
            .Returns((CrdtDocument<CrdtRegistryState> doc) => "system-document-registry");
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<DynamicTestState>>()))
            .Returns((CrdtDocument<DynamicTestState> doc) => doc.Data.Id.StartsWith("remote-", StringComparison.Ordinal) ? "remote-shard" : "local-shard");
        mockShardIdProvider.Setup(p => p.GetShardId<DynamicTestState>(It.IsAny<IComparable>()))
            .Returns((IComparable id) => id.ToString()!.StartsWith("remote-", StringComparison.Ordinal) ? "remote-shard" : "local-shard");
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<IComparable>(), It.IsAny<Type>()))
            .Returns((IComparable id, Type _) => id.ToString()!.StartsWith("remote-", StringComparison.Ordinal) ? "remote-shard" : "local-shard");

        var sp = BuildNode(s =>
        {
            s.Replace(ServiceDescriptor.Scoped(_ => mockDistribution.Object));
            s.Replace(ServiceDescriptor.Singleton(_ => mockShardIdProvider.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var dvvManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        await orchestrator.CreateDocumentAsync("remote-doc-1", "dynamic-type", CancellationToken.None);
        await orchestrator.CreateDocumentAsync("local-doc-1", "dynamic-type", CancellationToken.None);

        orchestrator.TryGetLocalDocument<DynamicTestState>("remote-doc-1").ShouldNotBeNull();
        orchestrator.TryGetLocalDocument<DynamicTestState>("local-doc-1").ShouldNotBeNull();

        // Act - Simulate cluster ring change where "remote-shard" is no longer local
        shardRemoteIsLocal = false;
        await orchestrator.ReevaluateTopologyAsync(CancellationToken.None);

        // Assert - "remote-doc-1" is demoted from active memory and its non-local shard DVV is evicted from memory,
        // while its checkpoint remains in storage so re-promotion restores its causal version vector.
        orchestrator.TryGetLocalDocument<DynamicTestState>("remote-doc-1").ShouldBeNull();
        orchestrator.TryGetLocalDocument<DynamicTestState>("local-doc-1").ShouldNotBeNull();

        var dvvSnap = await dvvManager.GetFullSnapshotAsync(CancellationToken.None);
        dvvSnap.ContainsKey("remote-shard").ShouldBeFalse();
        dvvSnap.ContainsKey("local-shard").ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task Orchestrator_TryGetShardIdAsync_ResolvesRegistryAndRemoteRegistryEntries_AndClearsCacheOnDelete()
    {
        // Arrange
        var mockDistribution = new Mock<IShardDistributionManager>();
        mockDistribution.Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) => new ValueTask<bool>(shardId == "system-document-registry"));
        mockDistribution.Setup(d => d.GetTargetNodesForShardAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Array.Empty<string>());

        var mockShardIdProvider = new Mock<Ama.CRDT.Services.Providers.IShardIdProvider>();
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<CrdtRegistryState>>()))
            .Returns((CrdtDocument<CrdtRegistryState> doc) => "system-document-registry");
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<DynamicTestState>>()))
            .Returns((CrdtDocument<DynamicTestState> doc) => $"custom-shard-{doc.Data.Id}");
        mockShardIdProvider.Setup(p => p.GetShardId<DynamicTestState>(It.IsAny<IComparable>()))
            .Returns((IComparable id) => $"custom-shard-{id}");
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<IComparable>(), It.IsAny<Type>()))
            .Returns((IComparable id, Type _) => $"custom-shard-{id}");

        var sp = BuildNode(s =>
        {
            s.Replace(ServiceDescriptor.Scoped(_ => mockDistribution.Object));
            s.Replace(ServiceDescriptor.Singleton(_ => mockShardIdProvider.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        // Act & Assert 1 - Registry shard ID resolves directly
        var registryShardId = await orchestrator.TryGetShardIdAsync("system-document-registry", CancellationToken.None);
        registryShardId.ShouldBe("system-document-registry");

        // Act & Assert 2 - Create a document whose shard is remote (so it is in Registry, but not in activeDocuments)
        await orchestrator.CreateDocumentAsync("remote-only-doc", "dynamic-type", CancellationToken.None);

        orchestrator.TryGetLocalDocument<DynamicTestState>("remote-only-doc").ShouldBeNull();
        var resolvedShardId = await orchestrator.TryGetShardIdAsync("remote-only-doc", CancellationToken.None);
        resolvedShardId.ShouldBe("custom-shard-remote-only-doc");

        // Act & Assert 3 - Deleting the document clears the shard ID cache and returns null for tombstoned entry
        await orchestrator.DeleteDocumentAsync("remote-only-doc", CancellationToken.None);

        var afterDeleteShardId = await orchestrator.TryGetShardIdAsync("remote-only-doc", CancellationToken.None);
        afterDeleteShardId.ShouldBeNull();
    }

    [IntegrationFact]
    public async Task Orchestrator_ApplyPatchAsync_WhenShardIsRemote_ForwardsDirectToTargetReplicaAndBroadcasts()
    {
        // Arrange
        var remotePeerGuid = Guid.NewGuid();
        var mockSender = new Mock<IDirectMessageSender>();
        var capturedDirectSends = new List<ReadOnlyMemory<byte>>();
        mockSender.Setup(s => s.SendDirectAsync(It.Is<P2p.Models.Core.PeerId>(p => p.Value == remotePeerGuid), Capture.In(capturedDirectSends), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var mockP2p = new Mock<IP2pAlgorithm>();
        mockP2p.SetReturnsDefault(Task.CompletedTask);

        var mockDistribution = new Mock<IShardDistributionManager>();
        mockDistribution.Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) => new ValueTask<bool>(shardId == "system-document-registry"));
        mockDistribution.Setup(d => d.GetTargetNodesForShardAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new[] { "ReplicaB" });

        var sp = BuildNode(s =>
        {
            s.Replace(ServiceDescriptor.Scoped(_ => mockDistribution.Object));
            s.AddSingleton(mockSender.Object);
            s.Replace(ServiceDescriptor.Singleton(mockP2p.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        scope.ClusterTracker.UpdatePeerState("ReplicaB", remotePeerGuid.ToString(), new ShardVersionVectorMap());

        var dummyOp = default(CrdtOperation) with { Id = Guid.NewGuid(), ReplicaId = "ReplicaA", JsonPath = "$.value", ShardId = "default", ShardClock = 1 };
        var patch = new CrdtPatch([dummyOp]);

        // Act
        await orchestrator.ApplyPatchAsync<DynamicTestState>("remote-patch-doc", patch, CancellationToken.None);

        // Assert - Sent directly to ReplicaB's PeerId and broadcasted to the mesh
        capturedDirectSends.Count.ShouldBe(1);
        var serializer = sp.GetRequiredService<Ama.CRDT.Services.Serialization.ICrdtSerializer>();
        var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(capturedDirectSends[0].ToArray());
        wrapper.DocumentId.ShouldBe("remote-patch-doc");
        wrapper.MessageType.ShouldBe("CrdtPatch");
        wrapper.DocumentTypeAlias.ShouldBe("dynamic-type");

        mockP2p.Verify(p => p.BroadcastAsync(It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [IntegrationFact]
    public async Task Orchestrator_InitializationStage_ShouldTransitionFromNotStartedToInitializingToInitialized()
    {
        // Arrange
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var enteredLoadDocument = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var mockStorage = new Mock<IDistributedCrdtStorage>();
        mockStorage.Setup(s => s.LoadDocumentAsync<CrdtRegistryState>(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                enteredLoadDocument.TrySetResult();
                await tcs.Task;
                return (CrdtDocument<CrdtRegistryState>?)null;
            });

        var sp = BuildNode(s =>
        {
            s.Replace(ServiceDescriptor.Singleton(mockStorage.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        // Assert initial stage
        orchestrator.InitializationStage.ShouldBe(OrchestratorInitializationStage.NotStarted);

        // Act
        var initTask = orchestrator.InitializeAsync(CancellationToken.None);
        await enteredLoadDocument.Task;

        // Assert Initializing stage
        orchestrator.InitializationStage.ShouldBe(OrchestratorInitializationStage.Initializing);

        tcs.SetResult();
        await initTask;

        // Assert Initialized stage
        orchestrator.InitializationStage.ShouldBe(OrchestratorInitializationStage.Initialized);
    }

    [IntegrationFact]
    public async Task CrdtInitializationService_ShouldRetryOnTransientFailure_AndSucceed()
    {
        // Arrange
        int attempts = 0;
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        mockStorage.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                attempts++;
                if (attempts < 3)
                {
                    throw new InvalidOperationException("Transient storage error.");
                }
                return Task.FromResult<ShardVersionVectorMap?>(null);
            });
        mockStorage.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
            .Returns(AsyncEnumerable.Empty<JournaledOperation>());

        var sp = BuildNode(s =>
        {
            s.Configure<DistributedCrdtOptions>(o =>
            {
                o.InitializationMaxRetries = 3;
                o.InitializationRetryDelayMilliseconds = 10;
            });
            s.Replace(ServiceDescriptor.Singleton(mockStorage.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single());

        // Act
        await initService.StartAsync(CancellationToken.None);

        // Assert
        attempts.ShouldBe(3);
        scope.Orchestrator.InitializationStage.ShouldBe(OrchestratorInitializationStage.Initialized);
    }

    [IntegrationFact]
    public async Task CrdtInitializationService_ShouldThrowAndStopApplication_WhenAllRetriesFail()
    {
        // Arrange
        int attempts = 0;
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        mockStorage.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                attempts++;
                throw new InvalidOperationException("Persistent storage failure.");
            });

        var mockLifetime = new Mock<IHostApplicationLifetime>();

        var sp = BuildNode(s =>
        {
            s.Configure<DistributedCrdtOptions>(o =>
            {
                o.InitializationMaxRetries = 3;
                o.InitializationRetryDelayMilliseconds = 5;
            });
            s.Replace(ServiceDescriptor.Singleton(mockStorage.Object));
            s.AddSingleton(mockLifetime.Object);
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single());

        // Act & Assert
        await Should.ThrowAsync<InvalidOperationException>(() => initService.StartAsync(CancellationToken.None));

        attempts.ShouldBe(3);
        mockLifetime.Verify(l => l.StopApplication(), Times.Once);
        scope.Orchestrator.InitializationStage.ShouldBe(OrchestratorInitializationStage.NotStarted);
    }

    [IntegrationFact]
    public async Task Orchestrator_InitializeAsync_WhenCalledMultipleTimes_IsIdempotentAndPreservesActiveRegistryState()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        var originalRegistryInstance = orchestrator.Registry;

        await orchestrator.CreateDocumentAsync("idempotent-doc", "dynamic-type", CancellationToken.None);
        await orchestrator.ApplyIntentAsync<DynamicTestState>("idempotent-doc", new Ama.CRDT.Models.Intents.SetIntent(77), nameof(DynamicTestState.Value), CancellationToken.None);

        // Act - Call InitializeAsync a second and third time on an already initialized orchestrator
        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.InitializeAsync(CancellationToken.None);

        // Assert - Registry reference and active documents are preserved without being overwritten
        orchestrator.InitializationStage.ShouldBe(OrchestratorInitializationStage.Initialized);
        orchestrator.Registry.ShouldBeSameAs(originalRegistryInstance);

        var existingDoc = orchestrator.TryGetLocalDocument<DynamicTestState>("idempotent-doc");
        existingDoc.ShouldNotBeNull();
        var state = await existingDoc!.GetDocumentAsync(CancellationToken.None);
        state.Data.Value.ShouldBe(77);
    }

    [IntegrationFact]
    public async Task DistributedCrdtDocument_EstimateMemoryFootprintAsync_BreaksDownDataMetadataAndShardDvvBytes()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);
        await orchestrator.CreateDocumentAsync("footprint-doc", "AlternateTestState" == nameof(AlternateTestState) ? "alternate-type" : "dynamic-type", CancellationToken.None);

        var doc = orchestrator.TryGetLocalDocument<AlternateTestState>("footprint-doc")!;
        var baselineFootprint = await doc.EstimateMemoryFootprintAsync(CancellationToken.None);

        // Act - Apply a large string payload to increase both DataBytes and MetadataBytes/ShardVersionVectorBytes
        var largeString = new string('X', 4096);
        await orchestrator.ApplyIntentAsync<AlternateTestState>("footprint-doc", new Ama.CRDT.Models.Intents.SetIntent(largeString), nameof(AlternateTestState.Label), CancellationToken.None);

        var updatedFootprint = await doc.EstimateMemoryFootprintAsync(CancellationToken.None);
        var estimatedObjectSize = await doc.EstimateObjectSizeAsync(CancellationToken.None);

        // Assert
        updatedFootprint.DataBytes.ShouldBeGreaterThan(baselineFootprint.DataBytes + 8000);
        updatedFootprint.MetadataBytes.ShouldBeGreaterThan(0);
        updatedFootprint.DataAndMetadataBytes.ShouldBe(32L + updatedFootprint.DataBytes + updatedFootprint.MetadataBytes);
        updatedFootprint.WholeDocumentBytes.ShouldBeGreaterThan(updatedFootprint.DataAndMetadataBytes);
        updatedFootprint.ShardVersionVectorBytes.ShouldBeGreaterThan(0);
        estimatedObjectSize.ShouldBe(updatedFootprint.WholeDocumentBytes);
    }

    [IntegrationFact]
    public async Task Orchestrator_DeleteThenRecreateSameDocumentId_RestoresActiveDocumentWithCleanInitialState()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        const string docId = "reincarnated-doc";
        await orchestrator.CreateDocumentAsync(docId, "dynamic-type", CancellationToken.None);
        await orchestrator.ApplyIntentAsync<DynamicTestState>(docId, new Ama.CRDT.Models.Intents.SetIntent(999), nameof(DynamicTestState.Value), CancellationToken.None);

        var initialDoc = await orchestrator.GetDocumentStateAsync<DynamicTestState>(docId, CancellationToken.None);
        initialDoc.Data.Value.ShouldBe(999);

        // Checkpoint so the old state is persisted to storage before deletion
        await orchestrator.TryGetLocalDocument<DynamicTestState>(docId)!.CheckpointAsync(CancellationToken.None);

        // Act 1 - Delete the document (tombstones registry entry and purges storage)
        await orchestrator.DeleteDocumentAsync(docId, "dynamic-type", CancellationToken.None);
        (await orchestrator.DocumentExistsAsync<DynamicTestState>(docId, CancellationToken.None)).ShouldBeFalse();
        orchestrator.TryGetLocalDocument<DynamicTestState>(docId).ShouldBeNull();

        // Act 2 - Recreate the exact same document ID and type alias
        await orchestrator.CreateDocumentAsync(docId, "dynamic-type", CancellationToken.None);

        // Assert - Document is promoted again, is no longer marked deleted, and starts with a fresh state (not the deleted 999 checkpoint)
        (await orchestrator.DocumentExistsAsync<DynamicTestState>(docId, CancellationToken.None)).ShouldBeTrue();
        var recreatedLocalDoc = orchestrator.TryGetLocalDocument<DynamicTestState>(docId);
        recreatedLocalDoc.ShouldNotBeNull();

        var recreatedState = await orchestrator.GetDocumentStateAsync<DynamicTestState>(docId, CancellationToken.None);
        recreatedState.Data.Value.ShouldBe(0);

        await orchestrator.ApplyIntentAsync<DynamicTestState>(docId, new Ama.CRDT.Models.Intents.SetIntent(123), nameof(DynamicTestState.Value), CancellationToken.None);
        (await orchestrator.GetDocumentStateAsync<DynamicTestState>(docId, CancellationToken.None)).Data.Value.ShouldBe(123);
    }

    [IntegrationFact]
    public async Task OrchestratorCommandStripePool_ShouldMultiplexConcurrentScopes_AndFlushCleanly()
    {
        // Arrange
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();

        stripePool.StripeCount.ShouldBeGreaterThanOrEqualTo(4);

        const int scopeCount = 24;
        var tasks = new Task[scopeCount];

        // Act - Concurrently initialize, create documents, re-evaluate topology, and flush across 24 scopes sharing the striped pool
        for (int i = 0; i < scopeCount; i++)
        {
            var scopeIndex = i;
            tasks[i] = Task.Run(async () =>
            {
                var scopeId = $"user-scope-{scopeIndex}";
                var scope = await scopeManager.GetOrCreateScopeAsync(scopeId, "ReplicaA", CancellationToken.None);
                var orchestrator = scope.Orchestrator;

                await orchestrator.CreateDocumentAsync($"doc-{scopeIndex}-a", "dynamic-type", CancellationToken.None);
                await orchestrator.CreateDocumentAsync($"doc-{scopeIndex}-b", "dynamic-type", IntentDeliveryMode.FireAndForget, CancellationToken.None);
                await orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.FireAndForget, CancellationToken.None);
                await orchestrator.FlushAsync(CancellationToken.None);

                await orchestrator.ApplyIntentAsync<DynamicTestState>(
                    $"doc-{scopeIndex}-a",
                    new Ama.CRDT.Models.Intents.SetIntent(scopeIndex * 10),
                    nameof(DynamicTestState.Value),
                    CancellationToken.None);

                await orchestrator.FlushAsync(CancellationToken.None);
            });
        }

        await Task.WhenAll(tasks);

        // Assert
        stripePool.PendingCommandCount.ShouldBe(0);

        for (int i = 0; i < scopeCount; i++)
        {
            var scopeId = $"user-scope-{i}";
            scopeManager.TryGetScope(scopeId, out var scope).ShouldBeTrue();
            scope.ShouldNotBeNull();

            var orchestrator = scope!.Orchestrator;
            orchestrator.InitializationStage.ShouldBe(OrchestratorInitializationStage.Initialized);

            var docA = orchestrator.TryGetLocalDocument<DynamicTestState>($"doc-{i}-a");
            var docB = orchestrator.TryGetLocalDocument<DynamicTestState>($"doc-{i}-b");
            docA.ShouldNotBeNull();
            docB.ShouldNotBeNull();

            var stateA = await orchestrator.GetDocumentStateAsync<DynamicTestState>($"doc-{i}-a", CancellationToken.None);
            stateA.Data.Value.ShouldBe(i * 10);
        }
    }

    [IntegrationFact]
    public async Task DistributedCrdtDocument_ActiveSync_ShouldNotStarveUnderSustainedWrites_UsingFixedWindowThrottle()
    {
        // Arrange
        var observer = new RecordingPatchObserver();
        var sp = BuildNode(s =>
        {
            s.Configure<DistributedCrdtOptions>(o =>
            {
                o.ActiveSyncEnabled = true;
                o.ActiveSyncDebounceMilliseconds = 60;
                o.ActiveSyncMaxBatchSize = 0; // Isolate pure fixed-window time throttling
            });
            s.AddSingleton<IDocumentPatchObserver>(observer);
        });

        var options = sp.GetRequiredService<IOptions<DistributedCrdtOptions>>().Value;
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        const string docId = "hot-fixed-window-doc";
        await orchestrator.CreateDocumentAsync(docId, "dynamic-type", CancellationToken.None);

        var doc = orchestrator.TryGetLocalDocument<DynamicTestState>(docId)!;
        var writeCadence = TimeSpan.FromMilliseconds(Math.Max(1, options.ActiveSyncDebounceMilliseconds / 4));
        const int totalWrites = 20;

        // Act - Continuously write faster than ActiveSyncDebounceMilliseconds.
        // Under trailing-edge debounce, every write would reset the timer and zero batches would flush during the loop.
        for (int i = 1; i <= totalWrites; i++)
        {
            await orchestrator.ApplyIntentAsync<DynamicTestState>(
                docId,
                new Ama.CRDT.Models.Intents.SetIntent(i),
                nameof(DynamicTestState.Value),
                CancellationToken.None);

            await Task.Delay(writeCadence, CancellationToken.None);
        }

        // Assert - Multiple fixed-window flushes must have occurred during sustained writes without waiting for traffic to pause
        var batchesDuringSustainedWrites = observer.GetRecordedBatchSizes(docId);
        batchesDuringSustainedWrites.Count.ShouldBeGreaterThanOrEqualTo(2);

        // Flush any remaining trailing operations and verify exact operation accounting
        await doc.FlushAsync(CancellationToken.None);
        var allBatches = observer.GetRecordedBatchSizes(docId);
        allBatches.Sum().ShouldBe(totalWrites);
    }

    [IntegrationFact]
    public async Task DistributedCrdtDocument_ActiveSync_ShouldFlushImmediatelyWhenMaxBatchSizeIsReached()
    {
        // Arrange
        var observer = new RecordingPatchObserver();
        var sp = BuildNode(s =>
        {
            s.Configure<DistributedCrdtOptions>(o =>
            {
                o.ActiveSyncEnabled = true;
                o.ActiveSyncDebounceMilliseconds = 5_000; // Long window so timer does not fire during the test
                o.ActiveSyncMaxBatchSize = 10;
            });
            s.AddSingleton<IDocumentPatchObserver>(observer);
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync(CancellationToken.None);

        const string docId = "hot-max-batch-doc";
        await orchestrator.CreateDocumentAsync(docId, "dynamic-type", CancellationToken.None);

        var doc = orchestrator.TryGetLocalDocument<DynamicTestState>(docId)!;

        // Act 1 - Apply 25 writes; batches of 10 should flush immediately without waiting for the 5s window
        for (int i = 1; i <= 25; i++)
        {
            await orchestrator.ApplyIntentAsync<DynamicTestState>(
                docId,
                new Ama.CRDT.Models.Intents.SetIntent(i),
                nameof(DynamicTestState.Value),
                CancellationToken.None);
        }

        // Assert 1 - Exactly 2 full batches of 10 flushed immediately, with 5 ops remaining buffered
        var immediateBatches = observer.GetRecordedBatchSizes(docId);
        immediateBatches.Count.ShouldBe(2);
        immediateBatches[0].ShouldBe(10);
        immediateBatches[1].ShouldBe(10);

        // Act 2 - Flush remaining 5 buffered operations explicitly
        await doc.FlushAsync(CancellationToken.None);

        // Assert 2 - Remaining 5 operations are flushed cleanly as a 3rd batch
        var afterFlushBatches = observer.GetRecordedBatchSizes(docId);
        afterFlushBatches.Count.ShouldBe(3);
        afterFlushBatches[2].ShouldBe(5);
        afterFlushBatches.Sum().ShouldBe(25);

        // Act 3 - Apply a single patch larger than ActiveSyncMaxBatchSize (12 ops >= 10)
        var largeOps = new List<CrdtOperation>(12);
        for (int i = 0; i < 12; i++)
        {
            largeOps.Add(default(CrdtOperation) with
            {
                Id = Guid.NewGuid(),
                ReplicaId = "ReplicaA",
                JsonPath = "$.value",
                Type = OperationType.Upsert,
                Value = 100 + i,
                Clock = 100 + i,
                ShardId = doc.ShardId,
                ShardClock = 100 + i
            });
        }

        await doc.ApplyPatchAsync(new CrdtPatch(largeOps), CancellationToken.None);

        // Assert 3 - Single oversized patch bypasses buffering and broadcasts immediately
        var afterOversizedPatch = observer.GetRecordedBatchSizes(docId);
        afterOversizedPatch.Count.ShouldBe(4);
        afterOversizedPatch[3].ShouldBe(12);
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

    private ServiceProvider BuildNode(Action<IServiceCollection>? configureExtra = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });
        services.AddDistributedCrdtReplica("ReplicaA");

        services.AddCrdt()
                .AddCrdtAotContext(new DynamicTestAotContext())
                .AddCrdtJsonTypeInfoResolver(DynamicTestJsonContext.Default);

        services.AddDistributedDocumentType<DynamicTestState>("dynamic-type");
        services.AddDistributedDocumentType<AlternateTestState>("alternate-type");

        var mockP2p = new Mock<IP2pAlgorithm>();
        mockP2p.SetReturnsDefault(Task.CompletedTask);
        services.AddSingleton(mockP2p.Object);

        configureExtra?.Invoke(services);

        var provider = services.BuildServiceProvider();
        serviceProviders.Add(provider);
        return provider;
    }

    private THostedService TrackHostedService<THostedService>(THostedService hostedService)
        where THostedService : class, IHostedService
    {
        ArgumentNullException.ThrowIfNull(hostedService);
        startedHostedServices.Add(hostedService);
        return hostedService;
    }

    private sealed class RecordingPatchObserver : IDocumentPatchObserver
    {
        private readonly ConcurrentQueue<RecordedPatchBatchDto> recorded = new();

        public Task OnPatchGeneratedAsync(string documentId, string? documentTypeAlias, CrdtPatch patch, CancellationToken cancellationToken = default)
        {
            var count = patch.Operations?.Count ?? 0;
            recorded.Enqueue(new RecordedPatchBatchDto(documentId, count));
            return Task.CompletedTask;
        }

        public List<int> GetRecordedBatchSizes(string documentId)
        {
            var result = new List<int>();
            foreach (var entry in recorded)
            {
                if (string.Equals(entry.DocumentId, documentId, StringComparison.Ordinal))
                {
                    result.Add(entry.OperationCount);
                }
            }

            return result;
        }

        private readonly record struct RecordedPatchBatchDto(string DocumentId, int OperationCount);
    }
}