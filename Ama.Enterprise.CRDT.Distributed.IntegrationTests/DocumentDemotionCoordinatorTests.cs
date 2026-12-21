namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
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
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Shouldly;
using Xunit;

[CrdtAotType(typeof(DocumentDemotionCoordinatorTests.DemotionTestState))]
internal sealed partial class DemotionCoordinatorTestCrdtAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(DocumentDemotionCoordinatorTests.DemotionTestState))]
[JsonSerializable(typeof(CrdtDocument<DocumentDemotionCoordinatorTests.DemotionTestState>))]
internal sealed partial class DemotionCoordinatorTestJsonContext : JsonSerializerContext
{
}

/// <summary>
/// Direct component and stripe-integration tests covering <see cref="DocumentDemotionCoordinator"/>.
/// </summary>
public sealed class DocumentDemotionCoordinatorTests
{
    public sealed class DemotionTestState : IEquatable<DemotionTestState>
    {
        public string Id { get; set; } = string.Empty;

        public string Value { get; set; } = string.Empty;

        public bool Equals(DemotionTestState? other) =>
            other is not null &&
            string.Equals(Id, other.Id, StringComparison.Ordinal) &&
            string.Equals(Value, other.Value, StringComparison.Ordinal);

        public override bool Equals(object? obj) => Equals(obj as DemotionTestState);

        public override int GetHashCode() => HashCode.Combine(Id, Value);
    }

    [Fact]
    public async Task ScheduleDemotionsOnDocumentStripes_DrainsOwnStripe_RecordsHandoff_PrunesShardVector_AndCompletesWaitBarriers()
    {
        var distributionMock = new Mock<IShardDistributionManager>();
        distributionMock
            .Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedCrdtCore(o =>
        {
            o.EnableSharding = true;
        });
        services.AddCrdt()
            .AddCrdtAotContext(new DemotionCoordinatorTestCrdtAotContext())
            .AddCrdtJsonTypeInfoResolver(DemotionCoordinatorTestJsonContext.Default);
        services.AddDistributedDocumentType<DemotionTestState>("demotion-test");
        services.AddDistributedCrdtReplica("replica-a");
        services.AddScoped<IShardDistributionManager>(_ => distributionMock.Object);

        await using var provider = services.BuildServiceProvider();
        var scopeFactory = provider.GetRequiredService<IDistributedCrdtScopeFactory>();
        using var crdtScope = scopeFactory.CreateScope("default", "replica-a", isPinnedHostScope: true);

        var orchestrator = crdtScope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        await orchestrator.InitializeAsync();

        await orchestrator.CreateDocumentAsync("doc-1", "demotion-test");
        await orchestrator.ApplyIntentAsync<DemotionTestState>("doc-1", new SetIntent("v1"), nameof(DemotionTestState.Value));

        var liveDoc = orchestrator.TryGetLocalDocument<DemotionTestState>("doc-1");
        liveDoc.ShouldNotBeNull();
        var demotedShardId = liveDoc!.ShardId;
        var compositeKey = CrdtRegistryEntry.GetRegistryKey("demotion-test", "doc-1");

        var demotionCoordinator = crdtScope.ServiceProvider.GetRequiredService<IDocumentDemotionCoordinator>();
        var handoffRegistry = crdtScope.ServiceProvider.GetRequiredService<IDemotedShardHandoffRegistry>();
        var versionVectorManager = crdtScope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

        // Transition shard ownership away from replica-a
        distributionMock
            .Setup(d => d.IsShardLocalAsync(demotedShardId, It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        var activeDocuments = new ConcurrentDictionary<string, IDistributedCrdtDocument>(StringComparer.Ordinal);
        var catalogKeys = new Dictionary<string, ISet<string>>(StringComparer.Ordinal)
        {
            [demotedShardId] = new HashSet<string>(StringComparer.Ordinal) { compositeKey }
        };

        var scheduled = demotionCoordinator.ScheduleDemotionsOnDocumentStripes(
            orchestrator.Registry,
            [new DemotedDocumentEntryDto(compositeKey, liveDoc)],
            catalogKeys,
            activeDocuments);

        scheduled.ShouldBe(1);

        await demotionCoordinator.WaitForDocumentDemotionIfPendingAsync("doc-1", "demotion-test");
        await demotionCoordinator.WaitForPendingDemotionsAsync();

        demotionCoordinator.HasInFlightDemotionsForShard(demotedShardId).ShouldBeFalse();
        demotionCoordinator.TryGetInFlightDemotingDocument(compositeKey, out _).ShouldBeFalse();

        handoffRegistry.TryGetHandoffShard(demotedShardId, out var handoffEntry).ShouldBeTrue();
        handoffEntry.DocumentKeys.ShouldContain(compositeKey);
        versionVectorManager.GetFullSnapshot().ContainsKey(demotedShardId).ShouldBeFalse();
    }

    [Fact]
    public async Task TryReclaimInFlightDemotedDocument_WhileDemotionBlockedInFlight_ReclaimsLiveDocumentAndSkipsDisposal()
    {
        var distributionMock = new Mock<IShardDistributionManager>();
        distributionMock
            .Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        var replicaContext = new ReplicaContext { ReplicaId = "replica-a" };
        var versionVectorManager = new ShardVersionVectorManager(replicaContext, Mock.Of<IVersionVectorSyncService>());
        var coordinator = new DocumentDemotionCoordinator(
            distributionMock.Object,
            versionVectorManager,
            NullLogger<DocumentDemotionCoordinator>.Instance);

        var flushGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var flushEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposedCount = 0;

        var docMock = new Mock<IDistributedCrdtDocument>();
        docMock.SetupGet(d => d.DocumentId).Returns("doc-flap");
        docMock.SetupGet(d => d.TypeAlias).Returns("demotion-test");
        docMock.SetupGet(d => d.ShardId).Returns("shard-flap");
        docMock.Setup(d => d.GetLocalState()).Returns(new ShardVersionVectorMap());
        docMock.Setup(d => d.FlushAsync(It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                flushEntered.TrySetResult();
                await flushGate.Task.ConfigureAwait(false);
            });
        docMock.Setup(d => d.CheckpointAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        docMock.As<IDisposable>().Setup(d => d.Dispose()).Callback(() => Interlocked.Increment(ref disposedCount));

        var registryState = new CrdtRegistryState();
        var registryMock = new Mock<IDistributedCrdtDocument<CrdtRegistryState>>();
        registryMock.SetupGet(r => r.ShardId).Returns(Constants.SystemRegistryDocumentId);
        registryMock.Setup(r => r.ReadData()).Returns(registryState);

        var compositeKey = "demotion-test:doc-flap";
        var activeDocuments = new ConcurrentDictionary<string, IDistributedCrdtDocument>(StringComparer.Ordinal);

        coordinator.ScheduleDemotionsOnDocumentStripes(
            registryMock.Object,
            [new DemotedDocumentEntryDto(compositeKey, docMock.Object)],
            demotedCatalogKeysByShard: null,
            activeDocuments).ShouldBe(1);

        await flushEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        coordinator.HasInFlightDemotionsForShard("shard-flap").ShouldBeTrue();
        coordinator.TryGetInFlightDemotingDocument(compositeKey, out var observedInFlight).ShouldBeTrue();
        observedInFlight.ShouldBeSameAs(docMock.Object);

        var inFlightSet = new HashSet<string>(StringComparer.Ordinal);
        coordinator.AddInFlightDemotingShards(inFlightSet);
        inFlightSet.ShouldContain("shard-flap");

        coordinator.TryReclaimInFlightDemotedDocument(compositeKey, out var reclaimed).ShouldBeTrue();
        reclaimed.ShouldBeSameAs(docMock.Object);
        coordinator.HasInFlightDemotionsForShard("shard-flap").ShouldBeFalse();

        // Allow the detached fallback demotion task to finish and verify it sees StateReclaimed and does not dispose
        flushGate.TrySetResult();
        await coordinator.WaitForPendingDemotionsAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(50));

        Volatile.Read(ref disposedCount).ShouldBe(0);
    }

    [Fact]
    public async Task FinalizeScheduledDocumentDemotion_WhenRingFlapsBackToLocalOwnership_RestoresActiveDocumentWithoutDisposing()
    {
        var isLocal = false;
        var distributionMock = new Mock<IShardDistributionManager>();
        distributionMock
            .Setup(d => d.IsShardLocalAsync("shard-return", It.IsAny<CancellationToken>()))
            .ReturnsAsync(() => Volatile.Read(ref isLocal));

        var replicaContext = new ReplicaContext { ReplicaId = "replica-a" };
        var versionVectorManager = new ShardVersionVectorManager(replicaContext, Mock.Of<IVersionVectorSyncService>());
        var coordinator = new DocumentDemotionCoordinator(
            distributionMock.Object,
            versionVectorManager,
            NullLogger<DocumentDemotionCoordinator>.Instance);

        var flushGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var flushEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposedCount = 0;

        var docMock = new Mock<IDistributedCrdtDocument>();
        docMock.SetupGet(d => d.DocumentId).Returns("doc-return");
        docMock.SetupGet(d => d.TypeAlias).Returns("demotion-test");
        docMock.SetupGet(d => d.ShardId).Returns("shard-return");
        docMock.Setup(d => d.GetLocalState()).Returns(new ShardVersionVectorMap());
        docMock.Setup(d => d.FlushAsync(It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                flushEntered.TrySetResult();
                await flushGate.Task.ConfigureAwait(false);
            });
        docMock.Setup(d => d.CheckpointAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        docMock.As<IDisposable>().Setup(d => d.Dispose()).Callback(() => Interlocked.Increment(ref disposedCount));

        var registryState = new CrdtRegistryState();
        var registryMock = new Mock<IDistributedCrdtDocument<CrdtRegistryState>>();
        registryMock.SetupGet(r => r.ShardId).Returns(Constants.SystemRegistryDocumentId);
        registryMock.Setup(r => r.ReadData()).Returns(registryState);

        var compositeKey = "demotion-test:doc-return";
        var activeDocuments = new ConcurrentDictionary<string, IDistributedCrdtDocument>(StringComparer.Ordinal);

        coordinator.ScheduleDemotionsOnDocumentStripes(
            registryMock.Object,
            [new DemotedDocumentEntryDto(compositeKey, docMock.Object)],
            demotedCatalogKeysByShard: null,
            activeDocuments);

        await flushEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Simulate ring returning shard ownership before finalization runs
        Volatile.Write(ref isLocal, true);
        flushGate.TrySetResult();

        await coordinator.WaitForPendingDemotionsAsync();

        activeDocuments.TryGetValue(compositeKey, out var restoredDoc).ShouldBeTrue();
        restoredDoc.ShouldBeSameAs(docMock.Object);
        Volatile.Read(ref disposedCount).ShouldBe(0);
    }

    [Fact]
    public async Task WaitForPendingDemotionsAsync_WhenCalledFromActiveStripeWorker_ThrowsInvalidOperationException()
    {
        var stripePoolMock = new Mock<IDocumentCommandStripePool>();
        stripePoolMock.SetupGet(p => p.IsCurrentThreadStripeProcessor).Returns(true);

        var distributionMock = new Mock<IShardDistributionManager>();
        distributionMock
            .Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        var versionVectorManager = new ShardVersionVectorManager(
            new ReplicaContext { ReplicaId = "replica-a" },
            Mock.Of<IVersionVectorSyncService>());
        var coordinator = new DocumentDemotionCoordinator(
            distributionMock.Object,
            versionVectorManager,
            NullLogger<DocumentDemotionCoordinator>.Instance,
            stripePoolMock.Object);

        var flushGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var docMock = new Mock<IDistributedCrdtDocument>();
        docMock.SetupGet(d => d.DocumentId).Returns("doc-guard");
        docMock.SetupGet(d => d.TypeAlias).Returns("demotion-test");
        docMock.SetupGet(d => d.ShardId).Returns("shard-guard");
        docMock.Setup(d => d.GetLocalState()).Returns(new ShardVersionVectorMap());
        docMock.Setup(d => d.FlushAsync(It.IsAny<CancellationToken>())).Returns(flushGate.Task);
        docMock.Setup(d => d.CheckpointAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

        var registryMock = new Mock<IDistributedCrdtDocument<CrdtRegistryState>>();
        registryMock.SetupGet(r => r.ShardId).Returns(Constants.SystemRegistryDocumentId);
        registryMock.Setup(r => r.ReadData()).Returns(new CrdtRegistryState());

        coordinator.ScheduleDemotionsOnDocumentStripes(
            registryMock.Object,
            [new DemotedDocumentEntryDto("demotion-test:doc-guard", docMock.Object)],
            demotedCatalogKeysByShard: null,
            new ConcurrentDictionary<string, IDistributedCrdtDocument>(StringComparer.Ordinal));

#pragma warning disable CRDTPROJ0010
        await Should.ThrowAsync<InvalidOperationException>(() => coordinator.WaitForPendingDemotionsAsync());
#pragma warning restore CRDTPROJ0010

        flushGate.TrySetResult();
        stripePoolMock.SetupGet(p => p.IsCurrentThreadStripeProcessor).Returns(false);
        await coordinator.WaitForPendingDemotionsAsync();
    }
}