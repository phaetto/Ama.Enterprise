namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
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
using Ama.Enterprise.CRDT.Distributed.Services.P2p;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Moq;
using Shouldly;
using Xunit;

[CrdtAotType(typeof(AntiEntropyAndPullDecompositionTests.PullTestDocument))]
internal sealed partial class PullDecompositionTestCrdtAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(AntiEntropyAndPullDecompositionTests.PullTestDocument))]
[JsonSerializable(typeof(CrdtDocument<AntiEntropyAndPullDecompositionTests.PullTestDocument>))]
internal sealed partial class PullDecompositionTestJsonContext : JsonSerializerContext
{
}

public sealed class AntiEntropyAndPullDecompositionTests
{
    public sealed class PullTestDocument : IEquatable<PullTestDocument>
    {
        public string Id { get; set; } = string.Empty;

        public string Value { get; set; } = string.Empty;

        public bool Equals(PullTestDocument? other)
        {
            if (other is null)
            {
                return false;
            }

            return string.Equals(Id, other.Id, StringComparison.Ordinal) &&
                   string.Equals(Value, other.Value, StringComparison.Ordinal);
        }

        public override bool Equals(object? obj) => Equals(obj as PullTestDocument);

        public override int GetHashCode() => HashCode.Combine(Id, Value);
    }

    [Fact]
    public async Task DiContainer_ShouldResolveExtractedResponderPeerSelectorAndEphemeralHandoffCoordinator()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(ConfigureDeterministicTestOptions);
        services.AddDistributedCrdtReplica("node-di");

        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var responder1 = provider.GetRequiredService<ICrdtSnapshotPullResponder>();
        var responder2 = provider.GetRequiredService<ICrdtSnapshotPullResponder>();
        responder1.ShouldBeSameAs(responder2);

        var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("node-di");

        var peerSelector = scope.ServiceProvider.GetRequiredService<ISnapshotPullPeerSelector>();
        var handoffCoordinator = scope.ServiceProvider.GetRequiredService<IEphemeralDepartingHandoffCoordinator>();

        peerSelector.ShouldBeOfType<SnapshotPullPeerSelector>();
        handoffCoordinator.ShouldBeOfType<EphemeralDepartingHandoffCoordinator>();
    }

    [Fact]
    public async Task SnapshotPullPeerSelector_ShouldPreferDepartingPeer_AndBalanceActivePeerLeases()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(ConfigureDeterministicTestOptions);
        services.AddDistributedCrdtReplica("node-local");

        await using var provider = services.BuildServiceProvider();
        var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("node-local");

        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        var selector = scope.ServiceProvider.GetRequiredService<ISnapshotPullPeerSelector>();

        var peerAId = Guid.NewGuid();
        var peerBId = Guid.NewGuid();

        var remoteState = new ShardVersionVectorMap
        {
            ["shard-1"] = new DottedVersionVector(new Dictionary<string, long>(StringComparer.Ordinal) { ["node-a"] = 5 }, new Dictionary<string, ISet<long>>())
        };

        tracker.UpdatePeerState("node-a", peerAId.ToString(), remoteState);
        tracker.UpdatePeerState("node-b", peerBId.ToString(), remoteState);

        selector.IsShardBehindAnyTrackedPeer("shard-1").ShouldBeTrue();

        selector.MarkPeerDeparting("node-b");
        var selectedDeparting = await selector.SelectBestSourcePeerAsync("shard-1", new HashSet<string>(StringComparer.Ordinal));
        selectedDeparting.ShouldNotBeNull();
        selectedDeparting.Value.ReplicaId.ShouldBe("node-b");

        selector.Clear();
        selector.AcquirePeerLease("node-a");

        var selectedLeastLoaded = await selector.SelectBestSourcePeerAsync("shard-1", new HashSet<string>(StringComparer.Ordinal));
        selectedLeastLoaded.ShouldNotBeNull();
        selectedLeastLoaded.Value.ReplicaId.ShouldBe("node-b");

        var excluded = new HashSet<string>(StringComparer.Ordinal) { "node-b" };
        var selectedFallback = await selector.SelectBestSourcePeerAsync("shard-1", excluded);
        selectedFallback.ShouldNotBeNull();
        selectedFallback.Value.ReplicaId.ShouldBe("node-a");
    }

    [Fact]
    public async Task EphemeralDepartingHandoffCoordinator_OnPureMemoryStorage_ShouldPushSingleCopyShardAfterGraceWindow()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(opts =>
        {
            ConfigureDeterministicTestOptions(opts);
            opts.EnableSharding = false;
            opts.RpcRetryDelayMilliseconds = 5;
        });
        services.AddCrdt()
            .AddCrdtAotContext(new PullDecompositionTestCrdtAotContext())
            .AddCrdtJsonTypeInfoResolver(PullDecompositionTestJsonContext.Default);
        services.AddDistributedCrdtReplica("node-ephemeral");
        services.AddDistributedDocumentType<PullTestDocument>("pull-doc");

        await using var provider = services.BuildServiceProvider();
        var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("node-ephemeral");
        await scope.Orchestrator.InitializeAsync();

        await scope.Orchestrator.ApplyIntentAsync<PullTestDocument>(
            "doc-1",
            new SetIntent("hello"),
            nameof(PullTestDocument.Value));

        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        var survivingPeerGuid = Guid.NewGuid();
        tracker.UpdatePeerState("node-survivor", survivingPeerGuid.ToString(), new ShardVersionVectorMap());

        var vvm = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var departingState = await vvm.GetFullSnapshotAsync();

        var dispatcherMock = new Mock<ICrdtAntiEntropyCoordinator>();
        var handoffCoordinator = scope.ServiceProvider.GetRequiredService<IEphemeralDepartingHandoffCoordinator>();

        await handoffCoordinator.CoordinateEphemeralHandoffAsync(
            scope.Orchestrator,
            dispatcherMock.Object,
            departingState,
            availableHandoffState: null,
            new HashSet<Guid> { survivingPeerGuid },
            TimeSpan.FromMilliseconds(15));

        dispatcherMock.Verify(
            d => d.ProvideSnapshotAsync(
                scope.Orchestrator,
                "doc-1",
                "pull-doc",
                "node-survivor",
                new PeerId(survivingPeerGuid),
                It.IsAny<IReadOnlyList<string>?>(),
                It.IsAny<ShardVersionVectorMap?>(),
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task EphemeralDepartingHandoffCoordinator_OnDurableStorage_ShouldSkipEphemeralFallbackPush()
    {
        var durableStorageMock = new Mock<IDistributedCrdtStorage>();
        durableStorageMock.SetupGet(s => s.SeedStorage).Returns((IDistributedCrdtReadOnlyStorage?)null);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(opts =>
        {
            ConfigureDeterministicTestOptions(opts);
            opts.JournalMode = CrdtJournalMode.Direct;
        });
        services.RemoveAll<IDistributedCrdtStorage>();
        services.AddScoped(_ => durableStorageMock.Object);
        services.AddDistributedCrdtReplica("node-durable");

        await using var provider = services.BuildServiceProvider();
        var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("node-durable");

        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        var survivingPeerGuid = Guid.NewGuid();
        tracker.UpdatePeerState("node-survivor", survivingPeerGuid.ToString(), new ShardVersionVectorMap());

        var departingState = new ShardVersionVectorMap
        {
            ["shard-1"] = new DottedVersionVector(new Dictionary<string, long>(StringComparer.Ordinal) { ["node-durable"] = 2 }, new Dictionary<string, ISet<long>>())
        };

        var dispatcherMock = new Mock<ICrdtAntiEntropyCoordinator>();
        var handoffCoordinator = scope.ServiceProvider.GetRequiredService<IEphemeralDepartingHandoffCoordinator>();

        await handoffCoordinator.CoordinateEphemeralHandoffAsync(
            scope.Orchestrator,
            dispatcherMock.Object,
            departingState,
            availableHandoffState: null,
            new HashSet<Guid> { survivingPeerGuid },
            TimeSpan.Zero);

        dispatcherMock.Verify(
            d => d.ProvideSnapshotAsync(
                It.IsAny<ICrdtDocumentOrchestrator>(),
                It.IsAny<string>(),
                It.IsAny<string?>(),
                It.IsAny<string>(),
                It.IsAny<PeerId>(),
                It.IsAny<IReadOnlyList<string>?>(),
                It.IsAny<ShardVersionVectorMap?>(),
                It.IsAny<CancellationToken>()),
            Times.Never);
    }

    [Fact]
    public async Task CrdtSnapshotPullResponder_ViaRpcPayloadProcessor_ShouldServePagedShardSnapshots()
    {
        byte[]? capturedWireResponse = null;
        var directSenderMock = new Mock<IDirectMessageSender>();
        directSenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<PeerId, ReadOnlyMemory<byte>, CancellationToken>((_, bytes, _) => capturedWireResponse = bytes.ToArray())
            .Returns(Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(opts =>
        {
            ConfigureDeterministicTestOptions(opts);
            opts.EnableSharding = false;
        });
        services.AddCrdt()
            .AddCrdtAotContext(new PullDecompositionTestCrdtAotContext())
            .AddCrdtJsonTypeInfoResolver(PullDecompositionTestJsonContext.Default);
        services.AddSingleton(directSenderMock.Object);
        services.AddDistributedCrdtReplica("node-provider");
        services.AddDistributedDocumentType<PullTestDocument>("pull-doc");

        await using var provider = services.BuildServiceProvider();
        var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("node-provider");
        await scope.Orchestrator.InitializeAsync();

        await scope.Orchestrator.ApplyIntentAsync<PullTestDocument>(
            "doc-pull-1",
            new SetIntent("payload-1"),
            nameof(PullTestDocument.Value));

        var doc = scope.Orchestrator.TryGetLocalDocument<PullTestDocument>("doc-pull-1");
        var serializer = scope.ServiceProvider.GetRequiredService<ICrdtSerializer>();
        var rpcProcessor = provider.GetRequiredService<ICrdtRpcPayloadProcessor>();

        var pullReq = new CrdtSnapshotPullRequestDto
        {
            CorrelationId = Guid.NewGuid(),
            RequesterReplicaId = "node-requester",
            ShardId = doc.ShardId,
            PageCursor = 0,
            MaxDocuments = 10,
            MaxPayloadBytes = 1024 * 1024,
            IncludeStoredDemotedDocuments = true
        };

        var wrapper = new CrdtMessageWrapper(
            doc.ShardId,
            "CrdtSnapshotPullReq",
            serializer.SerializeToBytes(pullReq),
            "node-requester");

        await rpcProcessor.ProcessRpcPayloadAsync(
            scope,
            "mesh-test",
            wrapper,
            new PeerId(Guid.NewGuid()));

        capturedWireResponse.ShouldNotBeNull();
        var responseWrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(capturedWireResponse);
        responseWrapper.MessageType.ShouldBe("CrdtSnapshotPullRes");

        var pullRes = serializer.DeserializeFromBytes<CrdtSnapshotPullResponseDto>(responseWrapper.Payload!);
        pullRes.CorrelationId.ShouldBe(pullReq.CorrelationId);
        pullRes.Status.ShouldBe(CrdtSnapshotPullStatus.Ok);
        pullRes.Documents.ShouldNotBeNull();
        pullRes.Documents.ShouldContain(d => d.DocumentId == "doc-pull-1" && d.TypeAlias == "pull-doc");
    }

    private static void ConfigureDeterministicTestOptions(DistributedCrdtOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.EnableGracefulShutdown = false;
        options.WatchAzureWebJobsShutdownFile = false;
        options.ThrowOnCrossStripeSynchronousWait = true;
        options.ThrowOnMaxCommandSpawnDepthExceeded = true;
        options.EnableStripeWatchdog = false;
        options.CommandStripeCount = 8;
    }
}