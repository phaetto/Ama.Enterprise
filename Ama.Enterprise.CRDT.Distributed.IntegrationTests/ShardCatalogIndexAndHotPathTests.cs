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
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.P2p;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Moq;
using Shouldly;
using Xunit;

[CrdtAotType(typeof(ShardCatalogIndexAndHotPathTests.IndexedItemState))]
public sealed partial class ShardCatalogTestCrdtAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(ShardCatalogIndexAndHotPathTests.IndexedItemState))]
[JsonSerializable(typeof(CrdtDocument<ShardCatalogIndexAndHotPathTests.IndexedItemState>))]
public sealed partial class ShardCatalogTestJsonContext : JsonSerializerContext
{
}

[Collection("ProcessWideIsolatedTests")]
public sealed class ShardCatalogIndexAndHotPathTests
{
    public sealed class IndexedItemState : IEquatable<IndexedItemState>
    {
        public string Id { get; set; } = string.Empty;

        public string Label { get; set; } = string.Empty;

        public bool Equals(IndexedItemState? other)
        {
            if (other is null)
            {
                return false;
            }

            return string.Equals(Id, other.Id, StringComparison.Ordinal) &&
                   string.Equals(Label, other.Label, StringComparison.Ordinal);
        }

        public override bool Equals(object? obj) => Equals(obj as IndexedItemState);

        public override int GetHashCode() => HashCode.Combine(Id, Label);
    }

    [Fact]
    public void CompositeDocumentKey_FormatAndSplit_ShouldBeZeroAllocationOnCachedHotPath()
    {
        const string alias = "indexed-item-type";
        const string docId = "hot-path-doc-42";

        var initialFormatted = CrdtRegistryEntry.GetRegistryKey(alias, docId);
        initialFormatted.ShouldBe("indexed-item-type:hot-path-doc-42");

        CompositeDocumentKey.Split(initialFormatted, out var warmupAlias, out var warmupDocId);
        warmupAlias.ShouldBe(alias);
        warmupDocId.ShouldBe(docId);

        var extractedWarmup = CompositeDocumentKey.ExtractRawDocumentId(initialFormatted, "indexed-item-type:");
        extractedWarmup.ShouldBe(docId);

        var extractedSingleArgWarmup = CompositeDocumentKey.ExtractRawDocumentId(initialFormatted);
        extractedSingleArgWarmup.ShouldBe(docId);

        var beforeBytes = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            var formatted = CrdtRegistryEntry.GetRegistryKey(alias, docId);
            ReferenceEquals(formatted, initialFormatted).ShouldBeTrue();

            CompositeDocumentKey.Split(formatted, out var splitAlias, out var splitDocId);
            ReferenceEquals(splitAlias, warmupAlias).ShouldBeTrue();
            ReferenceEquals(splitDocId, warmupDocId).ShouldBeTrue();

            var rawId = CompositeDocumentKey.ExtractRawDocumentId(formatted);
            ReferenceEquals(rawId, warmupDocId).ShouldBeTrue();
        }

        var allocatedBytes = GC.GetAllocatedBytesForCurrentThread() - beforeBytes;
        allocatedBytes.ShouldBe(0L);
    }

    [Fact]
    public async Task ShardCatalogIndex_AndSingleShardPull_ShouldAvoidFullCatalogShardResolutionScans()
    {
        const int totalShards = 16;
        const int docsPerShard = 20;
        const int totalDocs = totalShards * docsPerShard;

        var shardProvider = new CountingDeterministicShardIdProvider(totalShards);
        var sentPayloads = new ConcurrentQueue<byte[]>();
        var mockDirectSender = new Mock<IDirectMessageSender>();
        mockDirectSender
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<PeerId, ReadOnlyMemory<byte>, CancellationToken>((_, bytes, _) => sentPayloads.Enqueue(bytes.ToArray()))
            .Returns(Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(options =>
        {
            options.UseDevelopment();
            options.EnableSharding = false;
            options.EnableGracefulShutdown = false;
            options.WatchAzureWebJobsShutdownFile = false;
            options.ShutdownPosixSignals = [];
            options.ThrowOnCrossStripeSynchronousWait = true;
            options.ThrowOnMaxCommandSpawnDepthExceeded = true;
            options.EnableStripeWatchdog = false;
            options.CommandStripeCount = 8;
        });
        services.AddCrdt()
            .AddCrdtAotContext(new ShardCatalogTestCrdtAotContext())
            .AddCrdtJsonTypeInfoResolver(ShardCatalogTestJsonContext.Default)
            .AddCrdtSerializableType<IndexedItemState>("indexed-item");
        services.AddDistributedDocumentType<IndexedItemState>("indexed-item");
        services.AddScoped<IShardIdProvider>(_ => shardProvider);
        services.AddDistributedCrdtReplica("node-indexed");
        services.AddSingleton(mockDirectSender.Object);

        await using var provider = services.BuildServiceProvider();
        var hostedServices = provider.GetServices<IHostedService>().ToList();
        var startedHostedServices = new List<IHostedService>(hostedServices.Count);

        try
        {
            foreach (var hs in hostedServices)
            {
                await hs.StartAsync(CancellationToken.None);
                startedHostedServices.Add(hs);
            }

            var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
            var scope = await scopeManager.GetOrCreateScopeAsync("node-indexed", cancellationToken: CancellationToken.None);
            var orchestrator = scope.Orchestrator;
            var shardCatalogIndex = scope.ServiceProvider.GetRequiredService<IShardCatalogIndex>();

            for (int shardIdx = 0; shardIdx < totalShards; shardIdx++)
            {
                for (int i = 0; i < docsPerShard; i++)
                {
                    var docId = $"shard-{shardIdx:D2}-doc-{i:D3}";
                    await orchestrator.CreateDocumentAsync(docId, "indexed-item", CancellationToken.None);
                    await orchestrator.ApplyIntentAsync<IndexedItemState>(
                        docId,
                        new SetIntent($"Label-{docId}"),
                        nameof(IndexedItemState.Label),
                        CancellationToken.None);
                }
            }

            await orchestrator.FlushAsync(CancellationToken.None);
            await shardCatalogIndex.EnsureSynchronizedAsync(orchestrator, CancellationToken.None);

            shardCatalogIndex.IndexedDocumentCount.ShouldBe(totalDocs);
            shardCatalogIndex.IndexedShardCount.ShouldBe(totalShards);
            orchestrator.ActiveDocumentCount.ShouldBe(totalDocs + 1);
            orchestrator.EnumerateActiveDocuments(includeRegistry: false).Count().ShouldBe(totalDocs);
            orchestrator.EnumerateActiveDocuments(includeRegistry: true).Count().ShouldBe(totalDocs + 1);

            const string targetShardId = "shard-07";
            shardCatalogIndex.HasDocumentsForShard(targetShardId).ShouldBeTrue();
            shardCatalogIndex.GetDocumentKeysForShard(targetShardId).Count.ShouldBe(docsPerShard);

            // Reset shard provider call count and serve an unpinned single-shard CrdtSnapshotPullReq
            shardProvider.ResetCount();

            var serializer = scope.ServiceProvider.GetRequiredService<ICrdtSerializer>();
            var rpcProcessor = scope.ServiceProvider.GetRequiredService<ICrdtRpcPayloadProcessor>();

            var pullReq = new CrdtSnapshotPullRequestDto
            {
                CorrelationId = Guid.NewGuid(),
                RequesterReplicaId = "remote-requester",
                ShardId = targetShardId,
                MaxDocuments = 50,
                MaxPayloadBytes = 4 * 1024 * 1024
            };

            var wrapper = new CrdtMessageWrapper(
                targetShardId,
                "CrdtSnapshotPullReq",
                serializer.SerializeToBytes(pullReq),
                "remote-requester");

            await rpcProcessor.ProcessRpcPayloadAsync(
                scope,
                "mesh-default",
                wrapper,
                new PeerId(Guid.NewGuid()),
                CancellationToken.None);

            // Serving a single-shard snapshot pull should read directly from ShardCatalogIndex in O(K) without scanning all 320 catalog entries via IShardIdProvider
            shardProvider.CallCount.ShouldBe(0);

            sentPayloads.TryDequeue(out var responseWrapperBytes).ShouldBeTrue();
            var responseWrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(responseWrapperBytes!);
            responseWrapper.ShouldNotBeNull();
            responseWrapper.MessageType.ShouldBe("CrdtSnapshotPullRes");

            var pullRes = serializer.DeserializeFromBytes<CrdtSnapshotPullResponseDto>(responseWrapper.Payload!);
            pullRes.ShouldNotBeNull();
            pullRes.Status.ShouldBe(CrdtSnapshotPullStatus.Ok);
            pullRes.Documents.Count.ShouldBe(docsPerShard);
            pullRes.ShardDocumentIds.ShouldNotBeNull();
            pullRes.ShardDocumentIds.Count.ShouldBe(docsPerShard);

            // Deleting a document should remove it immediately from the secondary shard index
            var deletedDocId = "shard-07-doc-000";
            await orchestrator.DeleteDocumentAsync(deletedDocId, "indexed-item", CancellationToken.None);
            await orchestrator.FlushAsync(CancellationToken.None);

            shardCatalogIndex.GetDocumentKeysForShard(targetShardId).Count.ShouldBe(docsPerShard - 1);
            shardCatalogIndex.IndexedDocumentCount.ShouldBe(totalDocs - 1);
        }
        finally
        {
            for (int i = startedHostedServices.Count - 1; i >= 0; i--)
            {
                await startedHostedServices[i].StopAsync(CancellationToken.None);
            }
        }
    }

    private sealed class CountingDeterministicShardIdProvider : IShardIdProvider
    {
        private readonly int shardCount;
        private int callCount;

        public CountingDeterministicShardIdProvider(int shardCount)
        {
            this.shardCount = shardCount;
        }

        public int CallCount => Volatile.Read(ref callCount);

        public void ResetCount() => Interlocked.Exchange(ref callCount, 0);

        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (document.Data is CrdtRegistryState)
            {
                return Constants.SystemRegistryDocumentId;
            }

            Interlocked.Increment(ref callCount);
            if (document.Data is IndexedItemState item && !string.IsNullOrWhiteSpace(item.Id))
            {
                return ExtractShardId(item.Id);
            }

            return "shard-00";
        }

        public string GetShardId<T>(IComparable documentId) where T : class
            => GetShardId(documentId, typeof(T));

        public string GetShardId(IComparable documentId, Type documentType)
        {
            ArgumentNullException.ThrowIfNull(documentId);

            var idString = documentId.ToString() ?? string.Empty;
            if (documentType == typeof(CrdtRegistryState) ||
                string.Equals(idString, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            {
                return Constants.SystemRegistryDocumentId;
            }

            Interlocked.Increment(ref callCount);
            return ExtractShardId(idString);
        }

        private string ExtractShardId(string documentId)
        {
            if (string.Equals(documentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
            {
                return Constants.SystemRegistryDocumentId;
            }

            // Test IDs follow "shard-XX-doc-YYY"
            if (documentId.StartsWith("shard-", StringComparison.Ordinal) && documentId.Length >= 8)
            {
                return documentId[..8];
            }

            var bucket = (StringComparer.Ordinal.GetHashCode(documentId) & 0x7FFFFFFF) % shardCount;
            return $"shard-{bucket:D2}";
        }
    }

    [Fact]
    public async Task ScopedCoreCoordinators_SteadyStateHotPaths_ShouldPerformZeroServiceLocatorLookups()
    {
        var remotePeerId = new PeerId(Guid.NewGuid());
        var remotePeerNode = new PeerNode(remotePeerId, new TcpPeerEndpoint("127.0.0.1", 19001));

        var mockDirectSender = new Mock<IDirectMessageSender>();
        mockDirectSender
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        mockDirectSender
            .Setup(s => s.SendDirectAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var mockPeerRegistry = new Mock<IPeerRegistry>();
        mockPeerRegistry
            .Setup(r => r.GetPeersByStatusAsync(It.IsAny<string>(), PeerStatus.Active, It.IsAny<CancellationToken>()))
            .ReturnsAsync([remotePeerNode]);
        mockPeerRegistry
            .Setup(r => r.GetAllPeersAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([remotePeerNode]);

        var mockAlgorithm = new Mock<IP2pAlgorithm>();
        mockAlgorithm
            .Setup(a => a.BroadcastAsync(It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var mockInboundQueue = new Mock<IInboundMessageQueue<IMeshMessage>>();
        mockInboundQueue.SetupGet(q => q.PendingCount).Returns(0);

        var mockDistributionManager = new Mock<IShardDistributionManager>();
        mockDistributionManager
            .Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) =>
                new ValueTask<bool>(!string.Equals(shardId, "remote-shard-99", StringComparison.Ordinal)));
        mockDistributionManager
            .Setup(d => d.GetTargetNodesForShardAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) =>
                new ValueTask<IReadOnlyList<string>>(
                    string.Equals(shardId, "remote-shard-99", StringComparison.Ordinal)
                        ? ["node-remote"]
                        : ["node-hotpath"]));

        var countingTracker = new ScopedServiceLookupCounter();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();
        services.AddDistributedCrdtCore(options =>
        {
            options.UseDevelopment();
            options.EnableSharding = true;
            options.EnableGracefulShutdown = false;
            options.WatchAzureWebJobsShutdownFile = false;
            options.ShutdownPosixSignals = [];
            options.ThrowOnCrossStripeSynchronousWait = true;
            options.ThrowOnMaxCommandSpawnDepthExceeded = true;
            options.EnableStripeWatchdog = false;
            options.CommandStripeCount = 8;
            options.ActiveSyncDebounceMilliseconds = 0;
        });
        services.AddCrdt()
            .AddCrdtAotContext(new ShardCatalogTestCrdtAotContext())
            .AddCrdtJsonTypeInfoResolver(ShardCatalogTestJsonContext.Default)
            .AddCrdtSerializableType<IndexedItemState>("indexed-item");
        services.AddDistributedDocumentType<IndexedItemState>("indexed-item");
        services.AddSingleton(new P2pMeshMetadata("mesh-hotpath"));
        services.AddSingleton(new DistributedCrdtReplicaRegistration("node-hotpath"));
        services.AddSingleton(new DistributedCrdtP2pRegistration("mesh-hotpath", "node-hotpath"));
        services.AddSingleton(mockDirectSender.Object);
        services.AddSingleton(mockPeerRegistry.Object);
        services.AddKeyedSingleton("mesh-hotpath", mockAlgorithm.Object);
        services.AddKeyedSingleton("mesh-hotpath", mockInboundQueue.Object);
        services.Replace(ServiceDescriptor.Scoped<IShardDistributionManager>(_ => mockDistributionManager.Object));

        var innerCrdtScopeFactoryDescriptor = services.Last(d => d.ServiceType == typeof(ICrdtScopeFactory));
        services.Remove(innerCrdtScopeFactoryDescriptor);
        services.AddSingleton<ICrdtScopeFactory>(sp =>
        {
            var inner = (ICrdtScopeFactory)(innerCrdtScopeFactoryDescriptor.ImplementationFactory?.Invoke(sp)
                ?? ActivatorUtilities.CreateInstance(sp, innerCrdtScopeFactoryDescriptor.ImplementationType!));
            return new CountingCrdtScopeFactoryDecorator(inner, countingTracker);
        });

        await using var provider = services.BuildServiceProvider();
        var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = await scopeManager.GetOrCreateScopeAsync("node-hotpath", cancellationToken: CancellationToken.None);

        var orchestrator = scope.Orchestrator;
        var pullCoordinator = scope.ServiceProvider.GetRequiredService<ICrdtSnapshotPullCoordinator>();
        var remoteProxyClient = scope.ServiceProvider.GetRequiredService<ICrdtRemoteProxyClient>();
        var patchObservers = scope.ServiceProvider.GetServices<IDocumentPatchObserver>().ToList();
        var patchBroadcaster = patchObservers.OfType<CrdtPatchBroadcaster>().Single();

        scope.ClusterTracker.UpdatePeerState(
            "node-remote",
            remotePeerId.Value.ToString(),
            new ShardVersionVectorMap());

        // Warm-up pass: create document and exercise each path once so lazy circular caches are populated
        const string docId = "hot-doc-1";
        await orchestrator.CreateDocumentAsync(docId, "indexed-item", CancellationToken.None);
        await orchestrator.ApplyIntentAsync<IndexedItemState>(
            docId,
            new SetIntent("Warmup"),
            nameof(IndexedItemState.Label),
            CancellationToken.None);

        var localDoc = orchestrator.TryGetLocalDocument<IndexedItemState>(docId);
        localDoc.ShouldNotBeNull();

        var remotePatchOp = new CrdtOperation(
            Guid.NewGuid(),
            "node-remote",
            "$.label",
            OperationType.Upsert,
            "WarmupRemote",
            new CrdtTimestamp(1L),
            1,
            ShardId: localDoc.ShardId,
            ShardClock: 1);
        await localDoc.ApplyRemotePatchAsync(new CrdtPatch([remotePatchOp]), CancellationToken.None);
        await localDoc.CompactMetadataAsync(CancellationToken.None);
        _ = await localDoc.EstimateMemoryFootprintAsync(CancellationToken.None);
        await patchBroadcaster.FlushAsync(CancellationToken.None);
        _ = await orchestrator.EvaluateAndDispatchAntiEntropyStateAsync(CancellationToken.None);
        await orchestrator.DispatchTopologyAnnouncementAsync(remotePeerId, CancellationToken.None);
        _ = await pullCoordinator.PullShardAsync(orchestrator, localDoc.ShardId, CancellationToken.None);
        _ = await remoteProxyClient.ForwardIntentAsync(
            "remote-doc-1",
            "remote-shard-99",
            "indexed-item",
            new SetIntent("RemoteWarmup"),
            nameof(IndexedItemState.Label),
            IntentDeliveryMode.FireAndForget,
            CancellationToken.None);
        await remoteProxyClient.ForwardPatchAsync(
            "remote-doc-1",
            "remote-shard-99",
            "indexed-item",
            new CrdtPatch([remotePatchOp]),
            CancellationToken.None);

        // Enable lookup counting for steady-state hot-path operations
        countingTracker.ResetAndStartRecording();

        await orchestrator.ApplyIntentAsync<IndexedItemState>(
            docId,
            new SetIntent("SteadyState-1"),
            nameof(IndexedItemState.Label),
            CancellationToken.None);
        var data = await orchestrator.GetDocumentDataAsync<IndexedItemState>(docId, CancellationToken.None);
        data.Label.ShouldBe("SteadyState-1");

        var remotePatchOp2 = new CrdtOperation(
            Guid.NewGuid(),
            "node-remote",
            "$.label",
            OperationType.Upsert,
            "SteadyState-2",
            new CrdtTimestamp(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 60_000L),
            2,
            ShardId: localDoc.ShardId,
            ShardClock: 2);
        await localDoc.ApplyRemotePatchAsync(new CrdtPatch([remotePatchOp2]), CancellationToken.None);
        await localDoc.CompactMetadataAsync(CancellationToken.None);
        _ = await localDoc.EstimateMemoryFootprintAsync(CancellationToken.None);
        await patchBroadcaster.FlushAsync(CancellationToken.None);

        _ = await orchestrator.EvaluateAndDispatchAntiEntropyStateAsync(CancellationToken.None);
        await orchestrator.DispatchTopologyAnnouncementAsync(remotePeerId, CancellationToken.None);
        _ = await pullCoordinator.PullShardAsync(orchestrator, localDoc.ShardId, CancellationToken.None);

        var forwarded = await remoteProxyClient.ForwardIntentAsync(
            "remote-doc-1",
            "remote-shard-99",
            "indexed-item",
            new SetIntent("RemoteSteady"),
            nameof(IndexedItemState.Label),
            IntentDeliveryMode.FireAndForget,
            CancellationToken.None);
        forwarded.ShouldBeTrue();

        await remoteProxyClient.ForwardPatchAsync(
            "remote-doc-1",
            "remote-shard-99",
            "indexed-item",
            new CrdtPatch([remotePatchOp2]),
            CancellationToken.None);

        countingTracker.RecordedLookups.ShouldBeEmpty(
            "Expected zero steady-state IServiceProvider lookups, but observed: " +
            string.Join(", ", countingTracker.RecordedLookups));
    }

    private sealed class ScopedServiceLookupCounter
    {
        private readonly ConcurrentQueue<string> recordedLookups = new();
        private int isRecording;

        public IReadOnlyCollection<string> RecordedLookups => recordedLookups;

        public void ResetAndStartRecording()
        {
            while (recordedLookups.TryDequeue(out _))
            {
            }

            Volatile.Write(ref isRecording, 1);
        }

        public void Record(Type serviceType, object? key = null)
        {
            if (Volatile.Read(ref isRecording) == 0)
            {
                return;
            }

            recordedLookups.Enqueue(key is null ? serviceType.FullName ?? serviceType.Name : $"{serviceType.Name}[{key}]");
        }
    }

    private sealed class CountingCrdtScopeFactoryDecorator(ICrdtScopeFactory inner, ScopedServiceLookupCounter counter) : ICrdtScopeFactory
    {
        public IServiceScope CreateScope(string replicaId)
        {
            return new CountingServiceScope(inner.CreateScope(replicaId), counter);
        }

        public IServiceScope CreateScope(string replicaId, ShardVersionVectorMap initialVersionVector)
        {
            return new CountingServiceScope(inner.CreateScope(replicaId, initialVersionVector), counter);
        }
    }

    private sealed class CountingServiceScope : IServiceScope, IAsyncDisposable
    {
        private readonly IServiceScope inner;

        public CountingServiceScope(IServiceScope inner, ScopedServiceLookupCounter counter)
        {
            this.inner = inner;
            ServiceProvider = new CountingServiceProvider(inner.ServiceProvider, counter);
        }

        public IServiceProvider ServiceProvider { get; }

        public void Dispose() => inner.Dispose();

        public ValueTask DisposeAsync() =>
            inner is IAsyncDisposable asyncDisposable ? asyncDisposable.DisposeAsync() : ValueTask.CompletedTask;
    }

    private sealed class CountingServiceProvider(IServiceProvider inner, ScopedServiceLookupCounter counter)
        : IServiceProvider, IKeyedServiceProvider, IServiceProviderIsService, IServiceProviderIsKeyedService
    {
        public object? GetService(Type serviceType)
        {
            counter.Record(serviceType);
            return inner.GetService(serviceType);
        }

        public object? GetKeyedService(Type serviceType, object? serviceKey)
        {
            counter.Record(serviceType, serviceKey);
            return inner is IKeyedServiceProvider keyed
                ? keyed.GetKeyedService(serviceType, serviceKey)
                : null;
        }

        public object GetRequiredKeyedService(Type serviceType, object? serviceKey)
        {
            counter.Record(serviceType, serviceKey);
            if (inner is IKeyedServiceProvider keyed)
            {
                return keyed.GetRequiredKeyedService(serviceType, serviceKey);
            }

            throw new InvalidOperationException("Inner provider does not support keyed services.");
        }

        public bool IsService(Type serviceType) =>
            inner is IServiceProviderIsService isService && isService.IsService(serviceType);

        public bool IsKeyedService(Type serviceType, object? serviceKey) =>
            inner is IServiceProviderIsKeyedService isKeyed && isKeyed.IsKeyedService(serviceType, serviceKey);
    }
}