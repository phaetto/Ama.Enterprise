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
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.P2p;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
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
        services.AddDistributedCrdtCore(options =>
        {
            options.UseDevelopment();
            options.EnableSharding = false;
            options.EnableGracefulShutdown = false;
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
        foreach (var hs in hostedServices)
        {
            await hs.StartAsync(CancellationToken.None);
        }

        try
        {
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
            for (int i = hostedServices.Count - 1; i >= 0; i--)
            {
                await hostedServices[i].StopAsync(CancellationToken.None);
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

            var bucket = Math.Abs(StringComparer.Ordinal.GetHashCode(documentId)) % shardCount;
            return $"shard-{bucket:D2}";
        }
    }
}