namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using Ama.CRDT.Attributes;
using Ama.CRDT.Attributes.Strategies;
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
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;
using Ama.Enterprise.CRDT.Distributed.Services.MapReduce;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Shouldly;
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Reflection.Metadata;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

[CrdtAotType(typeof(DocumentResidencyModeIntegrationTests.ResidencyTestState))]
[CrdtAotType(typeof(List<string>))]
[CrdtAotType(typeof(Dictionary<string, int>))]
public sealed partial class ResidencyModeTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(DocumentResidencyModeIntegrationTests.ResidencyTestState))]
[JsonSerializable(typeof(CrdtDocument<DocumentResidencyModeIntegrationTests.ResidencyTestState>))]
[JsonSerializable(typeof(DocumentResidencyModeIntegrationTests.ResidencyQueryInputDto))]
[JsonSerializable(typeof(DocumentResidencyModeIntegrationTests.ResidencyQueryResultDto))]
public sealed partial class ResidencyModeTestJsonContext : JsonSerializerContext
{
}

public sealed class DocumentResidencyModeIntegrationTests
{
    public sealed class ResidencyTestState : IEquatable<ResidencyTestState>
    {
        public string Id { get; set; } = string.Empty;

        public string Title { get; set; } = string.Empty;

        [CrdtCounterStrategy]
        public int Counter { get; set; }

        [CrdtOrSetStrategy]
        public List<string> Tags { get; set; } = new();

        [CrdtLwwMapStrategy]
        public Dictionary<string, int> Metrics { get; set; } = new(StringComparer.Ordinal);

        public bool Equals(ResidencyTestState? other)
        {
            if (other is null)
            {
                return false;
            }

            if (ReferenceEquals(this, other))
            {
                return true;
            }

            if (!string.Equals(Id, other.Id, StringComparison.Ordinal) ||
                !string.Equals(Title, other.Title, StringComparison.Ordinal) ||
                Counter != other.Counter ||
                Tags.Count != other.Tags.Count ||
                Metrics.Count != other.Metrics.Count)
            {
                return false;
            }

            for (int i = 0; i < Tags.Count; i++)
            {
                if (!string.Equals(Tags[i], other.Tags[i], StringComparison.Ordinal))
                {
                    return false;
                }
            }

            foreach (var kvp in Metrics)
            {
                if (!other.Metrics.TryGetValue(kvp.Key, out var otherVal) || otherVal != kvp.Value)
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => Equals(obj as ResidencyTestState);

        public override int GetHashCode() => HashCode.Combine(Id, Title, Counter, Tags.Count, Metrics.Count);
    }

    public readonly record struct ResidencyQueryInputDto(int MinCounter) : IEquatable<ResidencyQueryInputDto>;

    public readonly record struct ResidencyQueryResultDto(int MatchingDocuments, int TotalCounterSum, int TotalTagCount) : IEquatable<ResidencyQueryResultDto>;

    public sealed class ResidencyStateClusterQuery : ICrdtClusterQuery<ResidencyTestState, ResidencyQueryInputDto, ResidencyQueryResultDto>
    {
        public ValueTask<ResidencyQueryResultDto> MapDocumentAsync(
            CrdtMapContext<ResidencyTestState> context,
            ResidencyQueryInputDto input,
            CancellationToken cancellationToken = default)
        {
            var data = context.Data;
            if (data.Counter >= input.MinCounter)
            {
                return new ValueTask<ResidencyQueryResultDto>(new ResidencyQueryResultDto(
                    1,
                    data.Counter,
                    data.Tags.Count));
            }

            return new ValueTask<ResidencyQueryResultDto>(new ResidencyQueryResultDto(0, 0, 0));
        }

        public ResidencyQueryResultDto Combine(
            ResidencyQueryInputDto input,
            IReadOnlyList<ResidencyQueryResultDto> accumulators)
        {
            var matchingDocs = 0;
            var totalCounterSum = 0;
            var totalTagCount = 0;

            for (var i = 0; i < accumulators.Count; i++)
            {
                matchingDocs += accumulators[i].MatchingDocuments;
                totalCounterSum += accumulators[i].TotalCounterSum;
                totalTagCount += accumulators[i].TotalTagCount;
            }

            return new ResidencyQueryResultDto(matchingDocs, totalCounterSum, totalTagCount);
        }
    }

    [IntegrationFact]
    public async Task AllResidencyModes_ShouldConvergeAcrossIntentsPatchesSnapshotsCheckpointsCompactionAndMapReduce()
    {
        var modes = new[]
        {
            CrdtDocumentResidencyMode.Unpacked,
            CrdtDocumentResidencyMode.PackedMetadata,
            CrdtDocumentResidencyMode.FullySerialized
        };

        foreach (var mode in modes)
        {
            var sharedStorage = CreateMemoryStorage(out var spReplicaA, "ReplicaA", mode);
            using var providerA = spReplicaA;
            using var providerB = BuildNode("ReplicaB", mode, sharedStorage);

            var scopeA = await providerA.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("ReplicaA", cancellationToken: CancellationToken.None);
            var scopeB = await providerB.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("ReplicaB", cancellationToken: CancellationToken.None);

            var orchA = scopeA.Orchestrator;
            var orchB = scopeB.Orchestrator;

            // 1. Create & apply intents on ReplicaA
            const string docId1 = "residency-doc-1";
            const string docId2 = "residency-doc-2";

            await orchA.CreateDocumentAsync(docId1, "residency-doc", CancellationToken.None);
            await orchA.CreateDocumentAsync(docId2, "residency-doc", CancellationToken.None);

            var localDoc1A = orchA.TryGetLocalDocument<ResidencyTestState>(docId1);
            localDoc1A.ShouldNotBeNull();
            localDoc1A!.ResidencyMode.ShouldBe(mode);
            orchA.Registry.ResidencyMode.ShouldBe(CrdtDocumentResidencyMode.Unpacked);

            await orchA.ApplyIntentAsync<ResidencyTestState>(docId1, new SetIntent("Alpha"), nameof(ResidencyTestState.Title), CancellationToken.None);
            await orchA.ApplyIntentAsync<ResidencyTestState>(docId1, new IncrementIntent(15), nameof(ResidencyTestState.Counter), CancellationToken.None);
            await orchA.ApplyIntentAsync<ResidencyTestState>(docId1, new AddIntent("tag-a"), nameof(ResidencyTestState.Tags), CancellationToken.None);
            await orchA.ApplyIntentAsync<ResidencyTestState>(docId1, new AddIntent("tag-b"), nameof(ResidencyTestState.Tags), CancellationToken.None);
            await orchA.ApplyIntentAsync<ResidencyTestState>(docId1, new MapSetIntent("cpu", 80), nameof(ResidencyTestState.Metrics), CancellationToken.None);

            await orchA.ApplyIntentAsync<ResidencyTestState>(docId2, new SetIntent("Beta"), nameof(ResidencyTestState.Title), CancellationToken.None);
            await orchA.ApplyIntentAsync<ResidencyTestState>(docId2, new IncrementIntent(25), nameof(ResidencyTestState.Counter), CancellationToken.None);
            await orchA.ApplyIntentAsync<ResidencyTestState>(docId2, new AddIntent("tag-c"), nameof(ResidencyTestState.Tags), CancellationToken.None);

            // Verify ReadData() and GetDocumentDataAsync() vs ReadFullDocument()
            var data1A = await orchA.GetDocumentDataAsync<ResidencyTestState>(docId1, CancellationToken.None);
            data1A.Title.ShouldBe("Alpha");
            data1A.Counter.ShouldBe(15);
            data1A.Tags.ShouldContain("tag-a");
            data1A.Tags.ShouldContain("tag-b");
            data1A.Metrics["cpu"].ShouldBe(80);

            var fullDoc1A = localDoc1A.ReadFullDocument();
            fullDoc1A.Data.ShouldNotBeNull();
            fullDoc1A.Metadata.ShouldNotBeNull();
            fullDoc1A.Metadata!.VersionVector.ShouldContainKey("ReplicaA");

            // 2. Apply remote patch from ReplicaB onto ReplicaA
            await orchB.CreateDocumentAsync(docId1, "residency-doc", CancellationToken.None);
            await orchB.ApplyIntentAsync<ResidencyTestState>(docId1, new IncrementIntent(5), nameof(ResidencyTestState.Counter), CancellationToken.None);
            await orchB.ApplyIntentAsync<ResidencyTestState>(docId1, new AddIntent("tag-from-b"), nameof(ResidencyTestState.Tags), CancellationToken.None);

            var bOps = new List<CrdtOperation>();
            await foreach (var jOp in scopeB.Storage.GetAllJournaledOperationsAsync(CancellationToken.None))
            {
                if (string.Equals(jOp.DocumentId?.ToString(), CrdtRegistryEntry.GetRegistryKey("residency-doc", docId1), StringComparison.Ordinal) ||
                    string.Equals(jOp.DocumentId?.ToString(), docId1, StringComparison.Ordinal))
                {
                    bOps.Add(jOp.Operation);
                }
            }

            bOps.Count.ShouldBeGreaterThan(0);
            await localDoc1A.ApplyRemotePatchAsync(new CrdtPatch(bOps), CancellationToken.None);

            var mergedData1A = localDoc1A.ReadData();
            mergedData1A.Counter.ShouldBe(20);
            mergedData1A.Tags.ShouldContain("tag-from-b");

            // 3. Snapshot extraction & merge onto ReplicaB
            var snapshotDto = await localDoc1A.GetSnapshotDataAsync(CancellationToken.None);
            snapshotDto.SnapshotData.Length.ShouldBeGreaterThan(0);

            var localDoc1B = orchB.TryGetLocalDocument<ResidencyTestState>(docId1)!;
            localDoc1B.ResidencyMode.ShouldBe(mode);
            await localDoc1B.MergeSnapshotAsync(snapshotDto.SnapshotData, snapshotDto.GlobalState, CancellationToken.None);

            var data1B = localDoc1B.ReadData();
            data1B.Title.ShouldBe("Alpha");
            data1B.Counter.ShouldBe(20);
            data1B.Tags.Count.ShouldBe(3);
            data1B.Metrics["cpu"].ShouldBe(80);

            // 4. Metadata Compaction & Replica Eviction
            await localDoc1A.CompactMetadataAsync(CancellationToken.None);
            await localDoc1A.EvictReplicaAsync("EvictedReplicaId", CancellationToken.None);

            var footprint = await localDoc1A.EstimateMemoryFootprintAsync(CancellationToken.None);
            footprint.WholeDocumentBytes.ShouldBeGreaterThan(0);
            footprint.DataAndMetadataBytes.ShouldBeGreaterThan(0);

            // 5. Map/Reduce Cluster Query execution
            var queryResult = await orchA.QueryClusterAsync<ResidencyTestState, ResidencyQueryInputDto, ResidencyQueryResultDto>(
                new ResidencyQueryInputDto(MinCounter: 10),
                CancellationToken.None);

            queryResult.MatchingDocuments.ShouldBe(2);
            queryResult.TotalCounterSum.ShouldBe(45); // 20 + 25
            queryResult.TotalTagCount.ShouldBe(4);   // 3 + 1

            // 6. Checkpoint and reload in a fresh scope using the same storage
            await orchA.Registry.CheckpointAsync(CancellationToken.None);
            await localDoc1A.CheckpointAsync(CancellationToken.None);
            await orchA.TryGetLocalDocument<ResidencyTestState>(docId2)!.CheckpointAsync(CancellationToken.None);

            var reloadedScope = providerA.GetRequiredService<IDistributedCrdtScopeFactory>().CreateScope("reloaded-scope", "ReplicaA");
            using (reloadedScope)
            {
                await reloadedScope.Orchestrator.InitializeAsync(CancellationToken.None);
                var reloadedDoc1 = reloadedScope.Orchestrator.TryGetLocalDocument<ResidencyTestState>(docId1);
                reloadedDoc1.ShouldNotBeNull();
                reloadedDoc1!.ResidencyMode.ShouldBe(mode);

                var reloadedData1 = reloadedDoc1.ReadData();
                reloadedData1.Title.ShouldBe("Alpha");
                reloadedData1.Counter.ShouldBe(20);
                reloadedData1.Tags.Count.ShouldBe(3);
                reloadedData1.Metrics["cpu"].ShouldBe(80);
            }
        }
    }

    [IntegrationFact]
    public async Task PerDocumentTypeResidencyModeOverride_ShouldHonorExplicitModeOverDefaultOption()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddDistributedCrdtCore(options =>
        {
            options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.Unpacked;
        });

        services.AddDistributedCrdtReplica("ReplicaOverride");

        services.AddCrdt()
                .AddCrdtAotContext(new ResidencyModeTestAotContext())
                .AddCrdtJsonTypeInfoResolver(ResidencyModeTestJsonContext.Default);

        services.AddDistributedDocumentType<ResidencyTestState>("packed-alias", CrdtDocumentResidencyMode.PackedMetadata);
        services.AddDistributedDocumentType<ResidencyTestState>("serialized-alias", CrdtDocumentResidencyMode.FullySerialized);
        services.AddDistributedDocumentType<ResidencyTestState>("default-alias");

        var mockP2p = new Mock<IP2pAlgorithm>();
        mockP2p.SetReturnsDefault(Task.CompletedTask);
        services.AddSingleton(mockP2p.Object);

        using var sp = services.BuildServiceProvider();
        var scope = await sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScopeAsync("ReplicaOverride", cancellationToken: CancellationToken.None);
        var orchestrator = scope.Orchestrator;

        await orchestrator.CreateDocumentAsync("doc-packed", "packed-alias", CancellationToken.None);
        await orchestrator.CreateDocumentAsync("doc-serialized", "serialized-alias", CancellationToken.None);
        await orchestrator.CreateDocumentAsync("doc-default", "default-alias", CancellationToken.None);

        var activeDocs = orchestrator.GetActiveDocuments();
        IDistributedCrdtDocument? packedDoc = null;
        IDistributedCrdtDocument? serializedDoc = null;
        IDistributedCrdtDocument? defaultDoc = null;

        for (int i = 0; i < activeDocs.Count; i++)
        {
            var d = activeDocs[i];
            if (d.DocumentId == "doc-packed") packedDoc = d;
            else if (d.DocumentId == "doc-serialized") serializedDoc = d;
            else if (d.DocumentId == "doc-default") defaultDoc = d;
        }

        (packedDoc as IDistributedCrdtDocument<ResidencyTestState>)!.ResidencyMode.ShouldBe(CrdtDocumentResidencyMode.PackedMetadata);
        (serializedDoc as IDistributedCrdtDocument<ResidencyTestState>)!.ResidencyMode.ShouldBe(CrdtDocumentResidencyMode.FullySerialized);
        (defaultDoc as IDistributedCrdtDocument<ResidencyTestState>)!.ResidencyMode.ShouldBe(CrdtDocumentResidencyMode.Unpacked);
    }

    [IntegrationFact]
    public async Task MemoryCrdtStorage_ShouldStoreOnlySerializedByteArrays_AndNeverRetainLiveObjectReferences()
    {
        var storage = CreateMemoryStorage(out var sp, "ReplicaStorageTest", CrdtDocumentResidencyMode.Unpacked);
        using var provider = sp;

        // 1. Structural reflection check: MemoryCrdtStorage must not have any Dictionary<string, object> field holding live documents,
        // and its serializedDocuments dictionary must be Dictionary<string, byte[]>.
        var fields = typeof(MemoryCrdtStorage).GetFields(BindingFlags.Instance | BindingFlags.NonPublic);
        FieldInfo? serializedDocsField = null;

        foreach (var field in fields)
        {
            field.FieldType.ShouldNotBe(typeof(Dictionary<string, object>));
            if (field.Name == "serializedDocuments")
            {
                serializedDocsField = field;
            }
        }

        serializedDocsField.ShouldNotBeNull();
        serializedDocsField!.FieldType.ShouldBe(typeof(Dictionary<string, byte[]>));

        // 2. Behavioral mutation isolation check: Mutating a model or metadata after SaveDocumentAsync
        // or after LoadDocumentAsync must never mutate the stored bytes inside MemoryCrdtStorage.
        var originalState = new ResidencyTestState
        {
            Id = "isolated-doc",
            Title = "OriginalTitle",
            Counter = 100,
            Tags = new List<string> { "t1" },
            Metrics = new Dictionary<string, int>(StringComparer.Ordinal) { ["m1"] = 1 }
        };

        var metadata = new CrdtMetadata();
        metadata.VersionVector["ReplicaStorageTest"] = 7;
        var originalDoc = new CrdtDocument<ResidencyTestState>(originalState, metadata);

        await storage.SaveDocumentAsync("shard-1", "isolated-doc", originalDoc, CancellationToken.None);

        // Mutate the original in-memory objects after saving
        originalState.Title = "MutatedInPlaceAfterSave";
        originalState.Counter = 9999;
        originalState.Tags.Add("mutated-tag");
        metadata.VersionVector["ReplicaStorageTest"] = 999;

        // Verify stored raw bytes are non-empty and uncorrupted
        var rawBytes1 = await storage.LoadSerializedDocumentAsync("shard-1", "isolated-doc", CancellationToken.None);
        rawBytes1.ShouldNotBeNull();
        rawBytes1!.Length.ShouldBeGreaterThan(0);

        // Mutating the returned byte[] copy must also not mutate MemoryCrdtStorage's internal byte[]
        rawBytes1[0] ^= 0xFF;

        var loadedDoc1 = await storage.LoadDocumentAsync<ResidencyTestState>("shard-1", "isolated-doc", CancellationToken.None);
        loadedDoc1.ShouldNotBeNull();
        loadedDoc1!.Value.Data.ShouldNotBeSameAs(originalState);
        loadedDoc1.Value.Metadata.ShouldNotBeSameAs(metadata);
        loadedDoc1.Value.Data!.Title.ShouldBe("OriginalTitle");
        loadedDoc1.Value.Data.Counter.ShouldBe(100);
        loadedDoc1.Value.Data.Tags.Count.ShouldBe(1);
        loadedDoc1.Value.Metadata!.VersionVector["ReplicaStorageTest"].ShouldBe(7);

        // Mutating the loaded instance must not affect a subsequent load
        loadedDoc1.Value.Data.Title = "MutatedAfterLoad";
        var loadedDoc2 = await storage.LoadDocumentFromAnyShardAsync<ResidencyTestState>("isolated-doc", CancellationToken.None);
        loadedDoc2.ShouldNotBeNull();
        loadedDoc2!.Value.Data.ShouldNotBeSameAs(loadedDoc1.Value.Data);
        loadedDoc2.Value.Data!.Title.ShouldBe("OriginalTitle");
    }

    [IntegrationFact]
    public async Task PackedDocumentLruCache_ShouldKeepHotDocumentsUnpacked_AndPackEvictedDocumentsWithoutDataLoss()
    {
        var modes = new[]
        {
            CrdtDocumentResidencyMode.PackedMetadata,
            CrdtDocumentResidencyMode.FullySerialized
        };

        foreach (var mode in modes)
        {
            using var provider = BuildNode("ReplicaLru", mode, lruCacheSize: 2);
            var lruCache = provider.GetRequiredService<ICrdtPackedBufferLruCache>();
            lruCache.Capacity.ShouldBe(2);
            lruCache.Count.ShouldBe(0);

            var scope = await provider.GetRequiredService<DistributedCrdtScopeManager>()
                .GetOrCreateScopeAsync("ReplicaLru", cancellationToken: CancellationToken.None);
            var orch = scope.Orchestrator;

            // Create 3 documents while LRU capacity is 2
            await orch.CreateDocumentAsync("lru-doc-1", "residency-doc", CancellationToken.None);
            await orch.CreateDocumentAsync("lru-doc-2", "residency-doc", CancellationToken.None);
            await orch.CreateDocumentAsync("lru-doc-3", "residency-doc", CancellationToken.None);

            await orch.ApplyIntentAsync<ResidencyTestState>("lru-doc-1", new SetIntent("Doc1"), nameof(ResidencyTestState.Title), CancellationToken.None);
            await orch.ApplyIntentAsync<ResidencyTestState>("lru-doc-1", new IncrementIntent(10), nameof(ResidencyTestState.Counter), CancellationToken.None);

            await orch.ApplyIntentAsync<ResidencyTestState>("lru-doc-2", new SetIntent("Doc2"), nameof(ResidencyTestState.Title), CancellationToken.None);
            await orch.ApplyIntentAsync<ResidencyTestState>("lru-doc-2", new IncrementIntent(20), nameof(ResidencyTestState.Counter), CancellationToken.None);

            lruCache.Count.ShouldBe(2);

            // Accessing lru-doc-1 promotes it to MRU, making lru-doc-2 the LRU entry
            var doc1 = orch.TryGetLocalDocument<ResidencyTestState>("lru-doc-1")!;
            var doc2 = orch.TryGetLocalDocument<ResidencyTestState>("lru-doc-2")!;
            var doc3 = orch.TryGetLocalDocument<ResidencyTestState>("lru-doc-3")!;

            doc1.ReadFullDocument().Data!.Counter.ShouldBe(10);

            // Applying an intent to lru-doc-3 should evict and pack lru-doc-2
            await orch.ApplyIntentAsync<ResidencyTestState>("lru-doc-3", new SetIntent("Doc3"), nameof(ResidencyTestState.Title), CancellationToken.None);
            await orch.ApplyIntentAsync<ResidencyTestState>("lru-doc-3", new IncrementIntent(30), nameof(ResidencyTestState.Counter), CancellationToken.None);

            lruCache.Count.ShouldBe(2);

            // Verify lru-doc-2 was evicted from the unpacked cache field and packed cleanly into its byte buffer
            var bufferField = typeof(DistributedCrdtDocument<ResidencyTestState>)
                .GetField("documentBuffer", BindingFlags.Instance | BindingFlags.NonPublic)!;

            var buffer1 = bufferField.GetValue(doc1)!;
            var buffer2 = bufferField.GetValue(doc2)!;
            var buffer3 = bufferField.GetValue(doc3)!;

            var cachedFieldName = mode == CrdtDocumentResidencyMode.PackedMetadata ? "cachedMetadata" : "cachedDocument";
            var cachedField = buffer2.GetType().GetField(cachedFieldName, BindingFlags.Instance | BindingFlags.NonPublic)!;

            cachedField.GetValue(buffer1).ShouldNotBeNull();
            cachedField.GetValue(buffer2).ShouldBeNull();
            cachedField.GetValue(buffer3).ShouldNotBeNull();

            // Reading lru-doc-2 should transparently unpack from the byte buffer and re-promote it into the LRU cache (evicting lru-doc-1)
            var doc2Data = doc2.ReadFullDocument();
            doc2Data.Data!.Title.ShouldBe("Doc2");
            doc2Data.Data.Counter.ShouldBe(20);

            cachedField.GetValue(buffer2).ShouldNotBeNull();
            cachedField.GetValue(buffer1).ShouldBeNull();

            // Subsequent mutations on the re-unpacked document must preserve all causal history
            await orch.ApplyIntentAsync<ResidencyTestState>("lru-doc-2", new IncrementIntent(5), nameof(ResidencyTestState.Counter), CancellationToken.None);
            doc2.ReadData().Counter.ShouldBe(25);

            // Clearing the LRU cache should pack all remaining hot buffers
            lruCache.Clear();
            lruCache.Count.ShouldBe(0);
            cachedField.GetValue(buffer1).ShouldBeNull();
            cachedField.GetValue(buffer2).ShouldBeNull();
            cachedField.GetValue(buffer3).ShouldBeNull();

            doc1.ReadData().Counter.ShouldBe(10);
            doc2.ReadData().Counter.ShouldBe(25);
            doc3.ReadData().Counter.ShouldBe(30);
        }
    }

    [IntegrationFact]
    public async Task PackedDocumentLruCache_UnderHighConcurrencyMultiStripeContention_ShouldNeverThrowCollectionModifiedOrLoseUpdates()
    {
        var modes = new[]
        {
            CrdtDocumentResidencyMode.PackedMetadata,
            CrdtDocumentResidencyMode.FullySerialized
        };

        const int documentCount = 32;
        const int lruCapacity = 6;
        const int operationsPerDocument = 40;

        foreach (var mode in modes)
        {
            using var provider = BuildNode("ReplicaLruStress", mode, lruCacheSize: lruCapacity, perDocumentShards: true);
            var lruCache = provider.GetRequiredService<ICrdtPackedBufferLruCache>();
            var scope = await provider.GetRequiredService<DistributedCrdtScopeManager>()
                .GetOrCreateScopeAsync("ReplicaLruStress", cancellationToken: CancellationToken.None);
            var orch = scope.Orchestrator;

            for (var d = 0; d < documentCount; d++)
            {
                await orch.CreateDocumentAsync($"stress-lru-doc-{d}", "residency-doc", CancellationToken.None);
            }

            var workerTasks = new List<Task>(documentCount + 2);
            using var stopBackgroundWorkersCts = new CancellationTokenSource();

            for (var d = 0; d < documentCount; d++)
            {
                var docIndex = d;
                var docId = $"stress-lru-doc-{docIndex}";

                workerTasks.Add(Task.Run(async () =>
                {
                    for (var op = 0; op < operationsPerDocument; op++)
                    {
                        await orch.ApplyIntentAsync<ResidencyTestState>(docId, new IncrementIntent(1), nameof(ResidencyTestState.Counter), CancellationToken.None);
                        await orch.ApplyIntentAsync<ResidencyTestState>(docId, new AddIntent($"tag-{op}"), nameof(ResidencyTestState.Tags), CancellationToken.None);
                        await orch.ApplyIntentAsync<ResidencyTestState>(docId, new MapSetIntent($"metric-{op}", op), nameof(ResidencyTestState.Metrics), CancellationToken.None);

                        if (op % 5 == 0)
                        {
                            var localDoc = orch.TryGetLocalDocument<ResidencyTestState>(docId)!;
                            _ = localDoc.ReadFullDocument();
                        }
                    }
                }));
            }

            // Concurrent cache clears and opportunistic batch checkpoint preparations during active multi-stripe mutations
            workerTasks.Add(Task.Run(async () =>
            {
                while (!stopBackgroundWorkersCts.Token.IsCancellationRequested)
                {
                    lruCache.Clear();
                    var activeDocs = orch.GetActiveDocuments();
                    for (var i = 0; i < activeDocs.Count; i++)
                    {
                        if (activeDocs[i].TryPrepareCheckpoint(out _))
                        {
                            activeDocs[i].RestoreDirtyAfterFailedCheckpoint();
                        }
                    }

                    await Task.Yield();
                }
            }));

            await Task.WhenAll(workerTasks.GetRange(0, documentCount));
            await stopBackgroundWorkersCts.CancelAsync();
            await workerTasks[documentCount];

            lruCache.Count.ShouldBeLessThanOrEqualTo(lruCapacity);

            for (var d = 0; d < documentCount; d++)
            {
                var docId = $"stress-lru-doc-{d}";
                var data = await orch.GetDocumentDataAsync<ResidencyTestState>(docId, CancellationToken.None);
                data.Counter.ShouldBe(operationsPerDocument);
                data.Tags.Count.ShouldBe(operationsPerDocument);
                data.Metrics.Count.ShouldBe(operationsPerDocument);
            }
        }
    }

    [IntegrationFact]
    public async Task EstimateMemoryFootprint_ShouldNeverUnpackOrTouchLruCache_AndShouldReflectCurrentInMemoryForm()
    {
        // Part 1: Direct buffer verification using spy mocks and opaque non-deserializable bytes
        using (var sp = BuildNode("ReplicaEstimatorDirect", CrdtDocumentResidencyMode.PackedMetadata))
        {
            var realMetadataManager = sp.GetRequiredService<ICrdtMetadataManager>();
            var realSerializer = sp.GetRequiredService<ICrdtSerializer>();
            var estimator = sp.GetRequiredService<ICrdtMemoryEstimator>();
            var aotContexts = new CrdtAotContext[] { new ResidencyModeTestAotContext() };
            var emptyDvv = new ShardVersionVectorMap();

            var sampleState = new ResidencyTestState
            {
                Id = "est-buffer-doc",
                Title = "DirectBufferTest",
                Counter = 42,
                Tags = new List<string> { "t1", "t2", "t3" },
                Metrics = new Dictionary<string, int>(StringComparer.Ordinal) { ["cpu"] = 90, ["mem"] = 75 }
            };
            var sampleMetadata = realMetadataManager.Initialize(sampleState);
            sampleMetadata.VersionVector["ReplicaEstimatorDirect"] = 12;
            var sampleDoc = new CrdtDocument<ResidencyTestState>(sampleState, sampleMetadata);

            var mockMetadataManager = new Mock<ICrdtMetadataManager>();
            mockMetadataManager
                .Setup(m => m.Pack(It.IsAny<CrdtDocument<ResidencyTestState>>()))
                .Returns((CrdtDocument<ResidencyTestState> doc) => realMetadataManager.Pack(doc));
            mockMetadataManager
                .Setup(m => m.Unpack(It.IsAny<PackedCrdtDocument<ResidencyTestState>>()))
                .Returns((PackedCrdtDocument<ResidencyTestState> packed) => realMetadataManager.Unpack(packed));

            var mockLruCache = new Mock<ICrdtPackedBufferLruCache>();
            mockLruCache.SetupGet(c => c.Capacity).Returns(4);

            // 1a. PackedMetadataDocumentBuffer: packed form, pinned form, and already-cached form must never call Unpack or Touch
            using (var packedBuffer = new PackedMetadataDocumentBuffer<ResidencyTestState>(
                sampleDoc,
                mockMetadataManager.Object,
                realSerializer,
                mockLruCache.Object))
            {
                var cachedMetaField = typeof(PackedMetadataDocumentBuffer<ResidencyTestState>)
                    .GetField("cachedMetadata", BindingFlags.Instance | BindingFlags.NonPublic)!;

                mockMetadataManager.Invocations.Clear();
                mockLruCache.Invocations.Clear();

                var packedFootprint = packedBuffer.EstimateFootprint(estimator, "est-buffer-doc", "shard-est", -1, emptyDvv, aotContexts);

                mockMetadataManager.Verify(m => m.Unpack(It.IsAny<PackedCrdtDocument<ResidencyTestState>>()), Times.Never);
                mockMetadataManager.Verify(m => m.Pack(It.IsAny<CrdtDocument<ResidencyTestState>>()), Times.Never);
                mockLruCache.Verify(c => c.Touch(It.IsAny<ICrdtPackedBufferCacheable>()), Times.Never);
                cachedMetaField.GetValue(packedBuffer).ShouldBeNull();
                packedFootprint.DataBytes.ShouldBeGreaterThan(0L);
                packedFootprint.MetadataBytes.ShouldBeGreaterThan(0L);

                // Pinned state must not unpack or misreport packed metadata bytes as data bytes
                packedBuffer.Pin();
                var pinnedFootprint = packedBuffer.EstimateFootprint(estimator, "est-buffer-doc", "shard-est", -1, emptyDvv, aotContexts);
                packedBuffer.Unpin();

                pinnedFootprint.DataBytes.ShouldBe(0L);
                pinnedFootprint.MetadataBytes.ShouldBeGreaterThan(0L);
                mockMetadataManager.Verify(m => m.Unpack(It.IsAny<PackedCrdtDocument<ResidencyTestState>>()), Times.Never);

                // Explicitly unpack into LRU cache, then verify estimation measures the current unpacked form without unpacking or touching LRU again
                _ = packedBuffer.UnpackFullDocument();
                cachedMetaField.GetValue(packedBuffer).ShouldNotBeNull();
                mockMetadataManager.Invocations.Clear();
                mockLruCache.Invocations.Clear();

                var hotPackedFootprint = packedBuffer.EstimateFootprint(estimator, "est-buffer-doc", "shard-est", -1, emptyDvv, aotContexts);

                mockMetadataManager.Verify(m => m.Unpack(It.IsAny<PackedCrdtDocument<ResidencyTestState>>()), Times.Never);
                mockLruCache.Verify(c => c.Touch(It.IsAny<ICrdtPackedBufferCacheable>()), Times.Never);
                hotPackedFootprint.MetadataBytes.ShouldBeGreaterThan(0L);
                hotPackedFootprint.WholeDocumentBytes.ShouldBeGreaterThan(packedFootprint.WholeDocumentBytes);
            }

            // 1b. FullySerializedDocumentBuffer: opaque non-deserializable bytes prove deserialization never occurs during estimation
            using (var opaqueSerializedBuffer = new FullySerializedDocumentBuffer<ResidencyTestState>(
                sampleDoc,
                realSerializer,
                mockLruCache.Object))
            {
                var cachedDocField = typeof(FullySerializedDocumentBuffer<ResidencyTestState>)
                    .GetField("cachedDocument", BindingFlags.Instance | BindingFlags.NonPublic)!;

                var opaqueBytes = new byte[] { 0xFF, 0xFE, 0xFD, 0xFC, 0xFB, 0xFA };
                opaqueSerializedBuffer.StoreSerializedBytes(opaqueBytes);
                mockLruCache.Invocations.Clear();

                var opaqueFootprint = opaqueSerializedBuffer.EstimateFootprint(estimator, "est-opaque-doc", "shard-est", -1, emptyDvv, aotContexts);

                cachedDocField.GetValue(opaqueSerializedBuffer).ShouldBeNull();
                mockLruCache.Verify(c => c.Touch(It.IsAny<ICrdtPackedBufferCacheable>()), Times.Never);
                opaqueFootprint.DataBytes.ShouldBe((long)opaqueBytes.Length);
                opaqueFootprint.MetadataBytes.ShouldBe(0L);
                opaqueFootprint.DataAndMetadataBytes.ShouldBe(24L + opaqueBytes.Length);
            }

            // 1c. FullySerializedDocumentBuffer: serialized vs already-cached form reflects current state without touching LRU
            using (var serializedBuffer = new FullySerializedDocumentBuffer<ResidencyTestState>(
                sampleDoc,
                realSerializer,
                mockLruCache.Object))
            {
                var cachedDocField = typeof(FullySerializedDocumentBuffer<ResidencyTestState>)
                    .GetField("cachedDocument", BindingFlags.Instance | BindingFlags.NonPublic)!;

                mockLruCache.Invocations.Clear();
                var serializedFootprint = serializedBuffer.EstimateFootprint(estimator, "est-buffer-doc", "shard-est", -1, emptyDvv, aotContexts);

                cachedDocField.GetValue(serializedBuffer).ShouldBeNull();
                mockLruCache.Verify(c => c.Touch(It.IsAny<ICrdtPackedBufferCacheable>()), Times.Never);
                serializedFootprint.DataBytes.ShouldBeGreaterThan(0L);
                serializedFootprint.MetadataBytes.ShouldBe(0L);

                _ = serializedBuffer.UnpackFullDocument();
                cachedDocField.GetValue(serializedBuffer).ShouldNotBeNull();
                mockLruCache.Invocations.Clear();

                var hotSerializedFootprint = serializedBuffer.EstimateFootprint(estimator, "est-buffer-doc", "shard-est", -1, emptyDvv, aotContexts);

                mockLruCache.Verify(c => c.Touch(It.IsAny<ICrdtPackedBufferCacheable>()), Times.Never);
                hotSerializedFootprint.MetadataBytes.ShouldBeGreaterThan(0L);
                hotSerializedFootprint.WholeDocumentBytes.ShouldBeGreaterThan(serializedFootprint.WholeDocumentBytes);
            }
        }

        // Part 2: End-to-end orchestrator + LRU cache verification across PackedMetadata and FullySerialized modes
        var modes = new[]
        {
            CrdtDocumentResidencyMode.PackedMetadata,
            CrdtDocumentResidencyMode.FullySerialized
        };

        foreach (var mode in modes)
        {
            using var provider = BuildNode("ReplicaEstimatorE2E", mode, lruCacheSize: 1);
            var lruCache = provider.GetRequiredService<ICrdtPackedBufferLruCache>();
            var scope = await provider.GetRequiredService<DistributedCrdtScopeManager>()
                .GetOrCreateScopeAsync("ReplicaEstimatorE2E", cancellationToken: CancellationToken.None);
            var orch = scope.Orchestrator;

            await orch.CreateDocumentAsync("est-doc-1", "residency-doc", CancellationToken.None);
            await orch.CreateDocumentAsync("est-doc-2", "residency-doc", CancellationToken.None);

            // Populate both documents identically; est-doc-2 is modified last so est-doc-1 is evicted from LRU (capacity = 1)
            foreach (var docId in new[] { "est-doc-1", "est-doc-2" })
            {
                await orch.ApplyIntentAsync<ResidencyTestState>(docId, new SetIntent("Payload"), nameof(ResidencyTestState.Title), CancellationToken.None);
                await orch.ApplyIntentAsync<ResidencyTestState>(docId, new IncrementIntent(10), nameof(ResidencyTestState.Counter), CancellationToken.None);
                for (var i = 0; i < 5; i++)
                {
                    await orch.ApplyIntentAsync<ResidencyTestState>(docId, new AddIntent($"tag-{i}"), nameof(ResidencyTestState.Tags), CancellationToken.None);
                    await orch.ApplyIntentAsync<ResidencyTestState>(docId, new MapSetIntent($"m-{i}", i * 10), nameof(ResidencyTestState.Metrics), CancellationToken.None);
                }
            }

            var doc1 = orch.TryGetLocalDocument<ResidencyTestState>("est-doc-1")!;
            var doc2 = orch.TryGetLocalDocument<ResidencyTestState>("est-doc-2")!;

            var bufferField = typeof(DistributedCrdtDocument<ResidencyTestState>)
                .GetField("documentBuffer", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var buffer1 = bufferField.GetValue(doc1)!;
            var buffer2 = bufferField.GetValue(doc2)!;
            var cachedFieldName = mode == CrdtDocumentResidencyMode.PackedMetadata ? "cachedMetadata" : "cachedDocument";
            var cachedField = buffer1.GetType().GetField(cachedFieldName, BindingFlags.Instance | BindingFlags.NonPublic)!;

            cachedField.GetValue(buffer1).ShouldBeNull();
            cachedField.GetValue(buffer2).ShouldNotBeNull();
            lruCache.Count.ShouldBe(1);

            var doc1Footprint = await doc1.EstimateMemoryFootprintAsync(CancellationToken.None);
            var doc1WholeSize = await doc1.EstimateObjectSizeAsync(CancellationToken.None);
            var doc2HotFootprint = await doc2.EstimateMemoryFootprintAsync(CancellationToken.None);

            // Estimating memory must never unpack est-doc-1 or evict est-doc-2
            cachedField.GetValue(buffer1).ShouldBeNull();
            cachedField.GetValue(buffer2).ShouldNotBeNull();
            lruCache.Count.ShouldBe(1);
            doc1WholeSize.ShouldBe(doc1Footprint.WholeDocumentBytes);
            doc1Footprint.WholeDocumentBytes.ShouldBeLessThan(doc2HotFootprint.WholeDocumentBytes);

            // Clearing the LRU cache packs est-doc-2; subsequent estimation must stay packed and report the reduced footprint
            lruCache.Clear();
            cachedField.GetValue(buffer2).ShouldBeNull();

            var doc2PackedFootprint = await doc2.EstimateMemoryFootprintAsync(CancellationToken.None);
            cachedField.GetValue(buffer2).ShouldBeNull();
            lruCache.Count.ShouldBe(0);
            doc2PackedFootprint.WholeDocumentBytes.ShouldBeLessThan(doc2HotFootprint.WholeDocumentBytes);
        }
    }

    private sealed class PerDocumentStressShardIdProvider : IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (document.Data is ResidencyTestState residencyState && !string.IsNullOrEmpty(residencyState.Id))
            {
                return $"shard-{residencyState.Id}";
            }

            return "shard-default";
        }

        public string GetShardId(string documentId, string? scope = null)
        {
            return string.IsNullOrEmpty(documentId) ? "shard-default" : $"shard-{documentId}";
        }

        public string GetShardId<T>(IComparable documentId) where T : class
        {
            return documentId != null ? "shard-default" : $"shard-{documentId}";
        }

        public string GetShardId(IComparable documentId, Type documentType)
        {
            return documentId != null ? "shard-default" : $"shard-{documentId}";
        }
    }

    private static MemoryCrdtStorage CreateMemoryStorage(
        out ServiceProvider serviceProvider,
        string replicaId,
        CrdtDocumentResidencyMode residencyMode)
    {
        serviceProvider = BuildNode(replicaId, residencyMode);
        return (MemoryCrdtStorage)serviceProvider.GetRequiredService<IDistributedCrdtStorage>();
    }

    private static ServiceProvider BuildNode(
        string replicaId,
        CrdtDocumentResidencyMode residencyMode,
        IDistributedCrdtStorage? sharedStorage = null,
        int lruCacheSize = 0,
        bool perDocumentShards = false)
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddDistributedCrdtCore(options =>
        {
            options.DefaultDocumentResidencyMode = residencyMode;
            options.PackedDocumentLruCacheSize = lruCacheSize;
            options.CompactionTtlSeconds = 60;
        });

        services.AddDistributedCrdtReplica(replicaId);

        services.AddCrdt()
                .AddCrdtAotContext(new ResidencyModeTestAotContext())
                .AddCrdtJsonTypeInfoResolver(ResidencyModeTestJsonContext.Default);

        if (perDocumentShards)
        {
            services.AddSingleton<Ama.CRDT.Services.Providers.IShardIdProvider, PerDocumentStressShardIdProvider>();
        }

        services.AddDistributedDocumentType<ResidencyTestState>("residency-doc", residencyMode);
        services.AddDistributedCrdtQuery<ResidencyTestState, ResidencyQueryInputDto, ResidencyQueryResultDto, ResidencyStateClusterQuery>("residency-state-query");

        if (sharedStorage != null)
        {
            services.AddSingleton<IDistributedCrdtStorage>(sharedStorage);
        }
        else
        {
            services.AddSingleton<MemoryCrdtStorage>();
            services.AddSingleton<IDistributedCrdtStorage>(sp => sp.GetRequiredService<MemoryCrdtStorage>());
        }

        var mockP2p = new Mock<IP2pAlgorithm>();
        mockP2p.SetReturnsDefault(Task.CompletedTask);
        services.AddSingleton(mockP2p.Object);

        return services.BuildServiceProvider();
    }
}