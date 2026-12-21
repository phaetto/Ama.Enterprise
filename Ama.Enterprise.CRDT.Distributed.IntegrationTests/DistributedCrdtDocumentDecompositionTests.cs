namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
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
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Shouldly;
using Xunit;

[CrdtAotType(typeof(DistributedCrdtDocumentDecompositionTests.HookedDocState))]
public sealed partial class DecomposedDocTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(DistributedCrdtDocumentDecompositionTests.HookedDocState))]
[JsonSerializable(typeof(CrdtDocument<DistributedCrdtDocumentDecompositionTests.HookedDocState>))]
public sealed partial class DecomposedDocTestJsonContext : JsonSerializerContext
{
}

public sealed class DistributedCrdtDocumentDecompositionTests
{
    public sealed class HookedDocState : IEquatable<HookedDocState>
    {
        public string Id { get; set; } = string.Empty;

        public string Title { get; set; } = string.Empty;

        public bool Equals(HookedDocState? other)
        {
            if (other is null)
            {
                return false;
            }

            return string.Equals(Id, other.Id, StringComparison.Ordinal) &&
                   string.Equals(Title, other.Title, StringComparison.Ordinal);
        }

        public override bool Equals(object? obj) => Equals(obj as HookedDocState);

        public override int GetHashCode() => HashCode.Combine(Id, Title);
    }

    [Fact]
    public void DistributedCrdtDocument_ShouldHoldZeroFieldsCoupledToRegistryOrOrchestrator()
    {
        var openDocType = typeof(DistributedCrdtDocument<>);
        var fields = openDocType.GetFields(BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic);

        foreach (var field in fields)
        {
            field.FieldType.ShouldNotBe(typeof(CrdtDocumentOrchestrator));
            field.FieldType.ShouldNotBe(typeof(CrdtRegistryState));
            field.FieldType.ShouldNotBe(typeof(OrchestratorRegistryStateObserver));
        }
    }

    [Fact]
    public async Task ActiveSyncBatchDebouncer_ShouldRespectCapacityBatchThresholdAndFlush()
    {
        var recordedBatches = new ConcurrentQueue<int>();
        using var debouncer = new ActiveSyncBatchDebouncer(
            "doc-debounce-1",
            activeSyncEnabled: true,
            activeSyncDebounceMs: 5_000,
            activeSyncMaxBatchSize: 3,
            (patch, _) =>
            {
                recordedBatches.Enqueue(patch.Operations?.Count ?? 0);
                return Task.CompletedTask;
            },
            NullLogger.Instance);

        debouncer.GetBufferCapacity().ShouldBe(-1);

        var op1 = CreateDummyOperation("replica-1", 1);
        var op2 = CreateDummyOperation("replica-1", 2);
        var op3 = CreateDummyOperation("replica-1", 3);
        var op4 = CreateDummyOperation("replica-1", 4);

        await debouncer.RecordOrBroadcastAsync(new CrdtPatch([op1]), CancellationToken.None);
        await debouncer.RecordOrBroadcastAsync(new CrdtPatch([op2]), CancellationToken.None);

        recordedBatches.ShouldBeEmpty();
        debouncer.GetBufferCapacity().ShouldBeGreaterThanOrEqualTo(2);

        // Reaching max batch size (3) flushes immediately and resets buffer
        await debouncer.RecordOrBroadcastAsync(new CrdtPatch([op3]), CancellationToken.None);
        recordedBatches.ToArray().ShouldBe([3]);
        debouncer.GetBufferCapacity().ShouldBe(-1);

        // Trailing operation flushes cleanly on explicit FlushAsync
        await debouncer.RecordOrBroadcastAsync(new CrdtPatch([op4]), CancellationToken.None);
        await debouncer.FlushAsync(CancellationToken.None);
        recordedBatches.ToArray().ShouldBe([3, 1]);
    }

    [Fact]
    public void SnapshotCausalAdvanceEvaluator_ShouldEvaluateVersionsDotsAndSanitizeLocalReplica()
    {
        var localMeta = new CrdtMetadata();
        localMeta.VersionVector["replica-local"] = 5;
        localMeta.VersionVector["replica-remote"] = 3;

        var redundantMeta = new CrdtMetadata();
        redundantMeta.VersionVector["replica-local"] = 5;
        redundantMeta.VersionVector["replica-remote"] = 3;

        SnapshotCausalAdvanceEvaluator.HasIncomingSnapshotAdvance(
            localMeta,
            redundantMeta,
            incomingGlobalState: null,
            shardId: "shard-1",
            localScopeReplicaId: "replica-local").ShouldBeFalse();

        // Higher local-replica version in incoming shard DVV is sanitized when local replica is already live
        var selfEchoGlobalState = new ShardVersionVectorMap
        {
            ["shard-1"] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal)
                {
                    ["replica-local"] = 9,
                    ["replica-remote"] = 3
                },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
        };

        var localShardState = new ShardVersionVectorMap
        {
            ["shard-1"] = new DottedVersionVector(
                new Dictionary<string, long>(StringComparer.Ordinal)
                {
                    ["replica-local"] = 5,
                    ["replica-remote"] = 3
                },
                new Dictionary<string, ISet<long>>(StringComparer.Ordinal))
        };

        SnapshotCausalAdvanceEvaluator.HasIncomingSnapshotAdvance(
            localMeta,
            redundantMeta,
            selfEchoGlobalState,
            shardId: "shard-1",
            localScopeReplicaId: "replica-local",
            localShardStateOverride: localShardState).ShouldBeFalse();

        // Unseen remote dot exception in incoming metadata advances causal history
        var dotAdvanceMeta = new CrdtMetadata();
        dotAdvanceMeta.VersionVector["replica-remote"] = 3;
        dotAdvanceMeta.SeenExceptions.Add(CreateDummyOperation("replica-remote", 5));

        SnapshotCausalAdvanceEvaluator.HasIncomingSnapshotAdvance(
            localMeta,
            dotAdvanceMeta,
            incomingGlobalState: null,
            shardId: "shard-1",
            localScopeReplicaId: "replica-local").ShouldBeTrue();
    }

    [Fact]
    public async Task DocumentStorageHydrator_ShouldFollowFourStepFallbackAndSeedStorage()
    {
        var services = new ServiceCollection();
        services.AddCrdt()
            .AddCrdtAotContext(new DecomposedDocTestAotContext())
            .AddCrdtJsonTypeInfoResolver(DecomposedDocTestJsonContext.Default)
            .AddCrdtSerializableType<HookedDocState>("hooked-doc");

        await using var sp = services.BuildServiceProvider();
        var serializer = sp.GetRequiredService<ICrdtSerializer>();

        var expectedDoc = new CrdtDocument<HookedDocState>(
            new HookedDocState { Id = "doc-42", Title = "MigratedFromSeed" },
            new CrdtMetadata());
        var expectedBytes = serializer.SerializeToBytes(expectedDoc);

        // Seed storage holds the document only under raw document ID on a previous shard
        var mockSeedStorage = new Mock<IDistributedCrdtReadOnlyStorage>();
        mockSeedStorage
            .Setup(s => s.LoadSerializedDocumentAsync("shard-new", "hooked-doc:doc-42", It.IsAny<CancellationToken>()))
            .ReturnsAsync((byte[]?)null);
        mockSeedStorage
            .Setup(s => s.LoadSerializedDocumentAsync("shard-new", "doc-42", It.IsAny<CancellationToken>()))
            .ReturnsAsync((byte[]?)null);
        mockSeedStorage
            .Setup(s => s.LoadSerializedDocumentFromAnyShardAsync("hooked-doc:doc-42", It.IsAny<CancellationToken>()))
            .ReturnsAsync((byte[]?)null);
        mockSeedStorage
            .Setup(s => s.LoadSerializedDocumentFromAnyShardAsync("doc-42", It.IsAny<CancellationToken>()))
            .ReturnsAsync(expectedBytes);

        var mockPrimaryStorage = new Mock<IDistributedCrdtStorage>();
        mockPrimaryStorage.SetupGet(s => s.SeedStorage).Returns(mockSeedStorage.Object);

        var loadResult = await DocumentStorageHydrator<HookedDocState>.LoadWithSeedFallbackAsync(
            mockPrimaryStorage.Object,
            shardId: "shard-new",
            documentId: "doc-42",
            typeAlias: "hooked-doc",
            preferSerializedBytes: true,
            cancellationToken: CancellationToken.None);

        loadResult.HasPayload.ShouldBeTrue();
        loadResult.LoadedFromSeedStorage.ShouldBeTrue();
        loadResult.LoadedFromMigratedShard.ShouldBeTrue();
        loadResult.RawStoredBytes.ShouldBe(expectedBytes);

        // Shared serialized lookup used by DocumentFactory
        var factoryBytes = await DocumentStorageHydrator<HookedDocState>.TryLoadSerializedBytesAsync(
            mockSeedStorage.Object,
            serializer,
            shardId: "shard-new",
            documentId: "doc-42",
            typeAlias: "hooked-doc",
            cancellationToken: CancellationToken.None);

        factoryBytes.ShouldBe(expectedBytes);
    }

    [Fact]
    public async Task CustomDocumentPostMutationHook_ShouldControlNonDeltaVersionAndObserverFiltering()
    {
        var hook = new TrackingCustomHook();
        var internalObserver = new InternalFilteredObserver();
        var externalObserver = new ExternalTrackingObserver();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedCrdtCore(o =>
        {
            o.UseDevelopment();
            o.EnableGracefulShutdown = false;
        });
        services.AddCrdt()
            .AddCrdtAotContext(new DecomposedDocTestAotContext())
            .AddCrdtJsonTypeInfoResolver(DecomposedDocTestJsonContext.Default)
            .AddCrdtSerializableType<HookedDocState>("hooked-doc");
        services.AddDistributedDocumentType<HookedDocState>("hooked-doc");
        services.AddDistributedCrdtReplica("node-hooked");
        services.AddScoped<IDocumentPostMutationHook<HookedDocState>>(_ => hook);
        services.AddScoped<IDocumentStateObserver<HookedDocState>>(_ => internalObserver);
        services.AddScoped<IDocumentStateObserver<HookedDocState>>(_ => externalObserver);

        await using var sp = services.BuildServiceProvider();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = await scopeManager.GetOrCreateScopeAsync("node-hooked", cancellationToken: CancellationToken.None);
        var orchestrator = scope.Orchestrator;

        await orchestrator.CreateDocumentAsync("custom-1", "hooked-doc", CancellationToken.None);
        var localDoc = (DistributedCrdtDocument<HookedDocState>)orchestrator.TryGetLocalDocument<HookedDocState>("custom-1")!;
        var baselineNonDeltaVersion = localDoc.NonDeltaStateVersion;

        // 1. Delta mutation: NonDeltaStateVersion stays unchanged, internal observer is skipped, external observer is notified
        hook.TreatAsDelta = true;
        hook.SkipInternalObserver = true;
        await orchestrator.ApplyIntentAsync<HookedDocState>(
            "custom-1",
            new SetIntent("DeltaTitle"),
            nameof(HookedDocState.Title),
            CancellationToken.None);

        localDoc.NonDeltaStateVersion.ShouldBe(baselineNonDeltaVersion);
        hook.PostMutationCalls.ShouldBe(1);
        internalObserver.NotificationCount.ShouldBe(0);
        externalObserver.NotificationCount.ShouldBe(1);

        // 2. Non-delta mutation: NonDeltaStateVersion increments and both observers are notified when SkipInternalObserver is false
        hook.TreatAsDelta = false;
        hook.SkipInternalObserver = false;
        await orchestrator.ApplyIntentAsync<HookedDocState>(
            "custom-1",
            new SetIntent("FullTitle"),
            nameof(HookedDocState.Title),
            CancellationToken.None);

        localDoc.NonDeltaStateVersion.ShouldBe(baselineNonDeltaVersion + 1);
        hook.PostMutationCalls.ShouldBe(2);
        internalObserver.NotificationCount.ShouldBe(1);
        externalObserver.NotificationCount.ShouldBe(2);
    }

    private static CrdtOperation CreateDummyOperation(string replicaId, long clock)
    {
        return new CrdtOperation(
            Guid.NewGuid(),
            replicaId,
            "$.title",
            OperationType.Upsert,
            $"val-{clock}",
            new EpochTimestamp(1000L + clock, 0, replicaId, clock),
            clock,
            ShardId: "shard-1",
            ShardClock: clock);
    }

    private sealed class InternalFilteredObserver : IDocumentStateObserver<HookedDocState>
    {
        private int notificationCount;

        public int NotificationCount => Volatile.Read(ref notificationCount);

        public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref notificationCount);
            return Task.CompletedTask;
        }
    }

    private sealed class ExternalTrackingObserver : IDocumentStateObserver<HookedDocState>
    {
        private int notificationCount;

        public int NotificationCount => Volatile.Read(ref notificationCount);

        public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref notificationCount);
            return Task.CompletedTask;
        }
    }

    private sealed class TrackingCustomHook : IDocumentPostMutationHook<HookedDocState>
    {
        private int postMutationCalls;

        public bool TreatAsDelta { get; set; } = true;

        public bool SkipInternalObserver { get; set; } = true;

        public int PostMutationCalls => Volatile.Read(ref postMutationCalls);

        public DocumentDeltaExtractionResultDto ExtractIntentDelta(
            IOperationIntent? intent,
            string? targetProperty,
            CrdtPatch generatedPatch)
        {
            return TreatAsDelta
                ? new DocumentDeltaExtractionResultDto(true, [targetProperty ?? string.Empty])
                : new DocumentDeltaExtractionResultDto(false, null);
        }

        public DocumentDeltaExtractionResultDto ExtractPatchDelta(CrdtPatch patch)
        {
            return TreatAsDelta
                ? new DocumentDeltaExtractionResultDto(true, ["patch"])
                : new DocumentDeltaExtractionResultDto(false, null);
        }

        [StripeExecutionContext]
        public bool OnPostMutation(
            IReadOnlyList<string>? deltaKeys,
            DocumentPostMutationMode mode,
            bool isFireAndForget)
        {
            Interlocked.Increment(ref postMutationCalls);
            return SkipInternalObserver;
        }

        public bool ShouldSkipStateObserver(IDocumentStateObserver<HookedDocState> observer)
        {
            return observer is InternalFilteredObserver;
        }
    }
}