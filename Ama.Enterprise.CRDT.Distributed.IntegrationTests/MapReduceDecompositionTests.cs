namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.MapReduce;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Moq;
using Shouldly;

public sealed class MapReduceDecompositionTests : IAsyncDisposable
{
    private const string DocTypeAlias = "test-fleet";
    private readonly IList<ServiceProvider> serviceProviders = new List<ServiceProvider>();

    [IntegrationFact]
    public async Task MapReduceRoutingPlanner_ShouldPartitionCandidatesAcrossAllThreeRoutingModes_AndCoalesceRemotePeers()
    {
        var shardOwners = new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal)
        {
            [Constants.SystemRegistryDocumentId] = new[] { "Replica-1", "Replica-2", "Replica-3" },
            ["shard-doc-local"] = new[] { "Replica-1", "Replica-2" },
            ["shard-doc-remote-a"] = new[] { "Replica-2", "Replica-3" },
            ["shard-doc-remote-b"] = new[] { "Replica-3", "Replica-2" },
            ["shard-doc-unreachable"] = new[] { "Replica-Offline" }
        };

        var mockDistribution = new Mock<IShardDistributionManager>();
        mockDistribution
            .Setup(d => d.GetTargetNodesForShardAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) =>
                new ValueTask<IReadOnlyList<string>>(
                    shardOwners.TryGetValue(shardId, out var owners) ? owners : new[] { "Replica-1" }));
        mockDistribution
            .Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) =>
                new ValueTask<bool>(
                    shardId == Constants.SystemRegistryDocumentId || shardId == "shard-doc-local"));

        var mockShardIdProvider = new Mock<IShardIdProvider>();
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<CrdtRegistryState>>()))
            .Returns(Constants.SystemRegistryDocumentId);
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<ClusterMapReduceIntegrationTests.FleetTestState>>()))
            .Returns((CrdtDocument<ClusterMapReduceIntegrationTests.FleetTestState> doc) => $"shard-{doc.Data?.Id}");
        mockShardIdProvider.Setup(p => p.GetShardId<ClusterMapReduceIntegrationTests.FleetTestState>(It.IsAny<IComparable>()))
            .Returns((IComparable id) => $"shard-{id}");
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<IComparable>(), It.IsAny<Type>()))
            .Returns((IComparable id, Type _) => $"shard-{id}");

        var sp = BuildNode(services =>
        {
            services.Replace(ServiceDescriptor.Scoped(_ => mockDistribution.Object));
            services.Replace(ServiceDescriptor.Singleton(_ => mockShardIdProvider.Object));
        });

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("Replica-1");
        var orchestrator = scope.Orchestrator;
        var tracker = scope.ClusterTracker;
        var planner = scope.ServiceProvider.GetRequiredService<IMapReduceRoutingPlanner>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        tracker.UpdatePeerState("Replica-2", Guid.NewGuid().ToString(), new ShardVersionVectorMap());
        tracker.UpdatePeerState("Replica-3", Guid.NewGuid().ToString(), new ShardVersionVectorMap());

        // Create one local document and inject remote registry entries for remote-a, remote-b, and unreachable
        await orchestrator.CreateDocumentAsync("doc-local", DocTypeAlias, CancellationToken.None);
        foreach (var remoteDocId in new[] { "doc-remote-a", "doc-remote-b", "doc-unreachable" })
        {
            var entry = new CrdtRegistryEntry(remoteDocId, DocTypeAlias, false);
            await orchestrator.Registry!.ApplyIntentAsync(
                new MapSetIntent(CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId), entry),
                nameof(CrdtRegistryState.Documents),
                cancellationToken: CancellationToken.None);
        }

        // Act 1: MinimalShardCover should keep doc-local locally and coalesce doc-remote-b onto already-batched Replica-2!
        var minimalPlan = await planner.BuildRoutingPlanAsync<ClusterMapReduceIntegrationTests.FleetTestState>(
            orchestrator,
            DocTypeAlias,
            new CrdtMapReduceScopeDto(RoutingMode: CrdtMapReduceRoutingMode.MinimalShardCover),
            CancellationToken.None);

        minimalPlan.TotalDocumentsTargeted.ShouldBe(4);
        minimalPlan.LocalDocumentBatch.Count.ShouldBe(1);
        minimalPlan.LocalDocumentBatch[0].DocumentId.ShouldBe("doc-local");
        minimalPlan.RemoteBatchesByReplicaId.Count.ShouldBe(1);
        minimalPlan.RemoteBatchesByReplicaId.ContainsKey("Replica-2").ShouldBeTrue();
        minimalPlan.RemoteBatchesByReplicaId["Replica-2"].Count.ShouldBe(2);
        minimalPlan.UnreachableDocumentIds.ShouldBe(new[] { "doc-unreachable" });

        // Act 2: PrimaryReplicaOnly should route doc-remote-a to Replica-2 and doc-remote-b to its primary Replica-3
        var primaryPlan = await planner.BuildRoutingPlanAsync<ClusterMapReduceIntegrationTests.FleetTestState>(
            orchestrator,
            DocTypeAlias,
            new CrdtMapReduceScopeDto(RoutingMode: CrdtMapReduceRoutingMode.PrimaryReplicaOnly),
            CancellationToken.None);

        primaryPlan.LocalDocumentBatch.Count.ShouldBe(1);
        primaryPlan.RemoteBatchesByReplicaId.Count.ShouldBe(2);
        primaryPlan.RemoteBatchesByReplicaId["Replica-2"].ShouldBe(new[] { "doc-remote-a" });
        primaryPlan.RemoteBatchesByReplicaId["Replica-3"].ShouldBe(new[] { "doc-remote-b" });

        // Act 3: AllReplicas should assign every replica hosting each shard
        var allReplicasPlan = await planner.BuildRoutingPlanAsync<ClusterMapReduceIntegrationTests.FleetTestState>(
            orchestrator,
            DocTypeAlias,
            new CrdtMapReduceScopeDto(RoutingMode: CrdtMapReduceRoutingMode.AllReplicas),
            CancellationToken.None);

        allReplicasPlan.LocalDocumentBatch.Count.ShouldBe(1);
        allReplicasPlan.RemoteBatchesByReplicaId["Replica-2"].Count.ShouldBe(3);
        allReplicasPlan.RemoteBatchesByReplicaId["Replica-3"].Count.ShouldBe(2);
    }

    [IntegrationFact]
    public async Task MapReduceRemoteBatchDispatcher_ShouldFailOverOnMissingOrFailedPeer_AndShortCircuitInFlightPeers()
    {
        var senderMock = new Mock<IDirectMessageSender>();
        var peer2Id = new PeerId(Guid.NewGuid());
        var peer3Id = new PeerId(Guid.NewGuid());

        var sp = BuildNode(services =>
        {
            services.AddSingleton(senderMock.Object);
        });

        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("Replica-1");
        var serializer = scope.ServiceProvider.GetRequiredService<ICrdtSerializer>();
        var correlator = scope.ServiceProvider.GetRequiredService<IP2pRpcCorrelator>();
        var dispatcher = scope.ServiceProvider.GetRequiredService<IMapReduceRemoteBatchDispatcher>();

        scope.ClusterTracker.UpdatePeerState("Replica-2", peer2Id.Value.ToString(), new ShardVersionVectorMap());
        scope.ClusterTracker.UpdatePeerState("Replica-3", peer3Id.Value.ToString(), new ShardVersionVectorMap());

        // Scenario 1: Replica-2 fails on doc-failover; dispatcher fails over to Replica-3 and succeeds
        senderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns((PeerId targetPeer, ReadOnlyMemory<byte> payload, CancellationToken _) =>
            {
                var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(payload.Span);
                var request = serializer.DeserializeFromBytes<CrdtMapReduceRequestDto>(wrapper.Payload);

                if (targetPeer == peer2Id)
                {
                    var responseBytes = serializer.SerializeToBytes(new CrdtMapReduceResponseDto
                    {
                        CorrelationId = request.CorrelationId,
                        IsSuccess = false,
                        ErrorMessage = "Simulated primary failure"
                    });
                    correlator.ResolveRequest(request.CorrelationId, responseBytes);
                }
                else if (targetPeer == peer3Id)
                {
                    var acc = new ClusterMapReduceIntegrationTests.LowBatteryResultDto(new[] { "doc-failover:dev-1" });
                    var responseBytes = serializer.SerializeToBytes(new CrdtMapReduceResponseDto
                    {
                        CorrelationId = request.CorrelationId,
                        IsSuccess = true,
                        HasAccumulator = true,
                        EvaluatedDocumentCount = 1,
                        SerializedAccumulator = serializer.SerializeToBytes(acc)
                    });
                    correlator.ResolveRequest(request.CorrelationId, responseBytes);
                }

                return Task.CompletedTask;
            });

        var initialBatches = new Dictionary<string, IList<string>>(StringComparer.Ordinal)
        {
            ["Replica-2"] = new List<string> { "doc-failover" }
        };
        var candidates = new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal)
        {
            ["doc-failover"] = new[] { "Replica-2", "Replica-3" }
        };
        var unreachable = new List<string>();

        var failoverOutcome = await dispatcher.DispatchRemoteBatchesAsync<
            ClusterMapReduceIntegrationTests.FleetTestState,
            ClusterMapReduceIntegrationTests.LowBatteryQueryDto,
            ClusterMapReduceIntegrationTests.LowBatteryResultDto,
            ClusterMapReduceIntegrationTests.LowBatteryResultDto>(
            "test-low-battery-query",
            DocTypeAlias,
            new ClusterMapReduceIntegrationTests.LowBatteryQueryDto(20),
            new ClusterMapReduceIntegrationTests.LowBatterySearchQueryHandler(),
            new CrdtMapReduceScopeDto(RoutingMode: CrdtMapReduceRoutingMode.MinimalShardCover),
            initialBatches,
            candidates,
            unreachable,
            CancellationToken.None);

        failoverOutcome.RemotePeersContacted.ShouldBe(2);
        failoverOutcome.RemoteDocumentsEvaluated.ShouldBe(1);
        failoverOutcome.Accumulators.Count.ShouldBe(1);
        failoverOutcome.Accumulators[0].MatchedDeviceKeys.ShouldBe(new[] { "doc-failover:dev-1" });
        unreachable.ShouldBeEmpty();

        // Scenario 2: Short-circuit cancels slower sibling RPC immediately
        var slowPeerCancelledTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        senderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns(async (PeerId targetPeer, ReadOnlyMemory<byte> payload, CancellationToken ct) =>
            {
                var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(payload.Span);
                var request = serializer.DeserializeFromBytes<CrdtMapReduceRequestDto>(wrapper.Payload);

                if (targetPeer == peer2Id)
                {
                    var foundAcc = new ClusterMapReduceIntegrationTests.FindDeviceResultDto(true, "doc-fast");
                    var responseBytes = serializer.SerializeToBytes(new CrdtMapReduceResponseDto
                    {
                        CorrelationId = request.CorrelationId,
                        IsSuccess = true,
                        HasAccumulator = true,
                        EvaluatedDocumentCount = 1,
                        SerializedAccumulator = serializer.SerializeToBytes(foundAcc)
                    });
                    correlator.ResolveRequest(request.CorrelationId, responseBytes);
                    return;
                }

                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(10), ct);
                }
                catch (OperationCanceledException)
                {
                    slowPeerCancelledTcs.TrySetResult(true);
                    throw;
                }
            });

        var shortCircuitOutcome = await dispatcher.DispatchRemoteBatchesAsync<
            ClusterMapReduceIntegrationTests.FleetTestState,
            ClusterMapReduceIntegrationTests.FindDeviceInputDto,
            ClusterMapReduceIntegrationTests.FindDeviceResultDto,
            ClusterMapReduceIntegrationTests.FindDeviceResultDto>(
            "test-find-device-sc",
            DocTypeAlias,
            new ClusterMapReduceIntegrationTests.FindDeviceInputDto("target-dev"),
            new ClusterMapReduceIntegrationTests.FindDeviceShortCircuitQueryHandler(),
            default,
            new Dictionary<string, IList<string>>(StringComparer.Ordinal)
            {
                ["Replica-2"] = new List<string> { "doc-fast" },
                ["Replica-3"] = new List<string> { "doc-slow" }
            },
            new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal),
            new List<string>(),
            CancellationToken.None);

        shortCircuitOutcome.WasShortCircuited.ShouldBeTrue();
        (await slowPeerCancelledTcs.Task.WaitAsync(TimeSpan.FromSeconds(10))).ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task ShardOnDemandHydrator_ShouldBeSharedViaDi_CacheWithinBatch_AndPullEmptyLocalShardOnce()
    {
        var pullCalls = 0;
        var mockPullCoordinator = new Mock<ICrdtSnapshotPullCoordinator>();

        IServiceProvider? rootProvider = null;
        mockPullCoordinator
            .Setup(p => p.PullShardAsync(It.IsAny<ICrdtDocumentOrchestrator>(), "cold-shard", It.IsAny<CancellationToken>()))
            .Returns((ICrdtDocumentOrchestrator _, string shardId, CancellationToken _) =>
            {
                Interlocked.Increment(ref pullCalls);
                var scope = rootProvider!.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("Replica-1");
                var dvvMgr = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
                var hydratedDvv = new DottedVersionVector(
                    new Dictionary<string, long>(StringComparer.Ordinal) { ["Replica-2"] = 1 },
                    new Dictionary<string, ISet<long>>(StringComparer.Ordinal));
                dvvMgr.MergeShardState(shardId, new ShardVersionVectorMap { [shardId] = hydratedDvv });
                return Task.FromResult(true);
            });

        rootProvider = BuildNode(services =>
        {
            services.Replace(ServiceDescriptor.Scoped(_ => mockPullCoordinator.Object));
        });

        var replicaScope = rootProvider.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope("Replica-1");
        await replicaScope.Orchestrator.InitializeAsync(CancellationToken.None);

        var peerDvv = new DottedVersionVector(
            new Dictionary<string, long>(StringComparer.Ordinal) { ["Replica-2"] = 1 },
            new Dictionary<string, ISet<long>>(StringComparer.Ordinal));
        var peerShardMap = new ShardVersionVectorMap { ["cold-shard"] = peerDvv };
        replicaScope.ClusterTracker.UpdatePeerState("Replica-2", Guid.NewGuid().ToString(), peerShardMap);

        var hydrator = replicaScope.ServiceProvider.GetRequiredService<IShardOnDemandHydrator>();
        var batchCache = new Dictionary<string, bool>(StringComparer.Ordinal);
        IReadOnlyList<TrackedClusterPeerStateDto>? peersSnapshot = null;

        // First check on cold-shard pulls once and hydrates
        var first = await hydrator.EnsureLocalShardHydratedAsync(
            replicaScope.Orchestrator,
            "cold-shard",
            batchCache,
            peersSnapshot,
            CancellationToken.None);
        peersSnapshot = first.TrackedPeersSnapshot;

        // Second check in same batch hits O(1) execution cache without re-pulling
        var second = await hydrator.EnsureLocalShardHydratedAsync(
            replicaScope.Orchestrator,
            "cold-shard",
            batchCache,
            peersSnapshot,
            CancellationToken.None);

        first.IsHydrated.ShouldBeTrue();
        second.IsHydrated.ShouldBeTrue();
        pullCalls.ShouldBe(1);

        // Executor resolved via DI shares the exact same scoped IShardOnDemandHydrator service
        var executor = replicaScope.ServiceProvider.GetRequiredKeyedService<ICrdtMapReduceExecutor>("test-low-battery-query");
        var serializer = replicaScope.ServiceProvider.GetRequiredService<ICrdtSerializer>();
        var execOutcome = await executor.ExecuteSerializedLocalBatchAsync(
            replicaScope.ServiceProvider,
            Array.Empty<string>(),
            serializer.SerializeToBytes(new ClusterMapReduceIntegrationTests.LowBatteryQueryDto(20)),
            CancellationToken.None);

        execOutcome.IsSuccess.ShouldBeTrue();
    }

    public async ValueTask DisposeAsync()
    {
        for (var i = serviceProviders.Count - 1; i >= 0; i--)
        {
            try
            {
                await serviceProviders[i].DisposeAsync();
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
            opt.EnableSharding = true;
            opt.ShardReplicationFactor = 2;
            opt.RpcMaxRetries = 3;
            opt.RpcRetryDelayMilliseconds = 0;
            opt.RpcTimeoutMilliseconds = 2000;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new ClusterMapReduceTestAotContext())
                .AddCrdtJsonTypeInfoResolver(ClusterMapReduceTestJsonContext.Default)
                .AddCrdtSerializableType<ClusterMapReduceIntegrationTests.DeviceTestItem>("test-device-item");

        services.AddDistributedDocumentType<ClusterMapReduceIntegrationTests.FleetTestState>(DocTypeAlias);
        services.AddDistributedCrdtQuery<
            ClusterMapReduceIntegrationTests.FleetTestState,
            ClusterMapReduceIntegrationTests.LowBatteryQueryDto,
            ClusterMapReduceIntegrationTests.LowBatteryResultDto,
            ClusterMapReduceIntegrationTests.LowBatterySearchQueryHandler>("test-low-battery-query");
        services.AddDistributedCrdtQuery<
            ClusterMapReduceIntegrationTests.FleetTestState,
            ClusterMapReduceIntegrationTests.FindDeviceInputDto,
            ClusterMapReduceIntegrationTests.FindDeviceResultDto,
            ClusterMapReduceIntegrationTests.FindDeviceShortCircuitQueryHandler>("test-find-device-sc");

        services.AddDistributedCrdtReplica("Replica-1");

        var mockP2p = new Mock<IP2pAlgorithm>();
        mockP2p.SetReturnsDefault(Task.CompletedTask);
        services.AddSingleton(mockP2p.Object);

        configureExtra?.Invoke(services);

        var provider = services.BuildServiceProvider();
        serviceProviders.Add(provider);
        return provider;
    }
}