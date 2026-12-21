namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class OrchestratorDecompositionTests
{
    private static IServiceProvider BuildNode(Action<IServiceCollection>? configureExtra = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddDistributedCrdtCore();
        services.AddDistributedCrdtReplica("ReplicaA");

        services.AddCrdt()
                .AddCrdtAotContext(new DynamicTestAotContext())
                .AddCrdtJsonTypeInfoResolver(DynamicTestJsonContext.Default);

        services.AddDistributedDocumentType<DocumentOrchestratorIntegrationTests.DynamicTestState>("dynamic-type");
        services.AddDistributedDocumentType<DocumentOrchestratorIntegrationTests.AlternateTestState>("alternate-type");

        var mockP2p = new Mock<IP2pAlgorithm>();
        mockP2p.SetReturnsDefault(Task.CompletedTask);
        services.AddSingleton(mockP2p.Object);

        configureExtra?.Invoke(services);

        return services.BuildServiceProvider();
    }

    [IntegrationFact]
    public async Task ActiveDocumentCatalog_ShouldTrackDocumentsShardCacheAndCanonicalRegistryLookups()
    {
        var sp = BuildNode();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");

        var catalog = scope.ServiceProvider.GetRequiredService<IActiveDocumentCatalog>();
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        catalog.Registry.ShouldNotBeNull();
        catalog.Registry.ShouldBeSameAs(orchestrator.Registry);
        catalog.ActiveDocumentCount.ShouldBe(1);

        await orchestrator.CreateDocumentAsync("cat-doc-1", "dynamic-type", CancellationToken.None);
        await orchestrator.CreateDocumentAsync("cat-doc-1", "alternate-type", CancellationToken.None);

        catalog.ActiveDocumentCount.ShouldBe(3);
        catalog.HasActiveDocumentKey("dynamic-type:cat-doc-1").ShouldBeTrue();
        catalog.HasActiveDocumentKey("alternate-type:cat-doc-1").ShouldBeTrue();

        catalog.EnumerateActiveDocuments(includeRegistry: false).Count().ShouldBe(2);
        catalog.EnumerateActiveDocuments(includeRegistry: true).Count().ShouldBe(3);

        catalog.TryFindRegistryEntry("cat-doc-1", "dynamic-type", out var entry).ShouldBeTrue();
        entry.ShouldNotBeNull();
        entry!.IsDeleted.ShouldBeFalse();

        catalog.DocumentExists<DocumentOrchestratorIntegrationTests.DynamicTestState>("cat-doc-1").ShouldBeTrue();
        catalog.TryGetShardId("cat-doc-1", "dynamic-type").ShouldNotBeNullOrWhiteSpace();

        await orchestrator.DeleteDocumentAsync("cat-doc-1", "dynamic-type", CancellationToken.None);

        catalog.HasActiveDocumentKey("dynamic-type:cat-doc-1").ShouldBeFalse();
        catalog.HasActiveDocumentKey("alternate-type:cat-doc-1").ShouldBeTrue();
        catalog.DocumentExists<DocumentOrchestratorIntegrationTests.DynamicTestState>("cat-doc-1").ShouldBeFalse();
        catalog.ResolvePromotableTypeAlias("cat-doc-1", "dynamic-type", out var isTombstoned).ShouldBeNull();
        isTombstoned.ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task DocumentPromoter_ShouldBeSharedAcrossOrchestratorAndReconciler_AndRestoreDemotedHandoffDvv()
    {
        var shardIsLocal = true;
        var mockDistribution = new Mock<IShardDistributionManager>();
        mockDistribution.Setup(d => d.IsShardLocalAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string shardId, CancellationToken _) =>
                new ValueTask<bool>(shardId == Constants.SystemRegistryDocumentId || shardIsLocal));

        var mockShardIdProvider = new Mock<IShardIdProvider>();
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<CrdtRegistryState>>()))
            .Returns(Constants.SystemRegistryDocumentId);
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<CrdtDocument<DocumentOrchestratorIntegrationTests.DynamicTestState>>()))
            .Returns("flapping-shard");
        mockShardIdProvider.Setup(p => p.GetShardId<DocumentOrchestratorIntegrationTests.DynamicTestState>(It.IsAny<IComparable>()))
            .Returns("flapping-shard");
        mockShardIdProvider.Setup(p => p.GetShardId(It.IsAny<IComparable>(), It.IsAny<Type>()))
            .Returns("flapping-shard");

        var sp = BuildNode(s =>
        {
            s.Replace(ServiceDescriptor.Scoped(_ => mockDistribution.Object));
            s.Replace(ServiceDescriptor.Singleton(_ => mockShardIdProvider.Object));
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("ReplicaA");
        var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var handoffRegistry = scope.ServiceProvider.GetRequiredService<IDemotedShardHandoffRegistry>();
        var dvvManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        await orchestrator.CreateDocumentAsync("flap-doc", "dynamic-type", CancellationToken.None);
        await orchestrator.ApplyIntentAsync<DocumentOrchestratorIntegrationTests.DynamicTestState>(
            "flap-doc",
            new SetIntent(321),
            nameof(DocumentOrchestratorIntegrationTests.DynamicTestState.Value),
            CancellationToken.None);

        var dvvBeforeDemotion = dvvManager.GetShardSnapshot("flapping-shard")["flapping-shard"];
        dvvBeforeDemotion.Versions.ShouldNotBeEmpty();

        // Demote shard via reconciler
        shardIsLocal = false;
        await orchestrator.ReevaluateTopologyAsync(CancellationToken.None);

        orchestrator.TryGetLocalDocument<DocumentOrchestratorIntegrationTests.DynamicTestState>("flap-doc").ShouldBeNull();
        handoffRegistry.TryGetHandoffShard("flapping-shard", out var handoffEntry).ShouldBeTrue();
        handoffEntry.FinalDvv.Versions.ShouldNotBeEmpty();

        // Return shard to local ownership and promote back via shared DocumentPromoter
        shardIsLocal = true;
        await orchestrator.ReevaluateTopologyAsync(CancellationToken.None);

        var restoredDoc = orchestrator.TryGetLocalDocument<DocumentOrchestratorIntegrationTests.DynamicTestState>("flap-doc");
        restoredDoc.ShouldNotBeNull();
        restoredDoc!.ReadData().Value.ShouldBe(321);
        handoffRegistry.TryGetHandoffShard("flapping-shard", out _).ShouldBeFalse();

        var dvvAfterRePromotion = dvvManager.GetShardSnapshot("flapping-shard");
        dvvAfterRePromotion.ContainsKey("flapping-shard").ShouldBeTrue();
        dvvAfterRePromotion["flapping-shard"].Versions.ShouldNotBeEmpty();
    }

    [Fact]
    public async Task StabilizedRingRebalanceScheduler_ShouldCoalesceBursts_AndRespectBoundedMaximumDeferral()
    {
        var options = Options.Create(new DistributedCrdtOptions
        {
            EnableSharding = true,
            TopologyStabilizationDelayMilliseconds = 40
        });

        using var scheduler = new StabilizedRingRebalanceScheduler(
            options,
            NullLogger<StabilizedRingRebalanceScheduler>.Instance);

        scheduler.ShouldStabilize.ShouldBeTrue();

        var invocations = 0;
        var firstInvocationTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Act 1: Rapid burst within initial window coalesces into a single invocation
        for (int i = 0; i < 6; i++)
        {
            scheduler.Schedule(_ =>
            {
                Interlocked.Increment(ref invocations);
                firstInvocationTcs.TrySetResult();
                return Task.CompletedTask;
            });
        }

        scheduler.IsPending.ShouldBeTrue();
        await firstInvocationTcs.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Volatile.Read(ref invocations).ShouldBe(1);

        // Act 2: Continuous scheduling faster than delayMs must still fire within bounded 5x max deferral (no starvation)
        var boundedFiringTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var spamCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));

        while (!boundedFiringTcs.Task.IsCompleted && !spamCts.IsCancellationRequested)
        {
            scheduler.Schedule(_ =>
            {
                Interlocked.Increment(ref invocations);
                boundedFiringTcs.TrySetResult();
                return Task.CompletedTask;
            });

            await Task.Delay(TimeSpan.FromMilliseconds(options.Value.TopologyStabilizationDelayMilliseconds / 4), spamCts.Token);
        }

        await boundedFiringTcs.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Volatile.Read(ref invocations).ShouldBeGreaterThanOrEqualTo(2);

        // Act 3: CancelPending prevents armed callback execution
        var cancelledCount = 0;
        scheduler.Schedule(_ =>
        {
            Interlocked.Increment(ref cancelledCount);
            return Task.CompletedTask;
        });

        scheduler.CancelPending();
        scheduler.IsPending.ShouldBeFalse();
        await Task.Delay(TimeSpan.FromMilliseconds(options.Value.TopologyStabilizationDelayMilliseconds * 2));
        Volatile.Read(ref cancelledCount).ShouldBe(0);
    }
}