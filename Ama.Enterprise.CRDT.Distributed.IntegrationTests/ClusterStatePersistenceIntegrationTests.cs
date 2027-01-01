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
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Moq;
using Shouldly;

[CrdtAotType(typeof(ClusterStatePersistenceIntegrationTests.GmvvMaintenanceDocState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class ClusterStateGmvvTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(ClusterStatePersistenceIntegrationTests.GmvvMaintenanceDocState))]
[JsonSerializable(typeof(CrdtDocument<ClusterStatePersistenceIntegrationTests.GmvvMaintenanceDocState>))]
public sealed partial class ClusterStateGmvvTestJsonContext : JsonSerializerContext
{
}

public sealed class ClusterStatePersistenceIntegrationTests : IAsyncDisposable
{
    private readonly IList<ServiceProvider> serviceProviders = new List<ServiceProvider>();
    private readonly IList<IHostedService> startedHostedServices = new List<IHostedService>();

    [IntegrationFact]
    public void ClusterStateTracker_UpdateAndTombstone_StateTransitions()
    {
        // Arrange
        var sp = BuildNode("Replica1");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();
        var remoteDvv = new DottedVersionVector();
        remoteDvv.Versions["RemoteReplica1"] = 10;
        
        var remoteMap = new ShardVersionVectorMap { { "", remoteDvv } };

        // Act - Track a new peer
        tracker.UpdatePeerState("RemoteReplica1", "NetworkId1", remoteMap);

        // Assert
        var states = tracker.GetClusterStates();
        states.Count.ShouldBe(1);
        states[0][""].Versions["RemoteReplica1"].ShouldBe(10);
        tracker.IsReplicaTombstoned("RemoteReplica1").ShouldBeFalse();

        // Act - Unmap network
        tracker.RemovePeerByNetworkId("NetworkId1");

        // Assert - State preserved offline
        tracker.GetClusterStates().Count.ShouldBe(1);

        // Act - Force tombstone
        tracker.TombstoneReplica("RemoteReplica1");

        // Assert
        tracker.GetClusterStates().Count.ShouldBe(0);
        tracker.IsReplicaTombstoned("RemoteReplica1").ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task ClusterStateTracker_ShouldIsolateShards_InShardVersionVectorMap_WhenPersisting()
    {
        // Arrange
        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);
        var tcs = new TaskCompletionSource<ShardVersionVectorMap>();

        storageMock.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
                   .Callback<string, ShardVersionVectorMap, CancellationToken>((_, map, _) => tcs.TrySetResult(map))
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.SaveClusterStateAsync(It.IsAny<string>(), It.IsAny<ClusterStateSnapshotDto>(), It.IsAny<CancellationToken>()))
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(0);

        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ClusterStateSnapshotDto?)null);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(new ShardVersionVectorMap());

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object);

        // Initialize orchestrator natively prior to interacting with documents to avoid null reference exceptions.
        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();

        lock (context.ShardVersionVectors)
        {
            var dvvA = new DottedVersionVector(); dvvA.Versions["Replica1"] = 5;
            var dvvB = new DottedVersionVector(); dvvB.Versions["Replica1"] = 10;
            context.ShardVersionVectors["shard-A"] = dvvA;
            context.ShardVersionVectors["shard-B"] = dvvB;
        }

        var checkpointService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First());

        // Act
        await checkpointService.StartAsync(CancellationToken.None);
        ShardVersionVectorMap capturedMap;
        try
        {
            capturedMap = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            await checkpointService.StopAsync(CancellationToken.None);
        }

        // Assert - Ensures persistence naturally isolates multi-shard matrices gracefully
        capturedMap.ShouldNotBeNull();
        capturedMap.ShouldContainKey("shard-A");
        capturedMap.ShouldContainKey("shard-B");
        capturedMap["shard-A"].Versions["Replica1"].ShouldBe(5);
        capturedMap["shard-B"].Versions["Replica1"].ShouldBe(10);
    }

    [IntegrationFact]
    public async Task ClusterStateTracker_TombstoneCooldown_PurgesExpiredReplicas()
    {
        // Arrange
        var sp = BuildNode("Replica1");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        // Act
        tracker.TombstoneReplica("RemoteReplica1");

        // Assert
        tracker.IsReplicaTombstoned("RemoteReplica1").ShouldBeTrue();

        // Act - Attempt clean up with large cooldown
        tracker.CleanupExpiredTombstones(TimeSpan.FromMinutes(5));

        // Assert
        tracker.IsReplicaTombstoned("RemoteReplica1").ShouldBeTrue();

        // Act - Trigger short cooldown
        await Task.Delay(50);
        tracker.CleanupExpiredTombstones(TimeSpan.FromMilliseconds(10));

        // Assert
        tracker.IsReplicaTombstoned("RemoteReplica1").ShouldBeFalse();
    }

    [IntegrationFact]
    public async Task CrdtMaintenanceService_TombstoneCooldown_PurgesTombstones()
    {
        // Arrange
        var sp = BuildNode("Replica1", services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.MaintenanceIntervalSeconds = 1;
                opt.PeerTombstoneCooldownSeconds = 1;
            });
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        tracker.TombstoneReplica("RemoteReplica1");
        tracker.IsReplicaTombstoned("RemoteReplica1").ShouldBeTrue();

        var maintenanceService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtMaintenanceService>().First());

        // Act
        await maintenanceService.StartAsync(CancellationToken.None);
        try
        {
            await WaitUntilAsync(() => !tracker.IsReplicaTombstoned("RemoteReplica1"), TimeSpan.FromSeconds(10));
        }
        finally
        {
            await maintenanceService.StopAsync(CancellationToken.None);
        }

        // Assert
        tracker.IsReplicaTombstoned("RemoteReplica1").ShouldBeFalse();
    }

    [IntegrationFact]
    public async Task CrdtInitializationService_Startup_RestoresPersistedState()
    {
        // Arrange
        var mockStorage = new Mock<IDistributedCrdtStorage>();
        mockStorage.SetReturnsDefault(Task.CompletedTask);
        var sp = BuildNodeWithStorage("Replica1", mockStorage.Object);

        var savedDvv = new DottedVersionVector();
        savedDvv.Versions["Replica1"] = 100;
        
        var savedMap = new ShardVersionVectorMap { { "shard", savedDvv } };
        
        mockStorage.Setup(s => s.LoadShardVersionVectorMapAsync("Replica1", It.IsAny<CancellationToken>()))
                   .ReturnsAsync(savedMap);
        
        mockStorage.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());

        // Act
        await initService.StartAsync(CancellationToken.None);

        // Assert
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();

        context.ShardVersionVectors["shard"].Versions["Replica1"].ShouldBe(100);
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_ShouldExportAndPersistClusterState_OnInterval()
    {
        // Arrange
        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);
        var tcs = new TaskCompletionSource<ClusterStateSnapshotDto>();

        storageMock.Setup(s => s.SaveClusterStateAsync(It.IsAny<string>(), It.IsAny<ClusterStateSnapshotDto>(), It.IsAny<CancellationToken>()))
                   .Callback<string, ClusterStateSnapshotDto, CancellationToken>((_, state, _) => tcs.TrySetResult(state))
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
                   .Returns(Task.CompletedTask);
                   
        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(0);

        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ClusterStateSnapshotDto?)null);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(new ShardVersionVectorMap());

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object);

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ClusterTracker;

        var dvv = new DottedVersionVector();
        dvv.Versions["ReplicaB"] = 15;
        tracker.UpdatePeerState("ReplicaB", "NetworkB", new ShardVersionVectorMap { { "", dvv } });
        tracker.TombstoneReplica("ReplicaC");

        var checkpointService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First());

        // Act
        await checkpointService.StartAsync(CancellationToken.None);
        Task completedTask;
        try
        {
            completedTask = await Task.WhenAny(tcs.Task, Task.Delay(10_000));
        }
        finally
        {
            await checkpointService.StopAsync(CancellationToken.None);
        }

        // Assert
        completedTask.ShouldBe(tcs.Task, "The background checkpoint service did not invoke SaveClusterStateAsync within the allotted time.");
        
        var capturedState = await tcs.Task;
        capturedState.ShouldNotBeNull();
        
        capturedState.TombstonedReplicas.ShouldContainKey("ReplicaC");
        capturedState.PeerStates.ShouldContainKey("ReplicaB");
        capturedState.PeerStates["ReplicaB"].State[""].Versions["ReplicaB"].ShouldBe(15);
    }

    [IntegrationFact]
    public async Task CrdtInitializationService_ShouldImportClusterState_OnStartup_PreventingAmnesia()
    {
        // Arrange
        var savedDto = new ClusterStateSnapshotDto();
        savedDto.TombstonedReplicas.Add("ReplicaZOMBIE", DateTime.UtcNow);
        savedDto.NetworkIdToReplicaId["NetworkD"] = "ReplicaD";

        var dvv = new DottedVersionVector();
        dvv.Versions["ReplicaD"] = 42;
        
        savedDto.PeerStates["ReplicaD"] = new ClusterPeerStateDto 
        { 
            State = new ShardVersionVectorMap { { "", dvv } }, 
            LastSeen = DateTime.UtcNow 
        };

        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);
        
        storageMock.Setup(s => s.LoadClusterStateAsync("Replica1", It.IsAny<CancellationToken>()))
                   .ReturnsAsync(savedDto);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());
                   
        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync("Replica1", It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ShardVersionVectorMap?)null);

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object);
        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());

        // Act
        await initService.StartAsync(CancellationToken.None);

        // Assert
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ClusterTracker;

        tracker.IsReplicaTombstoned("ReplicaZOMBIE").ShouldBeTrue();
        
        var states = tracker.GetClusterStates();
        states.Count.ShouldBe(1);
        states[0][""].Versions.ShouldContainKeyAndValue("ReplicaD", 42);
        
        var tombstonedPeer = tracker.TombstonePeerByNetworkId("NetworkD");
        tombstonedPeer.ShouldNotBe("ReplicaD"); // We don't load the network volatile info anymore
        tracker.TombstoneReplica("ReplicaD");
        tracker.IsReplicaTombstoned("ReplicaD").ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_ShouldSkipBlindWrites_WhenConfiguredAndUnchanged()
    {
        // Arrange
        var saveClusterCount = 0;
        var saveDvvCount = 0;
        var tcsFirstWrite = new TaskCompletionSource();

        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);

        storageMock.Setup(s => s.SaveClusterStateAsync(It.IsAny<string>(), It.IsAny<ClusterStateSnapshotDto>(), It.IsAny<CancellationToken>()))
                   .Callback(() => Interlocked.Increment(ref saveClusterCount))
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
                   .Callback(() => 
                   {
                       Interlocked.Increment(ref saveDvvCount);
                       tcsFirstWrite.TrySetResult();
                   })
                   .Returns(Task.CompletedTask);
                   
        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(0);

        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ClusterStateSnapshotDto?)null);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(new ShardVersionVectorMap());

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object, services => 
        {
            services.Configure<DistributedCrdtOptions>(opt => 
            {
                opt.CheckpointIntervalSeconds = 1;
                opt.AvoidBlindCheckpointWrites = true;
            });
        });

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var checkpointService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First());

        // Act
        await checkpointService.StartAsync(CancellationToken.None);
        try
        {
            await Task.WhenAny(tcsFirstWrite.Task, Task.Delay(10_000));
            await Task.Delay(2500); // 2 more cycles naturally
        }
        finally
        {
            await checkpointService.StopAsync(CancellationToken.None);
        }

        // Assert
        saveClusterCount.ShouldBe(1, "The background checkpoint service should have skipped subsequent unchanged cluster state writes.");
        saveDvvCount.ShouldBe(1, "The background checkpoint service should have skipped subsequent unchanged DVV writes.");
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_ShouldExecuteWrite_WhenConfiguredButStateMutates()
    {
        // Arrange
        var saveClusterCount = 0;
        var saveDvvCount = 0;
        var tcsFirstWrite = new TaskCompletionSource();
        var tcsSecondWrite = new TaskCompletionSource();

        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);

        storageMock.Setup(s => s.SaveClusterStateAsync(It.IsAny<string>(), It.IsAny<ClusterStateSnapshotDto>(), It.IsAny<CancellationToken>()))
                   .Callback(() => 
                   {
                       var count = Interlocked.Increment(ref saveClusterCount);
                       if (count == 1) tcsFirstWrite.TrySetResult();
                       if (count == 2) tcsSecondWrite.TrySetResult();
                   })
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
                   .Callback(() => Interlocked.Increment(ref saveDvvCount))
                   .Returns(Task.CompletedTask);
                   
        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(0);

        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ClusterStateSnapshotDto?)null);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(new ShardVersionVectorMap());

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object, services => 
        {
            services.Configure<DistributedCrdtOptions>(opt => 
            {
                opt.CheckpointIntervalSeconds = 1;
                opt.AvoidBlindCheckpointWrites = true;
            });
        });

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var checkpointService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First());

        // Act
        await checkpointService.StartAsync(CancellationToken.None);
        try
        {
            await Task.WhenAny(tcsFirstWrite.Task, Task.Delay(10_000));

            var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
            var scope = scopeManager.GetOrCreateScope("Replica1");
            
            scope.ClusterTracker.TombstoneReplica("ReplicaMutated");
            
            var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();
            lock (context.ShardVersionVectors)
            {
                if (!context.ShardVersionVectors.TryGetValue("", out var dvv))
                {
                    dvv = new DottedVersionVector();
                    context.ShardVersionVectors[""] = dvv;
                }
                dvv.Versions["ReplicaMutated"] = 10;
            }

            await Task.WhenAny(tcsSecondWrite.Task, Task.Delay(10_000));
        }
        finally
        {
            await checkpointService.StopAsync(CancellationToken.None);
        }

        // Assert
        saveClusterCount.ShouldBeGreaterThanOrEqualTo(2, "The mutation should have bypassed the blind write rule triggering a persist.");
        saveDvvCount.ShouldBeGreaterThanOrEqualTo(2, "The DVV mutation should have bypassed the blind write rule triggering a persist.");
    }

    [IntegrationFact]
    public void ClusterStateTracker_UpdatePeerState_WhenPeerReconnectsWithNewNetworkId_ReplacesStaleSessionMapping()
    {
        // Arrange
        var sp = BuildNode("Replica1");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        var dvv = new DottedVersionVector();
        dvv.Versions["RemoteReplica1"] = 5;
        var map = new ShardVersionVectorMap { { "default", dvv } };

        tracker.UpdatePeerState("RemoteReplica1", "OldNetworkId", map);
        tracker.GetPeerIdByReplicaId("RemoteReplica1").ShouldBe("OldNetworkId");
        tracker.GetReplicaIdByPeerId("OldNetworkId").ShouldBe("RemoteReplica1");

        // Act - Peer reconnects with a new network session ID
        dvv.Versions["RemoteReplica1"] = 6;
        tracker.UpdatePeerState("RemoteReplica1", "NewNetworkId", map);

        // Assert - 1:1 bidirectional mapping is enforced and old network ID is evicted
        tracker.GetPeerIdByReplicaId("RemoteReplica1").ShouldBe("NewNetworkId");
        tracker.GetReplicaIdByPeerId("NewNetworkId").ShouldBe("RemoteReplica1");
        tracker.GetReplicaIdByPeerId("OldNetworkId").ShouldBeNull();
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_ShouldDetectDotMutationsInDvv_WhenAvoidBlindWritesIsEnabled()
    {
        // Arrange
        var saveDvvCount = 0;
        var tcsFirstWrite = new TaskCompletionSource();
        var tcsSecondWrite = new TaskCompletionSource();

        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);

        storageMock.Setup(s => s.SaveClusterStateAsync(It.IsAny<string>(), It.IsAny<ClusterStateSnapshotDto>(), It.IsAny<CancellationToken>()))
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
                   .Callback(() =>
                   {
                       var count = Interlocked.Increment(ref saveDvvCount);
                       if (count == 1) tcsFirstWrite.TrySetResult();
                       if (count == 2) tcsSecondWrite.TrySetResult();
                   })
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(0);

        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ClusterStateSnapshotDto?)null);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(new ShardVersionVectorMap());

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object, services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.CheckpointIntervalSeconds = 1;
                opt.AvoidBlindCheckpointWrites = true;
            });
        });

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var checkpointService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First());

        // Act
        await checkpointService.StartAsync(CancellationToken.None);
        Task completedSecond;
        try
        {
            await Task.WhenAny(tcsFirstWrite.Task, Task.Delay(10_000));

            var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
            var scope = scopeManager.GetOrCreateScope("Replica1");
            var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();

            // Mutate ONLY the Dots collection (out-of-order causal dot) without changing Versions
            lock (context.ShardVersionVectors)
            {
                if (!context.ShardVersionVectors.TryGetValue("system-document-registry", out var dvv))
                {
                    dvv = new DottedVersionVector();
                    context.ShardVersionVectors["system-document-registry"] = dvv;
                }
                dvv.Add("ReplicaOutOfOrder", 5);
            }

            completedSecond = await Task.WhenAny(tcsSecondWrite.Task, Task.Delay(10_000));
        }
        finally
        {
            await checkpointService.StopAsync(CancellationToken.None);
        }

        // Assert
        completedSecond.ShouldBe(tcsSecondWrite.Task, "A mutation in DVV Dots should be detected and persisted even when contiguous Versions are unchanged.");
        saveDvvCount.ShouldBeGreaterThanOrEqualTo(2);
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_WhenStorageThrowsTransientException_RecoversOnSubsequentCycleAndRetainsDirtyState()
    {
        // Arrange
        var dvvAttemptCount = 0;
        var tcsRecoveredWrite = new TaskCompletionSource();

        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);

        storageMock.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
                   .Returns<string, ShardVersionVectorMap, CancellationToken>((_, _, _) =>
                   {
                       var attempt = Interlocked.Increment(ref dvvAttemptCount);
                       if (attempt == 1)
                       {
                           throw new InvalidOperationException("Simulated transient storage outage.");
                       }

                       tcsRecoveredWrite.TrySetResult();
                       return Task.CompletedTask;
                   });

        storageMock.Setup(s => s.SaveClusterStateAsync(It.IsAny<string>(), It.IsAny<ClusterStateSnapshotDto>(), It.IsAny<CancellationToken>()))
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(0);

        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ClusterStateSnapshotDto?)null);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(new ShardVersionVectorMap());

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object, services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.CheckpointIntervalSeconds = 1;
                opt.AvoidBlindCheckpointWrites = true;
            });
        });

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var checkpointService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First());

        // Act
        await checkpointService.StartAsync(CancellationToken.None);
        Task completed;
        try
        {
            completed = await Task.WhenAny(tcsRecoveredWrite.Task, Task.Delay(10_000));
        }
        finally
        {
            await checkpointService.StopAsync(CancellationToken.None);
        }

        // Assert - First cycle threw, cache was not prematurely updated, and second cycle succeeded
        completed.ShouldBe(tcsRecoveredWrite.Task, "Checkpoint service should survive a transient storage exception and retry on the next cycle.");
        dvvAttemptCount.ShouldBeGreaterThanOrEqualTo(2);
    }

    [IntegrationFact]
    public async Task CrdtCheckpointService_WhenShardAddedOrRemoved_DetectsMapKeyChangeWithAvoidBlindWrites()
    {
        // Arrange
        var saveDvvCount = 0;
        var tcsFirstWrite = new TaskCompletionSource();
        var tcsSecondWrite = new TaskCompletionSource();

        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);

        storageMock.Setup(s => s.SaveClusterStateAsync(It.IsAny<string>(), It.IsAny<ClusterStateSnapshotDto>(), It.IsAny<CancellationToken>()))
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.SaveShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<ShardVersionVectorMap>(), It.IsAny<CancellationToken>()))
                   .Callback(() =>
                   {
                       var count = Interlocked.Increment(ref saveDvvCount);
                       if (count == 1) tcsFirstWrite.TrySetResult();
                       if (count == 2) tcsSecondWrite.TrySetResult();
                   })
                   .Returns(Task.CompletedTask);

        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(0);

        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync((ClusterStateSnapshotDto?)null);

        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
                   .Returns(EmptyJournalStream());

        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                   .ReturnsAsync(new ShardVersionVectorMap());

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object, services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.CheckpointIntervalSeconds = 1;
                opt.AvoidBlindCheckpointWrites = true;
            });
        });

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var checkpointService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtCheckpointService>().First());

        // Act
        await checkpointService.StartAsync(CancellationToken.None);
        Task completedSecond;
        try
        {
            await Task.WhenAny(tcsFirstWrite.Task, Task.Delay(10_000));

            var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
            var scope = scopeManager.GetOrCreateScope("Replica1");
            var versionVectorManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();

            // Register a brand new empty shard in the map
            versionVectorManager.EnsureShardRegistered("brand-new-shard");

            completedSecond = await Task.WhenAny(tcsSecondWrite.Task, Task.Delay(10_000));
        }
        finally
        {
            await checkpointService.StopAsync(CancellationToken.None);
        }

        // Assert
        completedSecond.ShouldBe(tcsSecondWrite.Task, "Adding a new shard key to ShardVersionVectorMap should trigger a checkpoint save.");
        saveDvvCount.ShouldBeGreaterThanOrEqualTo(2);
    }

    [IntegrationFact]
    public void ClusterStateTracker_InitializeState_DoesNotNotifyObservers()
    {
        // Arrange
        var observerMock = new Mock<IClusterStateObserver>();
        var sp = BuildNode("Replica1", services =>
        {
            services.AddScoped(_ => observerMock.Object);
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        var savedDto = new ClusterStateSnapshotDto();
        var dvv = new DottedVersionVector();
        dvv.Versions["ReplicaD"] = 42;
        savedDto.PeerStates["ReplicaD"] = new ClusterPeerStateDto
        {
            State = new ShardVersionVectorMap { { "", dvv } },
            LastSeen = DateTime.UtcNow
        };

        // Act - InitializeState during startup should not trigger topology observers before the system is ready
        tracker.InitializeState(savedDto, TimeSpan.FromMinutes(5));

        // Assert
        observerMock.Verify(o => o.OnClusterTopologyChanged(), Times.Never);
        tracker.GetClusterStates().Count.ShouldBe(1);

        // Act - Subsequent runtime updates should notify observers
        tracker.UpdatePeerState("ReplicaE", "NetworkE", new ShardVersionVectorMap { { "", dvv } });

        // Assert
        observerMock.Verify(o => o.OnClusterTopologyChanged(), Times.Once);
    }

    [IntegrationFact]
    public void ClusterStateTracker_UpdatePeerState_WhenPeerIsAlreadyTombstoned_IgnoresUpdateAndDoesNotNotifyObservers()
    {
        // Arrange
        var observerMock = new Mock<IClusterStateObserver>();
        var sp = BuildNode("Replica1", services =>
        {
            services.AddScoped(_ => observerMock.Object);
        });

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        tracker.TombstoneReplica("TombstonedPeer");
        observerMock.Invocations.Clear();

        var dvv = new DottedVersionVector();
        dvv.Versions["TombstonedPeer"] = 99;
        var map = new ShardVersionVectorMap { { "default", dvv } };

        // Act - Attempt to update state for a replica that is currently tombstoned
        tracker.UpdatePeerState("TombstonedPeer", "ZombieNetId", map);

        // Assert - State and network session mappings are rejected and observers are not notified
        tracker.GetClusterStates().ShouldBeEmpty();
        tracker.GetPeerIdByReplicaId("TombstonedPeer").ShouldBeNull();
        tracker.GetReplicaIdByPeerId("ZombieNetId").ShouldBeNull();
        observerMock.Verify(o => o.OnClusterTopologyChanged(), Times.Never);
    }

    [IntegrationFact]
    public void ClusterStateTracker_EvictStalePeers_WhenTtlIsZeroOrNegative_ReturnsEmptyWithoutEvicting()
    {
        // Arrange
        var sp = BuildNode("Replica1");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        var dvv = new DottedVersionVector();
        dvv.Versions["RemotePeer"] = 1;
        tracker.UpdatePeerState("RemotePeer", "Net1", new ShardVersionVectorMap { { "default", dvv } });

        // Act
        var evictedZero = tracker.GetAndTombstoneExpiredPeers(TimeSpan.Zero);
        var evictedNegative = tracker.GetAndTombstoneExpiredPeers(TimeSpan.FromSeconds(-10));

        // Assert
        evictedZero.ShouldBeEmpty();
        evictedNegative.ShouldBeEmpty();
        tracker.IsReplicaTombstoned("RemotePeer").ShouldBeFalse();
        tracker.GetClusterStates().Count.ShouldBe(1);
    }

    [IntegrationFact]
    public void ClusterStateTracker_TopologyVersion_And_GetTrackedPeerStates_PreservesConnectedAndOfflinePeersWhileKeepingExportPure()
    {
        // Arrange
        var sp = BuildNode("Replica1");
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var tracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();

        var initialEpoch = tracker.TopologyVersion;
        initialEpoch.ShouldBeGreaterThan(0);

        var dvvB = new DottedVersionVector();
        dvvB.Versions["Replica1"] = 5;
        var dvvC = new DottedVersionVector();
        dvvC.Versions["Replica1"] = 3;

        // Act 1 - Register two connected peers -> TopologyVersion advances on each new binding
        tracker.UpdatePeerState("ReplicaB", "NetB", new ShardVersionVectorMap { ["shard-1"] = dvvB });
        var epochAfterB = tracker.TopologyVersion;
        epochAfterB.ShouldBeGreaterThan(initialEpoch);

        tracker.UpdatePeerState("ReplicaC", "NetC", new ShardVersionVectorMap { ["shard-1"] = dvvC });
        var epochAfterC = tracker.TopologyVersion;
        epochAfterC.ShouldBeGreaterThan(epochAfterB);

        // Act 2 - Update DVV for already-mapped ReplicaB with same NetB -> TopologyVersion must NOT advance
        dvvB.Versions["Replica1"] = 8;
        tracker.UpdatePeerState("ReplicaB", "NetB", new ShardVersionVectorMap { ["shard-1"] = dvvB });
        tracker.TopologyVersion.ShouldBe(epochAfterC);

        // Act 3 - ReplicaC temporarily disconnects (network unmapped, state retained for GMVV) -> TopologyVersion advances
        tracker.RemovePeerByNetworkId("NetC");
        var epochAfterUnmapC = tracker.TopologyVersion;
        epochAfterUnmapC.ShouldBeGreaterThan(epochAfterC);

        // Assert - ExportState stays pure (no NetworkIdToReplicaId persisted to disk), while GetTrackedPeerStates returns BOTH
        // connected ReplicaB (with ActiveNetworkPeerId = "NetB") and offline ReplicaC (with ActiveNetworkPeerId = null)!
        var exported = tracker.ExportState();
        exported.NetworkIdToReplicaId.ShouldBeEmpty();
        exported.PeerStates.Count.ShouldBe(2);

        var tracked = tracker.GetTrackedPeerStates();
        tracked.Count.ShouldBe(2);

        var trackedB = tracked.Single(x => x.ReplicaId == "ReplicaB");
        trackedB.ActiveNetworkPeerId.ShouldBe("NetB");
        trackedB.State["shard-1"].Versions["Replica1"].ShouldBe(8);

        var trackedC = tracked.Single(x => x.ReplicaId == "ReplicaC");
        trackedC.ActiveNetworkPeerId.ShouldBeNull();
        trackedC.State["shard-1"].Versions["Replica1"].ShouldBe(3);
    }

    [IntegrationFact]
    public async Task CrdtMaintenanceService_GmvvTrim_IncludesConnectedAndOfflinePeersAndNeverTrimsPastLaggingPeerBeforeTtlExpires()
    {
        // Arrange - Local Replica1 is at version 10 on "shard-gmvv".
        // Connected ReplicaB is at version 7, and temporarily offline ReplicaC (unmapped via RemovePeerByNetworkId) is at version 3.
        // Previously, ExportState().NetworkIdToReplicaId was always empty, causing CrdtMaintenanceService to trim up to local version 10!
        var trimmedBoundsTcs = new TaskCompletionSource<IDictionary<string, long>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var allTrims = new List<Dictionary<string, long>>();

        var storageMock = new Mock<IDistributedCrdtStorage>();
        storageMock.SetReturnsDefault(Task.CompletedTask);
        storageMock.Setup(s => s.GetJournalCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(5);
        storageMock.Setup(s => s.LoadClusterStateAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((ClusterStateSnapshotDto?)null);
        storageMock.Setup(s => s.GetAllJournaledOperationsAsync(It.IsAny<CancellationToken>()))
            .Returns(EmptyJournalStream());
        storageMock.Setup(s => s.LoadShardVersionVectorMapAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ShardVersionVectorMap());
        storageMock.Setup(s => s.TrimAsync("shard-gmvv", It.IsAny<IReadOnlyDictionary<string, long>>(), It.IsAny<CancellationToken>()))
            .Callback<string, IReadOnlyDictionary<string, long>, CancellationToken>((_, bounds, _) =>
            {
                var copy = new Dictionary<string, long>(bounds, StringComparer.Ordinal);
                lock (allTrims)
                {
                    allTrims.Add(copy);
                }

                trimmedBoundsTcs.TrySetResult(copy);
            })
            .Returns(Task.CompletedTask);

        var sp = BuildNodeWithStorage("Replica1", storageMock.Object, services =>
        {
            services.Configure<DistributedCrdtOptions>(opt =>
            {
                opt.MaintenanceIntervalSeconds = 1;
                opt.JournalSoftTrimThreshold = 5000;
                opt.JournalHardTrimThreshold = 10000;
                opt.PeerEvictionTtlSeconds = 0; // Keep offline peers indefinitely unless tombstoned
            });
        });

        var initService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().First());
        await initService.StartAsync(CancellationToken.None);

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var context = scope.ServiceProvider.GetRequiredService<ReplicaContext>();

        // Local Replica1 has Replica1:10
        lock (context.ShardVersionVectors)
        {
            var localDvv = new DottedVersionVector();
            localDvv.Versions["Replica1"] = 10;
            context.ShardVersionVectors["shard-gmvv"] = localDvv;
        }

        // Connected ReplicaB has seen up to Replica1:7
        var dvvB = new DottedVersionVector();
        dvvB.Versions["Replica1"] = 7;
        scope.ClusterTracker.UpdatePeerState("ReplicaB", "NetB", new ShardVersionVectorMap { ["shard-gmvv"] = dvvB });

        // Offline ReplicaC had seen up to Replica1:3 before temporarily disconnecting
        var dvvC = new DottedVersionVector();
        dvvC.Versions["Replica1"] = 3;
        scope.ClusterTracker.UpdatePeerState("ReplicaC", "NetC", new ShardVersionVectorMap { ["shard-gmvv"] = dvvC });
        scope.ClusterTracker.RemovePeerByNetworkId("NetC");

        var maintenanceService = TrackHostedService(sp.GetServices<IHostedService>().OfType<CrdtMaintenanceService>().First());

        // Act 1 - Run maintenance cycle while ReplicaC is offline at v3 and ReplicaB is connected at v7
        await maintenanceService.StartAsync(CancellationToken.None);
        TaskCompletionSource<IDictionary<string, long>> afterTombstoneTcs;
        Task completedSecond;
        try
        {
            var completed = await Task.WhenAny(trimmedBoundsTcs.Task, Task.Delay(10_000));
            completed.ShouldBe(trimmedBoundsTcs.Task, "Expected CrdtMaintenanceService to execute a GMVV trim for shard-gmvv.");

            var firstTrimBounds = await trimmedBoundsTcs.Task;

            // Assert 1 - GMVV must be min(10, 7, 3) = 3, NOT 10 (local-only) and NOT 7 (ignoring offline peer)!
            firstTrimBounds.ShouldContainKeyAndValue("Replica1", 3L);

            // Act 2 - Tombstone offline ReplicaC -> next maintenance cycle should advance GMVV to min(10, 7) = 7 (still NOT 10!)
            afterTombstoneTcs = new TaskCompletionSource<IDictionary<string, long>>(TaskCreationOptions.RunContinuationsAsynchronously);
            storageMock.Setup(s => s.TrimAsync("shard-gmvv", It.IsAny<IReadOnlyDictionary<string, long>>(), It.IsAny<CancellationToken>()))
                .Callback<string, IReadOnlyDictionary<string, long>, CancellationToken>((_, bounds, _) =>
                {
                    if (bounds.TryGetValue("Replica1", out var v) && v == 7L)
                    {
                        afterTombstoneTcs.TrySetResult(new Dictionary<string, long>(bounds, StringComparer.Ordinal));
                    }
                })
                .Returns(Task.CompletedTask);

            scope.ClusterTracker.TombstoneReplica("ReplicaC");

            completedSecond = await Task.WhenAny(afterTombstoneTcs.Task, Task.Delay(10_000));
        }
        finally
        {
            await maintenanceService.StopAsync(CancellationToken.None);
        }

        // Assert 2 - GMVV advanced cleanly to connected ReplicaB's watermark (7) once offline ReplicaC was tombstoned
        completedSecond.ShouldBe(afterTombstoneTcs.Task);
        (await afterTombstoneTcs.Task).ShouldContainKeyAndValue("Replica1", 7L);
    }

    public sealed class GmvvMaintenanceDocState : IEquatable<GmvvMaintenanceDocState>
    {
        public string Id { get; set; } = "doc-gmvv";

        public Dictionary<string, string> Entries { get; set; } = new(StringComparer.Ordinal);

        public bool Equals(GmvvMaintenanceDocState? other)
        {
            if (other is null)
            {
                return false;
            }

            if (ReferenceEquals(this, other))
            {
                return true;
            }

            if (!string.Equals(Id, other.Id, StringComparison.Ordinal) || Entries.Count != other.Entries.Count)
            {
                return false;
            }

            foreach (var kvp in Entries)
            {
                if (!other.Entries.TryGetValue(kvp.Key, out var val) || !string.Equals(kvp.Value, val, StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => Equals(obj as GmvvMaintenanceDocState);

        public override int GetHashCode() => HashCode.Combine(Id, Entries.Count);
    }

    public readonly record struct RecordedDirectWirePacketDto(PeerId TargetPeerId, CrdtMessageWrapper Wrapper);

    [IntegrationFact]
    public async Task CrdtMaintenanceService_RealStorageJournal_PreservesUnseenDeltaOperationsForConnectedAndOfflinePeersUntilEvictionTtlExpires()
    {
        // Arrange - End-to-end GMVV regression test backed by real MemoryCrdtStorage and real CrdtStateSyncPayloadProcessor.
        const string meshId = "GmvvRegressionMesh";
        const string docTypeAlias = "gmvv-doc-type";
        const string docId = "doc-gmvv";

        var sentPackets = new ConcurrentQueue<RecordedDirectWirePacketDto>();
        var directSenderMock = new Mock<IDirectMessageSender>();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.ActiveSyncEnabled = false;
            opt.MaintenanceIntervalSeconds = 1;
            opt.AntiEntropyIntervalSeconds = 1;
            opt.AntiEntropyStartupIntervalSeconds = 1;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.CheckpointIntervalSeconds = 3600;
            opt.PeerEvictionTtlSeconds = 3; // Valid: >= 3 * AntiEntropyIntervalSeconds (1s) and >= MaintenanceIntervalSeconds (1s)
            opt.JournalSoftTrimThreshold = 5000;
            opt.JournalHardTrimThreshold = 10000;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new ClusterStateGmvvTestAotContext())
                .AddCrdtJsonTypeInfoResolver(ClusterStateGmvvTestJsonContext.Default);

        services.AddDistributedDocumentType<GmvvMaintenanceDocState>(docTypeAlias);
        services.AddDistributedCrdtReplica("Replica1", meshId);

        services.AddSingleton(directSenderMock.Object);
        services.AddSingleton(Mock.Of<IP2pAlgorithm>());
        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton<IP2pRpcCorrelator, P2pRpcCorrelator>();
        services.AddSingleton(new P2pMeshMetadata(meshId));

        await using var sp = services.BuildServiceProvider();
        var serializer = sp.GetRequiredService<ICrdtSerializer>();

        directSenderMock
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<PeerId, ReadOnlyMemory<byte>, CancellationToken>((targetPeer, payload, _) =>
            {
                var wrapper = serializer.DeserializeFromBytes<CrdtMessageWrapper>(payload.Span);
                sentPackets.Enqueue(new RecordedDirectWirePacketDto(targetPeer, wrapper));
            })
            .Returns(Task.CompletedTask);

        var initService = sp.GetServices<IHostedService>().OfType<CrdtInitializationService>().Single();
        await initService.StartAsync(CancellationToken.None);

        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var scope = scopeManager.GetOrCreateScope("Replica1");
        var peerRegistry = sp.GetRequiredService<IPeerRegistry>();
        var payloadHandler = sp.GetRequiredKeyedService<IApplicationPayloadHandler>(meshId);

        // Apply 6 operations to doc-gmvv on Replica1
        await scope.Orchestrator.CreateDocumentAsync(docId, docTypeAlias, CancellationToken.None);
        for (int i = 1; i <= 6; i++)
        {
            await scope.Orchestrator.ApplyIntentAsync<GmvvMaintenanceDocState>(
                docId,
                new MapSetIntent($"K{i}", $"V{i}"),
                nameof(GmvvMaintenanceDocState.Entries),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);
        }

        var localDoc = scope.Orchestrator.TryGetLocalDocument<GmvvMaintenanceDocState>(docId);
        localDoc.ShouldNotBeNull();
        var docShardId = localDoc.ShardId;
        var registryShardId = scope.Orchestrator.Registry.ShardId;

        (await scope.Storage.GetJournalCountAsync(docShardId, CancellationToken.None)).ShouldBe(6L);

        // Connected ReplicaB is at Replica1:4; temporarily offline ReplicaC is at Replica1:2
        var peerBId = new PeerId(Guid.NewGuid());
        var peerCOldId = new PeerId(Guid.NewGuid());
        await peerRegistry.AddOrUpdatePeerAsync(meshId, new PeerNode(peerBId, new TcpPeerEndpoint("127.0.0.1", 19101)), PeerStatus.Active, CancellationToken.None);

        var stateB = new ShardVersionVectorMap
        {
            [registryShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 1 }, new Dictionary<string, ISet<long>>()),
            [docShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 4 }, new Dictionary<string, ISet<long>>())
        };
        var stateC = new ShardVersionVectorMap
        {
            [registryShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 1 }, new Dictionary<string, ISet<long>>()),
            [docShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 2 }, new Dictionary<string, ISet<long>>())
        };

        scope.ClusterTracker.UpdatePeerState("ReplicaB", peerBId.Value.ToString(), stateB);
        scope.ClusterTracker.UpdatePeerState("ReplicaC", peerCOldId.Value.ToString(), stateC);
        scope.ClusterTracker.RemovePeerByNetworkId(peerCOldId.Value.ToString());

        var maintenanceService = sp.GetServices<IHostedService>().OfType<CrdtMaintenanceService>().Single();
        await maintenanceService.StartAsync(CancellationToken.None);

        try
        {
            // Act 1 - Wait for the 1st maintenance cycle (before 3s PeerEvictionTtlSeconds expires):
            // GMVV = min(6, 4, 2) = 2 -> operations 1..2 trimmed, leaving exactly 4 unseen operations (3..6) in storage!
            using (var firstTrimCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(2200)))
            {
                while (!firstTrimCts.IsCancellationRequested)
                {
                    if (await scope.Storage.GetJournalCountAsync(docShardId, CancellationToken.None) == 4L)
                    {
                        break;
                    }

                    await Task.Delay(25);
                }
            }

            scope.ClusterTracker.IsReplicaTombstoned("ReplicaC").ShouldBeFalse();
            (await scope.Storage.GetJournalCountAsync(docShardId, CancellationToken.None)).ShouldBe(4L);

            // Act 2 - Offline ReplicaC reconnects with a new PeerId before TTL expires and sends CrdtSync at v2:
            // Replica1 must fulfill ops 3..6 directly via CrdtPatch from the preserved journal (ZERO CrdtSnapshot fallbacks!)
            var peerCNewId = new PeerId(Guid.NewGuid());
            await peerRegistry.AddOrUpdatePeerAsync(meshId, new PeerNode(peerCNewId, new TcpPeerEndpoint("127.0.0.1", 19102)), PeerStatus.Active, CancellationToken.None);
            sentPackets.Clear();

            var syncFromC = new CrdtStateSyncMessage("ReplicaC", stateC);
            var syncWrapper = new CrdtMessageWrapper("Cluster", "CrdtSync", serializer.SerializeToBytes(syncFromC), "ReplicaC");
            await payloadHandler.HandlePayloadAsync(meshId, peerCNewId, serializer.SerializeToBytes(syncWrapper), CancellationToken.None);

            var repliesToC = sentPackets.Where(p => p.TargetPeerId == peerCNewId).ToList();
            repliesToC.ShouldNotBeEmpty();
            repliesToC.ShouldNotContain(p => p.Wrapper.MessageType == "CrdtSnapshot");

            var patchPacketsToC = repliesToC.Where(p => p.Wrapper.MessageType == "CrdtPatch" && p.Wrapper.DocumentId == docId).ToList();
            patchPacketsToC.Count.ShouldBe(1);
            var patchForC = serializer.DeserializeFromBytes<CrdtPatchMessage>(patchPacketsToC[0].Wrapper.Payload!);
            patchForC.Patch.Operations.Count.ShouldBe(4);

            // Act 3 - ReplicaB and ReplicaC catch up to v6, while ReplicaD disconnects at v4 and stays offline past PeerEvictionTtlSeconds (3s)
            var caughtUpState = new ShardVersionVectorMap
            {
                [registryShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 1 }, new Dictionary<string, ISet<long>>()),
                [docShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 6 }, new Dictionary<string, ISet<long>>())
            };
            scope.ClusterTracker.UpdatePeerState("ReplicaB", peerBId.Value.ToString(), caughtUpState);
            scope.ClusterTracker.UpdatePeerState("ReplicaC", peerCNewId.Value.ToString(), caughtUpState);

            var peerDId = new PeerId(Guid.NewGuid());
            var laggingStateD = new ShardVersionVectorMap
            {
                [registryShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 1 }, new Dictionary<string, ISet<long>>()),
                [docShardId] = new DottedVersionVector(new Dictionary<string, long> { ["Replica1"] = 4 }, new Dictionary<string, ISet<long>>())
            };
            scope.ClusterTracker.UpdatePeerState("ReplicaD", peerDId.Value.ToString(), laggingStateD);
            scope.ClusterTracker.RemovePeerByNetworkId(peerDId.Value.ToString());

            // Before ReplicaD's 3s TTL expires, next maintenance cycle trims only up to v4 (leaving 2 ops: v5..v6)
            using (var midTrimCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(2200)))
            {
                while (!midTrimCts.IsCancellationRequested)
                {
                    if (await scope.Storage.GetJournalCountAsync(docShardId, CancellationToken.None) == 2L)
                    {
                        break;
                    }

                    await Task.Delay(25);
                }
            }

            scope.ClusterTracker.IsReplicaTombstoned("ReplicaD").ShouldBeFalse();
            (await scope.Storage.GetJournalCountAsync(docShardId, CancellationToken.None)).ShouldBe(2L);

            // Once ReplicaD exceeds PeerEvictionTtlSeconds (3s), maintenance tombstones ReplicaD and trims the journal completely up to v6 (0 remaining)
            using (var expiryCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            {
                while (!expiryCts.IsCancellationRequested)
                {
                    // Refresh healthy connected peers so only offline ReplicaD expires
                    scope.ClusterTracker.UpdatePeerState("ReplicaB", peerBId.Value.ToString(), caughtUpState);
                    scope.ClusterTracker.UpdatePeerState("ReplicaC", peerCNewId.Value.ToString(), caughtUpState);

                    if (scope.ClusterTracker.IsReplicaTombstoned("ReplicaD") &&
                        await scope.Storage.GetJournalCountAsync(docShardId, CancellationToken.None) == 0L)
                    {
                        break;
                    }

                    await Task.Delay(100);
                }
            }

            scope.ClusterTracker.IsReplicaTombstoned("ReplicaD").ShouldBeTrue();
            (await scope.Storage.GetJournalCountAsync(docShardId, CancellationToken.None)).ShouldBe(0L);
        }
        finally
        {
            await maintenanceService.StopAsync(CancellationToken.None);
            await initService.StopAsync(CancellationToken.None);
        }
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

    private ServiceProvider BuildNode(string replicaId, Action<IServiceCollection>? configureExtra = null)
    {
        return BuildNodeWithStorage(replicaId, null, configureExtra);
    }

    private ServiceProvider BuildNodeWithStorage(string replicaId, IDistributedCrdtStorage? customStorage, Action<IServiceCollection>? configureExtra = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(replicaId);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.CheckpointIntervalSeconds = 1;
            opt.ActiveSyncEnabled = true;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CommandStripeCount = 8;
        });

        services.AddDistributedCrdtReplica(replicaId);

        services.AddCrdt()
                .AddCrdtAotContext(new DistributedCrdtSystemAotContext())
                .AddCrdtJsonTypeInfoResolver(DistributedCrdtSystemJsonContext.Default);

        if (customStorage is not null)
        {
            services.Replace(ServiceDescriptor.Singleton(customStorage));
        }

        services.AddSingleton(Mock.Of<IP2pAlgorithm>());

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

#pragma warning disable CS1998 // Async method lacks 'await' operators and will run synchronously
    private static async IAsyncEnumerable<JournaledOperation> EmptyJournalStream()
    {
        yield break;
    }
#pragma warning restore CS1998 // Async method lacks 'await' operators and will run synchronously

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(condition);

        using var cts = new CancellationTokenSource(timeout);
        while (!condition())
        {
            await Task.Delay(25, cts.Token);
        }
    }
}