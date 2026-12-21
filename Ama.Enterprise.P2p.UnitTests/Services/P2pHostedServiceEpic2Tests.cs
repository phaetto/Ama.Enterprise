namespace Ama.Enterprise.P2p.UnitTests.Services;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services;
using Ama.Enterprise.P2p.Services.Algorithms;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Shouldly;
using Xunit;

public sealed class P2pHostedServiceEpic2Tests
{
    private const string MeshId = "Epic2TestMesh";

    [Fact]
    public void P2pNodeOptions_DefaultMaxDiscoveryInterval_ShouldBeResponsiveThirtySeconds()
    {
        var options = new P2pNodeOptions();

        options.MaxDiscoveryInterval.ShouldBe(TimeSpan.FromSeconds(30));
        options.EnableGracefulGoodbye.ShouldBeTrue();
        options.GoodbyeTimeout.ShouldBe(TimeSpan.FromMilliseconds(500));
    }

    [Fact]
    public async Task DiscoveryLoop_WhenSleepingInExponentialBackoff_WakesImmediatelyOnPeerDeparture()
    {
        var discoveryCalls = 0;
        var secondPollTriggered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wakePollTriggered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var discoveryMock = new Mock<IPeerDiscovery>();
        discoveryMock.SetupGet(d => d.DiscoveryInterval).Returns(TimeSpan.FromSeconds(10));
        discoveryMock.Setup(d => d.StartListeningAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        discoveryMock.Setup(d => d.StopListeningAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        discoveryMock
            .Setup(d => d.DiscoverPeersAsync(It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                var count = Interlocked.Increment(ref discoveryCalls);
                if (count == 1)
                {
                    secondPollTriggered.TrySetResult();
                }
                else if (count >= 2)
                {
                    wakePollTriggered.TrySetResult();
                }

                return Task.FromResult(Enumerable.Empty<PeerNode>());
            });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId, opt =>
        {
            opt.InitialDiscoveryDelay = TimeSpan.Zero;
            opt.MinActivePeers = 1;
            opt.MaxActivePeers = 2;
            opt.MaxDiscoveryInterval = TimeSpan.FromSeconds(30);
            opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
            opt.EnableGracefulGoodbye = false;
        });
        services.AddKeyedSingleton(MeshId, discoveryMock.Object);

        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<IPeerRegistry>();
        var peer1 = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19001));
        var peer2 = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19002));
        await registry.AddOrUpdatePeerAsync(MeshId, peer1, PeerStatus.Active, CancellationToken.None);
        await registry.AddOrUpdatePeerAsync(MeshId, peer2, PeerStatus.Active, CancellationToken.None);

        var hostedService = provider.GetRequiredService<P2pHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        try
        {
            await secondPollTriggered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            // Allow DiscoveryLoopAsync to enter its 20-second backoff sleep
            await Task.Delay(60);

            // Act - Removing an active peer should wake DiscoveryLoopAsync immediately instead of sleeping 20s
            await registry.RemovePeerAsync(MeshId, peer1.Id, CancellationToken.None);

            await wakePollTriggered.Task.WaitAsync(TimeSpan.FromSeconds(1));
            Volatile.Read(ref discoveryCalls).ShouldBeGreaterThanOrEqualTo(2);
        }
        finally
        {
            await hostedService.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task DirectMessageSender_WhenTransportFailsRepeatedly_TransitionsActiveToSuspectToDeadAndIgnoresCallerCancellation()
    {
        var transportMock = new Mock<ITransport>();
        transportMock.Setup(t => t.CanHandle(It.IsAny<PeerEndpoint>())).Returns(true);
        transportMock
            .Setup(t => t.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Returns<PeerEndpoint, IMeshMessage, CancellationToken>((_, _, ct) =>
            {
                if (ct.IsCancellationRequested)
                {
                    return Task.FromException(new OperationCanceledException(ct));
                }

                using var expiredCts = new CancellationTokenSource();
                expiredCts.Cancel();
                return Task.FromException(new OperationCanceledException(expiredCts.Token));
            });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId)
            .ConfigureFailureDetector(fd =>
            {
                fd.HeartbeatInterval = TimeSpan.FromSeconds(60);
                fd.ConsecutiveSendFailuresForSuspect = 2;
                fd.ConsecutiveSendFailuresForDead = 3;
            });
        services.AddKeyedSingleton(MeshId, transportMock.Object);

        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<IPeerRegistry>();
        var directSender = provider.GetRequiredService<IDirectMessageSender>();

        var deadPeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19101));
        await registry.AddOrUpdatePeerAsync(MeshId, deadPeer, PeerStatus.Dead, CancellationToken.None);

        // Sending to an already-Dead peer should not invoke the outbound transport
        await directSender.SendDirectAsync(deadPeer.Id, new byte[] { 1, 2, 3 }, CancellationToken.None);
        transportMock.Verify(t => t.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);

        var failingActivePeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19102));
        await registry.AddOrUpdatePeerAsync(MeshId, failingActivePeer, PeerStatus.Active, CancellationToken.None);

        // Caller-initiated cancellation must NEVER penalize or evict a healthy peer
        for (int i = 0; i < 4; i++)
        {
            using var callerCts = new CancellationTokenSource();
            callerCts.Cancel();
            await Should.ThrowAsync<OperationCanceledException>(async () =>
                await directSender.SendDirectAsync(failingActivePeer.Id, new byte[] { 4, 5, 6 }, callerCts.Token));
        }

        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(failingActivePeer.Id);

        // Failure #1 is absorbed as transient - peer remains Active (no reconfiguration storm)
        await Should.ThrowAsync<OperationCanceledException>(async () =>
            await directSender.SendDirectAsync(failingActivePeer.Id, new byte[] { 4, 5, 6 }, CancellationToken.None));
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(failingActivePeer.Id);

        // Failure #2 transitions peer to Suspect without evicting it yet
        await Should.ThrowAsync<OperationCanceledException>(async () =>
            await directSender.SendDirectAsync(failingActivePeer.Id, new byte[] { 4, 5, 6 }, CancellationToken.None));
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(failingActivePeer.Id);

        // Failure #3 confirms Dead and evicts the peer using CancellationToken.None despite the expired timeout token
        await Should.ThrowAsync<OperationCanceledException>(async () =>
            await directSender.SendDirectAsync(failingActivePeer.Id, new byte[] { 4, 5, 6 }, CancellationToken.None));
        var remainingPeers = await registry.GetAllPeersAsync(MeshId, CancellationToken.None);
        remainingPeers.Select(p => p.Id).ShouldNotContain(failingActivePeer.Id);
    }

    [Fact]
    public async Task DirectMessageSender_WhenTransportThrowsTimeoutException_TransitionsActiveToSuspectToDeadAndIgnoresCallerCancellation()
    {
        var transportMock = new Mock<ITransport>();
        transportMock.Setup(t => t.CanHandle(It.IsAny<PeerEndpoint>())).Returns(true);
        transportMock
            .Setup(t => t.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Returns<PeerEndpoint, IMeshMessage, CancellationToken>((_, _, ct) =>
            {
                if (ct.IsCancellationRequested)
                {
                    return Task.FromException(new OperationCanceledException(ct));
                }

                return Task.FromException(new TimeoutException("Simulated outbound transport send timeout."));
            });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId)
            .ConfigureFailureDetector(fd =>
            {
                fd.HeartbeatInterval = TimeSpan.FromSeconds(60);
                fd.ConsecutiveSendFailuresForSuspect = 2;
                fd.ConsecutiveSendFailuresForDead = 3;
            });
        services.AddKeyedSingleton(MeshId, transportMock.Object);

        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<IPeerRegistry>();
        var directSender = provider.GetRequiredService<IDirectMessageSender>();

        var timedOutPeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19103));
        await registry.AddOrUpdatePeerAsync(MeshId, timedOutPeer, PeerStatus.Active, CancellationToken.None);

        // Caller-initiated cancellation must NEVER increment failure streaks
        for (int i = 0; i < 4; i++)
        {
            using var callerCts = new CancellationTokenSource();
            callerCts.Cancel();
            await Should.ThrowAsync<OperationCanceledException>(async () =>
                await directSender.SendDirectAsync(timedOutPeer.Id, new byte[] { 1, 2, 3 }, callerCts.Token));
        }

        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(timedOutPeer.Id);

        // Timeout #1 is absorbed as transient - peer remains Active while TimeoutException is rethrown
        await Should.ThrowAsync<TimeoutException>(async () =>
            await directSender.SendDirectAsync(timedOutPeer.Id, new byte[] { 4, 5, 6 }, CancellationToken.None));
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(timedOutPeer.Id);

        // Timeout #2 transitions peer to Suspect without evicting it yet
        await Should.ThrowAsync<TimeoutException>(async () =>
            await directSender.SendDirectAsync(timedOutPeer.Id, new byte[] { 4, 5, 6 }, CancellationToken.None));
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(timedOutPeer.Id);

        // Timeout #3 (using explicit mesh overload) confirms Dead and evicts the peer from the registry
        await Should.ThrowAsync<TimeoutException>(async () =>
            await directSender.SendDirectAsync(MeshId, timedOutPeer.Id, new byte[] { 4, 5, 6 }, CancellationToken.None));
        var remainingPeers = await registry.GetAllPeersAsync(MeshId, CancellationToken.None);
        remainingPeers.Select(p => p.Id).ShouldNotContain(timedOutPeer.Id);
    }

    [Fact]
    public async Task DirectMessageSender_WhenSuspectPeerRecoversAfterTimeoutException_ResetsConsecutiveSendFailureStreak()
    {
        var shouldTimeout = true;
        var transportMock = new Mock<ITransport>();
        transportMock.Setup(t => t.CanHandle(It.IsAny<PeerEndpoint>())).Returns(true);
        transportMock
            .Setup(t => t.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Returns<PeerEndpoint, IMeshMessage, CancellationToken>((_, _, _) =>
                Volatile.Read(ref shouldTimeout)
                    ? Task.FromException(new TimeoutException("Simulated outbound transport send timeout."))
                    : Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId)
            .ConfigureFailureDetector(fd =>
            {
                fd.HeartbeatInterval = TimeSpan.FromSeconds(60);
                fd.ConsecutiveSendFailuresForSuspect = 2;
                fd.ConsecutiveSendFailuresForDead = 3;
            });
        services.AddKeyedSingleton(MeshId, transportMock.Object);

        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<IPeerRegistry>();
        var directSender = provider.GetRequiredService<IDirectMessageSender>();
        var healthReporter = provider.GetRequiredKeyedService<IPeerHealthReporter>(MeshId);

        var peer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19104));
        await registry.AddOrUpdatePeerAsync(MeshId, peer, PeerStatus.Active, CancellationToken.None);

        // A single pre-suspect timeout is transient, and a subsequent successful outbound send resets that streak
        await Should.ThrowAsync<TimeoutException>(async () =>
            await directSender.SendDirectAsync(peer.Id, new byte[] { 7, 8, 9 }, CancellationToken.None));
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(peer.Id);

        Volatile.Write(ref shouldTimeout, false);
        await directSender.SendDirectAsync(peer.Id, new byte[] { 7, 8, 9 }, CancellationToken.None);

        // Two consecutive timeouts after reset move the peer to Suspect (2 of 3 failures toward Dead)
        Volatile.Write(ref shouldTimeout, true);
        await Should.ThrowAsync<TimeoutException>(async () =>
            await directSender.SendDirectAsync(peer.Id, new byte[] { 7, 8, 9 }, CancellationToken.None));
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(peer.Id);

        await Should.ThrowAsync<TimeoutException>(async () =>
            await directSender.SendDirectAsync(peer.Id, new byte[] { 7, 8, 9 }, CancellationToken.None));
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(peer.Id);

        // Once Suspect, outbound send success alone does not clear suspicion until an inbound heartbeat arrives
        Volatile.Write(ref shouldTimeout, false);
        await directSender.SendDirectAsync(peer.Id, new byte[] { 7, 8, 9 }, CancellationToken.None);
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Suspect, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(peer.Id);

        // An inbound heartbeat recovers the Suspect peer back to Active and resets its consecutive failure streak
        await healthReporter.RecordInboundHeartbeatAsync(peer.Id, CancellationToken.None);
        (await registry.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None))
            .Select(p => p.Id)
            .ShouldContain(peer.Id);

        // A single subsequent timeout must NOT immediately evict the peer as Dead
        Volatile.Write(ref shouldTimeout, true);
        await Should.ThrowAsync<TimeoutException>(async () =>
            await directSender.SendDirectAsync(peer.Id, new byte[] { 7, 8, 9 }, CancellationToken.None));

        var remainingPeers = await registry.GetAllPeersAsync(MeshId, CancellationToken.None);
        remainingPeers.Select(p => p.Id).ShouldContain(peer.Id);
    }

    [Fact]
    public async Task IdleTwoNodeTcpCluster_ActiveHeartbeatsKeepPeersAlive_AndStopAsyncSendsGoodbyeForImmediateEviction()
    {
        var portA = GetAvailableTcpPort();
        var portB = GetAvailableTcpPort();
        var payloadCountA = 0;
        var payloadCountB = 0;

        await using var providerA = BuildLiveTcpNode(portA, () => Interlocked.Increment(ref payloadCountA));
        await using var providerB = BuildLiveTcpNode(portB, () => Interlocked.Increment(ref payloadCountB));

        var peerIdA = new PeerId(providerA.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<P2pNodeOptions>>().Get(MeshId).LocalPeerId);
        var peerIdB = new PeerId(providerB.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<P2pNodeOptions>>().Get(MeshId).LocalPeerId);

        var hostA = providerA.GetRequiredService<P2pHostedService>();
        var hostB = providerB.GetRequiredService<P2pHostedService>();
        var registryA = providerA.GetRequiredService<IPeerRegistry>();
        var registryB = providerB.GetRequiredService<IPeerRegistry>();

        await hostA.StartAsync(CancellationToken.None);
        await hostB.StartAsync(CancellationToken.None);

        try
        {
            await registryA.AddOrUpdatePeerAsync(MeshId, new PeerNode(peerIdB, new TcpPeerEndpoint("127.0.0.1", portB)), PeerStatus.Active, CancellationToken.None);
            await registryB.AddOrUpdatePeerAsync(MeshId, new PeerNode(peerIdA, new TcpPeerEndpoint("127.0.0.1", portA)), PeerStatus.Active, CancellationToken.None);

            var detectorA = providerA.GetRequiredKeyedService<IFailureDetector>(MeshId);
            var detectorB = providerB.GetRequiredKeyedService<IFailureDetector>(MeshId);
            await detectorA.RecordHeartbeatAsync(peerIdB, CancellationToken.None);
            await detectorB.RecordHeartbeatAsync(peerIdA, CancellationToken.None);

            // Wait past 8x HeartbeatInterval (8 * 70ms = 560ms > 6x DeadThreshold = 420ms) with ZERO application traffic
            await Task.Delay(600);

            // Both idle peers remain Active thanks to lightweight P2P Heartbeat frames, with 0 application payload dispatches
            var activeOnA = (await registryA.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ToList();
            var activeOnB = (await registryB.GetPeersByStatusAsync(MeshId, PeerStatus.Active, CancellationToken.None)).ToList();
            activeOnA.Select(p => p.Id).ShouldContain(peerIdB);
            activeOnB.Select(p => p.Id).ShouldContain(peerIdA);
            Volatile.Read(ref payloadCountA).ShouldBe(0);
            Volatile.Read(ref payloadCountB).ShouldBe(0);

            // Act - Graceful shutdown of Node B broadcasts Goodbye so Node A evicts Node B immediately (< 200ms, before DeadThreshold)
            await hostB.StopAsync(CancellationToken.None);

            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
            while (!cts.IsCancellationRequested)
            {
                var allOnA = (await registryA.GetAllPeersAsync(MeshId, CancellationToken.None)).ToList();
                if (allOnA.Count == 0)
                {
                    break;
                }

                await Task.Delay(15);
            }

            (await registryA.GetAllPeersAsync(MeshId, CancellationToken.None)).ShouldBeEmpty();
        }
        finally
        {
            await hostA.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task HeterogeneousMultiMesh_RegistersDistinctKeyedAlgorithmsPerMesh_AndIsolatesBroadcasts()
    {
        const string gossipMeshId = "HeterogeneousGossipMesh";
        const string pushPullMeshId = "HeterogeneousPushPullMesh";

        var gossipPayloads = new ConcurrentQueue<string>();
        var pushPullPayloads = new ConcurrentQueue<string>();

        var gossipHandlerMock = new Mock<IApplicationPayloadHandler>();
        gossipHandlerMock
            .Setup(h => h.HandlePayloadAsync(gossipMeshId, It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<string, PeerId, ReadOnlyMemory<byte>, CancellationToken>((_, _, payload, _) =>
                gossipPayloads.Enqueue(Encoding.UTF8.GetString(payload.Span)))
            .Returns(Task.CompletedTask);

        var pushPullHandlerMock = new Mock<IApplicationPayloadHandler>();
        pushPullHandlerMock
            .Setup(h => h.HandlePayloadAsync(pushPullMeshId, It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<string, PeerId, ReadOnlyMemory<byte>, CancellationToken>((_, _, payload, _) =>
                pushPullPayloads.Enqueue(Encoding.UTF8.GetString(payload.Span)))
            .Returns(Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();

        services.AddP2pMesh(gossipMeshId, opt =>
            {
                opt.LocalPeerId = Guid.NewGuid();
                opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
                opt.EnableGracefulGoodbye = false;
            })
            .AddGossipNetwork(opt => opt.GossipInterval = TimeSpan.FromSeconds(30));

        services.AddP2pMesh(pushPullMeshId, opt =>
            {
                opt.LocalPeerId = Guid.NewGuid();
                opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
                opt.EnableGracefulGoodbye = false;
            })
            .AddPushPullGossipNetwork(opt =>
            {
                opt.GossipInterval = TimeSpan.FromSeconds(30);
                opt.EnablePushPull = false;
            });

        services.AddKeyedSingleton(gossipMeshId, gossipHandlerMock.Object);
        services.AddKeyedSingleton(pushPullMeshId, pushPullHandlerMock.Object);

        await using var provider = services.BuildServiceProvider();

        var gossipAlgorithm = provider.GetRequiredKeyedService<IP2pAlgorithm>(gossipMeshId);
        var pushPullAlgorithm = provider.GetRequiredKeyedService<IP2pAlgorithm>(pushPullMeshId);

        gossipAlgorithm.ShouldBeOfType<GossipAlgorithm>();
        pushPullAlgorithm.ShouldBeOfType<PushPullGossipAlgorithm>();

        var hostedService = provider.GetRequiredService<P2pHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        try
        {
            await gossipAlgorithm.BroadcastAsync(Encoding.UTF8.GetBytes("gossip-mesh-payload"), CancellationToken.None);
            gossipPayloads.ToArray().ShouldBe(["gossip-mesh-payload"]);
            pushPullPayloads.ShouldBeEmpty();

            await pushPullAlgorithm.BroadcastAsync(Encoding.UTF8.GetBytes("pushpull-mesh-payload"), CancellationToken.None);
            pushPullPayloads.ToArray().ShouldBe(["pushpull-mesh-payload"]);
            gossipPayloads.ToArray().ShouldBe(["gossip-mesh-payload"]);
        }
        finally
        {
            await hostedService.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task InboundPipeline_WhenIdenticalAndZeroLow64BitMessageIdsArriveAcrossMeshes_DoesNotCollideAcrossMeshesAndDeduplicatesPerMesh()
    {
        const string meshA = "IsolatedDedupeGossipMesh";
        const string meshB = "IsolatedDedupePushPullMesh";
        const string meshC = "IsolatedDirectMesh";

        Func<IMeshMessage, Task>? listenerCallbackA = null;
        Func<IMeshMessage, Task>? listenerCallbackB = null;
        Func<IMeshMessage, Task>? listenerCallbackC = null;

        var listenerMockA = CreateCapturingListenerMock(cb => listenerCallbackA = cb);
        var listenerMockB = CreateCapturingListenerMock(cb => listenerCallbackB = cb);
        var listenerMockC = CreateCapturingListenerMock(cb => listenerCallbackC = cb);

        var receivedA = new ConcurrentQueue<string>();
        var receivedB = new ConcurrentQueue<string>();
        var receivedC = new ConcurrentQueue<string>();

        var firstDeliveredA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondDeliveredA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstDeliveredB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondDeliveredB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstDeliveredC = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var handlerMockA = CreateRecordingHandlerMock(receivedA, firstDeliveredA, secondDeliveredA);
        var handlerMockB = CreateRecordingHandlerMock(receivedB, firstDeliveredB, secondDeliveredB);
        var handlerMockC = CreateRecordingHandlerMock(receivedC, firstDeliveredC, null);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();

        services.AddP2pMesh(meshA, opt =>
            {
                opt.LocalPeerId = Guid.NewGuid();
                opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
                opt.EnableGracefulGoodbye = false;
            })
            .AddGossipNetwork(opt => opt.GossipInterval = TimeSpan.FromSeconds(30));

        services.AddP2pMesh(meshB, opt =>
            {
                opt.LocalPeerId = Guid.NewGuid();
                opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
                opt.EnableGracefulGoodbye = false;
            })
            .AddPushPullGossipNetwork(opt =>
            {
                opt.GossipInterval = TimeSpan.FromSeconds(30);
                opt.EnablePushPull = false;
            });

        services.AddP2pMesh(meshC, opt =>
        {
            opt.LocalPeerId = Guid.NewGuid();
            opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
            opt.EnableGracefulGoodbye = false;
        });

        services.AddKeyedSingleton(meshA, listenerMockA.Object);
        services.AddKeyedSingleton(meshB, listenerMockB.Object);
        services.AddKeyedSingleton(meshC, listenerMockC.Object);

        services.AddKeyedSingleton(meshA, handlerMockA.Object);
        services.AddKeyedSingleton(meshB, handlerMockB.Object);
        services.AddKeyedSingleton(meshC, handlerMockC.Object);

        await using var provider = services.BuildServiceProvider();
        var hostedService = provider.GetRequiredService<P2pHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        try
        {
            listenerCallbackA.ShouldNotBeNull();
            listenerCallbackB.ShouldNotBeNull();
            listenerCallbackC.ShouldNotBeNull();

            // Lower 64 bits are 0, which previously collided with the zero-initialized shared seenMessagesCache slot 0
            var sharedZeroLow64MessageId = new Guid(0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8);
            var remoteSender = new PeerId(Guid.NewGuid());

            await listenerCallbackA(new GossipMessage(meshA, Constants.ProtocolVersion, sharedZeroLow64MessageId, remoteSender, 2, Encoding.UTF8.GetBytes("shared-A")));
            await listenerCallbackB(new GossipMessage(meshB, Constants.ProtocolVersion, sharedZeroLow64MessageId, remoteSender, 2, Encoding.UTF8.GetBytes("shared-B")));
            await listenerCallbackC(new GossipMessage(meshC, Constants.ProtocolVersion, sharedZeroLow64MessageId, remoteSender, 1, Encoding.UTF8.GetBytes("shared-C")));

            await Task.WhenAll(firstDeliveredA.Task, firstDeliveredB.Task, firstDeliveredC.Task).WaitAsync(TimeSpan.FromSeconds(2));

            // Re-sending the same MessageId on the SAME mesh must be deduplicated by that mesh's algorithm
            await listenerCallbackA(new GossipMessage(meshA, Constants.ProtocolVersion, sharedZeroLow64MessageId, remoteSender, 2, Encoding.UTF8.GetBytes("duplicate-A")));
            await listenerCallbackB(new GossipMessage(meshB, Constants.ProtocolVersion, sharedZeroLow64MessageId, remoteSender, 2, Encoding.UTF8.GetBytes("duplicate-B")));

            var sentinelId = Guid.NewGuid();
            await listenerCallbackA(new GossipMessage(meshA, Constants.ProtocolVersion, sentinelId, remoteSender, 2, Encoding.UTF8.GetBytes("sentinel-A")));
            await listenerCallbackB(new GossipMessage(meshB, Constants.ProtocolVersion, sentinelId, remoteSender, 2, Encoding.UTF8.GetBytes("sentinel-B")));

            await Task.WhenAll(secondDeliveredA.Task, secondDeliveredB.Task).WaitAsync(TimeSpan.FromSeconds(2));

            receivedA.ToArray().ShouldBe(["shared-A", "sentinel-A"]);
            receivedB.ToArray().ShouldBe(["shared-B", "sentinel-B"]);
            receivedC.ToArray().ShouldBe(["shared-C"]);
        }
        finally
        {
            await hostedService.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task InboundListener_PassesProcessCancellationTokenToQueueWriteAsync_AndUnblocksSaturatedQueueOnShutdown()
    {
        Func<IMeshMessage, Task>? capturedCallback = null;
        var listenerMock = CreateCapturingListenerMock(cb => capturedCallback = cb);

        CancellationToken capturedWriteToken = default;
        var writeBlockedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var queueMock = new Mock<IInboundMessageQueue<IMeshMessage>>();
        queueMock
            .Setup(q => q.ReadAllAsync(It.IsAny<CancellationToken>()))
            .Returns<CancellationToken>(WaitUntilCancelledAsync);
        queueMock
            .Setup(q => q.WriteAsync(It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Returns<IMeshMessage, CancellationToken>(async (_, ct) =>
            {
                capturedWriteToken = ct;
                writeBlockedTcs.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId, opt =>
        {
            opt.LocalPeerId = Guid.NewGuid();
            opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
            opt.EnableGracefulGoodbye = false;
        });
        services.AddKeyedSingleton(MeshId, queueMock.Object);
        services.AddKeyedSingleton(MeshId, listenerMock.Object);

        await using var provider = services.BuildServiceProvider();
        var hostedService = provider.GetRequiredService<P2pHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        capturedCallback.ShouldNotBeNull();

        var inboundMessage = new GossipMessage(
            MeshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(Guid.NewGuid()),
            2,
            new byte[] { 1, 2, 3 });

        var blockedWriteTask = capturedCallback(inboundMessage);
        await writeBlockedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2));

        capturedWriteToken.CanBeCanceled.ShouldBeTrue();
        capturedWriteToken.IsCancellationRequested.ShouldBeFalse();

        await hostedService.StopAsync(CancellationToken.None);

        capturedWriteToken.IsCancellationRequested.ShouldBeTrue();
        await Should.ThrowAsync<OperationCanceledException>(async () =>
            await blockedWriteTask.WaitAsync(TimeSpan.FromSeconds(2)));
    }

    private static Mock<ITransportListener> CreateCapturingListenerMock(Action<Func<IMeshMessage, Task>> onCallbackCaptured)
    {
        var listenerMock = new Mock<ITransportListener>();
        listenerMock
            .Setup(l => l.StartListeningAsync(It.IsAny<Func<IMeshMessage, Task>>(), It.IsAny<CancellationToken>()))
            .Callback<Func<IMeshMessage, Task>, CancellationToken>((cb, _) => onCallbackCaptured(cb))
            .Returns(Task.CompletedTask);
        listenerMock
            .Setup(l => l.StopListeningAsync(It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        return listenerMock;
    }

    private static Mock<IApplicationPayloadHandler> CreateRecordingHandlerMock(
        ConcurrentQueue<string> targetQueue,
        TaskCompletionSource firstSignal,
        TaskCompletionSource? secondSignal)
    {
        var count = 0;
        var handlerMock = new Mock<IApplicationPayloadHandler>();
        handlerMock
            .Setup(h => h.HandlePayloadAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<string, PeerId, ReadOnlyMemory<byte>, CancellationToken>((_, _, payload, _) =>
            {
                targetQueue.Enqueue(Encoding.UTF8.GetString(payload.Span));
                var current = Interlocked.Increment(ref count);
                if (current == 1)
                {
                    firstSignal.TrySetResult();
                }
                else if (current >= 2)
                {
                    secondSignal?.TrySetResult();
                }
            })
            .Returns(Task.CompletedTask);
        return handlerMock;
    }

    private static async IAsyncEnumerable<IMeshMessage> WaitUntilCancelledAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            yield break;
        }
    }

    private static ServiceProvider BuildLiveTcpNode(int listenPort, Action onApplicationPayload)
    {
        var handlerMock = new Mock<IApplicationPayloadHandler>();
        handlerMock
            .Setup(h => h.HandlePayloadAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback(() => onApplicationPayload())
            .Returns(Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId, opt =>
            {
                opt.LocalPeerId = Guid.NewGuid();
                opt.HealthCheckInterval = TimeSpan.FromMilliseconds(60);
                opt.EnableGracefulGoodbye = true;
                opt.GoodbyeTimeout = TimeSpan.FromMilliseconds(300);
            })
            .ConfigureFailureDetector(fd =>
            {
                fd.HeartbeatInterval = TimeSpan.FromMilliseconds(70);
                fd.SuspectThresholdMultiplier = 3;
                fd.DeadThresholdMultiplier = 6;
                fd.EnableActiveHeartbeats = true;
            })
            .AddTcpTransport(tcp =>
            {
                tcp.ListenHost = "127.0.0.1";
                tcp.ListenPort = listenPort;
                tcp.SendTimeout = TimeSpan.FromMilliseconds(500);
            });

        services.AddKeyedSingleton(MeshId, handlerMock.Object);
        return services.BuildServiceProvider();
    }

    private static int GetAvailableTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }
}