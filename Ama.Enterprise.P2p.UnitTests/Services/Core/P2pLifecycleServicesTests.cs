namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class P2pLifecycleServicesTests
{
    private const string MeshId = "LifecycleUnitTestMesh";

    [Fact]
    public void AddP2pMesh_RegistersDecomposedKeyedLifecycleServices()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId);

        using var provider = services.BuildServiceProvider();

        provider.GetKeyedService<IPeerHealthMonitor>(MeshId).ShouldBeOfType<PeerHealthMonitor>();
        provider.GetKeyedService<IPeerDiscoveryScheduler>(MeshId).ShouldBeOfType<PeerDiscoveryScheduler>();
        provider.GetKeyedService<IGracefulGoodbyeBroadcaster>(MeshId).ShouldBeOfType<GracefulGoodbyeBroadcaster>();
        provider.GetKeyedService<IInboundMessagePipeline>(MeshId).ShouldBeOfType<InboundMessagePipeline>();
        provider.GetService<P2pHostedService>().ShouldNotBeNull();
    }

    [Fact]
    public async Task PeerHealthMonitor_ValidatesParameters_AndForgetsPeersOnDepartureOrDeadStatus()
    {
        var registryMock = new Mock<IPeerRegistry>();
        var detectorMock = new Mock<IFailureDetector>();
        var reporterMock = new Mock<IPeerHealthReporter>();
        var nodeOptionsMonitorMock = CreateNodeOptionsMonitor(new P2pNodeOptions());
        var logger = Mock.Of<ILogger<PeerHealthMonitor>>();

        Should.Throw<ArgumentException>(() => new PeerHealthMonitor(" ", registryMock.Object, detectorMock.Object, reporterMock.Object, nodeOptionsMonitorMock.Object, logger));
        Should.Throw<ArgumentNullException>(() => new PeerHealthMonitor(MeshId, null!, detectorMock.Object, reporterMock.Object, nodeOptionsMonitorMock.Object, logger));
        Should.Throw<ArgumentNullException>(() => new PeerHealthMonitor(MeshId, registryMock.Object, null!, reporterMock.Object, nodeOptionsMonitorMock.Object, logger));
        Should.Throw<ArgumentNullException>(() => new PeerHealthMonitor(MeshId, registryMock.Object, detectorMock.Object, null!, nodeOptionsMonitorMock.Object, logger));
        Should.Throw<ArgumentNullException>(() => new PeerHealthMonitor(MeshId, registryMock.Object, detectorMock.Object, reporterMock.Object, null!, logger));
        Should.Throw<ArgumentNullException>(() => new PeerHealthMonitor(MeshId, registryMock.Object, detectorMock.Object, reporterMock.Object, nodeOptionsMonitorMock.Object, null!));

        using var monitor = new PeerHealthMonitor(
            MeshId,
            registryMock.Object,
            detectorMock.Object,
            reporterMock.Object,
            nodeOptionsMonitorMock.Object,
            logger);

        Should.Throw<ArgumentException>(() => monitor.ForgetPeer(new PeerId(Guid.Empty)));
        await Should.ThrowAsync<ArgumentException>(() => monitor.OnPeerDepartedAsync(" ", new PeerId(Guid.NewGuid()), CancellationToken.None));
        await Should.ThrowAsync<ArgumentException>(() => monitor.OnPeerStatusChangedAsync(" ", new PeerId(Guid.NewGuid()), PeerStatus.Dead, CancellationToken.None));

        var peerId = new PeerId(Guid.NewGuid());

        // Foreign mesh notifications are ignored
        await monitor.OnPeerDepartedAsync("OtherMesh", peerId, CancellationToken.None);
        reporterMock.Verify(r => r.ForgetPeer(It.IsAny<PeerId>()), Times.Never);

        // Matching mesh departure forgets the peer
        await monitor.OnPeerDepartedAsync(MeshId, peerId, CancellationToken.None);
        reporterMock.Verify(r => r.ForgetPeer(peerId), Times.Once);

        // Suspect status does not forget; Dead status forgets
        await monitor.OnPeerStatusChangedAsync(MeshId, peerId, PeerStatus.Suspect, CancellationToken.None);
        reporterMock.Verify(r => r.ForgetPeer(peerId), Times.Once);

        await monitor.OnPeerStatusChangedAsync(MeshId, peerId, PeerStatus.Dead, CancellationToken.None);
        reporterMock.Verify(r => r.ForgetPeer(peerId), Times.Exactly(2));
    }

    [Fact]
    public async Task PeerHealthMonitor_EvaluatesHealthAndSuppressesHeartbeatsWhenConcreteRouterHasRecentOutboundTraffic()
    {
        var localPeerId = Guid.NewGuid();
        var activeEndpoint = new TcpPeerEndpoint("127.0.0.1", 19201);
        var idleEndpoint = new TcpPeerEndpoint("127.0.0.1", 19202);
        var activePeer = new PeerNode(new PeerId(Guid.NewGuid()), activeEndpoint);
        var idlePeer = new PeerNode(new PeerId(Guid.NewGuid()), idleEndpoint);
        var appMessage = new GossipMessage(MeshId, Constants.ProtocolVersion, Guid.NewGuid(), new PeerId(localPeerId), 1, new byte[] { 1 });

        var sentHeartbeats = new ConcurrentBag<PeerEndpoint>();
        var heartbeatTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var transportMock = new Mock<ITransport>();
        transportMock.Setup(t => t.CanHandle(It.IsAny<PeerEndpoint>())).Returns(true);
        transportMock
            .Setup(t => t.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Callback<PeerEndpoint, IMeshMessage, CancellationToken>((ep, msg, _) =>
            {
                if (msg is GossipMessage { MessageType: GossipMessageType.Heartbeat })
                {
                    sentHeartbeats.Add(ep);
                    if (Equals(ep, idleEndpoint))
                    {
                        heartbeatTcs.TrySetResult();
                    }
                }
            })
            .Returns(Task.CompletedTask);

        using var concreteRouter = new TransportRouter([transportMock.Object], meshId: MeshId);

        var registryMock = new Mock<IPeerRegistry>();
        registryMock
            .Setup(r => r.GetAllPeersAsync(MeshId, It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                // Keep outbound traffic fresh on activeEndpoint within the active heartbeat window
                await concreteRouter.SendAsync(activeEndpoint, appMessage, CancellationToken.None);
                return (IEnumerable<PeerNode>)[activePeer, idlePeer];
            });

        var evaluatedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reporterMock = new Mock<IPeerHealthReporter>();
        reporterMock
            .Setup(r => r.EvaluatePeerHealthAsync(idlePeer.Id, It.IsAny<CancellationToken>()))
            .Callback(() => evaluatedTcs.TrySetResult())
            .ReturnsAsync(PeerStatus.Active);

        var fdOptionsMonitor = CreateOptionsMonitor(new FailureDetectorOptions
        {
            HeartbeatInterval = TimeSpan.FromMilliseconds(60),
            EnableActiveHeartbeats = true
        });
        var detector = new TimeBasedFailureDetector(
            MeshId,
            fdOptionsMonitor.Object,
            Mock.Of<ILogger<TimeBasedFailureDetector>>());

        var nodeOptionsMonitor = CreateNodeOptionsMonitor(new P2pNodeOptions
        {
            LocalPeerId = localPeerId,
            HealthCheckInterval = TimeSpan.FromMilliseconds(40)
        });

        using var monitor = new PeerHealthMonitor(
            MeshId,
            registryMock.Object,
            detector,
            reporterMock.Object,
            nodeOptionsMonitor.Object,
            Mock.Of<ILogger<PeerHealthMonitor>>(),
            fdOptionsMonitor.Object,
            concreteRouter,
            concreteRouter);

        await monitor.StartAsync(CancellationToken.None);
        try
        {
            await Task.WhenAll(evaluatedTcs.Task, heartbeatTcs.Task).WaitAsync(TimeSpan.FromSeconds(2));

            var snapshot = sentHeartbeats.ToArray();
            snapshot.ShouldContain(idleEndpoint);
            snapshot.ShouldNotContain(activeEndpoint);
        }
        finally
        {
            await monitor.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task GracefulGoodbyeBroadcaster_SendsGoodbyeToRemotePeersWithinTimeout_AndRespectsDisabledOption()
    {
        var localPeerId = Guid.NewGuid();
        var fastPeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19301));
        var slowPeer = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19302));
        var selfPeer = new PeerNode(new PeerId(localPeerId), new TcpPeerEndpoint("127.0.0.1", 19303));

        var registryMock = new Mock<IPeerRegistry>();
        registryMock
            .Setup(r => r.GetAllPeersAsync(MeshId, It.IsAny<CancellationToken>()))
            .ReturnsAsync([fastPeer, slowPeer, selfPeer]);

        var notifiedEndpoints = new ConcurrentBag<PeerEndpoint>();
        var routerMock = new Mock<ITransportRouter>();
        routerMock
            .Setup(r => r.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Returns<PeerEndpoint, IMeshMessage, CancellationToken>(async (ep, msg, ct) =>
            {
                var gossip = msg.ShouldBeOfType<GossipMessage>();
                gossip.MessageType.ShouldBe(GossipMessageType.Goodbye);
                notifiedEndpoints.Add(ep);

                if (Equals(ep, slowPeer.Endpoint))
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                }
            });

        var enabledOptions = CreateNodeOptionsMonitor(new P2pNodeOptions
        {
            LocalPeerId = localPeerId,
            EnableGracefulGoodbye = true,
            GoodbyeTimeout = TimeSpan.FromMilliseconds(60)
        });

        var broadcaster = new GracefulGoodbyeBroadcaster(
            MeshId,
            registryMock.Object,
            enabledOptions.Object,
            Mock.Of<ILogger<GracefulGoodbyeBroadcaster>>(),
            routerMock.Object);

        await broadcaster.BroadcastGoodbyeAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(2));

        notifiedEndpoints.ShouldContain(fastPeer.Endpoint);
        notifiedEndpoints.ShouldContain(slowPeer.Endpoint);
        notifiedEndpoints.ShouldNotContain(selfPeer.Endpoint);

        // Disabled option skips router sends completely
        var disabledRouterMock = new Mock<ITransportRouter>();
        var disabledOptions = CreateNodeOptionsMonitor(new P2pNodeOptions
        {
            LocalPeerId = localPeerId,
            EnableGracefulGoodbye = false
        });

        var disabledBroadcaster = new GracefulGoodbyeBroadcaster(
            MeshId,
            registryMock.Object,
            disabledOptions.Object,
            Mock.Of<ILogger<GracefulGoodbyeBroadcaster>>(),
            disabledRouterMock.Object);

        await disabledBroadcaster.BroadcastGoodbyeAsync(CancellationToken.None);
        disabledRouterMock.Verify(r => r.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task InboundMessagePipeline_InterceptsSelfEchoGoodbyeAndHeartbeat_AndRoutesApplicationMessages()
    {
        var localPeerId = Guid.NewGuid();
        var remotePeerId = new PeerId(Guid.NewGuid());

        var registryMock = new Mock<IPeerRegistry>();
        var reporterMock = new Mock<IPeerHealthReporter>();
        var monitorMock = new Mock<IPeerHealthMonitor>();
        var dispatcherMock = new Mock<IApplicationPayloadDispatcher>();
        var algorithmMock = new Mock<IP2pAlgorithm>();
        var nodeOptionsMonitor = CreateNodeOptionsMonitor(new P2pNodeOptions
        {
            LocalPeerId = localPeerId
        });

        using var pipelineWithAlgorithm = new InboundMessagePipeline(
            MeshId,
            registryMock.Object,
            reporterMock.Object,
            monitorMock.Object,
            dispatcherMock.Object,
            nodeOptionsMonitor.Object,
            Mock.Of<ILogger<InboundMessagePipeline>>(),
            algorithm: algorithmMock.Object);

        await Should.ThrowAsync<ArgumentNullException>(() =>
            pipelineWithAlgorithm.ProcessMessageAsync(null!, CancellationToken.None));

        // 1. Self-echoed frame is dropped immediately
        var echoMsg = new GossipMessage(MeshId, Constants.ProtocolVersion, Guid.NewGuid(), new PeerId(localPeerId), 2, Encoding.UTF8.GetBytes("echo"));
        await pipelineWithAlgorithm.ProcessMessageAsync(echoMsg, CancellationToken.None);
        reporterMock.Verify(r => r.RecordInboundHeartbeatAsync(It.IsAny<PeerId>(), It.IsAny<CancellationToken>()), Times.Never);
        algorithmMock.Verify(a => a.ProcessMessageAsync(It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);

        // 2. Goodbye frame forgets peer and removes from registry without hitting algorithm
        var goodbyeMsg = new GossipMessage(MeshId, Constants.ProtocolVersion, Guid.NewGuid(), remotePeerId, 1, GossipMessageType.Goodbye, null, ReadOnlyMemory<byte>.Empty);
        await pipelineWithAlgorithm.ProcessMessageAsync(goodbyeMsg, CancellationToken.None);
        monitorMock.Verify(m => m.ForgetPeer(remotePeerId), Times.Once);
        registryMock.Verify(r => r.RemovePeerAsync(MeshId, remotePeerId, CancellationToken.None), Times.Once);
        algorithmMock.Verify(a => a.ProcessMessageAsync(It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);

        // 3. Heartbeat frame records heartbeat without hitting algorithm
        var heartbeatMsg = new GossipMessage(MeshId, Constants.ProtocolVersion, Guid.NewGuid(), remotePeerId, 1, GossipMessageType.Heartbeat, null, ReadOnlyMemory<byte>.Empty);
        await pipelineWithAlgorithm.ProcessMessageAsync(heartbeatMsg, CancellationToken.None);
        reporterMock.Verify(r => r.RecordInboundHeartbeatAsync(remotePeerId, It.IsAny<CancellationToken>()), Times.Once);
        algorithmMock.Verify(a => a.ProcessMessageAsync(It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()), Times.Never);

        // 4. Broadcast frame records heartbeat and routes to IP2pAlgorithm
        var broadcastPayload = Encoding.UTF8.GetBytes("hello");
        var broadcastMsg = new GossipMessage(MeshId, Constants.ProtocolVersion, Guid.NewGuid(), remotePeerId, 2, broadcastPayload);
        await pipelineWithAlgorithm.ProcessMessageAsync(broadcastMsg, CancellationToken.None);
        reporterMock.Verify(r => r.RecordInboundHeartbeatAsync(remotePeerId, It.IsAny<CancellationToken>()), Times.Exactly(2));
        algorithmMock.Verify(a => a.ProcessMessageAsync(broadcastMsg, It.IsAny<CancellationToken>()), Times.Once);
        dispatcherMock.Verify(d => d.DispatchAsync(It.IsAny<string>(), It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Never);

        // 5. Pipeline without IP2pAlgorithm dispatches directly to IApplicationPayloadDispatcher
        using var directPipeline = new InboundMessagePipeline(
            MeshId,
            registryMock.Object,
            reporterMock.Object,
            monitorMock.Object,
            dispatcherMock.Object,
            nodeOptionsMonitor.Object,
            Mock.Of<ILogger<InboundMessagePipeline>>());

        await directPipeline.ProcessMessageAsync(broadcastMsg, CancellationToken.None);
        dispatcherMock.Verify(d => d.DispatchAsync(MeshId, remotePeerId, It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task PeerDiscoveryScheduler_WhenNoDiscoveryConfigured_StartsAndStopsAsSafeNoOp()
    {
        var registryMock = new Mock<IPeerRegistry>();
        var nodeOptionsMonitor = CreateNodeOptionsMonitor(new P2pNodeOptions());

        using var scheduler = new PeerDiscoveryScheduler(
            MeshId,
            registryMock.Object,
            nodeOptionsMonitor.Object,
            Mock.Of<ILogger<PeerDiscoveryScheduler>>(),
            discovery: null);

        await scheduler.StartAsync(CancellationToken.None);
        scheduler.SignalWakeUp();
        await scheduler.StopPollingAsync(CancellationToken.None);
        await scheduler.StopAsync(CancellationToken.None);

        registryMock.Verify(r => r.AddOrUpdatePeerAsync(It.IsAny<string>(), It.IsAny<PeerNode>(), It.IsAny<PeerStatus>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    private static Mock<IOptionsMonitor<P2pNodeOptions>> CreateNodeOptionsMonitor(P2pNodeOptions options)
    {
        return CreateOptionsMonitor(options);
    }

    private static Mock<IOptionsMonitor<TOptions>> CreateOptionsMonitor<TOptions>(TOptions options)
    {
        var monitorMock = new Mock<IOptionsMonitor<TOptions>>();
        monitorMock.SetupGet(m => m.CurrentValue).Returns(options);
        monitorMock.Setup(m => m.Get(It.IsAny<string?>())).Returns(options);
        return monitorMock;
    }
}