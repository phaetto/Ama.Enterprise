namespace Ama.Enterprise.P2p.UnitTests.Services;

using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Quic;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Discovery;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Discovery;
using Ama.Enterprise.P2p.Services.Transports;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class ListenerAndUdpDiscoveryConcurrencyTests
{
    private const string TestMeshId = "concurrency-hardening-mesh";

    [Fact]
    public async Task UdpTransportListener_BurstDatagrams_ShouldNeverExceedMaxConcurrentDatagrams()
    {
        // Arrange
        const int maxConcurrency = 2;
        const int totalDatagrams = 8;

        var listenPort = GetFreeUdpPort();
        var options = new UdpTransportOptions
        {
            ListenHost = "127.0.0.1",
            ListenPort = listenPort,
            MaxConcurrentDatagrams = maxConcurrency
        };

        var optionsMonitorMock = new Mock<IOptionsMonitor<UdpTransportOptions>>();
        optionsMonitorMock.Setup(m => m.Get(TestMeshId)).Returns(options);

        var wireEncoder = new DelegateMeshWireEncoder(() => CreateHeartbeatMessage(TestMeshId));

        using var listener = new UdpTransportListener(
            TestMeshId,
            optionsMonitorMock.Object,
            wireEncoder,
            NullLogger<UdpTransportListener>.Instance);

        var activeHandlers = 0;
        var maxObservedHandlers = 0;
        var processedCount = 0;

        var saturatedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allProcessedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await listener.StartListeningAsync(async _ =>
        {
            var current = Interlocked.Increment(ref activeHandlers);
            UpdateMaximum(ref maxObservedHandlers, current);

            if (current == maxConcurrency)
            {
                saturatedTcs.TrySetResult();
            }

            await releaseGateTcs.Task.ConfigureAwait(false);

            Interlocked.Decrement(ref activeHandlers);
            if (Interlocked.Increment(ref processedCount) == totalDatagrams)
            {
                allProcessedTcs.TrySetResult();
            }
        }, CancellationToken.None);

        try
        {
            using var sender = new UdpClient();
            var target = new IPEndPoint(IPAddress.Loopback, listenPort);
            byte[] frame = [1, 2, 3, 4];

            // Act - Burst all datagrams while handlers are held at the gate
            for (int i = 0; i < totalDatagrams; i++)
            {
                await sender.SendAsync(frame, target);
            }

            await saturatedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Volatile.Read(ref activeHandlers).ShouldBe(maxConcurrency);
            Volatile.Read(ref maxObservedHandlers).ShouldBe(maxConcurrency);

            releaseGateTcs.TrySetResult();
            await allProcessedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Assert
            processedCount.ShouldBe(totalDatagrams);
            maxObservedHandlers.ShouldBe(maxConcurrency);
        }
        finally
        {
            releaseGateTcs.TrySetResult();
            await listener.StopListeningAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task TransportListeners_WithLocalhostAndHostname_ShouldBindAndReceiveTrafficWithoutFormatException()
    {
        // Arrange
        var expectedMessage = CreateHeartbeatMessage(TestMeshId);
        var wireEncoder = new DelegateMeshWireEncoder(() => expectedMessage);

        // 1. TCP Listener with "localhost"
        var tcpPort = GetFreeTcpPort();
        var tcpOptions = new TcpTransportOptions { ListenHost = "localhost", ListenPort = tcpPort };
        var tcpOptionsMonitor = new Mock<IOptionsMonitor<TcpTransportOptions>>();
        tcpOptionsMonitor.Setup(m => m.Get(TestMeshId)).Returns(tcpOptions);

        var tcpReceivedTcs = new TaskCompletionSource<IMeshMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var tcpListener = new TcpTransportListener(TestMeshId, tcpOptionsMonitor.Object, wireEncoder, NullLogger<TcpTransportListener>.Instance);
        await tcpListener.StartListeningAsync(msg =>
        {
            tcpReceivedTcs.TrySetResult(msg);
            return Task.CompletedTask;
        }, CancellationToken.None);

        try
        {
            using var tcpClient = new TcpClient();
            await tcpClient.ConnectAsync("localhost", tcpPort);
            byte[] framedPayload = new byte[8];
            BinaryPrimitives.WriteInt32LittleEndian(framedPayload.AsSpan(0, 4), 4);
            await tcpClient.GetStream().WriteAsync(framedPayload);

            var receivedTcp = await tcpReceivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            receivedTcp.MessageId.ShouldBe(expectedMessage.MessageId);
        }
        finally
        {
            await tcpListener.StopListeningAsync(CancellationToken.None);
        }

        // 2. UDP Listener with "localhost" and local DNS hostname
        var udpPort = GetFreeUdpPort();
        var udpOptions = new UdpTransportOptions { ListenHost = "localhost", ListenPort = udpPort };
        var udpOptionsMonitor = new Mock<IOptionsMonitor<UdpTransportOptions>>();
        udpOptionsMonitor.Setup(m => m.Get(TestMeshId)).Returns(udpOptions);

        var udpReceivedTcs = new TaskCompletionSource<IMeshMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var udpListener = new UdpTransportListener(TestMeshId, udpOptionsMonitor.Object, wireEncoder, NullLogger<UdpTransportListener>.Instance);
        await udpListener.StartListeningAsync(msg =>
        {
            udpReceivedTcs.TrySetResult(msg);
            return Task.CompletedTask;
        }, CancellationToken.None);

        try
        {
            using var udpSender = new UdpClient();
            await udpSender.SendAsync(new byte[] { 9, 8, 7, 6 }, new IPEndPoint(IPAddress.Loopback, udpPort));

            var receivedUdp = await udpReceivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            receivedUdp.MessageId.ShouldBe(expectedMessage.MessageId);
        }
        finally
        {
            await udpListener.StopListeningAsync(CancellationToken.None);
        }

        var hostnameOptions = new UdpTransportOptions { ListenHost = Dns.GetHostName(), ListenPort = 0 };
        var hostnameMonitor = new Mock<IOptionsMonitor<UdpTransportOptions>>();
        hostnameMonitor.Setup(m => m.Get(TestMeshId)).Returns(hostnameOptions);
        using var hostnameUdpListener = new UdpTransportListener(TestMeshId, hostnameMonitor.Object, wireEncoder, NullLogger<UdpTransportListener>.Instance);
        await hostnameUdpListener.StartListeningAsync(_ => Task.CompletedTask, CancellationToken.None);
        await hostnameUdpListener.StopListeningAsync(CancellationToken.None);

        // 3. QUIC Listener with "localhost"
        if (QuicListener.IsSupported)
        {
            using var cert = CreateSelfSignedCertificate();
            var quicOptions = new QuicTransportOptions
            {
                ListenHost = "localhost",
                ListenPort = 0,
                ServerCertificate = cert
            };
            var quicMonitor = new Mock<IOptionsMonitor<QuicTransportOptions>>();
            quicMonitor.Setup(m => m.Get(TestMeshId)).Returns(quicOptions);

            await using var quicListener = new QuicTransportListener(TestMeshId, quicMonitor.Object, wireEncoder, NullLogger<QuicTransportListener>.Instance);
            await quicListener.StartListeningAsync(_ => Task.CompletedTask, CancellationToken.None);
            await quicListener.StopListeningAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task TcpTransportListener_WithEphemeralPortZero_ShouldExposeBoundLocalPort_AndAdvertiseViaEndpointAndHandshake()
    {
        var services = new ServiceCollection();
        services.AddCrdt();
        services.AddLogging();
        services.AddP2pMesh(TestMeshId, o => o.LocalPeerId = Guid.NewGuid())
            .AddGossipNetwork()
            .AddTcpTransport(o =>
            {
                o.ListenHost = "127.0.0.1";
                o.ListenPort = 0;
            });

        await using var provider = services.BuildServiceProvider();

        var coordinator = provider.GetRequiredKeyedService<IPeerHandshakeCoordinator>(TestMeshId);
        var listener = provider.GetRequiredKeyedService<ITransportListener>(TestMeshId);
        var concreteListener = provider.GetRequiredKeyedService<TcpTransportListener>(TestMeshId);
        var transport = provider.GetRequiredKeyedService<ITransport>(TestMeshId);

        listener.ShouldBeSameAs(concreteListener);
        listener.LocalPort.ShouldBe(0);
        ((TcpPeerEndpoint)provider.GetRequiredKeyedService<PeerEndpoint>(TestMeshId)).Port.ShouldBe(0);

        var receivedTcs = new TaskCompletionSource<IMeshMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var expectedMessage = CreateHeartbeatMessage(TestMeshId);

        await listener.StartListeningAsync(msg =>
        {
            receivedTcs.TrySetResult(msg);
            return Task.CompletedTask;
        }, CancellationToken.None);

        try
        {
            var boundPort = listener.LocalPort;
            boundPort.ShouldBeGreaterThan(0);
            boundPort.ShouldBeLessThanOrEqualTo(IPEndPoint.MaxPort);
            concreteListener.LocalPort.ShouldBe(boundPort);

            var resolvedEndpoint = provider.GetRequiredKeyedService<PeerEndpoint>(TestMeshId).ShouldBeOfType<TcpPeerEndpoint>();
            resolvedEndpoint.Port.ShouldBe(boundPort);

            var localHandshakePayload = await coordinator.CreateLocalPayloadAsync(CancellationToken.None);
            localHandshakePayload.Node.Endpoint.ShouldBeOfType<TcpPeerEndpoint>().Port.ShouldBe(boundPort);

            await transport.SendAsync(resolvedEndpoint, expectedMessage, CancellationToken.None);
            var received = await receivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            received.MessageId.ShouldBe(expectedMessage.MessageId);
        }
        finally
        {
            await listener.StopListeningAsync(CancellationToken.None);
        }

        listener.LocalPort.ShouldBe(0);
    }

    [Fact]
    public async Task UdpTransportListener_WithEphemeralPortZero_ShouldExposeBoundLocalPort_AndAdvertiseViaEndpointAndHandshake()
    {
        var services = new ServiceCollection();
        services.AddCrdt();
        services.AddLogging();
        services.AddP2pMesh(TestMeshId, o => o.LocalPeerId = Guid.NewGuid())
            .AddGossipNetwork()
            .AddUdpTransport(o =>
            {
                o.ListenHost = "127.0.0.1";
                o.ListenPort = 0;
            });

        await using var provider = services.BuildServiceProvider();

        var coordinator = provider.GetRequiredKeyedService<IPeerHandshakeCoordinator>(TestMeshId);
        var listener = provider.GetRequiredKeyedService<ITransportListener>(TestMeshId);
        var concreteListener = provider.GetRequiredKeyedService<UdpTransportListener>(TestMeshId);
        var transport = provider.GetRequiredKeyedService<ITransport>(TestMeshId);

        listener.ShouldBeSameAs(concreteListener);
        listener.LocalPort.ShouldBe(0);
        ((UdpPeerEndpoint)provider.GetRequiredKeyedService<PeerEndpoint>(TestMeshId)).Port.ShouldBe(0);

        var receivedTcs = new TaskCompletionSource<IMeshMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var expectedMessage = CreateHeartbeatMessage(TestMeshId);

        await listener.StartListeningAsync(msg =>
        {
            receivedTcs.TrySetResult(msg);
            return Task.CompletedTask;
        }, CancellationToken.None);

        try
        {
            var boundPort = listener.LocalPort;
            boundPort.ShouldBeGreaterThan(0);
            boundPort.ShouldBeLessThanOrEqualTo(IPEndPoint.MaxPort);
            concreteListener.LocalPort.ShouldBe(boundPort);

            var resolvedEndpoint = provider.GetRequiredKeyedService<PeerEndpoint>(TestMeshId).ShouldBeOfType<UdpPeerEndpoint>();
            resolvedEndpoint.Port.ShouldBe(boundPort);

            var localHandshakePayload = await coordinator.CreateLocalPayloadAsync(CancellationToken.None);
            localHandshakePayload.Node.Endpoint.ShouldBeOfType<UdpPeerEndpoint>().Port.ShouldBe(boundPort);

            await transport.SendAsync(resolvedEndpoint, expectedMessage, CancellationToken.None);
            var received = await receivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            received.MessageId.ShouldBe(expectedMessage.MessageId);
        }
        finally
        {
            await listener.StopListeningAsync(CancellationToken.None);
        }

        listener.LocalPort.ShouldBe(0);
    }

    [Fact]
    public async Task QuicTransportListener_WithEphemeralPortZero_ShouldExposeBoundLocalPort_AndAdvertiseViaEndpointAndHandshake()
    {
        if (!QuicListener.IsSupported)
        {
            return;
        }

        using var cert = CreateSelfSignedCertificate();
        var services = new ServiceCollection();
        services.AddCrdt();
        services.AddLogging();
        services.AddP2pMesh(TestMeshId, o => o.LocalPeerId = Guid.NewGuid())
            .AddGossipNetwork()
            .AddQuicTransport(o =>
            {
                o.ListenHost = "127.0.0.1";
                o.ListenPort = 0;
                o.ServerCertificate = cert;
                o.RemoteCertificateValidationCallback = (_, _, _, _) => true;
            });

        await using var provider = services.BuildServiceProvider();

        var coordinator = provider.GetRequiredKeyedService<IPeerHandshakeCoordinator>(TestMeshId);
        var listener = provider.GetRequiredKeyedService<ITransportListener>(TestMeshId);
        var concreteListener = provider.GetRequiredKeyedService<QuicTransportListener>(TestMeshId);
        var transport = provider.GetRequiredKeyedService<ITransport>(TestMeshId);

        listener.ShouldBeSameAs(concreteListener);
        listener.LocalPort.ShouldBe(0);
        ((QuicPeerEndpoint)provider.GetRequiredKeyedService<PeerEndpoint>(TestMeshId)).Port.ShouldBe(0);

        var receivedTcs = new TaskCompletionSource<IMeshMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var expectedMessage = CreateHeartbeatMessage(TestMeshId);

        await listener.StartListeningAsync(msg =>
        {
            receivedTcs.TrySetResult(msg);
            return Task.CompletedTask;
        }, CancellationToken.None);

        try
        {
            var boundPort = listener.LocalPort;
            boundPort.ShouldBeGreaterThan(0);
            boundPort.ShouldBeLessThanOrEqualTo(IPEndPoint.MaxPort);
            concreteListener.LocalPort.ShouldBe(boundPort);

            var resolvedEndpoint = provider.GetRequiredKeyedService<PeerEndpoint>(TestMeshId).ShouldBeOfType<QuicPeerEndpoint>();
            resolvedEndpoint.Port.ShouldBe(boundPort);

            var localHandshakePayload = await coordinator.CreateLocalPayloadAsync(CancellationToken.None);
            localHandshakePayload.Node.Endpoint.ShouldBeOfType<QuicPeerEndpoint>().Port.ShouldBe(boundPort);

            if (QuicConnection.IsSupported)
            {
                await transport.SendAsync(resolvedEndpoint, expectedMessage, CancellationToken.None);
                var received = await receivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
                received.MessageId.ShouldBe(expectedMessage.MessageId);
            }
        }
        finally
        {
            await listener.StopListeningAsync(CancellationToken.None);
        }

        listener.LocalPort.ShouldBe(0);
    }

    [Fact]
    public async Task UdpPeerHandshaker_ConcurrentInboundHandshakes_ShouldProcessInParallelUpToLimit_AndReloadNodeOptionsLive()
    {
        // Arrange
        const int maxConcurrency = 3;
        const int totalRequests = 6;

        var serializer = CreateSerializer();
        var initialLocalId = Guid.NewGuid();
        var rotatedLocalId = Guid.NewGuid();

        var currentHandshakeOptions = new UdpHandshakeOptions
        {
            ListenPort = 0,
            AdvertisedHost = "127.0.0.1",
            HandshakeTimeout = TimeSpan.FromSeconds(5),
            MaxConcurrentHandshakes = maxConcurrency
        };

        var currentNodeOptions = new P2pNodeOptions { LocalPeerId = initialLocalId };

        var handshakeOptionsMonitor = new Mock<IOptionsMonitor<UdpHandshakeOptions>>();
        handshakeOptionsMonitor.Setup(m => m.Get(TestMeshId)).Returns(() => currentHandshakeOptions);

        var nodeOptionsMonitor = new Mock<IOptionsMonitor<P2pNodeOptions>>();
        nodeOptionsMonitor.Setup(m => m.Get(TestMeshId)).Returns(() => currentNodeOptions);

        var activeAuthCount = 0;
        var maxObservedAuth = 0;
        var parallelEnteredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseAuthGateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var authenticatorMock = new Mock<IPeerAuthenticator>();
        authenticatorMock
            .Setup(a => a.GetLocalHandshakeDataAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(ReadOnlyMemory<byte>.Empty);
        authenticatorMock
            .Setup(a => a.AuthenticateAsync(It.IsAny<PeerNode>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                var current = Interlocked.Increment(ref activeAuthCount);
                UpdateMaximum(ref maxObservedAuth, current);

                if (current == maxConcurrency)
                {
                    parallelEnteredTcs.TrySetResult();
                }

                await releaseAuthGateTcs.Task.ConfigureAwait(false);
                Interlocked.Decrement(ref activeAuthCount);
                return true;
            });

        var peerRegistryMock = new Mock<IPeerRegistry>();
        var failureDetectorMock = new Mock<IFailureDetector>();

        UdpPeerHandshaker? lateBoundHandshaker = null;
        var coordinator = new PeerHandshakeCoordinator(
            TestMeshId,
            nodeOptionsMonitor.Object,
            new TcpPeerEndpoint("127.0.0.1", 9000),
            () => lateBoundHandshaker!,
            authenticatorMock.Object,
            failureDetectorMock.Object,
            peerRegistryMock.Object,
            NullLogger<PeerHandshakeCoordinator>.Instance);

        using var handshaker = new UdpPeerHandshaker(
            TestMeshId,
            handshakeOptionsMonitor.Object,
            coordinator,
            serializer,
            NullLogger<UdpPeerHandshaker>.Instance);
        lateBoundHandshaker = handshaker;

        await handshaker.StartListeningAsync(CancellationToken.None);

        try
        {
            var targetAddress = handshaker.LocalHandshakeAddress;
            targetAddress.IsEmpty.ShouldBeFalse();

            // Act 1 - Issue 6 concurrent handshakes; 3 must enter AuthenticateAsync in parallel (would deadlock if sequential!)
            var requestTasks = Enumerable.Range(0, totalRequests)
                .Select(i =>
                {
                    var remotePayload = new PeerHandshakePayload
                    {
                        Node = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 9100 + i)),
                        HandshakeData = Array.Empty<byte>()
                    };
                    return handshaker.HandshakeAsync(remotePayload, targetAddress, CancellationToken.None);
                })
                .ToArray();

            await parallelEnteredTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Volatile.Read(ref activeAuthCount).ShouldBe(maxConcurrency);
            Volatile.Read(ref maxObservedAuth).ShouldBe(maxConcurrency);

            releaseAuthGateTcs.TrySetResult();
            var responses = await Task.WhenAll(requestTasks).WaitAsync(TimeSpan.FromSeconds(5));

            // Assert 1
            responses.All(r => r.HasValue && r.Value.Node.Id.Value == initialLocalId).ShouldBeTrue();
            maxObservedAuth.ShouldBe(maxConcurrency);

            // Act 2 - Live reload P2pNodeOptions.LocalPeerId without restarting UdpPeerHandshaker
            currentNodeOptions = new P2pNodeOptions { LocalPeerId = rotatedLocalId };

            var postReloadPayload = new PeerHandshakePayload
            {
                Node = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 9200)),
                HandshakeData = Array.Empty<byte>()
            };

            var postReloadResponse = await handshaker.HandshakeAsync(postReloadPayload, targetAddress, CancellationToken.None);

            // Assert 2 - Response immediately reflects rotated LocalPeerId
            postReloadResponse.HasValue.ShouldBeTrue();
            postReloadResponse.Value.Node.Id.Value.ShouldBe(rotatedLocalId);
        }
        finally
        {
            releaseAuthGateTcs.TrySetResult();
            await handshaker.StopListeningAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task UdpPeerDiscovery_ReverseHandshakes_ShouldDeduplicateSameInFlightAddress_AndThrottleBurstConcurrency()
    {
        // Arrange
        const int maxReverseConcurrency = 2;
        var serializer = CreateSerializer();
        var multicastPort = GetFreeUdpPort();

        var discoveryOptions = new UdpDiscoveryOptions
        {
            MulticastAddress = "239.255.0.1",
            MulticastPort = multicastPort,
            DiscoveryTimeout = TimeSpan.FromSeconds(5),
            MaxConcurrentReverseHandshakes = maxReverseConcurrency
        };

        var optionsMonitorMock = new Mock<IOptionsMonitor<UdpDiscoveryOptions>>();
        optionsMonitorMock.Setup(m => m.Get(TestMeshId)).Returns(discoveryOptions);

        var totalCalls = 0;
        var activeCalls = 0;
        var maxObservedCalls = 0;
        var expectedActiveCalls = 1;
        var startedTargetTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allCompletedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var coordinatorMock = new Mock<IPeerHandshakeCoordinator>();
        coordinatorMock.SetupGet(c => c.LocalHandshakeAddress).Returns(HandshakeAddress.Parse("udp://0.0.0.0:19100"));
        coordinatorMock
            .Setup(c => c.HandshakeAsync(It.IsAny<HandshakeAddress>(), true, It.IsAny<CancellationToken>()))
            .Returns(async (HandshakeAddress _, bool _, CancellationToken _) =>
            {
                Interlocked.Increment(ref totalCalls);
                var active = Interlocked.Increment(ref activeCalls);
                UpdateMaximum(ref maxObservedCalls, active);

                if (active >= Volatile.Read(ref expectedActiveCalls))
                {
                    startedTargetTcs.TrySetResult();
                }

                await releaseGateTcs.Task.ConfigureAwait(false);

                if (Interlocked.Decrement(ref activeCalls) == 0)
                {
                    allCompletedTcs.TrySetResult();
                }

                return (PeerNode?)null;
            });

        using var discovery = new UdpPeerDiscovery(
            TestMeshId,
            optionsMonitorMock.Object,
            coordinatorMock.Object,
            NullLogger<UdpPeerDiscovery>.Instance,
            serializer);

        await discovery.StartListeningAsync(CancellationToken.None);

        try
        {
            using var sender = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
            var listenerEndpoint = new IPEndPoint(IPAddress.Loopback, multicastPort);
            var barrierPingBytes = serializer.SerializeToBytes(new UdpDiscoveryMessage
            {
                MeshId = TestMeshId,
                HandshakeAddress = string.Empty
            });

            // Act 1 - Send 6 rapid pings advertising the exact same remote HandshakeAddress
            var duplicatePingBytes = serializer.SerializeToBytes(new UdpDiscoveryMessage
            {
                MeshId = TestMeshId,
                HandshakeAddress = "udp://198.51.100.10:19200"
            });

            for (int i = 0; i < 6; i++)
            {
                await sender.SendAsync(duplicatePingBytes, listenerEndpoint);
                await sender.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));
            }

            // Barrier ping ensures ListenLoopAsync finished evaluating the 6th ping before checking/releasing the gate
            await sender.SendAsync(barrierPingBytes, listenerEndpoint);
            await sender.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));

            // Wait until the scheduled Task.Run reverse handshake worker actually enters HandshakeAsync
            await startedTargetTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Assert 1 - Only 1 reverse handshake started for all 6 duplicate pings
            Volatile.Read(ref totalCalls).ShouldBe(1);

            releaseGateTcs.TrySetResult();
            await allCompletedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Drain all reverse handshake tasks (including finally blocks) before starting Act 2
            await discovery.StopListeningAsync(CancellationToken.None);
            Volatile.Read(ref totalCalls).ShouldBe(1);

            // Act 2 - Reset gate and send 8 distinct remote HandshakeAddresses simultaneously while MaxConcurrentReverseHandshakes == 2
            Interlocked.Exchange(ref totalCalls, 0);
            Interlocked.Exchange(ref maxObservedCalls, 0);
            Volatile.Write(ref expectedActiveCalls, maxReverseConcurrency);
            startedTargetTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            releaseGateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            allCompletedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await discovery.StartListeningAsync(CancellationToken.None);

            for (int i = 0; i < 8; i++)
            {
                var distinctPingBytes = serializer.SerializeToBytes(new UdpDiscoveryMessage
                {
                    MeshId = TestMeshId,
                    HandshakeAddress = $"udp://198.51.100.{20 + i}:19200"
                });

                await sender.SendAsync(distinctPingBytes, listenerEndpoint);
                await sender.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));
            }

            // Barrier ping ensures ListenLoopAsync finished evaluating all 8 distinct pings
            await sender.SendAsync(barrierPingBytes, listenerEndpoint);
            await sender.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));

            // Wait until both permitted Task.Run reverse handshake workers enter HandshakeAsync
            await startedTargetTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Assert 2 - Concurrency is strictly capped at MaxConcurrentReverseHandshakes (2)
            Volatile.Read(ref maxObservedCalls).ShouldBeLessThanOrEqualTo(maxReverseConcurrency);
            Volatile.Read(ref totalCalls).ShouldBe(maxReverseConcurrency);

            releaseGateTcs.TrySetResult();
            await allCompletedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await discovery.StopListeningAsync(CancellationToken.None);

            Volatile.Read(ref maxObservedCalls).ShouldBe(maxReverseConcurrency);
            Volatile.Read(ref totalCalls).ShouldBe(maxReverseConcurrency);
        }
        finally
        {
            releaseGateTcs.TrySetResult();
            await discovery.StopListeningAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task UdpPeerDiscovery_SelfAddressOnLocalNonLoopbackNicIp_ShouldSkipSelfHandshake_WhileAllowingRemotePeerOnSamePort()
    {
        // Arrange
        const int sharedHandshakePort = 19450;
        var serializer = CreateSerializer();
        var multicastPort = GetFreeUdpPort();

        var discoveryOptions = new UdpDiscoveryOptions
        {
            MulticastAddress = "239.255.0.1",
            MulticastPort = multicastPort,
            DiscoveryTimeout = TimeSpan.FromSeconds(5)
        };

        var optionsMonitorMock = new Mock<IOptionsMonitor<UdpDiscoveryOptions>>();
        optionsMonitorMock.Setup(m => m.Get(TestMeshId)).Returns(discoveryOptions);

        var handshakenTargets = new ConcurrentBag<HandshakeAddress>();
        var remoteHandshakeTcs = new TaskCompletionSource<HandshakeAddress>(TaskCreationOptions.RunContinuationsAsynchronously);

        var coordinatorMock = new Mock<IPeerHandshakeCoordinator>();
        coordinatorMock
            .SetupGet(c => c.LocalHandshakeAddress)
            .Returns(HandshakeAddress.FromHostPort("0.0.0.0", sharedHandshakePort, "udp"));
        coordinatorMock
            .Setup(c => c.HandshakeAsync(It.IsAny<HandshakeAddress>(), true, It.IsAny<CancellationToken>()))
            .Returns((HandshakeAddress addr, bool _, CancellationToken _) =>
            {
                handshakenTargets.Add(addr);
                remoteHandshakeTcs.TrySetResult(addr);
                return Task.FromResult<PeerNode?>(null);
            });

        using var discovery = new UdpPeerDiscovery(
            TestMeshId,
            optionsMonitorMock.Object,
            coordinatorMock.Object,
            NullLogger<UdpPeerDiscovery>.Instance,
            serializer);

        await discovery.StartListeningAsync(CancellationToken.None);

        try
        {
            var localLanIp = TryGetNonLoopbackLocalIpv4();
            if (localLanIp is not null)
            {
                // Act 1 - Simulate multicast echo arriving from the machine's real non-loopback LAN NIC IP
                using var lanSender = new UdpClient(new IPEndPoint(localLanIp, 0));
                var lanListenerEndpoint = new IPEndPoint(localLanIp, multicastPort);

                var wildcardEchoBytes = serializer.SerializeToBytes(new UdpDiscoveryMessage
                {
                    MeshId = TestMeshId,
                    HandshakeAddress = $"udp://0.0.0.0:{sharedHandshakePort}"
                });
                await lanSender.SendAsync(wildcardEchoBytes, lanListenerEndpoint);
                await lanSender.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));

                var explicitLanEchoBytes = serializer.SerializeToBytes(new UdpDiscoveryMessage
                {
                    MeshId = TestMeshId,
                    HandshakeAddress = $"udp://{localLanIp}:{sharedHandshakePort}"
                });
                await lanSender.SendAsync(explicitLanEchoBytes, lanListenerEndpoint);
                await lanSender.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));

                handshakenTargets.ShouldBeEmpty();
            }

            // Act 2 - Remote peer on a non-local IP using the exact same handshake port must NOT be treated as self
            using var loopbackSender = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
            var remotePeerAddress = $"udp://198.51.100.99:{sharedHandshakePort}";
            var remotePingBytes = serializer.SerializeToBytes(new UdpDiscoveryMessage
            {
                MeshId = TestMeshId,
                HandshakeAddress = remotePeerAddress
            });

            await loopbackSender.SendAsync(remotePingBytes, new IPEndPoint(IPAddress.Loopback, multicastPort));
            await loopbackSender.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));

            var observedRemoteTarget = await remoteHandshakeTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            observedRemoteTarget.ShouldBe(HandshakeAddress.Parse(remotePeerAddress));
            handshakenTargets.Count.ShouldBe(1);
        }
        finally
        {
            await discovery.StopListeningAsync(CancellationToken.None);
        }
    }

    private static ICrdtSerializer CreateSerializer()
    {
        var services = new ServiceCollection();
        services.AddCrdt()
            .AddCrdtJsonTypeInfoResolver(P2pJsonSerializerContext.Default);
        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<ICrdtSerializer>();
    }

    private static GossipMessage CreateHeartbeatMessage(string meshId)
    {
        return new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(Guid.NewGuid()),
            1,
            GossipMessageType.Heartbeat,
            null,
            ReadOnlyMemory<byte>.Empty);
    }

    private static void UpdateMaximum(ref int target, int candidate)
    {
        int current = Volatile.Read(ref target);
        while (candidate > current)
        {
            int previous = Interlocked.CompareExchange(ref target, candidate, current);
            if (previous == current)
            {
                break;
            }

            current = previous;
        }
    }

    private static int GetFreeUdpPort()
    {
        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        return ((IPEndPoint)socket.LocalEndPoint!).Port;
    }

    private static int GetFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static IPAddress? TryGetNonLoopbackLocalIpv4()
    {
        try
        {
            foreach (var nic in NetworkInterface.GetAllNetworkInterfaces())
            {
                if (nic.OperationalStatus != OperationalStatus.Up ||
                    nic.NetworkInterfaceType == NetworkInterfaceType.Loopback)
                {
                    continue;
                }

                foreach (var unicast in nic.GetIPProperties().UnicastAddresses)
                {
                    if (unicast.Address.AddressFamily == AddressFamily.InterNetwork &&
                        !IPAddress.IsLoopback(unicast.Address))
                    {
                        return unicast.Address;
                    }
                }
            }
        }
        catch (NetworkInformationException)
        {
        }

        return null;
    }

    private static X509Certificate2 CreateSelfSignedCertificate()
    {
        using var ecdsa = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=localhost", ecdsa, HashAlgorithmName.SHA256);
        var sanBuilder = new SubjectAlternativeNameBuilder();
        sanBuilder.AddDnsName("localhost");
        sanBuilder.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(sanBuilder.Build());

        using var ephemeral = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        return X509CertificateLoader.LoadPkcs12(ephemeral.Export(X509ContentType.Pfx), password: null);
    }

    private sealed class DelegateMeshWireEncoder(Func<IMeshMessage?> decodeFunc) : IMeshWireEncoder
    {
        public byte[] Encode(IMeshMessage message) => [1, 2, 3, 4];

        public IMeshMessage? Decode(ReadOnlySpan<byte> payload) => decodeFunc();
    }
}