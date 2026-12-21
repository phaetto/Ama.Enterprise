namespace Ama.Enterprise.P2p.UnitTests.Services.Transports;

using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Quic;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Transports;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class TransportResourceManagementTests
{
    private const string TestMeshId = "resource-test-mesh";

    [Fact]
    public async Task UdpTransport_MultipleSends_ShouldReuseLongLivedClientSocket()
    {
        // Arrange
        var wireEncoder = CreateWireEncoder();
        using var receiver = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        var receiverPort = ((IPEndPoint)receiver.Client.LocalEndPoint!).Port;
        var endpoint = new UdpPeerEndpoint("127.0.0.1", receiverPort);
        var message = CreateHeartbeatMessage(TestMeshId);

        using var transport = new UdpTransport(TestMeshId, wireEncoder, NullLogger<UdpTransport>.Instance);

        // Act
        var observedSourcePorts = new HashSet<int>();
        for (int i = 0; i < 5; i++)
        {
            await transport.SendAsync(endpoint, message, CancellationToken.None);
            var received = await receiver.ReceiveAsync(CancellationToken.None);
            received.Buffer.Length.ShouldBe(4);
            observedSourcePorts.Add(received.RemoteEndPoint.Port);
        }

        // Assert - Reusing the long-lived IPv4 UdpClient preserves a single bound ephemeral source port across sends.
        observedSourcePorts.Count.ShouldBe(1);

        transport.Dispose();
        await Should.ThrowAsync<ObjectDisposedException>(async () =>
            await transport.SendAsync(endpoint, message, CancellationToken.None));
    }

    [Fact]
    public async Task TcpTransport_And_TransportRouter_WhenPeerDepartsOrChangesEndpoint_ShouldEvictLocksConnectionsAndTimestamps()
    {
        // Arrange
        using var listenerA = new TcpListener(IPAddress.Loopback, 0);
        using var listenerB = new TcpListener(IPAddress.Loopback, 0);
        listenerA.Start();
        listenerB.Start();

        var portA = ((IPEndPoint)listenerA.LocalEndpoint).Port;
        var portB = ((IPEndPoint)listenerB.LocalEndpoint).Port;

        using var acceptCts = new CancellationTokenSource();
        var drainA = AcceptAndDrainLoopAsync(listenerA, acceptCts.Token);
        var drainB = AcceptAndDrainLoopAsync(listenerB, acceptCts.Token);

        var serializerMock = new Mock<ICrdtSerializer>();
        serializerMock.Setup(s => s.SerializeToBytes(It.IsAny<IMeshMessage>())).Returns([10, 20, 30, 40]);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(serializerMock.Object);
        services.AddP2pMesh(TestMeshId).AddTcpTransport();

        await using var provider = services.BuildServiceProvider();
        var peerRegistry = provider.GetRequiredService<IPeerRegistry>();
        var router = provider.GetRequiredKeyedService<TransportRouter>(TestMeshId);
        var transportRouter = provider.GetRequiredKeyedService<ITransportRouter>(TestMeshId);
        var tcpTransport = provider.GetRequiredKeyedService<ITransport>(TestMeshId).ShouldBeOfType<TcpTransport>();

        var peerId = new PeerId(Guid.NewGuid());
        var endpointA = new TcpPeerEndpoint("127.0.0.1", portA);
        var endpointB = new TcpPeerEndpoint("127.0.0.1", portB);
        var message = CreateHeartbeatMessage(TestMeshId);

        try
        {
            await peerRegistry.AddOrUpdatePeerAsync(TestMeshId, new PeerNode(peerId, endpointA), PeerStatus.Active, CancellationToken.None);
            await transportRouter.SendAsync(endpointA, message, CancellationToken.None);

            router.TryGetLastOutboundTimestamp(endpointA, out _).ShouldBeTrue();
            tcpTransport.ActiveConnectionCount.ShouldBe(1);
            tcpTransport.ActiveEndpointLockCount.ShouldBe(1);

            // Act 1 - Peer restarts on endpointB with the same PeerId -> endpointA must be evicted automatically
            await peerRegistry.AddOrUpdatePeerAsync(TestMeshId, new PeerNode(peerId, endpointB), PeerStatus.Active, CancellationToken.None);

            router.TryGetLastOutboundTimestamp(endpointA, out _).ShouldBeFalse();
            tcpTransport.ActiveConnectionCount.ShouldBe(0);
            tcpTransport.ActiveEndpointLockCount.ShouldBe(0);

            await transportRouter.SendAsync(endpointB, message, CancellationToken.None);
            router.TryGetLastOutboundTimestamp(endpointB, out _).ShouldBeTrue();
            tcpTransport.ActiveConnectionCount.ShouldBe(1);
            tcpTransport.ActiveEndpointLockCount.ShouldBe(1);

            // Act 2 - Peer departs from registry -> endpointB must be evicted from router and transport
            await peerRegistry.RemovePeerAsync(TestMeshId, peerId, CancellationToken.None);

            // Assert
            router.TryGetLastOutboundTimestamp(endpointB, out _).ShouldBeFalse();
            tcpTransport.ActiveConnectionCount.ShouldBe(0);
            tcpTransport.ActiveEndpointLockCount.ShouldBe(0);
        }
        finally
        {
            await acceptCts.CancelAsync();
            listenerA.Stop();
            listenerB.Stop();
            try { await Task.WhenAll(drainA, drainB); } catch { }
        }
    }

    [Fact]
    public async Task TcpTransport_EvictEndpointWhileSendInFlight_ShouldNotThrowObjectDisposedAndShouldCleanUpOnRelease()
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;

        var encodeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowConnect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var wireEncoderMock = new Mock<IMeshWireEncoder>();
        wireEncoderMock
            .Setup(w => w.Encode(It.IsAny<IMeshMessage>()))
            .Returns([1, 2, 3, 4]);

        var endpoint = new TcpPeerEndpoint("127.0.0.1", port);
        var message = CreateHeartbeatMessage(TestMeshId);

        using var tcpTransport = new TcpTransport(TestMeshId, wireEncoderMock.Object, NullLogger<TcpTransport>.Instance);

        var acceptTask = Task.Run(async () =>
        {
            using var accepted = await listener.AcceptTcpClientAsync();
            encodeStarted.TrySetResult();
            await allowConnect.Task;
        });

        // Establish initial connection
        var firstSendTask = tcpTransport.SendAsync(endpoint, message, CancellationToken.None);
        await encodeStarted.Task;
        await firstSendTask;

        tcpTransport.ActiveEndpointLockCount.ShouldBe(1);
        tcpTransport.ActiveConnectionCount.ShouldBe(1);

        // Act - Evict endpoint and ensure subsequent cleanup leaves zero leaked locks/connections
        tcpTransport.EvictEndpoint(endpoint).ShouldBeTrue();
        allowConnect.TrySetResult();
        await acceptTask;

        // Assert
        tcpTransport.ActiveEndpointLockCount.ShouldBe(0);
        tcpTransport.ActiveConnectionCount.ShouldBe(0);
    }

    [Fact]
    public async Task QuicTransport_And_QuicTransportListener_DisposeLifecycleAndPeerEviction_ShouldCleanUpSafely()
    {
        // Arrange
        var wireEncoder = CreateWireEncoder();
        using var certificate = CreateSelfSignedCertificate();

        var quicOptions = new QuicTransportOptions
        {
            ListenHost = "127.0.0.1",
            ListenPort = 0,
            ServerCertificate = certificate,
            RemoteCertificateValidationCallback = (_, _, _, _) => true
        };

        var optionsMonitorMock = new Mock<IOptionsMonitor<QuicTransportOptions>>();
        optionsMonitorMock.Setup(m => m.Get(It.IsAny<string?>())).Returns(quicOptions);

        var transport = new QuicTransport(TestMeshId, optionsMonitorMock.Object, wireEncoder, NullLogger<QuicTransport>.Instance);

        if (QuicListener.IsSupported && QuicConnection.IsSupported)
        {
            var receivedTcs = new TaskCompletionSource<IMeshMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            var expectedMessage = CreateHeartbeatMessage(TestMeshId);
            wireEncoder.DecodedMessage = expectedMessage;

            var freePort = GetFreeUdpPort();
            quicOptions.ListenPort = freePort;

            var listener = new QuicTransportListener(TestMeshId, optionsMonitorMock.Object, wireEncoder, NullLogger<QuicTransportListener>.Instance);
            await listener.StartListeningAsync(msg =>
            {
                receivedTcs.TrySetResult(msg);
                return Task.CompletedTask;
            }, CancellationToken.None);

            var peerId = new PeerId(Guid.NewGuid());
            var endpoint = new QuicPeerEndpoint("127.0.0.1", freePort);

            await transport.OnPeerJoinedAsync(TestMeshId, new PeerNode(peerId, endpoint), CancellationToken.None);
            await transport.SendAsync(endpoint, expectedMessage, CancellationToken.None);

            var received = await receivedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            received.MessageId.ShouldBe(expectedMessage.MessageId);

            transport.ActiveConnectionCount.ShouldBe(1);
            transport.ActiveEndpointLockCount.ShouldBe(1);

            // Evict via topology observer departure
            await transport.OnPeerDepartedAsync(TestMeshId, peerId, CancellationToken.None);
            transport.ActiveConnectionCount.ShouldBe(0);
            transport.ActiveEndpointLockCount.ShouldBe(0);

            // Dispose listener directly WITHOUT calling StopListeningAsync first
            listener.Dispose();
            await listener.DisposeAsync();
        }

        // Act & Assert - Both DisposeAsync and Dispose must complete non-blockingly and be idempotent
        await transport.DisposeAsync();
        transport.Dispose();

        await Should.ThrowAsync<ObjectDisposedException>(async () =>
            await transport.SendAsync(new QuicPeerEndpoint("127.0.0.1", 9999), CreateHeartbeatMessage(TestMeshId), CancellationToken.None));
    }

    private static StubMeshWireEncoder CreateWireEncoder() => new();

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

    private static async Task AcceptAndDrainLoopAsync(TcpListener listener, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                break;
            }

            _ = Task.Run(async () =>
            {
                using (client)
                {
                    var buffer = new byte[256];
                    var stream = client.GetStream();
                    try
                    {
                        while (await stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false) > 0)
                        {
                        }
                    }
                    catch (IOException)
                    {
                    }
                    catch (OperationCanceledException)
                    {
                    }
                }
            }, cancellationToken);
        }
    }

    private static int GetFreeUdpPort()
    {
        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        return ((IPEndPoint)socket.LocalEndPoint!).Port;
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

    private sealed class StubMeshWireEncoder : IMeshWireEncoder
    {
        public IMeshMessage? DecodedMessage { get; set; }

        public byte[] Encode(IMeshMessage message) => [1, 2, 3, 4];

        public IMeshMessage? Decode(ReadOnlySpan<byte> payload) => DecodedMessage;
    }
}