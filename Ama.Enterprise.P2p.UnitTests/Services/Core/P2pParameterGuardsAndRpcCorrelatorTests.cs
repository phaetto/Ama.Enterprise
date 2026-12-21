namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class P2pParameterGuardsAndRpcCorrelatorTests
{
    private const string MeshId = "GuardTestMesh";

    [Fact]
    public void AddP2pMesh_ThrowsArgumentNullException_WhenServicesIsNull()
    {
        IServiceCollection? services = null;

        var ex = Should.Throw<ArgumentNullException>(() => services!.AddP2pMesh(MeshId));
        ex.ParamName.ShouldBe("services");
    }

    [Fact]
    public void ConfigureFailureDetector_ThrowsOnInvalidBuilderOrOptions()
    {
        IP2pMeshBuilder? nullBuilder = null;
        var nullBuilderEx = Should.Throw<ArgumentNullException>(() =>
            nullBuilder!.ConfigureFailureDetector(_ => { }));
        nullBuilderEx.ParamName.ShouldBe("builder");

        var services = new ServiceCollection();
        var validBuilder = services.AddP2pMesh(MeshId);
        var nullOptionsEx = Should.Throw<ArgumentNullException>(() =>
            validBuilder.ConfigureFailureDetector(null!));
        nullOptionsEx.ParamName.ShouldBe("configureOptions");

        var nullServicesBuilder = new Mock<IP2pMeshBuilder>();
        nullServicesBuilder.SetupGet(b => b.MeshId).Returns(MeshId);
        nullServicesBuilder.SetupGet(b => b.Services).Returns((IServiceCollection)null!);
        Should.Throw<ArgumentNullException>(() =>
            nullServicesBuilder.Object.ConfigureFailureDetector(_ => { }));

        var emptyMeshBuilder = new Mock<IP2pMeshBuilder>();
        emptyMeshBuilder.SetupGet(b => b.MeshId).Returns("   ");
        emptyMeshBuilder.SetupGet(b => b.Services).Returns(services);
        var emptyMeshEx = Should.Throw<ArgumentException>(() =>
            emptyMeshBuilder.Object.ConfigureFailureDetector(_ => { }));
        emptyMeshEx.ParamName.ShouldBe("builder");
    }

    [Fact]
    public async Task PolicyEnforcingTransportRouter_ThrowsArgumentNullException_WhenEndpointOrMessageIsNull()
    {
        var innerRouterMock = new Mock<ITransportRouter>();
        var peerRegistryMock = new Mock<IPeerRegistry>();
        var sessionRegistryMock = new Mock<IPeerSessionRegistry>();
        var optionsMonitorMock = new Mock<IOptionsMonitor<SessionAuthenticatorOptions>>();
        var loggerMock = new Mock<ILogger<PolicyEnforcingTransportRouter>>();

        var router = new PolicyEnforcingTransportRouter(
            MeshId,
            innerRouterMock.Object,
            Enumerable.Empty<IMeshRoutingPolicy>(),
            peerRegistryMock.Object,
            sessionRegistryMock.Object,
            optionsMonitorMock.Object,
            loggerMock.Object);

        var canHandleEx = Should.Throw<ArgumentNullException>(() => router.CanHandle(null!));
        canHandleEx.ParamName.ShouldBe("endpoint");

        var message = new GossipMessage(
            MeshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(Guid.NewGuid()),
            1,
            GossipMessageType.Broadcast,
            null,
            new byte[] { 1 });

        var nullEndpointEx = await Should.ThrowAsync<ArgumentNullException>(() =>
            router.SendAsync(null!, message, CancellationToken.None));
        nullEndpointEx.ParamName.ShouldBe("endpoint");

        var endpoint = new TcpPeerEndpoint("127.0.0.1", 9000);
        var nullMessageEx = await Should.ThrowAsync<ArgumentNullException>(() =>
            router.SendAsync(endpoint, null!, CancellationToken.None));
        nullMessageEx.ParamName.ShouldBe("message");
    }

    [Fact]
    public async Task InboundMessageQueue_WriteAsync_ThrowsArgumentNullException_WhenMessageIsNull()
    {
        var queue = new InboundMessageQueue<IMeshMessage>();

        var ex = await Should.ThrowAsync<ArgumentNullException>(async () =>
            await queue.WriteAsync(null!, CancellationToken.None));
        ex.ParamName.ShouldBe("message");
    }

    [Fact]
    public async Task InMemoryPeerSessionRegistry_ThrowsArgumentException_WhenPeerIdIsEmpty()
    {
        var registry = new InMemoryPeerSessionRegistry();
        var emptyPeerId = new PeerId(Guid.Empty);

        var getEx = await Should.ThrowAsync<ArgumentException>(() =>
            registry.GetSessionAsync(MeshId, emptyPeerId, CancellationToken.None));
        getEx.ParamName.ShouldBe("peerId");

        var removeEx = await Should.ThrowAsync<ArgumentException>(() =>
            registry.RemoveSessionAsync(MeshId, emptyPeerId, CancellationToken.None));
        removeEx.ParamName.ShouldBe("peerId");
    }

    [Fact]
    public async Task DirectMessageSender_ThrowsArgumentException_WhenPayloadIsEmpty()
    {
        using var provider = new ServiceCollection().BuildServiceProvider();
        var optionsMonitorMock = new Mock<IOptionsMonitor<P2pNodeOptions>>();
        var loggerMock = new Mock<ILogger<DirectMessageSender>>();

        using var sender = new DirectMessageSender(
            provider,
            new[] { new P2pMeshMetadata(MeshId) },
            optionsMonitorMock.Object,
            loggerMock.Object);

        var targetPeerId = new PeerId(Guid.NewGuid());

        var ex1 = await Should.ThrowAsync<ArgumentException>(() =>
            sender.SendDirectAsync(targetPeerId, ReadOnlyMemory<byte>.Empty, CancellationToken.None));
        ex1.ParamName.ShouldBe("payload");

        var ex2 = await Should.ThrowAsync<ArgumentException>(() =>
            sender.SendDirectAsync(MeshId, targetPeerId, ReadOnlyMemory<byte>.Empty, CancellationToken.None));
        ex2.ParamName.ShouldBe("payload");
    }

    [Fact]
    public async Task P2pRpcCorrelator_ValidatesParameters_OnRegisterAndResolve()
    {
        Should.Throw<ArgumentNullException>(() => new P2pRpcCorrelator(null!));

        var serializerMock = new Mock<ICrdtSerializer>();
        var correlator = new P2pRpcCorrelator(serializerMock.Object);

        var emptyCorrelationEx = await Should.ThrowAsync<ArgumentException>(() =>
            correlator.RegisterRequestAsync<TestRpcResponseDto>(Guid.Empty, TimeSpan.FromSeconds(1), CancellationToken.None));
        emptyCorrelationEx.ParamName.ShouldBe("correlationId");

        var zeroTimeoutEx = await Should.ThrowAsync<ArgumentOutOfRangeException>(() =>
            correlator.RegisterRequestAsync<TestRpcResponseDto>(Guid.NewGuid(), TimeSpan.Zero, CancellationToken.None));
        zeroTimeoutEx.ParamName.ShouldBe("timeout");

        var negativeTimeoutEx = await Should.ThrowAsync<ArgumentOutOfRangeException>(() =>
            correlator.RegisterRequestAsync<TestRpcResponseDto>(Guid.NewGuid(), TimeSpan.FromMilliseconds(-5), CancellationToken.None));
        negativeTimeoutEx.ParamName.ShouldBe("timeout");

        var resolveEmptyIdEx = Should.Throw<ArgumentException>(() =>
            correlator.ResolveRequest(Guid.Empty, new byte[] { 1 }));
        resolveEmptyIdEx.ParamName.ShouldBe("correlationId");

        var resolveEmptyPayloadEx = Should.Throw<ArgumentException>(() =>
            correlator.ResolveRequest(Guid.NewGuid(), ReadOnlyMemory<byte>.Empty));
        resolveEmptyPayloadEx.ParamName.ShouldBe("payload");
    }

    [Fact]
    public async Task P2pRpcCorrelator_RegisterRequestAsync_ThrowsTimeoutExceptionWhenInternalTimeoutExpires_AndCleansUpRegistration()
    {
        var services = new ServiceCollection();
        services.AddCrdt();
        services.AddP2pMesh(MeshId);
        using var provider = services.BuildServiceProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();

        var correlator = new P2pRpcCorrelator(serializer);
        var correlationId = Guid.NewGuid();

        var timeoutEx = await Should.ThrowAsync<TimeoutException>(() =>
            correlator.RegisterRequestAsync<PeerHandshakePayload>(correlationId, TimeSpan.FromMilliseconds(40), CancellationToken.None));
        timeoutEx.Message.ShouldContain(correlationId.ToString());

        // Verify pending request was cleaned up so the same correlationId can be registered and resolved cleanly
        var expected = new PeerHandshakePayload
        {
            Node = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 9000)),
            HandshakeData = [42]
        };
        var payloadBytes = serializer.SerializeToBytes(expected);

        var waitTask = correlator.RegisterRequestAsync<PeerHandshakePayload>(correlationId, TimeSpan.FromSeconds(2), CancellationToken.None);
        correlator.ResolveRequest(correlationId, payloadBytes);

        var actual = await waitTask;
        actual.ShouldBe(expected);
    }

    [Fact]
    public async Task P2pRpcCorrelator_RegisterRequestAsync_ThrowsOperationCanceledException_WhenCallerTokenCancels()
    {
        var serializerMock = new Mock<ICrdtSerializer>();
        var correlator = new P2pRpcCorrelator(serializerMock.Object);
        var correlationId = Guid.NewGuid();

        using var cts = new CancellationTokenSource();
        var waitTask = correlator.RegisterRequestAsync<TestRpcResponseDto>(correlationId, TimeSpan.FromSeconds(10), cts.Token);

        cts.Cancel();

        await Should.ThrowAsync<OperationCanceledException>(() => waitTask);
    }

    public readonly record struct TestRpcResponseDto(int Value);
}