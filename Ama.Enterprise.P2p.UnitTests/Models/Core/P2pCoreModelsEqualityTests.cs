namespace Ama.Enterprise.P2p.UnitTests.Models.Core;

using System;
using System.Collections.Generic;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Text.Json.Serialization;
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
using Shouldly;
using Xunit;

public sealed class P2pCoreModelsEqualityTests
{
    [Fact]
    public void CustomMeshMessage_ShouldExposeDeterministicMessageId_AndDefaultEmptyPayload()
    {
        var expectedId = Guid.NewGuid();
        var senderId = new PeerId(Guid.NewGuid());
        IMeshMessage message = new MinimalMeshMessage("mesh-alpha", Constants.ProtocolVersion, expectedId, senderId);

        var firstRead = message.MessageId;
        var secondRead = message.MessageId;

        firstRead.ShouldBe(expectedId);
        secondRead.ShouldBe(expectedId);
        message.Payload.IsEmpty.ShouldBeTrue();
    }

    [Fact]
    public void PeerNode_EqualityHashCodeAndSerialization_ShouldBehaveAsReadOnlyValueStruct()
    {
        var peerId = new PeerId(Guid.NewGuid());
        var nodeA = new PeerNode(peerId, new TcpPeerEndpoint("10.0.0.10", 8080));
        var nodeB = new PeerNode(peerId, new TcpPeerEndpoint("10.0.0.10", 8080));
        var nodeDifferentPort = new PeerNode(peerId, new TcpPeerEndpoint("10.0.0.10", 8081));

        nodeA.ShouldBe(nodeB);
        (nodeA == nodeB).ShouldBeTrue();
        nodeA.GetHashCode().ShouldBe(nodeB.GetHashCode());

        nodeA.ShouldNotBe(nodeDifferentPort);
        (nodeA != nodeDifferentPort).ShouldBeTrue();

        Should.Throw<ArgumentNullException>(() => new PeerNode(peerId, null!));

        IExtensibleDistributedPayload extensible = nodeA;
        Should.Throw<NotSupportedException>(() => extensible.JsonExtensionData = new Dictionary<string, JsonElement>());
        Should.Throw<NotSupportedException>(() => extensible.BinaryExtensionData = []);

        using var provider = BuildSerializerProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();

        var bytes = serializer.SerializeToBytes(nodeA);
        var restored = serializer.DeserializeFromBytes<PeerNode>(bytes);
        restored.ShouldBe(nodeA);
    }

    [Fact]
    public void PeerHandshakePayload_ShouldUseSequenceEqualAndConsistentHashCodeOnHandshakeData()
    {
        var node = new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("10.0.0.20", 9000));
        byte[] bytesA = [10, 20, 30, 40];
        byte[] bytesB = [10, 20, 30, 40];
        byte[] bytesDifferent = [10, 99, 30, 40];

        var payloadA = new PeerHandshakePayload(node, bytesA);
        var payloadB = new PeerHandshakePayload { Node = node, HandshakeData = bytesB };
        var payloadDifferent = new PeerHandshakePayload(node, bytesDifferent);

        ReferenceEquals(payloadA.HandshakeData, payloadB.HandshakeData).ShouldBeFalse();
        payloadA.ShouldBe(payloadB);
        (payloadA == payloadB).ShouldBeTrue();
        payloadA.GetHashCode().ShouldBe(payloadB.GetHashCode());

        payloadA.ShouldNotBe(payloadDifferent);
        (payloadA != payloadDifferent).ShouldBeTrue();
        payloadA.GetHashCode().ShouldNotBe(payloadDifferent.GetHashCode());

        default(PeerHandshakePayload).HandshakeData.ShouldBeEmpty();
        Should.Throw<ArgumentNullException>(() => new PeerHandshakePayload(node, null!));
        Should.Throw<ArgumentNullException>(() => new PeerHandshakePayload { Node = node, HandshakeData = null! });

        IExtensibleDistributedPayload extensible = payloadA;
        Should.Throw<NotSupportedException>(() => extensible.JsonExtensionData = new Dictionary<string, JsonElement>());
        Should.Throw<NotSupportedException>(() => extensible.BinaryExtensionData = []);

        using var provider = BuildSerializerProvider();
        var serializer = provider.GetRequiredService<ICrdtSerializer>();

        var serialized = serializer.SerializeToBytes(payloadA);
        var restored = serializer.DeserializeFromBytes<PeerHandshakePayload>(serialized);
        restored.ShouldBe(payloadA);
        restored.GetHashCode().ShouldBe(payloadA.GetHashCode());
    }

    [Fact]
    public void SessionAuthenticatorOptions_EqualityAndMeshRegistrationTracking_ShouldEnforceIdempotencyAndDetectConflicts()
    {
        var optionsA = new SessionAuthenticatorOptions
        {
            RequireSession = false,
            SessionEvictionTimeout = TimeSpan.FromMinutes(30)
        };
        var optionsB = new SessionAuthenticatorOptions
        {
            RequireSession = false,
            SessionEvictionTimeout = TimeSpan.FromMinutes(30)
        };
        var optionsDifferent = new SessionAuthenticatorOptions
        {
            RequireSession = true,
            SessionEvictionTimeout = TimeSpan.FromMinutes(30)
        };

        optionsA.Equals(optionsB).ShouldBeTrue();
        ((object)optionsA).Equals(optionsB).ShouldBeTrue();
        optionsA.Equals(null).ShouldBeFalse();
        optionsA.GetHashCode().ShouldBe(optionsB.GetHashCode());
        optionsA.Equals(optionsDifferent).ShouldBeFalse();

        var services = new ServiceCollection();
        services.AddLogging();
        var meshBuilder = services.AddP2pMesh("session-mesh");

        meshBuilder.AddSessionAuthentication<StubSessionTokenValidator>(o =>
        {
            o.RequireSession = true;
            o.SessionEvictionTimeout = TimeSpan.FromMinutes(15);
        });

        // Duplicate registration with identical options is idempotent
        meshBuilder.AddSessionAuthentication<StubSessionTokenValidator>(o =>
        {
            o.RequireSession = true;
            o.SessionEvictionTimeout = TimeSpan.FromMinutes(15);
        });

        // Conflicting registration throws
        Should.Throw<InvalidOperationException>(() =>
            meshBuilder.AddSessionAuthentication<StubSessionTokenValidator>(o =>
            {
                o.RequireSession = false;
                o.SessionEvictionTimeout = TimeSpan.FromMinutes(15);
            }));
    }

    [Fact]
    public void CertificateAuthenticatorOptions_GetHashCode_ShouldHashFullCertificateBytesAndUnorderedCaseInsensitiveThumbprints()
    {
        var optionsA = new CertificateAuthenticatorOptions
        {
            ValidateCertificateChain = true,
            AllowUnknownCertificateAuthorities = false,
            RevocationMode = X509RevocationMode.NoCheck,
            LocalCertificateBytes = [1, 2, 3, 4, 5, 6]
        };
        optionsA.AllowedThumbprints.Add("aa11bb22");
        optionsA.AllowedThumbprints.Add("cc33dd44");

        var optionsB = new CertificateAuthenticatorOptions
        {
            ValidateCertificateChain = true,
            AllowUnknownCertificateAuthorities = false,
            RevocationMode = X509RevocationMode.NoCheck,
            LocalCertificateBytes = [1, 2, 3, 4, 5, 6]
        };
        optionsB.AllowedThumbprints.Add("CC33DD44");
        optionsB.AllowedThumbprints.Add("AA11BB22");

        var optionsDifferentCertSameLength = new CertificateAuthenticatorOptions
        {
            ValidateCertificateChain = true,
            AllowUnknownCertificateAuthorities = false,
            RevocationMode = X509RevocationMode.NoCheck,
            LocalCertificateBytes = [1, 2, 99, 4, 5, 6]
        };
        optionsDifferentCertSameLength.AllowedThumbprints.Add("aa11bb22");
        optionsDifferentCertSameLength.AllowedThumbprints.Add("cc33dd44");

        var optionsDifferentThumbprintSameCount = new CertificateAuthenticatorOptions
        {
            ValidateCertificateChain = true,
            AllowUnknownCertificateAuthorities = false,
            RevocationMode = X509RevocationMode.NoCheck,
            LocalCertificateBytes = [1, 2, 3, 4, 5, 6]
        };
        optionsDifferentThumbprintSameCount.AllowedThumbprints.Add("aa11bb22");
        optionsDifferentThumbprintSameCount.AllowedThumbprints.Add("ee55ff66");

        optionsA.ShouldBe(optionsB);
        optionsA.GetHashCode().ShouldBe(optionsB.GetHashCode());

        optionsA.ShouldNotBe(optionsDifferentCertSameLength);
        optionsA.GetHashCode().ShouldNotBe(optionsDifferentCertSameLength.GetHashCode());

        optionsA.ShouldNotBe(optionsDifferentThumbprintSameCount);
        optionsA.GetHashCode().ShouldNotBe(optionsDifferentThumbprintSameCount.GetHashCode());
    }

    [Fact]
    public void GossipMessage_GetHashCode_ShouldHashAllDigestIdsAndInteriorPayloadBytes()
    {
        var messageId = Guid.NewGuid();
        var senderId = new PeerId(Guid.NewGuid());
        var digest1 = Guid.NewGuid();
        var digest2 = Guid.NewGuid();
        var digest3 = Guid.NewGuid();

        byte[] payloadA = [10, 20, 30, 40, 50, 60, 70];
        byte[] payloadSame = [10, 20, 30, 40, 50, 60, 70];
        // Differs only at interior index 1 (neither first, middle, nor last byte)
        byte[] payloadInteriorDiff = [10, 99, 30, 40, 50, 60, 70];

        var msgA = new GossipMessage(
            "mesh-1",
            Constants.ProtocolVersion,
            messageId,
            senderId,
            5,
            GossipMessageType.Digest,
            [digest1, digest2],
            payloadA);

        var msgEqual = new GossipMessage(
            "mesh-1",
            Constants.ProtocolVersion,
            messageId,
            senderId,
            5,
            GossipMessageType.Digest,
            [digest1, digest2],
            payloadSame);

        var msgDifferentDigestsSameLength = new GossipMessage(
            "mesh-1",
            Constants.ProtocolVersion,
            messageId,
            senderId,
            5,
            GossipMessageType.Digest,
            [digest1, digest3],
            payloadSame);

        var msgDifferentInteriorPayload = new GossipMessage(
            "mesh-1",
            Constants.ProtocolVersion,
            messageId,
            senderId,
            5,
            GossipMessageType.Digest,
            [digest1, digest2],
            payloadInteriorDiff);

        msgA.ShouldBe(msgEqual);
        msgA.GetHashCode().ShouldBe(msgEqual.GetHashCode());

        msgA.ShouldNotBe(msgDifferentDigestsSameLength);
        msgA.GetHashCode().ShouldNotBe(msgDifferentDigestsSameLength.GetHashCode());

        msgA.ShouldNotBe(msgDifferentInteriorPayload);
        msgA.GetHashCode().ShouldNotBe(msgDifferentInteriorPayload.GetHashCode());
    }

    private static ServiceProvider BuildSerializerProvider()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh("serializer-test-mesh");
        return services.BuildServiceProvider();
    }

    private sealed record MinimalMeshMessage(
        string MeshId,
        string ProtocolVersion,
        Guid MessageId,
        PeerId SenderId) : IMeshMessage
    {
        public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

        public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }
    }

    private sealed class StubSessionTokenValidator : ISessionTokenValidator
    {
        public Task<ReadOnlyMemory<byte>> GetLocalTokenBytesAsync(string meshId, CancellationToken cancellationToken) =>
            Task.FromResult(ReadOnlyMemory<byte>.Empty);

        public Task<SessionContext?> ValidateTokenAsync(string meshId, ReadOnlyMemory<byte> tokenData, CancellationToken cancellationToken) =>
            Task.FromResult<SessionContext?>(null);
    }
}