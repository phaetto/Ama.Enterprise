namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Shouldly;
using Xunit;

public sealed class InboundPayloadValidatorTests
{
    private const string MeshId = "ValidatorTestMesh";

    [Fact]
    public void Constants_ProtocolMajorVersion_MatchesParsedAssemblyProtocolVersion()
    {
        var parsed = Version.Parse(Constants.ProtocolVersion);

        Constants.ProtocolMajorVersion.ShouldBe(parsed.Major);
    }

    [Fact]
    public void Constants_IsMajorVersionCompatible_AcceptsMatchingMajorAndUnspecifiedVersions()
    {
        var major = Constants.ProtocolMajorVersion;

        Constants.IsMajorVersionCompatible(ReadOnlySpan<char>.Empty).ShouldBeTrue();
        Constants.IsMajorVersionCompatible("".AsSpan()).ShouldBeTrue();
        Constants.IsMajorVersionCompatible("   ".AsSpan()).ShouldBeTrue();
        Constants.IsMajorVersionCompatible($"{major}").ShouldBeTrue();
        Constants.IsMajorVersionCompatible($"{major}.0").ShouldBeTrue();
        Constants.IsMajorVersionCompatible($"{major}.99.42").ShouldBeTrue();
        Constants.IsMajorVersionCompatible($"{major}.1.2.3").ShouldBeTrue();
        Constants.IsMajorVersionCompatible($"{major}.4.0-preview.1+sha.abc").ShouldBeTrue();
        Constants.IsMajorVersionCompatible($"  {major}.2.1  ").ShouldBeTrue();
    }

    [Theory]
    [InlineData("invalid")]
    [InlineData("v1.0.0")]
    [InlineData("-1.0.0")]
    [InlineData("+1.0.0")]
    [InlineData(".1.0")]
    [InlineData("1.")]
    [InlineData("1..0")]
    [InlineData("1.abc")]
    [InlineData("99999999999999999999.0.0")]
    public void Constants_IsMajorVersionCompatible_RejectsMalformedVersionStrings(string malformedVersion)
    {
        Constants.TryParseMajorVersion(malformedVersion, out _).ShouldBeFalse();
        Constants.IsMajorVersionCompatible(malformedVersion).ShouldBeFalse();
    }

    [Fact]
    public void Constants_IsMajorVersionCompatible_RejectsMismatchedMajorVersion()
    {
        var incompatibleMajor = Constants.ProtocolMajorVersion + 1;

        Constants.IsMajorVersionCompatible($"{incompatibleMajor}.0.0").ShouldBeFalse();
        Constants.IsMajorVersionCompatible($"{incompatibleMajor}").ShouldBeFalse();
    }

    [Theory]
    [InlineData("1.0.0", "1.9.8", true)]
    [InlineData("2.1.0-rc.1", "2.0", true)]
    [InlineData("2.0.0", "1.9.8", false)]
    [InlineData("", "1.2.3", true)]
    [InlineData("1.2.3", "   ", true)]
    [InlineData("", "", true)]
    [InlineData("", "invalid", false)]
    [InlineData("invalid", "", false)]
    public void Constants_IsMajorVersionCompatible_TwoSpanOverload_EvaluatesCompatibilityAccurately(
        string incoming,
        string expected,
        bool expectedCompatible)
    {
        Constants.IsMajorVersionCompatible(incoming, expected).ShouldBe(expectedCompatible);
    }

    [Fact]
    public void Validate_ThrowsWhenExpectedMeshIdIsNullOrWhitespace()
    {
        var validMessage = CreateGossipMessage(MeshId, Constants.ProtocolVersion);

        Should.Throw<ArgumentException>(() => InboundPayloadValidator.Validate(validMessage, ""));
        Should.Throw<ArgumentException>(() => InboundPayloadValidator.Validate(validMessage, "   "));
        Should.Throw<ArgumentNullException>(() => InboundPayloadValidator.Validate(validMessage, null!));
    }

    [Fact]
    public void Validate_EvaluatesNullVersionMismatchForeignMeshAndValidMessages()
    {
        InboundPayloadValidator.Validate(null, MeshId).ShouldBe(InboundPayloadValidationStatus.NullOrCorruptPayload);
        InboundPayloadValidator.IsValid(null, MeshId).ShouldBeFalse();

        var incompatibleVersionMsg = CreateGossipMessage(MeshId, $"{Constants.ProtocolMajorVersion + 2}.0.0");
        InboundPayloadValidator.Validate(incompatibleVersionMsg, MeshId).ShouldBe(InboundPayloadValidationStatus.IncompatibleProtocolVersion);
        InboundPayloadValidator.IsValid(incompatibleVersionMsg, MeshId).ShouldBeFalse();

        var malformedVersionMsg = CreateGossipMessage(MeshId, "corrupt-version");
        InboundPayloadValidator.Validate(malformedVersionMsg, MeshId).ShouldBe(InboundPayloadValidationStatus.IncompatibleProtocolVersion);

        var foreignMeshMsg = CreateGossipMessage("OtherMesh", Constants.ProtocolVersion);
        InboundPayloadValidator.Validate(foreignMeshMsg, MeshId).ShouldBe(InboundPayloadValidationStatus.ForeignMesh);
        InboundPayloadValidator.IsValid(foreignMeshMsg, MeshId).ShouldBeFalse();

        var caseDifferentMeshMsg = CreateGossipMessage(MeshId.ToLowerInvariant(), Constants.ProtocolVersion);
        InboundPayloadValidator.Validate(caseDifferentMeshMsg, MeshId).ShouldBe(InboundPayloadValidationStatus.ForeignMesh);

        var validMsg = CreateGossipMessage(MeshId, $"{Constants.ProtocolMajorVersion}.15.3-preview.2");
        InboundPayloadValidator.Validate(validMsg, MeshId).ShouldBe(InboundPayloadValidationStatus.Valid);
        InboundPayloadValidator.IsValid(validMsg, MeshId).ShouldBeTrue();
    }

    [Fact]
    public void DecodeAndValidate_HandlesEmptyCorruptIncompatibleForeignAndValidFrames()
    {
        Should.Throw<ArgumentNullException>(() =>
            InboundPayloadValidator.DecodeAndValidate(null!, new byte[] { 1 }, MeshId, out _));
        Should.Throw<ArgumentException>(() =>
            InboundPayloadValidator.DecodeAndValidate(Mock.Of<IMeshWireEncoder>(), new byte[] { 1 }, " ", out _));

        var wireEncoder = new StubWireEncoder();

        InboundPayloadValidator.DecodeAndValidate(wireEncoder, ReadOnlySpan<byte>.Empty, MeshId, out var emptyResult)
            .ShouldBe(InboundPayloadValidationStatus.NullOrCorruptPayload);
        emptyResult.ShouldBeNull();
        wireEncoder.DecodeCallCount.ShouldBe(0);

        wireEncoder.NextDecodedMessage = null;
        InboundPayloadValidator.TryDecodeAndValidate(wireEncoder, new byte[] { 0x00, 0x01 }, MeshId, out var corruptResult)
            .ShouldBeFalse();
        corruptResult.ShouldBeNull();

        wireEncoder.NextDecodedMessage = CreateGossipMessage(MeshId, $"{Constants.ProtocolMajorVersion + 1}.0.0");
        InboundPayloadValidator.DecodeAndValidate(wireEncoder, new byte[] { 0x00, 0x02 }, MeshId, out var badVersionResult)
            .ShouldBe(InboundPayloadValidationStatus.IncompatibleProtocolVersion);
        badVersionResult.ShouldBeNull();

        wireEncoder.NextDecodedMessage = CreateGossipMessage("ForeignMeshId", Constants.ProtocolVersion);
        InboundPayloadValidator.DecodeAndValidate(wireEncoder, new byte[] { 0x00, 0x03 }, MeshId, out var foreignResult)
            .ShouldBe(InboundPayloadValidationStatus.ForeignMesh);
        foreignResult.ShouldBeNull();

        var expectedMessage = CreateGossipMessage(MeshId, Constants.ProtocolVersion);
        wireEncoder.NextDecodedMessage = expectedMessage;
        InboundPayloadValidator.TryDecodeAndValidate(wireEncoder, new byte[] { 0x00, 0x04 }, MeshId, out var validResult)
            .ShouldBeTrue();
        validResult.ShouldBeSameAs(expectedMessage);
    }

    [Fact]
    public async Task P2pHostedService_InboundListener_DropsIncompatibleMalformedAndForeignMessagesWithoutThrowing()
    {
        Func<IMeshMessage, Task>? listenerCallback = null;
        var listenerMock = new Mock<ITransportListener>();
        listenerMock
            .Setup(l => l.StartListeningAsync(It.IsAny<Func<IMeshMessage, Task>>(), It.IsAny<CancellationToken>()))
            .Callback<Func<IMeshMessage, Task>, CancellationToken>((cb, _) => listenerCallback = cb)
            .Returns(Task.CompletedTask);
        listenerMock
            .Setup(l => l.StopListeningAsync(It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var deliveredPayloads = new ConcurrentQueue<string>();
        var validDeliveredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var handlerMock = new Mock<IApplicationPayloadHandler>();
        handlerMock
            .Setup(h => h.HandlePayloadAsync(MeshId, It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<string, PeerId, ReadOnlyMemory<byte>, CancellationToken>((_, _, payload, _) =>
            {
                deliveredPayloads.Enqueue(Encoding.UTF8.GetString(payload.Span));
                validDeliveredTcs.TrySetResult();
            })
            .Returns(Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCrdt();
        services.AddP2pMesh(MeshId, opt =>
        {
            opt.LocalPeerId = Guid.NewGuid();
            opt.HealthCheckInterval = TimeSpan.FromSeconds(30);
            opt.EnableGracefulGoodbye = false;
        });
        services.AddKeyedSingleton(MeshId, listenerMock.Object);
        services.AddKeyedSingleton(MeshId, handlerMock.Object);

        await using var provider = services.BuildServiceProvider();
        var hostedService = provider.GetRequiredService<P2pHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        try
        {
            listenerCallback.ShouldNotBeNull();

            await Should.NotThrowAsync(() =>
                listenerCallback(CreateGossipMessage(MeshId, $"{Constants.ProtocolMajorVersion + 1}.0.0", "bad-major")));
            await Should.NotThrowAsync(() =>
                listenerCallback(CreateGossipMessage(MeshId, "not-a-version", "malformed-version")));
            await Should.NotThrowAsync(() =>
                listenerCallback(CreateGossipMessage("ForeignMesh", Constants.ProtocolVersion, "foreign-mesh")));

            await listenerCallback(CreateGossipMessage(MeshId, $"{Constants.ProtocolMajorVersion}.88.9-preview.1", "accepted-payload"));

            await validDeliveredTcs.Task.WaitAsync(TimeSpan.FromSeconds(2));
            deliveredPayloads.ToArray().ShouldBe(["accepted-payload"]);
        }
        finally
        {
            await hostedService.StopAsync(CancellationToken.None);
        }
    }

    private static GossipMessage CreateGossipMessage(string meshId, string protocolVersion, string payloadText = "test")
    {
        return new GossipMessage(
            meshId,
            protocolVersion,
            Guid.NewGuid(),
            new PeerId(Guid.NewGuid()),
            2,
            Encoding.UTF8.GetBytes(payloadText));
    }

    private sealed class StubWireEncoder : IMeshWireEncoder
    {
        public IMeshMessage? NextDecodedMessage { get; set; }

        public int DecodeCallCount { get; private set; }

        public byte[] Encode(IMeshMessage message)
        {
            return Array.Empty<byte>();
        }

        public IMeshMessage? Decode(ReadOnlySpan<byte> wirePayload)
        {
            DecodeCallCount++;
            return NextDecodedMessage;
        }
    }
}