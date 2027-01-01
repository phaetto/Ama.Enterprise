namespace Ama.Enterprise.P2p.UnitTests.Models;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Shouldly;
using Xunit;

public sealed class P2pOptionsValidatorsTests
{
    private const string MeshId = "ValidatorTestMesh";

    [Fact]
    public void GossipOptionsValidator_NullAndDefaultAndInvalidBoundaries_ShouldValidateCorrectly()
    {
        var validator = new GossipOptionsValidator();

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new GossipOptions()).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new GossipOptions { GossipInterval = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new GossipOptions { GossipInterval = TimeSpan.FromMilliseconds(-1) }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new GossipOptions { Fanout = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new GossipOptions { DefaultTimeToLive = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new GossipOptions { SeenMessageRetention = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new GossipOptions { MaxSeenMessages = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new GossipOptions { MaxOutboundQueueSize = 0 }).Failed.ShouldBeTrue();
    }

    [Fact]
    public void PushPullGossipOptionsValidator_NullAndDefaultAndInvalidBoundaries_ShouldValidateCorrectly()
    {
        var validator = new PushPullGossipOptionsValidator();

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions()).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new PushPullGossipOptions { GossipInterval = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { Fanout = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { DefaultTimeToLive = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { PushPullInterval = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { MaxDigestSize = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { PushPullDisabledDelay = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { MessageCacheRetention = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { MaxCachedMessages = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new PushPullGossipOptions { MaxOutboundQueueSize = 0 }).Failed.ShouldBeTrue();
    }

    [Fact]
    public void FailureDetectorOptionsValidator_NullAndDefaultAndInvalidBoundaries_ShouldValidateCorrectly()
    {
        var validator = new FailureDetectorOptionsValidator();

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new FailureDetectorOptions()).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new FailureDetectorOptions { HeartbeatInterval = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new FailureDetectorOptions { SuspectThresholdMultiplier = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new FailureDetectorOptions
        {
            SuspectThresholdMultiplier = 4,
            DeadThresholdMultiplier = 3
        }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new FailureDetectorOptions { ConsecutiveSendFailuresForSuspect = -1 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new FailureDetectorOptions { ConsecutiveSendFailuresForDead = -1 }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new FailureDetectorOptions
        {
            ConsecutiveSendFailuresForSuspect = 4,
            ConsecutiveSendFailuresForDead = 2
        }).Failed.ShouldBeTrue();

        // Allowing 0 to disable either or both failure-count thresholds per contract
        validator.Validate(MeshId, new FailureDetectorOptions
        {
            ConsecutiveSendFailuresForSuspect = 2,
            ConsecutiveSendFailuresForDead = 0
        }).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new FailureDetectorOptions
        {
            ConsecutiveSendFailuresForSuspect = 0,
            ConsecutiveSendFailuresForDead = 3
        }).Succeeded.ShouldBeTrue();
    }

    [Fact]
    public void WireEncoderOptionsValidator_NullAndEncryptionKeyValidation_ShouldValidateCorrectly()
    {
        var validator = new WireEncoderOptionsValidator();
        var validKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var shortKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(16));
        var longKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(48));

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new WireEncoderOptions()).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = null
        }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = "   "
        }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = "not-valid-base64!!!"
        }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = shortKey
        }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = longKey
        }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = false,
            EncryptionKeyBase64 = shortKey
        }).Failed.ShouldBeTrue();

        validator.Validate(MeshId, new WireEncoderOptions
        {
            IsEncryptionEnabled = true,
            EncryptionKeyBase64 = validKey
        }).Succeeded.ShouldBeTrue();
    }

    [Fact]
    public void TcpTransportOptionsValidator_NullAndDefaultAndInvalidBoundaries_ShouldValidateCorrectly()
    {
        var validator = new TcpTransportOptionsValidator();

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions()).Succeeded.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions { ListenPort = 0 }).Succeeded.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions { ListenPort = 65535 }).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new TcpTransportOptions { ListenHost = "" }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions { ListenHost = "   " }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions { ListenPort = -1 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions { ListenPort = 65536 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions { MaxMessageSize = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new TcpTransportOptions { SendTimeout = TimeSpan.Zero }).Failed.ShouldBeTrue();
    }

    [Fact]
    public void UdpTransportOptionsValidator_NullAndDefaultAndInvalidBoundaries_ShouldValidateCorrectly()
    {
        var validator = new UdpTransportOptionsValidator();

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions()).Succeeded.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions { ListenPort = 0 }).Succeeded.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions { ListenPort = 65535 }).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new UdpTransportOptions { ListenHost = "" }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions { ListenPort = -1 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions { ListenPort = 70000 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions { SendTimeout = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions { MaxConcurrentDatagrams = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new UdpTransportOptions { MaxConcurrentDatagrams = -1 }).Failed.ShouldBeTrue();
    }

    [Fact]
    public void QuicTransportOptionsValidator_NullAndDefaultAndInvalidBoundaries_ShouldValidateCorrectly()
    {
        var validator = new QuicTransportOptionsValidator();

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions()).Succeeded.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions { ListenPort = 0 }).Succeeded.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions { ListenPort = 65535 }).Succeeded.ShouldBeTrue();

        validator.Validate(MeshId, new QuicTransportOptions { ListenHost = "" }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions { ListenPort = -1 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions { ListenPort = 65536 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions { MaxMessageSize = 0 }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions { AlpnProtocol = "" }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new QuicTransportOptions { SendTimeout = TimeSpan.Zero }).Failed.ShouldBeTrue();
    }

    [Fact]
    public void SessionAuthenticatorOptionsValidator_NullAndDefaultAndInvalidBoundaries_ShouldValidateCorrectly()
    {
        var validator = new SessionAuthenticatorOptionsValidator();

        validator.Validate(MeshId, null!).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new SessionAuthenticatorOptions()).Succeeded.ShouldBeTrue();
        validator.Validate(MeshId, new SessionAuthenticatorOptions { SessionEvictionTimeout = TimeSpan.Zero }).Failed.ShouldBeTrue();
        validator.Validate(MeshId, new SessionAuthenticatorOptions { SessionEvictionTimeout = TimeSpan.FromSeconds(-5) }).Failed.ShouldBeTrue();
    }

    [Fact]
    public void DiExtensions_WhenConfiguredWithInvalidOptions_ShouldThrowOptionsValidationException_AndDeduplicateValidators()
    {
        var services = new ServiceCollection();

        services.AddP2pMesh("mesh-a")
            .AddGossipNetwork(o => o.Fanout = 0)
            .ConfigureFailureDetector(o => o.HeartbeatInterval = TimeSpan.Zero)
            .AddWireEncoder(o =>
            {
                o.IsEncryptionEnabled = true;
                o.EncryptionKeyBase64 = "bad-key";
            })
            .AddTcpTransport(o => o.MaxMessageSize = 0)
            .AddUdpTransport(o => o.ListenPort = -1)
            .AddQuicTransport(o => o.AlpnProtocol = "")
            .AddSessionAuthentication<StubSessionTokenValidator>(o => o.SessionEvictionTimeout = TimeSpan.Zero);

        services.AddP2pMesh("mesh-b")
            .AddPushPullGossipNetwork(o => o.MaxDigestSize = 0)
            .AddGossipNetwork()
            .AddWireEncoder()
            .AddTcpTransport()
            .AddUdpTransport()
            .AddQuicTransport()
            .AddSessionAuthentication<StubSessionTokenValidator>();

        services.Count(d => d.ServiceType == typeof(IValidateOptions<GossipOptions>)).ShouldBe(1);
        services.Count(d => d.ServiceType == typeof(IValidateOptions<PushPullGossipOptions>)).ShouldBe(1);
        services.Count(d => d.ServiceType == typeof(IValidateOptions<FailureDetectorOptions>)).ShouldBe(1);
        services.Count(d => d.ServiceType == typeof(IValidateOptions<WireEncoderOptions>)).ShouldBe(1);
        services.Count(d => d.ServiceType == typeof(IValidateOptions<TcpTransportOptions>)).ShouldBe(1);
        services.Count(d => d.ServiceType == typeof(IValidateOptions<UdpTransportOptions>)).ShouldBe(1);
        services.Count(d => d.ServiceType == typeof(IValidateOptions<QuicTransportOptions>)).ShouldBe(1);
        services.Count(d => d.ServiceType == typeof(IValidateOptions<SessionAuthenticatorOptions>)).ShouldBe(1);

        using var provider = services.BuildServiceProvider();

        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<GossipOptions>>().Get("mesh-a"));
        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<FailureDetectorOptions>>().Get("mesh-a"));
        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<WireEncoderOptions>>().Get("mesh-a"));
        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<TcpTransportOptions>>().Get("mesh-a"));
        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<UdpTransportOptions>>().Get("mesh-a"));
        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<QuicTransportOptions>>().Get("mesh-a"));
        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<SessionAuthenticatorOptions>>().Get("mesh-a"));
        Should.Throw<OptionsValidationException>(() => provider.GetRequiredService<IOptionsMonitor<PushPullGossipOptions>>().Get("mesh-b"));

        // Default configurations on mesh-b succeed cleanly
        provider.GetRequiredService<IOptionsMonitor<GossipOptions>>().Get("mesh-b").Fanout.ShouldBe(3);
        provider.GetRequiredService<IOptionsMonitor<FailureDetectorOptions>>().Get("mesh-b").HeartbeatInterval.ShouldBe(TimeSpan.FromSeconds(5));
        provider.GetRequiredService<IOptionsMonitor<WireEncoderOptions>>().Get("mesh-b").IsEncryptionEnabled.ShouldBeFalse();
        provider.GetRequiredService<IOptionsMonitor<TcpTransportOptions>>().Get("mesh-b").ListenPort.ShouldBe(0);
        provider.GetRequiredService<IOptionsMonitor<UdpTransportOptions>>().Get("mesh-b").ListenPort.ShouldBe(0);
        provider.GetRequiredService<IOptionsMonitor<QuicTransportOptions>>().Get("mesh-b").AlpnProtocol.ShouldBe("ama-p2p-quic");
        provider.GetRequiredService<IOptionsMonitor<SessionAuthenticatorOptions>>().Get("mesh-b").RequireSession.ShouldBeTrue();
    }

    private sealed class StubSessionTokenValidator : ISessionTokenValidator
    {
        public Task<ReadOnlyMemory<byte>> GetLocalTokenBytesAsync(string meshId, CancellationToken cancellationToken)
            => Task.FromResult<ReadOnlyMemory<byte>>(Array.Empty<byte>());

        public Task<SessionContext?> ValidateTokenAsync(string meshId, ReadOnlyMemory<byte> tokenData, CancellationToken cancellationToken)
            => Task.FromResult<SessionContext?>(new SessionContext("stub", new Dictionary<string, string>(), DateTimeOffset.UtcNow.AddHours(1)));
    }
}