namespace Ama.Enterprise.P2p.AspNetCore.IntegrationTests.Models;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p.AspNetCore.Extensions;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Ama.Enterprise.P2p.AspNetCore.Services.Discovery;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.P2p.Services.Discovery;
using Microsoft.Extensions.DependencyInjection;
using Shouldly;
using Xunit;

/// <summary>
/// Unit tests verifying <see cref="AspNetCoreHandshakeOptions"/> and <see cref="AspNetCorePeerHandshaker"/>
/// <see cref="HandshakeAddress"/> advertisement, normalization, and scheme filtering behavior.
/// </summary>
public sealed class AspNetCoreDiscoveryTargetTests
{
    private const string TestMeshId = "mesh-1";

    [Fact]
    public void LocalHandshakeAddress_DefaultOptions_AdvertisesWildcardHttpAddress()
    {
        using var provider = CreateProvider(_ => { });
        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);

        handshaker.LocalHandshakeAddress.Value.ShouldBe("http://0.0.0.0:8081/ama-enterprise/p2p-handshake/mesh-1");
        handshaker.LocalHandshakeAddress.HasWildcardHost().ShouldBeTrue();
    }

    [Fact]
    public void LocalHandshakeAddress_WithAdvertisedHostAndHttps_FormatsSchemeHostPortAndPath()
    {
        using var provider = CreateProvider(options =>
        {
            options.AdvertisedHost = "Node-A.Azure.Io";
            options.AdvertisedHandshakePort = 8443;
            options.UseHttps = true;
            options.PathPrefix = "/custom-hs/";
        });

        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);

        handshaker.LocalHandshakeAddress.Value.ShouldBe("https://node-a.azure.io:8443/custom-hs/mesh-1");
        handshaker.LocalHandshakeAddress.HasWildcardHost().ShouldBeFalse();
    }

    [Fact]
    public void LocalHandshakeAddress_WithStandaloneHttps_UsesHttpsScheme()
    {
        using var provider = CreateProvider(options =>
        {
            options.HostingMode = AspNetCoreHostingMode.Standalone;
            options.UseHttpsStandalone = true;
            options.AdvertisedHandshakePort = 9443;
        });

        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);

        handshaker.LocalHandshakeAddress.Value.ShouldBe("https://0.0.0.0:9443/ama-enterprise/p2p-handshake/mesh-1");
    }

    [Theory]
    [InlineData("https://a.azure.io", "https://a.azure.io/ama-enterprise/p2p-handshake/mesh-1")]
    [InlineData("https://b.azure.io:8443/custom-handshake/", "https://b.azure.io:8443/custom-handshake/mesh-1")]
    [InlineData("https://b.azure.io:8443/custom-handshake/mesh-1", "https://b.azure.io:8443/custom-handshake/mesh-1")]
    [InlineData("http://[::1]:5050/p2p/hs", "http://[::1]:5050/p2p/hs/mesh-1")]
    public void LocalHandshakeAddress_WithAdvertisedAddress_PreservesComponentsAndAppendsMeshIdOnce(string advertisedAddress, string expected)
    {
        using var provider = CreateProvider(options =>
        {
            options.AdvertisedAddress = advertisedAddress;
        });

        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);

        handshaker.LocalHandshakeAddress.Value.ShouldBe(expected);
    }

    [Fact]
    public void LocalHandshakeAddress_WithOutOfRangePortAndNoAdvertisedAddress_ReturnsEmpty()
    {
        using var provider = CreateProvider(options =>
        {
            options.AdvertisedHandshakePort = 0;
        });

        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);

        handshaker.LocalHandshakeAddress.IsEmpty.ShouldBeTrue();
    }

    [Theory]
    [InlineData("mqtt://peer-1")]
    [InlineData("udp://127.0.0.1:9001")]
    [InlineData("tcp://127.0.0.1:8080")]
    public async Task HandshakeAsync_WithNonHttpScheme_ReturnsNullCleanly(string nonHttpTarget)
    {
        using var provider = CreateProvider(_ => { });
        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);
        var payload = new PeerHandshakePayload
        {
            Node = new PeerNode(new PeerId(Guid.NewGuid()), new AspNetCorePeerEndpoint("127.0.0.1", 8081)),
            HandshakeData = Array.Empty<byte>()
        };

        var result = await handshaker.HandshakeAsync(payload, HandshakeAddress.Parse(nonHttpTarget), CancellationToken.None);

        result.ShouldBeNull();
    }

    [Fact]
    public async Task HandshakeAsync_WithEmptyAddress_ThrowsArgumentException()
    {
        using var provider = CreateProvider(_ => { });
        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);
        var payload = new PeerHandshakePayload
        {
            Node = new PeerNode(new PeerId(Guid.NewGuid()), new AspNetCorePeerEndpoint("127.0.0.1", 8081)),
            HandshakeData = Array.Empty<byte>()
        };

        await Should.ThrowAsync<ArgumentException>(() =>
            handshaker.HandshakeAsync(payload, default, CancellationToken.None));
    }

    [Fact]
    public void AddAspNetCorePeerHandshake_WithStaticPeerDiscovery_ResolvesExpectedServices()
    {
        using var provider = CreateProvider(
            options => options.AdvertisedAddress = "https://node-a.example.com",
            configureStaticTargets: ["https://node-b.example.com", "https://node-c.example.com:8443/custom"]);

        var handshaker = provider.GetRequiredKeyedService<IPeerHandshaker>(TestMeshId);
        var coordinator = provider.GetRequiredKeyedService<IPeerHandshakeCoordinator>(TestMeshId);
        var discovery = provider.GetRequiredKeyedService<IPeerDiscovery>(TestMeshId);

        handshaker.ShouldBeOfType<AspNetCorePeerHandshaker>();
        coordinator.ShouldBeOfType<PeerHandshakeCoordinator>();
        discovery.ShouldBeOfType<StaticPeerDiscovery>();
        coordinator.LocalHandshakeAddress.Value.ShouldBe("https://node-a.example.com/ama-enterprise/p2p-handshake/mesh-1");
    }

    private static ServiceProvider CreateProvider(
        Action<AspNetCoreHandshakeOptions> configureHandshake,
        string[]? configureStaticTargets = null)
    {
        var services = new ServiceCollection();
        services.AddCrdt();
        services.AddLogging();
        services.AddKeyedSingleton<PeerEndpoint>(TestMeshId, new AspNetCorePeerEndpoint("127.0.0.1", 8081));

        var builder = services.AddP2pMesh(TestMeshId, o => o.LocalPeerId = Guid.NewGuid())
            .AddGossipNetwork()
            .AddAspNetCorePeerHandshake(configureHandshake);

        if (configureStaticTargets is not null)
        {
            builder.AddStaticPeerDiscovery(o => o.AddTargets(configureStaticTargets));
        }

        return services.BuildServiceProvider();
    }
}