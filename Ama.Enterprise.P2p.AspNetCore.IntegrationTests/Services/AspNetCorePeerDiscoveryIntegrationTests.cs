namespace Ama.Enterprise.P2p.AspNetCore.IntegrationTests.Services;

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Extensions;
using Ama.Enterprise.P2p.AspNetCore.Extensions;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Ama.Enterprise.Project.Tests.Common.Extensions;
using Ama.Enterprise.Project.Tests.Common.Networking;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Shouldly;
using Xunit;

/// <summary>
/// Integration tests verifying protocol-agnostic <see cref="P2p.Services.Discovery.StaticPeerDiscovery"/>
/// paired with <see cref="P2p.AspNetCore.Services.Discovery.AspNetCorePeerHandshaker"/> across Standalone and Integrated hosting modes.
/// </summary>
public sealed class AspNetCorePeerDiscoveryIntegrationTests : IClassFixture<NetworkResourceManager>
{
    private readonly ITestOutputHelper testOutputHelper;
    private readonly NetworkResourceManager resourceManager;

    public AspNetCorePeerDiscoveryIntegrationTests(ITestOutputHelper testOutputHelper, NetworkResourceManager resourceManager)
    {
        this.testOutputHelper = testOutputHelper ?? throw new ArgumentNullException(nameof(testOutputHelper));
        this.resourceManager = resourceManager ?? throw new ArgumentNullException(nameof(resourceManager));
    }

    [IntegrationFact]
    public async Task StaticPeerDiscovery_WithAspNetCoreHandshaker_StandaloneMode_DiscoversAndRegistersPeer_Successfully()
    {
        // Arrange
        var meshId = $"asp-static-std-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var peerAId = new PeerId(Guid.NewGuid());
        var peerBId = new PeerId(Guid.NewGuid());

        var portA = resourceManager.GetNextPort();
        var portB = resourceManager.GetNextPort();

        using var topologySemaphore = new SemaphoreSlim(0);
        Action onTopologyChanged = () =>
        {
            try { topologySemaphore.Release(); } catch { }
        };

        testOutputHelper.WriteLine("Initializing Nodes for Standalone StaticPeerDiscovery + AspNetCorePeerHandshaker...");
        await using var nodeA = CreateStandaloneNode(meshId, peerAId, portA, [$"http://127.0.0.1:{portB}"], onTopologyChanged);
        await using var nodeB = CreateStandaloneNode(meshId, peerBId, portB, [$"http://127.0.0.1:{portA}"], onTopologyChanged);

        // Act
        await nodeA.StartAsync(cts.Token);
        await nodeB.StartAsync(cts.Token);

        // Assert
        var discovered = false;
        var timeoutTime = DateTime.UtcNow.AddSeconds(30);

        while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
        {
            var peersA = await nodeA.Registry.GetAllPeersAsync(meshId, cts.Token);
            var peersB = await nodeB.Registry.GetAllPeersAsync(meshId, cts.Token);

            var aDiscoveredB = peersA.FirstOrDefault(p => p.Id.Equals(peerBId));
            var bDiscoveredA = peersB.FirstOrDefault(p => p.Id.Equals(peerAId));

            if (aDiscoveredB.Endpoint is not null && bDiscoveredA.Endpoint is not null)
            {
                aDiscoveredB.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>().Port.ShouldBe(portB);
                bDiscoveredA.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>().Port.ShouldBe(portA);

                discovered = true;
                break;
            }

            await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
        }

        discovered.ShouldBeTrue("Nodes failed to discover each other via StaticPeerDiscovery and Standalone AspNetCorePeerHandshaker.");
    }

    [IntegrationFact]
    public async Task StaticPeerDiscovery_WithAspNetCoreHandshaker_StandaloneMode_Https_DiscoversAndRegistersPeer_Successfully()
    {
        var certInfo = GenerateTestCertificate();
        try
        {
            // Arrange
            var meshId = $"asp-static-std-https-{Guid.NewGuid():N}";
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

            var peerAId = new PeerId(Guid.NewGuid());
            var peerBId = new PeerId(Guid.NewGuid());

            var portA = resourceManager.GetNextPort();
            var portB = resourceManager.GetNextPort();

            using var topologySemaphore = new SemaphoreSlim(0);
            Action onTopologyChanged = () =>
            {
                try { topologySemaphore.Release(); } catch { }
            };

            testOutputHelper.WriteLine("Initializing Nodes for Standalone HTTPS StaticPeerDiscovery + AspNetCorePeerHandshaker...");
            await using var nodeA = CreateStandaloneNode(meshId, peerAId, portA, [$"https://127.0.0.1:{portB}"], onTopologyChanged, useHttps: true, certInfo.Path, certInfo.Password);
            await using var nodeB = CreateStandaloneNode(meshId, peerBId, portB, [$"https://127.0.0.1:{portA}"], onTopologyChanged, useHttps: true, certInfo.Path, certInfo.Password);

            // Act
            await nodeA.StartAsync(cts.Token);
            await nodeB.StartAsync(cts.Token);

            // Assert
            var discovered = false;
            var timeoutTime = DateTime.UtcNow.AddSeconds(30);

            while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
            {
                var peersA = await nodeA.Registry.GetAllPeersAsync(meshId, cts.Token);
                var peersB = await nodeB.Registry.GetAllPeersAsync(meshId, cts.Token);

                var aDiscoveredB = peersA.FirstOrDefault(p => p.Id.Equals(peerBId));
                var bDiscoveredA = peersB.FirstOrDefault(p => p.Id.Equals(peerAId));

                if (aDiscoveredB.Endpoint is not null && bDiscoveredA.Endpoint is not null)
                {
                    aDiscoveredB.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>().Port.ShouldBe(portB);
                    bDiscoveredA.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>().Port.ShouldBe(portA);

                    discovered = true;
                    break;
                }

                await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
            }

            discovered.ShouldBeTrue("Nodes failed to discover each other over HTTPS via StaticPeerDiscovery and Standalone AspNetCorePeerHandshaker.");
        }
        finally
        {
            if (File.Exists(certInfo.Path)) File.Delete(certInfo.Path);
        }
    }

    [IntegrationFact]
    public async Task StaticPeerDiscovery_WithAspNetCoreHandshaker_IntegratedMode_DiscoversAndRegistersPeer_Successfully()
    {
        // Arrange
        var meshId = $"asp-static-int-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var peerAId = new PeerId(Guid.NewGuid());
        var peerBId = new PeerId(Guid.NewGuid());

        var portA = resourceManager.GetNextPort();
        var portB = resourceManager.GetNextPort();

        using var topologySemaphore = new SemaphoreSlim(0);
        Action onTopologyChanged = () =>
        {
            try { topologySemaphore.Release(); } catch { }
        };

        testOutputHelper.WriteLine("Initializing Integrated WebApplications using MapP2pMeshHandshakes...");
        await using var appA = CreateIntegratedNode(meshId, peerAId, portA, [$"http://127.0.0.1:{portB}/test-handshake"], "/test-handshake", onTopologyChanged);
        await using var appB = CreateIntegratedNode(meshId, peerBId, portB, [$"http://127.0.0.1:{portA}/test-handshake"], "/test-handshake", onTopologyChanged);

        // Act
        await appA.StartAsync(cts.Token);
        await appB.StartAsync(cts.Token);

        // Assert
        var discovered = false;
        var timeoutTime = DateTime.UtcNow.AddSeconds(30);

        var registryA = appA.Services.GetRequiredService<IPeerRegistry>();
        var registryB = appB.Services.GetRequiredService<IPeerRegistry>();

        while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
        {
            var peersA = await registryA.GetAllPeersAsync(meshId, cts.Token);
            var peersB = await registryB.GetAllPeersAsync(meshId, cts.Token);

            var aDiscoveredB = peersA.FirstOrDefault(p => p.Id.Equals(peerBId));
            var bDiscoveredA = peersB.FirstOrDefault(p => p.Id.Equals(peerAId));

            if (aDiscoveredB.Endpoint is not null && bDiscoveredA.Endpoint is not null)
            {
                aDiscoveredB.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>().Port.ShouldBe(portB);
                bDiscoveredA.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>().Port.ShouldBe(portA);

                discovered = true;
                break;
            }

            await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
        }

        discovered.ShouldBeTrue("Nodes failed to discover each other in Integrated mode using MapP2pMeshHandshakes.");

        await appA.StopAsync(cts.Token);
        await appB.StopAsync(cts.Token);
    }

    [IntegrationFact]
    public async Task StaticPeerDiscovery_WithAspNetCoreHandshaker_IntegratedMode_MultipleTargets_DiscoversAllPeersAndIgnoresSelfAndUnreachable_Successfully()
    {
        // Arrange
        var meshId = $"asp-static-multi-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var peerAId = new PeerId(Guid.NewGuid());
        var peerBId = new PeerId(Guid.NewGuid());
        var peerCId = new PeerId(Guid.NewGuid());

        var portA = resourceManager.GetNextPort();
        var portB = resourceManager.GetNextPort();
        var portC = resourceManager.GetNextPort();
        var deadPort = resourceManager.GetNextPort();

        var sharedTargets = new[]
        {
            $"http://127.0.0.1:{portA}/test-handshake",
            $"http://127.0.0.1:{portB}/test-handshake",
            $"http://127.0.0.1:{portC}/test-handshake",
            $"http://127.0.0.1:{deadPort}/test-handshake"
        };

        using var topologySemaphore = new SemaphoreSlim(0);
        Action onTopologyChanged = () =>
        {
            try { topologySemaphore.Release(); } catch { }
        };

        testOutputHelper.WriteLine("Initializing 3 Integrated ASP.NET Core nodes sharing a StaticPeerDiscovery target URL list...");
        await using var appA = CreateIntegratedNode(meshId, peerAId, portA, sharedTargets, "/test-handshake", onTopologyChanged);
        await using var appB = CreateIntegratedNode(meshId, peerBId, portB, sharedTargets, "/test-handshake", onTopologyChanged);
        await using var appC = CreateIntegratedNode(meshId, peerCId, portC, sharedTargets, "/test-handshake", onTopologyChanged);

        // Act
        await appA.StartAsync(cts.Token);
        await appB.StartAsync(cts.Token);
        await appC.StartAsync(cts.Token);

        // Assert
        var registryA = appA.Services.GetRequiredService<IPeerRegistry>();
        var registryB = appB.Services.GetRequiredService<IPeerRegistry>();
        var registryC = appC.Services.GetRequiredService<IPeerRegistry>();

        var allConverged = false;
        var timeoutTime = DateTime.UtcNow.AddSeconds(30);

        while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
        {
            var peersA = (await registryA.GetAllPeersAsync(meshId, cts.Token)).ToList();
            var peersB = (await registryB.GetAllPeersAsync(meshId, cts.Token)).ToList();
            var peersC = (await registryC.GetAllPeersAsync(meshId, cts.Token)).ToList();

            var aComplete = peersA.Any(p => p.Id.Equals(peerBId)) && peersA.Any(p => p.Id.Equals(peerCId)) && !peersA.Any(p => p.Id.Equals(peerAId));
            var bComplete = peersB.Any(p => p.Id.Equals(peerAId)) && peersB.Any(p => p.Id.Equals(peerCId)) && !peersB.Any(p => p.Id.Equals(peerBId));
            var cComplete = peersC.Any(p => p.Id.Equals(peerAId)) && peersC.Any(p => p.Id.Equals(peerBId)) && !peersC.Any(p => p.Id.Equals(peerCId));

            if (aComplete && bComplete && cComplete)
            {
                allConverged = true;
                break;
            }

            await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
        }

        allConverged.ShouldBeTrue("All 3 nodes should converge via StaticPeerDiscovery + AspNetCorePeerHandshaker while ignoring themselves and unreachable targets.");

        await appA.StopAsync(cts.Token);
        await appB.StopAsync(cts.Token);
        await appC.StopAsync(cts.Token);
    }

    [IntegrationFact]
    public async Task StaticPeerDiscovery_WithAspNetCoreHandshaker_IntegratedMode_OneWayTarget_RegistersCallerBidirectionally_Successfully()
    {
        // Arrange
        var meshId = $"asp-static-bidir-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var peerAId = new PeerId(Guid.NewGuid());
        var peerBId = new PeerId(Guid.NewGuid());

        var portA = resourceManager.GetNextPort();
        var portB = resourceManager.GetNextPort();

        using var topologySemaphore = new SemaphoreSlim(0);
        Action onTopologyChanged = () =>
        {
            try { topologySemaphore.Release(); } catch { }
        };

        // Only node A polls node B; node B only exposes its handshake endpoint.
        await using var appA = CreateIntegratedNode(meshId, peerAId, portA, [$"http://127.0.0.1:{portB}/test-handshake"], "/test-handshake", onTopologyChanged);
        await using var appB = CreateIntegratedNode(meshId, peerBId, portB, Array.Empty<string>(), "/test-handshake", onTopologyChanged);

        // Act
        await appA.StartAsync(cts.Token);
        await appB.StartAsync(cts.Token);

        // Assert
        var registryA = appA.Services.GetRequiredService<IPeerRegistry>();
        var registryB = appB.Services.GetRequiredService<IPeerRegistry>();

        var discoveredBidirectionally = false;
        var timeoutTime = DateTime.UtcNow.AddSeconds(30);

        while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
        {
            var peersA = await registryA.GetAllPeersAsync(meshId, cts.Token);
            var peersB = await registryB.GetAllPeersAsync(meshId, cts.Token);

            if (peersA.Any(p => p.Id.Equals(peerBId)) && peersB.Any(p => p.Id.Equals(peerAId)))
            {
                discoveredBidirectionally = true;
                break;
            }

            await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
        }

        discoveredBidirectionally.ShouldBeTrue("One-way StaticPeerDiscovery polling should register peers bidirectionally via AspNetCorePeerHandshaker.");

        await appA.StopAsync(cts.Token);
        await appB.StopAsync(cts.Token);
    }

    [IntegrationFact]
    public async Task StaticPeerDiscovery_WithAspNetCoreHandshaker_IntegratedMode_CustomReverseProxyPathPrefix_DiscoversPeer_Successfully()
    {
        // Arrange
        var meshId = $"asp-static-proxy-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var peerAId = new PeerId(Guid.NewGuid());
        var peerBId = new PeerId(Guid.NewGuid());

        var portA = resourceManager.GetNextPort();
        var portB = resourceManager.GetNextPort();

        using var topologySemaphore = new SemaphoreSlim(0);
        Action onTopologyChanged = () =>
        {
            try { topologySemaphore.Release(); } catch { }
        };

        // Node A uses the default handshake path prefix locally, but targets Node B hosted behind a custom reverse-proxy prefix.
        await using var appA = CreateIntegratedNode(meshId, peerAId, portA, [$"http://127.0.0.1:{portB}/gateway/v1/p2p-hs"], "/default-local-hs", onTopologyChanged);
        await using var appB = CreateIntegratedNode(meshId, peerBId, portB, Array.Empty<string>(), "/gateway/v1/p2p-hs", onTopologyChanged);

        // Act
        await appA.StartAsync(cts.Token);
        await appB.StartAsync(cts.Token);

        // Assert
        var registryA = appA.Services.GetRequiredService<IPeerRegistry>();
        var registryB = appB.Services.GetRequiredService<IPeerRegistry>();

        var discovered = false;
        var timeoutTime = DateTime.UtcNow.AddSeconds(30);

        while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
        {
            var peersA = await registryA.GetAllPeersAsync(meshId, cts.Token);
            var peersB = await registryB.GetAllPeersAsync(meshId, cts.Token);

            if (peersA.Any(p => p.Id.Equals(peerBId)) && peersB.Any(p => p.Id.Equals(peerAId)))
            {
                discovered = true;
                break;
            }

            await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
        }

        discovered.ShouldBeTrue("Explicit path prefix on target HandshakeAddress URL should override caller's default PathPrefix.");

        await appA.StopAsync(cts.Token);
        await appB.StopAsync(cts.Token);
    }

    private AspNetCoreTestNode CreateStandaloneNode(
        string meshId,
        PeerId peerId,
        int handshakePort,
        IEnumerable<string> targetAddresses,
        Action onTopologyChanged,
        bool useHttps = false,
        string? certPath = null,
        string? certPass = null)
    {
        var services = new ServiceCollection();

        services.AddCrdt();

        services.AddLogging(builder =>
        {
            builder.AddXunit(testOutputHelper);
            builder.SetMinimumLevel(LogLevel.Trace);
        });

        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton<IPeerTopologyObserver>(new TestTopologyObserver(onTopologyChanged));

        services.AddKeyedSingleton<PeerEndpoint>(meshId, new AspNetCorePeerEndpoint("127.0.0.1", handshakePort));

        services.Configure<FailureDetectorOptions>(meshId, options =>
        {
            options.HeartbeatInterval = TimeSpan.FromSeconds(120);
        });

        var scheme = useHttps ? "https" : "http";

        services.AddP2pMesh(meshId, options =>
        {
            options.LocalPeerId = peerId.Value;
        })
        .AddGossipNetwork()
        .AddAspNetCorePeerHandshake(options =>
        {
            options.HostingMode = AspNetCoreHostingMode.Standalone;
            options.StandaloneListenHost = "+";
            options.StandaloneListenPort = handshakePort;
            options.AdvertisedAddress = $"{scheme}://127.0.0.1:{handshakePort}";
            options.HandshakeTimeout = TimeSpan.FromSeconds(10);
            options.UseHttps = useHttps;
            options.UseHttpsStandalone = useHttps;
            options.IgnoreOutboundSslErrors = useHttps;
            options.CertificateFilePath = certPath;
            options.CertificatePassword = certPass;
        })
        .AddStaticPeerDiscovery(options =>
        {
            options.AddTargets(targetAddresses);
            options.DiscoveryInterval = TimeSpan.FromSeconds(2);
            options.DiscoveryTimeout = TimeSpan.FromSeconds(5);
        });

        var provider = services.BuildServiceProvider();

        return new AspNetCoreTestNode(
            provider,
            peerId,
            provider.GetRequiredService<IPeerRegistry>()
        );
    }

    private WebApplication CreateIntegratedNode(
        string meshId,
        PeerId peerId,
        int listenPort,
        IEnumerable<string> targetAddresses,
        string pathPrefix,
        Action onTopologyChanged)
    {
        var builder = WebApplication.CreateBuilder();

        builder.Logging.AddXunit(testOutputHelper);
        builder.Logging.SetMinimumLevel(LogLevel.Trace);

        builder.Services.AddCrdt();
        builder.Services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        builder.Services.AddSingleton<IPeerTopologyObserver>(new TestTopologyObserver(onTopologyChanged));

        builder.Services.AddKeyedSingleton<PeerEndpoint>(meshId, new AspNetCorePeerEndpoint("127.0.0.1", listenPort));

        builder.Services.Configure<FailureDetectorOptions>(meshId, options =>
        {
            options.HeartbeatInterval = TimeSpan.FromSeconds(120);
        });

        var normalizedPrefix = pathPrefix.TrimEnd('/');

        var meshBuilder = builder.Services.AddP2pMesh(meshId, options =>
        {
            options.LocalPeerId = peerId.Value;
        })
        .AddGossipNetwork()
        .AddAspNetCorePeerHandshake(options =>
        {
            options.HostingMode = AspNetCoreHostingMode.Integrated;
            options.AdvertisedAddress = $"http://127.0.0.1:{listenPort}{normalizedPrefix}";
            options.AdvertisedHandshakePort = listenPort;
            options.HandshakeTimeout = TimeSpan.FromSeconds(10);
            options.PathPrefix = normalizedPrefix;
        });

        if (targetAddresses.Any())
        {
            meshBuilder.AddStaticPeerDiscovery(options =>
            {
                options.AddTargets(targetAddresses);
                options.DiscoveryInterval = TimeSpan.FromSeconds(2);
                options.DiscoveryTimeout = TimeSpan.FromSeconds(5);
            });
        }

        builder.WebHost.ConfigureKestrel(options =>
        {
            options.Listen(IPAddress.Parse("127.0.0.1"), listenPort);
        });

        var app = builder.Build();
        app.MapP2pMeshHandshakes(normalizedPrefix);

        return app;
    }

    private static TestCertificateDto GenerateTestCertificate()
    {
        var password = Guid.NewGuid().ToString("N");
        using var rsa = RSA.Create(2048);
        var req = new CertificateRequest(
            "CN=127.0.0.1",
            rsa,
            HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);

        using var cert = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        var pfxBytes = cert.Export(X509ContentType.Pfx, password);
        var path = Path.GetTempFileName() + ".pfx";
        File.WriteAllBytes(path, pfxBytes);
        return new TestCertificateDto(path, password);
    }

    private readonly record struct TestCertificateDto(string Path, string Password);

    private sealed record AspNetCoreTestNode(
        ServiceProvider Provider,
        PeerId Id,
        IPeerRegistry Registry) : IAsyncDisposable
    {
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            var hostedServices = Provider.GetServices<IHostedService>();
            foreach (var hostedService in hostedServices)
            {
                await hostedService.StartAsync(cancellationToken);
            }
        }

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            var hostedServices = Provider.GetServices<IHostedService>();
            foreach (var hostedService in hostedServices.Reverse())
            {
                await hostedService.StopAsync(cancellationToken);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None);
            await Provider.DisposeAsync();
        }
    }

    private sealed class TestTopologyObserver : IPeerTopologyObserver
    {
        private readonly Action onTopologyChanged;

        public TestTopologyObserver(Action onTopologyChanged)
        {
            this.onTopologyChanged = onTopologyChanged ?? throw new ArgumentNullException(nameof(onTopologyChanged));
        }

        public Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
        {
            try { onTopologyChanged(); } catch { }
            return Task.CompletedTask;
        }

        public Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
        {
            try { onTopologyChanged(); } catch { }
            return Task.CompletedTask;
        }

        public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
        {
            try { onTopologyChanged(); } catch { }
            return Task.CompletedTask;
        }
    }
}