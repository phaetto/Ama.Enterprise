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
    public async Task AspNetCorePeerDiscovery_StandaloneMode_DiscoversAndRegistersPeer_Successfully()
    {
        // Arrange
        var meshId = $"asp-disc-std-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var peerAId = new PeerId(Guid.NewGuid());
        var peerBId = new PeerId(Guid.NewGuid());

        var portAHandshake = resourceManager.GetNextPort();
        var portBHandshake = resourceManager.GetNextPort();
        var portADiscovery = resourceManager.GetNextPort();
        var portBDiscovery = resourceManager.GetNextPort();

        using var topologySemaphore = new SemaphoreSlim(0);
        Action onTopologyChanged = () => 
        {
            try { topologySemaphore.Release(); } catch { }
        };

        testOutputHelper.WriteLine("Initializing Nodes for Standalone ASP.NET Core Discovery...");
        await using var nodeA = CreateStandaloneNode(meshId, peerAId, portAHandshake, portADiscovery, "127.0.0.1", portBDiscovery, false, onTopologyChanged);
        await using var nodeB = CreateStandaloneNode(meshId, peerBId, portBHandshake, portBDiscovery, "127.0.0.1", portADiscovery, false, onTopologyChanged);

        // Act
        testOutputHelper.WriteLine("Starting P2P infrastructure spanning Standalone ASP.NET Core bounds...");
        await nodeA.StartAsync(cts.Token);
        await nodeB.StartAsync(cts.Token);

        // Assert
        testOutputHelper.WriteLine("Waiting for isolated HTTP polling and subsequent Phase 2 handshakes to complete natively...");
        
        bool discovered = false;
        var timeoutTime = DateTime.UtcNow.AddSeconds(30);

        while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
        {
            var peersA = await nodeA.Registry.GetAllPeersAsync(meshId, cts.Token);
            var peersB = await nodeB.Registry.GetAllPeersAsync(meshId, cts.Token);

            var aDiscoveredB = peersA.FirstOrDefault(p => p.Id.Equals(peerBId));
            var bDiscoveredA = peersB.FirstOrDefault(p => p.Id.Equals(peerAId));

            if (aDiscoveredB.Endpoint is not null && bDiscoveredA.Endpoint is not null)
            {
                aDiscoveredB.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>();
                bDiscoveredA.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>();

                var bEndpoint = (AspNetCorePeerEndpoint)aDiscoveredB.Endpoint;
                bEndpoint.Port.ShouldBe(portBHandshake);

                discovered = true;
                break;
            }

            await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
        }

        discovered.ShouldBeTrue("Nodes failed to discover each other via Standalone ASP.NET Core polling and HTTP handshakes cleanly efficiently mapping topologies explicitly.");
    }

    [IntegrationFact]
    public async Task AspNetCorePeerDiscovery_StandaloneMode_Https_DiscoversAndRegistersPeer_Successfully()
    {
        var (certPath, certPass) = GenerateTestCertificate();
        try
        {
            // Arrange
            var meshId = $"asp-disc-std-https-{Guid.NewGuid():N}";
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

            var peerAId = new PeerId(Guid.NewGuid());
            var peerBId = new PeerId(Guid.NewGuid());

            var portAHandshake = resourceManager.GetNextPort();
            var portBHandshake = resourceManager.GetNextPort();
            var portADiscovery = resourceManager.GetNextPort();
            var portBDiscovery = resourceManager.GetNextPort();

            using var topologySemaphore = new SemaphoreSlim(0);
            Action onTopologyChanged = () => 
            {
                try { topologySemaphore.Release(); } catch { }
            };

            testOutputHelper.WriteLine("Initializing Nodes for Standalone ASP.NET Core HTTPS Discovery...");
            await using var nodeA = CreateStandaloneNode(meshId, peerAId, portAHandshake, portADiscovery, "127.0.0.1", portBDiscovery, true, onTopologyChanged, true, certPath, certPass);
            await using var nodeB = CreateStandaloneNode(meshId, peerBId, portBHandshake, portBDiscovery, "127.0.0.1", portADiscovery, true, onTopologyChanged, true, certPath, certPass);

            // Act
            testOutputHelper.WriteLine("Starting P2P infrastructure spanning Standalone ASP.NET Core HTTPS bounds...");
            await nodeA.StartAsync(cts.Token);
            await nodeB.StartAsync(cts.Token);

            // Assert
            testOutputHelper.WriteLine("Waiting for isolated HTTPS polling and subsequent Phase 2 handshakes to complete natively...");
            
            bool discovered = false;
            var timeoutTime = DateTime.UtcNow.AddSeconds(30);

            while (DateTime.UtcNow < timeoutTime && !cts.Token.IsCancellationRequested)
            {
                var peersA = await nodeA.Registry.GetAllPeersAsync(meshId, cts.Token);
                var peersB = await nodeB.Registry.GetAllPeersAsync(meshId, cts.Token);

                var aDiscoveredB = peersA.FirstOrDefault(p => p.Id.Equals(peerBId));
                var bDiscoveredA = peersB.FirstOrDefault(p => p.Id.Equals(peerAId));

                if (aDiscoveredB.Endpoint is not null && bDiscoveredA.Endpoint is not null)
                {
                    aDiscoveredB.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>();
                    bDiscoveredA.Endpoint.ShouldBeOfType<AspNetCorePeerEndpoint>();

                    var bEndpoint = (AspNetCorePeerEndpoint)aDiscoveredB.Endpoint;
                    bEndpoint.Port.ShouldBe(portBHandshake);

                    discovered = true;
                    break;
                }

                await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
            }

            discovered.ShouldBeTrue("Nodes failed to discover each other via Standalone ASP.NET Core HTTPS polling explicitly mapping topologies securely.");
        }
        finally
        {
            if (File.Exists(certPath)) File.Delete(certPath);
        }
    }

    [IntegrationFact]
    public async Task AspNetCorePeerDiscovery_IntegratedMode_DiscoversAndRegistersPeer_Successfully()
    {
        // Arrange
        var meshId = $"asp-disc-int-{Guid.NewGuid():N}";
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

        testOutputHelper.WriteLine("Initializing WebApplications for Integrated ASP.NET Core Discovery...");
        await using var appA = CreateIntegratedTestNode(meshId, peerAId, portA, "127.0.0.1", portB, false, onTopologyChanged);
        await using var appB = CreateIntegratedTestNode(meshId, peerBId, portB, "127.0.0.1", portA, false, onTopologyChanged);

        // Act
        testOutputHelper.WriteLine("Starting Integrated ASP.NET Core applications spanning single-port bindings...");
        await appA.StartAsync(cts.Token);
        await appB.StartAsync(cts.Token);

        // Assert
        testOutputHelper.WriteLine("Waiting for HTTP polling routes to hit mapping constraints natively...");
        
        bool discovered = false;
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
                var bEndpoint = (AspNetCorePeerEndpoint)aDiscoveredB.Endpoint;
                bEndpoint.Port.ShouldBe(portB);

                discovered = true;
                break;
            }

            await topologySemaphore.WaitAsync(TimeSpan.FromMilliseconds(500), cts.Token);
        }

        discovered.ShouldBeTrue("Nodes failed to discover each other natively evaluating Kestrel shared routing pipelines efficiently reliably.");
        
        await appA.StopAsync(cts.Token);
        await appB.StopAsync(cts.Token);
    }

    [IntegrationFact]
    public async Task AspNetCorePeerDiscovery_IntegratedMode_MultipleTargets_DiscoversAllPeersAndIgnoresSelfAndUnreachable_Successfully()
    {
        // Arrange
        var meshId = $"asp-disc-multi-{Guid.NewGuid():N}";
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
            $"http://127.0.0.1:{portA}/test-discovery",
            $"http://127.0.0.1:{portB}/test-discovery",
            $"http://127.0.0.1:{portC}/test-discovery",
            $"http://127.0.0.1:{deadPort}/test-discovery"
        };

        using var topologySemaphore = new SemaphoreSlim(0);
        Action onTopologyChanged = () =>
        {
            try { topologySemaphore.Release(); } catch { }
        };

        testOutputHelper.WriteLine("Initializing 3 Integrated ASP.NET Core nodes sharing a multi-target URL list...");
        await using var appA = CreateIntegratedMultiTargetTestNode(meshId, peerAId, portA, sharedTargets, onTopologyChanged);
        await using var appB = CreateIntegratedMultiTargetTestNode(meshId, peerBId, portB, sharedTargets, onTopologyChanged);
        await using var appC = CreateIntegratedMultiTargetTestNode(meshId, peerCId, portC, sharedTargets, onTopologyChanged);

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

        allConverged.ShouldBeTrue("All 3 nodes should discover each other via multi-target URLs while ignoring themselves and unreachable targets.");

        await appA.StopAsync(cts.Token);
        await appB.StopAsync(cts.Token);
        await appC.StopAsync(cts.Token);
    }

    [IntegrationFact]
    public async Task AspNetCorePeerDiscovery_IntegratedMode_OneWayTarget_RegistersCallerBidirectionally_Successfully()
    {
        // Arrange
        var meshId = $"asp-disc-bidir-{Guid.NewGuid():N}";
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

        // Only node A targets node B; node B has no outbound targets configured.
        await using var appA = CreateIntegratedMultiTargetTestNode(meshId, peerAId, portA, [$"http://127.0.0.1:{portB}"], onTopologyChanged);
        await using var appB = CreateIntegratedMultiTargetTestNode(meshId, peerBId, portB, Array.Empty<string>(), onTopologyChanged);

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

        discoveredBidirectionally.ShouldBeTrue("One-way discovery polling should register peers bidirectionally in both registries.");

        await appA.StopAsync(cts.Token);
        await appB.StopAsync(cts.Token);
    }

    private AspNetCoreTestNode CreateStandaloneNode(string meshId, PeerId peerId, int handshakePort, int discoveryPort, string targetHost, int targetPort, bool targetUseHttps, Action onTopologyChanged, bool useHttps = false, string? certPath = null, string? certPass = null)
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
            options.AdvertisedHandshakePort = handshakePort;
            options.HandshakeTimeout = TimeSpan.FromSeconds(10);
            options.UseHttps = useHttps;
            options.UseHttpsStandalone = useHttps;
            options.IgnoreOutboundSslErrors = useHttps;
            options.CertificateFilePath = certPath;
            options.CertificatePassword = certPass;
        })
        .AddAspNetCorePeerDiscovery(options =>
        {
            options.HostingMode = AspNetCoreHostingMode.Standalone;
            options.StandaloneListenHost = "+";
            options.StandaloneListenPort = discoveryPort;
            options.TargetHost = targetHost;
            options.TargetPort = targetPort;
            options.TargetUseHttps = targetUseHttps;
            options.DiscoveryInterval = TimeSpan.FromSeconds(2);
            options.DiscoveryTimeout = TimeSpan.FromSeconds(5);
            options.UseHttpsStandalone = useHttps;
            options.IgnoreOutboundSslErrors = useHttps;
            options.CertificateFilePath = certPath;
            options.CertificatePassword = certPass;
        });

        var provider = services.BuildServiceProvider();

        return new AspNetCoreTestNode(
            provider,
            peerId,
            provider.GetRequiredService<IPeerRegistry>()
        );
    }

    private WebApplication CreateIntegratedTestNode(string meshId, PeerId peerId, int listenPort, string targetHost, int targetPort, bool targetUseHttps, Action onTopologyChanged)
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

        builder.Services.AddP2pMesh(meshId, options =>
        {
            options.LocalPeerId = peerId.Value;
        })
        .AddGossipNetwork()
        .AddAspNetCorePeerHandshake(options =>
        {
            options.HostingMode = AspNetCoreHostingMode.Integrated;
            options.AdvertisedHandshakePort = listenPort;
            options.HandshakeTimeout = TimeSpan.FromSeconds(10);
            options.PathPrefix = "/test-handshake/";
        })
        .AddAspNetCorePeerDiscovery(options =>
        {
            options.HostingMode = AspNetCoreHostingMode.Integrated;
            options.TargetHost = targetHost;
            options.TargetPort = targetPort;
            options.TargetUseHttps = targetUseHttps;
            options.DiscoveryInterval = TimeSpan.FromSeconds(2);
            options.DiscoveryTimeout = TimeSpan.FromSeconds(5);
            options.PathPrefix = "/test-discovery/";
        });

        builder.WebHost.ConfigureKestrel(options =>
        {
            options.Listen(IPAddress.Parse("127.0.0.1"), listenPort);
        });

        var app = builder.Build();
        app.MapP2pMeshHandshakes("/test-handshake");
        app.MapP2pMeshDiscovery("/test-discovery");

        return app;
    }

    private WebApplication CreateIntegratedMultiTargetTestNode(string meshId, PeerId peerId, int listenPort, IEnumerable<string> targetUrls, Action onTopologyChanged)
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

        builder.Services.AddP2pMesh(meshId, options =>
        {
            options.LocalPeerId = peerId.Value;
        })
        .AddGossipNetwork()
        .AddAspNetCorePeerDiscovery(options =>
        {
            options.HostingMode = AspNetCoreHostingMode.Integrated;
            options.AddTargets(targetUrls);
            options.DiscoveryInterval = TimeSpan.FromSeconds(2);
            options.DiscoveryTimeout = TimeSpan.FromSeconds(5);
            options.PathPrefix = "/test-discovery/";
        });

        builder.WebHost.ConfigureKestrel(options =>
        {
            options.Listen(IPAddress.Parse("127.0.0.1"), listenPort);
        });

        var app = builder.Build();
        app.MapP2pMeshDiscovery("/test-discovery");

        return app;
    }

    private static (string Path, string Password) GenerateTestCertificate()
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
        return (path, password);
    }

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