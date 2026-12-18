namespace Ama.Enterprise.CRDT.Distributed.ShowCase;

using Ama.CRDT.Extensions;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.ShowCase.Models;
using Ama.Enterprise.CRDT.Distributed.ShowCase.Services;
using Ama.Enterprise.CRDT.MessagePack.Extensions;
using Ama.Enterprise.Licensing.Extensions;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net.NetworkInformation;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

/// <summary>
/// Entry point for demonstrating Multiple Distributed CRDTs orchestrated via a global registry.
/// </summary>
public static class Program
{
    private static readonly object ConsoleLock = new();
    private static readonly Channel<string> ConsoleLogChannel = Channel.CreateUnbounded<string>(new UnboundedChannelOptions
    {
        SingleReader = true,
        SingleWriter = false,
        AllowSynchronousContinuations = false
    });
    private static readonly string TableSeparatorLine = new('-', 154);
    private static readonly List<DocumentMemoryStatsDto> ReusableMemoryStatsList = new(32);
    private static readonly Dictionary<string, long> ReusableShardDvvBytesCache = new(StringComparer.Ordinal);
    private static readonly Comparison<DocumentMemoryStatsDto> MemoryStatsComparison = CompareMemoryStats;

    private static int currentPort;
    private static int currentAdminPort;
    private static volatile bool needsRedraw;
    private static int isBulkGenerating;

    // DTO for representing the state output instead of using tuples
    private readonly record struct DocumentStateDto<T>(string Id, IReadOnlyDictionary<string, T> Items);

    private readonly record struct DocumentMemoryStatsDto(
        string Id,
        string ShardId,
        string DocumentType,
        long DataSizeBytes,
        long MetadataSizeBytes,
        long StateSizeBytes,
        long WholeObjectSizeBytes,
        long GlobalStateSizeBytes);

    private readonly record struct PeerHealthDisplayDto(
        string MeshId,
        string PeerId,
        string ReplicaId,
        PeerStatus Status,
        string Endpoint,
        int TrackedShards);

    private readonly record struct ShardTopologyDisplayDto(
        string ShardId,
        int DocumentCount,
        bool IsLocal,
        IReadOnlyList<string> TargetReplicas);

    public static async Task Main(string[] args)
    {
        if (args.Length == 0 || !int.TryParse(args[0], out currentPort))
        {
            currentPort = GetNextAvailablePortBlock(8100, 4);
        }

        string? seedDbFilePath = null;
        if (args.Length >= 2 && !string.IsNullOrWhiteSpace(args[1]))
        {
            seedDbFilePath = args[1];
            Environment.SetEnvironmentVariable("AMA_CRDT_SEED_DB", seedDbFilePath);
        }

        currentAdminPort = GetNextAvailablePort(currentPort + 1);
        var currentHandshakePort = GetNextAvailablePort(currentAdminPort + 1);
        var currentAdminHandshakePort = GetNextAvailablePort(currentHandshakePort + 1);
        var replicaId = $"node-{currentPort}";
        var currentDbFilePath = Path.GetFullPath($"showcase_crdt_{replicaId}.db");
        if (string.IsNullOrWhiteSpace(seedDbFilePath))
        {
            seedDbFilePath = currentDbFilePath;
        }

        var services = new ServiceCollection();

        services.AddLogging(builder =>
        {
            builder.SetMinimumLevel(LogLevel.Information);
            builder.AddFilter("Microsoft", LogLevel.Warning);
            builder.AddFilter("System", LogLevel.Warning);
            builder.ClearProviders();
            builder.AddProvider(new LockedConsoleLoggerProvider());
        });

        // Register licensing
        services.ConfigureAmaCommunityLicense();

        // Map central UI generic redraw observer tracking natively distributed states explicitly
        services.AddSingleton<ConsoleRedrawObserver>();
        services.AddSingleton<IDocumentStateObserver<TaskListState>>(sp => sp.GetRequiredService<ConsoleRedrawObserver>());
        services.AddSingleton<IDocumentStateObserver<FleetState>>(sp => sp.GetRequiredService<ConsoleRedrawObserver>());
        services.AddSingleton<ICrdtOrchestratorObserver>(sp => sp.GetRequiredService<ConsoleRedrawObserver>());

        // Add core CRDT distributed services and resolve the orchestrator
        services.AddDistributedCrdtCore(options =>
        {
            options.ActiveSyncEnabled = true;
            options.PeerEvictionTtlSeconds = 0;
            options.AntiEntropyInitialDelaySeconds = 0;
            options.CheckpointIntervalSeconds = 3;
            options.AntiEntropyIntervalSeconds = 5;
            options.MaintenanceIntervalSeconds = 5 * 60;
            options.CompactionTtlSeconds = 5 * 60;
            options.CompactionIntervalSeconds = 60;
            options.DefaultDocumentResidencyMode = CrdtDocumentResidencyMode.PackedMetadata;
            options.ShardReplicationFactor = 2;
            options.EnableSharding = true;
            //options.JournalMode = CrdtJournalMode.DiskWal;
            options.WalChannelCapacity = 100000;
            options.WalMaxBatchSize = 10000;
            options.WalDirectoryPath = AppContext.BaseDirectory;
            options.MaintenanceSoftGcMode = CrdtMaintenanceGcMode.SoftBackgroundGen2;
            options.MaintenanceHardGcFragmentationPercent = 10;
            options.PackedDocumentLruCacheSize = 32;
        });

        // Register the showcase JSON AOT and CRDT AOT contexts directly into the generic CRDT pipeline
        services.AddCrdt()
                .AddCrdtJsonTypeInfoResolver(ShowCaseJsonContext.Default)
                .AddCrdtAotContext(new ShowCaseCrdtAotContext())
                .AddCrdtSerializableType<TaskItem>("task-item")
                .AddCrdtSerializableType<DeviceStatus>("device-status")
                .AddCrdtSystemTextJson(useBrotliCompression: true)
                .AddCrdtShardIdProvider<ShowCaseShardIdProvider>();

        services.AddCrdtMessagePack(
            MessagePack.Resolvers.Ama_Enterprise_CRDT_MessagePack_MessagePackResolver.Instance,
            MessagePack.Resolvers.Ama_Enterprise_CRDT_Distributed_ShowCase_MessagePackResolver.Instance
        );

        // Register document types into the orchestrator and expose generic interfaces via explicit transparent forwarders
        services.AddDistributedDocumentType<TaskListState>("task-list");
        services.AddDistributedCrdtService<ITaskManager, TaskManager>();

        services.AddDistributedDocumentType<FleetState>("fleet-list");
        services.AddDistributedCrdtService<IFleetManager, FleetManager>();
        services.AddDistributedCrdtQuery<FleetState, FleetBatterySearchQuery, FleetBatterySearchResultDto, FleetManager>("fleet-low-battery-search");
        services.AddDistributedCrdtMapReduce<FleetState, FleetBatteryStatsInput, FleetBatteryStatsAccumulatorDto, FleetBatteryHealthReportDto, FleetBatteryAnalyticsMapReduce>("fleet-battery-stats");
        services.AddDistributedCrdtQuery<FleetState, PurgeOfflineDevicesCommand, PurgeOfflineDevicesSummaryDto, PurgeOfflineDevicesMapReduce>("fleet-purge-offline");

        // Register Showcase file-based CRDT storage overriding memory fallbacks for all documents
        //services.AddDistributedCrdtStorage<ShowCaseCrdtStorage>();

        // Register the background multi-document orchestration and route inbound intents from the network
        services.AddDistributedCrdtReplica(replicaId, "internal");

        // Network Layer bindings
        services
            .AddP2pMesh("internal", options =>
            {
                options.MinActivePeers = 10;
            })
            .AddGossipNetwork(options =>
            {
                options.GossipInterval = TimeSpan.FromMilliseconds(500);
            })
            .AddTcpTransport(options =>
            {
                options.ListenPort = currentPort;
                options.ListenHost = "127.0.0.1";
                options.MaxMessageSize = int.MaxValue;
                //options.SendTimeout = TimeSpan.FromSeconds(60);
            })
            .AddUdpPeerDiscovery(options =>
            {
                options.MulticastAddress = "239.255.0.2";
                options.MulticastPort = 8036;
                options.DiscoveryInterval = TimeSpan.FromSeconds(1);
                options.DiscoveryTimeout = TimeSpan.FromSeconds(1);
            })
            .AddUdpPeerHandshake(options =>
            {
                options.ListenPort = currentHandshakePort;
            })
            .ConfigureFailureDetector(options =>
            {
                options.HeartbeatInterval = TimeSpan.FromSeconds(30);
                options.ConsecutiveSendFailuresForSuspect = 1;
                options.ConsecutiveSendFailuresForDead = 1;
            });

          // TODO: HAS MEM LEAK
//        services
//            .AddP2pTelemetryForwarder(options =>
//            {
//                options.TargetMeshId = "admin";
//                options.FlushInterval = TimeSpan.FromSeconds(1);
//                options.IncludedMeterNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
//                {
//                    string.Empty // Get ALL
//                };
//            })
//#pragma warning disable DCRDT0003 // "admin" mesh is dedicated to P2P telemetry forwarding and does not host CRDT replicas
//            .AddP2pMesh("admin")
//#pragma warning restore DCRDT0003
//            .AddTcpTransport(options =>
//            {
//                options.ListenPort = currentAdminPort;
//                options.ListenHost = "127.0.0.1";
//            })
//            .AddUdpPeerDiscovery(options =>
//            {
//                options.MulticastAddress = "239.255.0.3";
//                options.MulticastPort = 8036;
//                options.DiscoveryInterval = TimeSpan.FromSeconds(1);
//                options.DiscoveryTimeout = TimeSpan.FromSeconds(1);
//            })
//            .AddUdpPeerHandshake(options =>
//            {
//                options.ListenPort = currentAdminHandshakePort;
//            })
//            .ConfigureFailureDetector(options =>
//            {
//                options.HeartbeatInterval = TimeSpan.FromSeconds(30);
//            });

        await using var provider = services.BuildServiceProvider();
        var logger = provider.GetRequiredService<ILoggerFactory>().CreateLogger("ShowCase");
        
        var hostedServices = provider.GetServices<IHostedService>().ToList();
        
        using var cts = new CancellationTokenSource();
        var logPumpTask = RunConsoleLogPumpAsync();

        Console.CancelKeyPress += (sender, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };

        try
        {
            logger.LogInformation("Starting Dynamic Multi-CRDT orchestrated node on HTTP port {Port} and UDP Handshake port {HandshakePort}...", currentPort, currentHandshakePort);

            foreach (var service in hostedServices)
            {
                await service.StartAsync(cts.Token).ConfigureAwait(false);
            }

            var scopeManager = provider.GetRequiredService<DistributedCrdtScopeManager>();
            var scope = scopeManager.GetOrCreateScope(replicaId);

            var orchestrator = scope.ServiceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            var taskManager = scope.ServiceProvider.GetRequiredService<ITaskManager>();
            var fleetManager = scope.ServiceProvider.GetRequiredService<IFleetManager>();
            var clusterTracker = scope.ServiceProvider.GetRequiredService<IClusterStateTracker>();
            var shardDistributionManager = scope.ServiceProvider.GetRequiredService<IShardDistributionManager>();
            var shardIdProvider = scope.ServiceProvider.GetRequiredService<IShardIdProvider>();
            var peerRegistry = provider.GetRequiredService<IPeerRegistry>();
            var patchObservers = scope.ServiceProvider.GetServices<IDocumentPatchObserver>().ToList();

            // Background UI rendering task to decouple Console I/O from hot CRDT operations
            _ = Task.Run(async () =>
            {
                try
                {
                    using var uiTimer = new PeriodicTimer(TimeSpan.FromMilliseconds(500));
                    while (await uiTimer.WaitForNextTickAsync(cts.Token).ConfigureAwait(false))
                    {
                        if (needsRedraw)
                        {
                            needsRedraw = false;
                            //await DrawStateAsync(replicaId, orchestrator, taskManager, fleetManager, cts.Token).ConfigureAwait(false);
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    // Clean shutdown
                }
            }, cts.Token);

            CancellationTokenSource? hammerCts = null;
            Task? hammerTask = null;

            DrawMenu();
            //await DrawStateAsync(replicaId, orchestrator, taskManager, fleetManager, cts.Token).ConfigureAwait(false);

            var shutdownCoordinator = provider.GetRequiredService<ICrdtShutdownCoordinator>();
            using var loopCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token, shutdownCoordinator.ShutdownToken);

            while (!loopCts.Token.IsCancellationRequested)
            {
                var input = await ReadConsoleLineAsync(loopCts.Token).ConfigureAwait(false);
                if (loopCts.Token.IsCancellationRequested)
                {
                    break;
                }

                if (string.IsNullOrWhiteSpace(input))
                {
                    continue;
                }

                var parts = input.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                var command = parts[0].ToLowerInvariant();

                try
                {
                    switch (command)
                    {
                        case "new-list":
                            if (parts.Length >= 2)
                                await orchestrator.CreateDocumentAsync(parts[1], "task-list", cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: new-list <docId>");
                            break;

                        case "new-fleet":
                            if (parts.Length >= 2)
                                await orchestrator.CreateDocumentAsync(parts[1], "fleet-list", cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: new-fleet <docId>");
                            break;

                        case "del-doc":
                            if (parts.Length >= 2)
                                await orchestrator.DeleteDocumentAsync(parts[1], cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: del-doc <docId>");
                            break;

                        case "tset":
                            if (parts.Length >= 5 && bool.TryParse(parts[4], out var isDone))
                                await taskManager.SetTaskAsync(parts[1], parts[2], parts[3], isDone, cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: tset <docId> <taskId> <desc_without_spaces> <true|false>");
                            break;

                        case "tdel":
                            if (parts.Length >= 3)
                                await taskManager.RemoveTaskAsync(parts[1], parts[2], cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: tdel <docId> <taskId>");
                            break;

                        case "fset":
                            if (parts.Length >= 5 && bool.TryParse(parts[3], out var isOnline) && int.TryParse(parts[4], out var battery))
                                await fleetManager.SetDeviceAsync(parts[1], parts[2], isOnline, battery, cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: fset <docId> <deviceId> <true|false> <battery_int>");
                            break;

                        case "fdel":
                            if (parts.Length >= 3)
                                await fleetManager.RemoveDeviceAsync(parts[1], parts[2], cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: fdel <docId> <deviceId>");
                            break;

                        case "fsearch":
                            if (parts.Length >= 2 && int.TryParse(parts[1], out var maxBatt))
                            {
                                var onlineOnly = parts.Length >= 3 && bool.TryParse(parts[2], out var parsedOnline) && parsedOnline;
                                var searchSw = Stopwatch.StartNew();
                                var searchRes = await fleetManager.SearchLowBatteryDevicesAsync(maxBatt, onlineOnly, cts.Token).ConfigureAwait(false);
                                searchSw.Stop();

                                var matches = searchRes.Result.Matches ?? Array.Empty<LowBatteryDeviceMatchDto>();
                                WriteLineLocked($"[Cluster Query] Found {matches.Count} device(s) (<= {maxBatt}%, OnlineOnly={onlineOnly}) across {searchRes.TotalDocumentsTargeted} fleets (Local: {searchRes.LocalDocumentsEvaluated}, Remote: {searchRes.RemoteDocumentsEvaluated}, Peers RPCs: {searchRes.RemotePeersContacted}) in {searchSw.ElapsedMilliseconds} ms.");
                                foreach (var match in matches.Take(25))
                                {
                                    WriteLineLocked($"   -> [{match.FleetDocumentId}] {match.DeviceId}: Battery={match.BatteryLevel}%, Online={match.IsOnline}");
                                }

                                if (matches.Count > 25)
                                {
                                    WriteLineLocked($"   ... and {matches.Count - 25} more match(es).");
                                }
                            }
                            else
                            {
                                WriteLineLocked("Usage: fsearch <maxBatteryThreshold> [onlineOnly:true|false]");
                            }
                            break;

                        case "fstats":
                            {
                                var onlineOnly = parts.Length >= 2 && bool.TryParse(parts[1], out var parsedOnline) && parsedOnline;
                                var statsSw = Stopwatch.StartNew();
                                var statsRes = await fleetManager.GetClusterBatteryStatsAsync(onlineOnly, cts.Token).ConfigureAwait(false);
                                statsSw.Stop();

                                var report = statsRes.Result;
                                WriteLineLocked($"[Map/Reduce Stats] Fleets Targeted: {statsRes.TotalDocumentsTargeted} (Local: {statsRes.LocalDocumentsEvaluated}, Remote: {statsRes.RemoteDocumentsEvaluated}, Peer RPCs: {statsRes.RemotePeersContacted}) in {statsSw.ElapsedMilliseconds} ms:");
                                WriteLineLocked($"   Total Devices : {report.TotalDevices:N0} (OnlineOnly={onlineOnly})");
                                WriteLineLocked($"   Mean Battery  : {report.MeanBatteryLevel:F2}% | StdDev: {report.StandardDeviation:F2}% | Min: {report.MinBatteryLevel}% | Max: {report.MaxBatteryLevel}%");
                            }
                            break;

                        case "fpurge":
                            if (parts.Length >= 2 && int.TryParse(parts[1], out var purgeThreshold))
                            {
                                var purgeSw = Stopwatch.StartNew();
                                var purgeRes = await fleetManager.PurgeOfflineDevicesAsync(purgeThreshold, cts.Token).ConfigureAwait(false);
                                purgeSw.Stop();

                                WriteLineLocked($"[Map/Reduce Purge] Purged {purgeRes.Result.PurgedDeviceCount} offline device(s) (<= {purgeThreshold}%) across {purgeRes.Result.ModifiedDocumentCount} modified fleet(s) (Targeted: {purgeRes.TotalDocumentsTargeted}, Local: {purgeRes.LocalDocumentsEvaluated}, Remote: {purgeRes.RemoteDocumentsEvaluated}, Peer RPCs: {purgeRes.RemotePeersContacted}) in {purgeSw.ElapsedMilliseconds} ms.");
                            }
                            else
                            {
                                WriteLineLocked("Usage: fpurge <maxBatteryThreshold>");
                            }
                            break;

                        case "gen-fleets":
                            if (parts.Length >= 3 && int.TryParse(parts[1], out var fleetCount) && int.TryParse(parts[2], out var devicesPerFleet))
                            {
                                WriteLineLocked($"[INFO] ShowCase: Generating {fleetCount} fleets with {devicesPerFleet} devices each...");
                                var genSw = Stopwatch.StartNew();
                                var progressSw = Stopwatch.StartNew();
                                var totalOps = fleetCount + ((long)fleetCount * devicesPerFleet);
                                long completedOps = 0;

                                Interlocked.Exchange(ref isBulkGenerating, 1);
                                try
                                {
                                    var createTasks = new List<Task>(Math.Min(fleetCount, 2048));
                                    for (int i = 1; i <= fleetCount; i++)
                                    {
                                        if (cts.Token.IsCancellationRequested) break;
                                        var docId = $"auto-fleet-{i}";
                                        createTasks.Add(fleetManager.CreateFleetFireAndForgetAsync(docId, cts.Token));
                                        completedOps++;

                                        if (createTasks.Count >= 2048)
                                        {
                                            await Task.WhenAll(createTasks).ConfigureAwait(false);
                                            createTasks.Clear();

                                            if (progressSw.Elapsed.TotalMilliseconds >= 500)
                                            {
                                                progressSw.Restart();
                                                var pct = totalOps > 0 ? (completedOps * 100.0) / totalOps : 100.0;
                                                var rate = genSw.Elapsed.TotalSeconds > 0 ? (long)(completedOps / genSw.Elapsed.TotalSeconds) : completedOps;
                                                WriteLineLocked($"[Gen-Fleets Progress] Phase 1/2 (Creating Documents): {i:N0}/{fleetCount:N0} fleets | {completedOps:N0}/{totalOps:N0} ops ({pct:F1}%) | ~{rate:N0} ops/s");
                                            }
                                        }
                                    }

                                    if (createTasks.Count > 0)
                                    {
                                        await Task.WhenAll(createTasks).ConfigureAwait(false);
                                        createTasks.Clear();
                                    }

                                    // Drain local registry and document creation commands so all local documents are promoted
                                    // into activeDocuments before pumping device intents, avoiding lazy promotion on every device call.
                                    await orchestrator.FlushAsync(cts.Token).ConfigureAwait(false);

                                    var deviceTasks = new List<Task>(Math.Min(fleetCount * Math.Max(1, devicesPerFleet), 4096));
                                    for (int i = 1; i <= fleetCount; i++)
                                    {
                                        if (cts.Token.IsCancellationRequested) break;
                                        var docId = $"auto-fleet-{i}";
                                        
                                        for (int j = 1; j <= devicesPerFleet; j++)
                                        {
                                            if (cts.Token.IsCancellationRequested) break;
                                            var deviceId = $"dev-{j}";
                                            var isDevOnline = Random.Shared.NextDouble() > 0.5;
                                            var deviceBattery = Random.Shared.Next(0, 101);
                                            deviceTasks.Add(fleetManager.SetDeviceFireAndForgetAsync(docId, deviceId, isDevOnline, deviceBattery, cts.Token));
                                            completedOps++;

                                            if (deviceTasks.Count >= 4096)
                                            {
                                                await Task.WhenAll(deviceTasks).ConfigureAwait(false);
                                                deviceTasks.Clear();

                                                if (progressSw.Elapsed.TotalMilliseconds >= 500)
                                                {
                                                    progressSw.Restart();
                                                    var pct = totalOps > 0 ? (completedOps * 100.0) / totalOps : 100.0;
                                                    var rate = genSw.Elapsed.TotalSeconds > 0 ? (long)(completedOps / genSw.Elapsed.TotalSeconds) : completedOps;
                                                    WriteLineLocked($"[Gen-Fleets Progress] Phase 2/2 (Populating Devices): Fleet {i:N0}/{fleetCount:N0} | {completedOps:N0}/{totalOps:N0} ops ({pct:F1}%) | ~{rate:N0} ops/s");
                                                }
                                            }
                                        }
                                    }

                                    if (deviceTasks.Count > 0)
                                    {
                                        await Task.WhenAll(deviceTasks).ConfigureAwait(false);
                                        deviceTasks.Clear();
                                    }

                                    WriteLineLocked($"[Gen-Fleets Progress] 100.0% enqueued ({completedOps:N0}/{totalOps:N0} ops). Flushing pipelines and observers...");
                                    await orchestrator.FlushAsync(cts.Token).ConfigureAwait(false);
                                    foreach (var patchObserver in patchObservers)
                                    {
                                        await patchObserver.FlushAsync(cts.Token).ConfigureAwait(false);
                                    }
                                }
                                finally
                                {
                                    Interlocked.Exchange(ref isBulkGenerating, 0);
                                }

                                genSw.Stop();

                                var opsPerSec = genSw.Elapsed.TotalSeconds > 0 ? (long)(totalOps / genSw.Elapsed.TotalSeconds) : totalOps;
                                WriteLineLocked($"[INFO] ShowCase: Finished generating {fleetCount} fleets ({totalOps:N0} total ops) in {genSw.ElapsedMilliseconds} ms (~{opsPerSec:N0} ops/sec).");
                            }
                            else
                            {
                                WriteLineLocked("Usage: gen-fleets <numberOfFleets> <devicesPerFleet>");
                            }
                            break;

                        case "gen-fleets-serial":
                            if (parts.Length >= 3 && int.TryParse(parts[1], out var serialFleetCount) && int.TryParse(parts[2], out var serialDevicesPerFleet))
                            {
                                WriteLineLocked($"[INFO] ShowCase: Generating {serialFleetCount} fleets with {serialDevicesPerFleet} devices each sequentially (no Task batching)...");
                                var genSw = Stopwatch.StartNew();
                                var progressSw = Stopwatch.StartNew();
                                var totalOps = serialFleetCount + ((long)serialFleetCount * serialDevicesPerFleet);
                                long completedOps = 0;

                                Interlocked.Exchange(ref isBulkGenerating, 1);
                                try
                                {
                                    for (int i = 1; i <= serialFleetCount; i++)
                                    {
                                        if (cts.Token.IsCancellationRequested) break;
                                        var docId = $"auto-fleet-{i}";
                                        await fleetManager.CreateFleetAsync(docId, cts.Token).ConfigureAwait(false);
                                        completedOps++;

                                        for (int j = 1; j <= serialDevicesPerFleet; j++)
                                        {
                                            if (cts.Token.IsCancellationRequested) break;
                                            var deviceId = $"dev-{j}";
                                            var isDevOnline = Random.Shared.NextDouble() > 0.5;
                                            var deviceBattery = Random.Shared.Next(0, 101);
                                            await fleetManager.SetDeviceFireAndForgetAsync(docId, deviceId, isDevOnline, deviceBattery, cts.Token).ConfigureAwait(false);
                                            completedOps++;

                                            if (progressSw.Elapsed.TotalMilliseconds >= 500)
                                            {
                                                progressSw.Restart();
                                                var pct = totalOps > 0 ? (completedOps * 100.0) / totalOps : 100.0;
                                                var rate = genSw.Elapsed.TotalSeconds > 0 ? (long)(completedOps / genSw.Elapsed.TotalSeconds) : completedOps;
                                                WriteLineLocked($"[Gen-Fleets-Serial Progress] Fleet {i:N0}/{serialFleetCount:N0} (Device {j:N0}/{serialDevicesPerFleet:N0}) | {completedOps:N0}/{totalOps:N0} ops ({pct:F1}%) | ~{rate:N0} ops/s");
                                            }
                                        }

                                        if (progressSw.Elapsed.TotalMilliseconds >= 500)
                                        {
                                            progressSw.Restart();
                                            var pct = totalOps > 0 ? (completedOps * 100.0) / totalOps : 100.0;
                                            var rate = genSw.Elapsed.TotalSeconds > 0 ? (long)(completedOps / genSw.Elapsed.TotalSeconds) : completedOps;
                                            WriteLineLocked($"[Gen-Fleets-Serial Progress] Fleet {i:N0}/{serialFleetCount:N0} | {completedOps:N0}/{totalOps:N0} ops ({pct:F1}%) | ~{rate:N0} ops/s");
                                        }
                                    }

                                    WriteLineLocked($"[Gen-Fleets-Serial Progress] 100.0% completed ({completedOps:N0}/{totalOps:N0} ops). Flushing pipelines and observers...");
                                    await orchestrator.FlushAsync(cts.Token).ConfigureAwait(false);
                                    foreach (var patchObserver in patchObservers)
                                    {
                                        await patchObserver.FlushAsync(cts.Token).ConfigureAwait(false);
                                    }
                                }
                                finally
                                {
                                    Interlocked.Exchange(ref isBulkGenerating, 0);
                                }

                                genSw.Stop();

                                var opsPerSec = genSw.Elapsed.TotalSeconds > 0 ? (long)(totalOps / genSw.Elapsed.TotalSeconds) : totalOps;
                                WriteLineLocked($"[INFO] ShowCase: Finished generating {serialFleetCount} fleets sequentially ({totalOps:N0} total ops) in {genSw.ElapsedMilliseconds} ms (~{opsPerSec:N0} ops/sec).");
                            }
                            else
                            {
                                WriteLineLocked("Usage: gen-fleets-serial <numberOfFleets> <devicesPerFleet>");
                            }
                            break;

                        case "hammer":
                            if (parts.Length >= 2 && int.TryParse(parts[1], out var cps))
                            {
                                if (hammerCts is not null)
                                {
                                    WriteLineLocked("[INFO] ShowCase: Stopping hammer mode... Please wait, draining pending operations (this may take a moment)...");
                                    await hammerCts.CancelAsync().ConfigureAwait(false);
                                    
                                    if (hammerTask is not null)
                                    {
                                        try
                                        {
                                            await hammerTask.ConfigureAwait(false);
                                        }
                                        catch
                                        {
                                            // Ignore expected task cancellation exceptions during unwinding
                                        }
                                    }
                                    
                                    hammerCts.Dispose();
                                    hammerCts = null;
                                    hammerTask = null;
                                    WriteLineLocked("[INFO] ShowCase: Hammer mode stopped.");
                                }

                                if (cps > 0)
                                {
                                    hammerCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
                                    var token = hammerCts.Token;

                                    hammerTask = Task.Run(async () =>
                                    {
                                        try
                                        {
                                            // Distribute traffic across 5 distinct documents ensuring parallel load on multiple distributed shards
                                            var targetDocs = Enumerable.Range(1, 5).Select(i => $"nail-{i}").ToArray();
                                            foreach (var doc in targetDocs)
                                            {
                                                await taskManager.CreateTaskListFireAndForgetAsync(doc, token).ConfigureAwait(false);
                                            }

                                            WriteLineLocked($"[INFO] ShowCase: Hammer mode activated. Target: {cps} ops/sec sharded across {targetDocs.Length} nail documents...");

                                            var sw = Stopwatch.StartNew();
                                            var reportSw = Stopwatch.StartNew();
                                            long opsCompleted = 0;
                                            long lastReportedOps = 0;
                                            long setsCompleted = 0;
                                            long deletesCompleted = 0;

                                            // Bounded pool of 20 keys: keeping ~80% alive ensures roughly 16 active items, satisfying the 10-20 active items boundary.
                                            var taskIds = Enumerable.Range(1, 20).Select(i => $"nail-task-{i}").ToArray();

                                            // Helper for concurrent dispatch avoiding closure captures or ValueTask casting ambiguities
                                            async Task FirePayloadAsync(string dId, string tId, long index, bool done, bool delete, CancellationToken ct)
                                            {
                                                if (ct.IsCancellationRequested) return;

                                                try
                                                {
                                                    // Do not use cancellation tokens here, because we will break the process in memory/journal
                                                    if (delete)
                                                    {
                                                        await taskManager.RemoveTaskFireAndForgetAsync(dId, tId).ConfigureAwait(false);
                                                    }
                                                    else
                                                    {
                                                        await taskManager.SetTaskFireAndForgetAsync(dId, tId, description: $"Hammered payload {index}", isDone: done).ConfigureAwait(false);
                                                    }
                                                }
                                                // Suppress cancellation exceptions to avoid massive unwinding delays when stopping heavy loads
                                                catch (TaskCanceledException) { }
                                                catch (OperationCanceledException) { }
                                            }

                                            while (!token.IsCancellationRequested)
                                            {
                                                var targetOps = (long)(sw.Elapsed.TotalSeconds * cps);
                                                var batch = targetOps - opsCompleted;

                                                if (batch > 0)
                                                {
                                                    // Increased cap explicitly permitting high-throughput bursts natively catching up safely
                                                    if (batch > 5000)
                                                    {
                                                        batch = 5000;
                                                    }

                                                    var pendingTasks = new List<Task>((int)batch);
                                                    long executedInBatch = 0;

                                                    for (var i = 0; i < batch; i++)
                                                    {
                                                        if (token.IsCancellationRequested) break;

                                                        var docId = targetDocs[Random.Shared.Next(targetDocs.Length)];
                                                        var taskId = taskIds[Random.Shared.Next(taskIds.Length)];
                                                        var isDelete = Random.Shared.NextDouble() < 0.2; // 20% chance to delete
                                                        var isDone = (opsCompleted + i) % 2 == 0;

                                                        if (isDelete)
                                                        {
                                                            deletesCompleted++;
                                                        }
                                                        else
                                                        {
                                                            setsCompleted++;
                                                        }

                                                        executedInBatch++;
                                                        
                                                        // Enqueue operation without awaiting immediately
                                                        pendingTasks.Add(FirePayloadAsync(docId, taskId, opsCompleted + i, isDone, isDelete, token));
                                                    }
                                                    
                                                    // Await the entire batch concurrently, maximizing thread pool utilization and breaking the serial bottleneck
                                                    await Task.WhenAll(pendingTasks).ConfigureAwait(false);
                                                    opsCompleted += executedInBatch;
                                                }
                                                else
                                                {
                                                    // Yield using standard timer tick avoiding harsh CPU burn when caught up
                                                    await Task.Delay(1, token).ConfigureAwait(false);
                                                }

                                                // Output actual telemetry every second to track bottlenecks natively
                                                var reportElapsedSec = reportSw.Elapsed.TotalSeconds;
                                                if (reportElapsedSec >= 1.0)
                                                {
                                                    var currentCps = (long)((opsCompleted - lastReportedOps) / reportElapsedSec);
                                                    var avgCps = sw.Elapsed.TotalSeconds > 0 ? (long)(opsCompleted / sw.Elapsed.TotalSeconds) : opsCompleted;
                                                    var currentTargetOps = (long)(sw.Elapsed.TotalSeconds * cps);
                                                    var backlog = Math.Max(0, currentTargetOps - opsCompleted);
                                                    var efficiencyPct = cps > 0 ? (currentCps * 100.0) / cps : 100.0;
                                                    lastReportedOps = opsCompleted;
                                                    reportSw.Restart();
                                                    WriteLineLocked($"[Hammer Progress | {sw.Elapsed:hh\\:mm\\:ss}] Rate: {currentCps:N0}/s (Avg: {avgCps:N0}/s, Target: {cps:N0}/s, {efficiencyPct:F1}%) | Total: {opsCompleted:N0} (Sets: {setsCompleted:N0}, Dels: {deletesCompleted:N0}) | Backlog: {backlog:N0}");
                                                }
                                            }
                                        }
                                        catch (OperationCanceledException)
                                        {
                                            // Expected during cancellation
                                        }
                                        catch (Exception ex)
                                        {
                                            WriteLineLocked($"[ERROR] ShowCase: Hammer generator failed.{Environment.NewLine}{ex}");
                                        }
                                    }, token);
                                }
                            }
                            else
                            {
                                WriteLineLocked("Usage: hammer <changes_per_second> (use 0 to stop)");
                            }
                            break;

                        case "hammer-serial":
                            if (parts.Length >= 2 && int.TryParse(parts[1], out var serialCps))
                            {
                                if (hammerCts is not null)
                                {
                                    WriteLineLocked("[INFO] ShowCase: Stopping hammer mode... Please wait, draining pending operations (this may take a moment)...");
                                    await hammerCts.CancelAsync().ConfigureAwait(false);

                                    if (hammerTask is not null)
                                    {
                                        try
                                        {
                                            await hammerTask.ConfigureAwait(false);
                                        }
                                        catch
                                        {
                                            // Ignore expected task cancellation exceptions during unwinding
                                        }
                                    }

                                    hammerCts.Dispose();
                                    hammerCts = null;
                                    hammerTask = null;
                                    WriteLineLocked("[INFO] ShowCase: Hammer mode stopped.");
                                }

                                if (serialCps > 0)
                                {
                                    hammerCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
                                    var token = hammerCts.Token;

                                    hammerTask = Task.Run(async () =>
                                    {
                                        try
                                        {
                                            var targetDocs = Enumerable.Range(1, 5).Select(i => $"nail-{i}").ToArray();
                                            foreach (var doc in targetDocs)
                                            {
                                                await taskManager.CreateTaskListFireAndForgetAsync(doc, token).ConfigureAwait(false);
                                            }

                                            WriteLineLocked($"[INFO] ShowCase: Serial hammer mode activated. Target: {serialCps} ops/sec sequentially across {targetDocs.Length} nail documents...");

                                            var sw = Stopwatch.StartNew();
                                            var reportSw = Stopwatch.StartNew();
                                            long opsCompleted = 0;
                                            long lastReportedOps = 0;
                                            long setsCompleted = 0;
                                            long deletesCompleted = 0;

                                            var taskIds = Enumerable.Range(1, 20).Select(i => $"nail-task-{i}").ToArray();

                                            while (!token.IsCancellationRequested)
                                            {
                                                var targetOps = (long)(sw.Elapsed.TotalSeconds * serialCps);
                                                var batch = targetOps - opsCompleted;

                                                if (batch > 0)
                                                {
                                                    if (batch > 5000)
                                                    {
                                                        batch = 5000;
                                                    }

                                                    for (var i = 0; i < batch; i++)
                                                    {
                                                        if (token.IsCancellationRequested) break;

                                                        var docId = targetDocs[Random.Shared.Next(targetDocs.Length)];
                                                        var taskId = taskIds[Random.Shared.Next(taskIds.Length)];
                                                        var isDelete = Random.Shared.NextDouble() < 0.2;
                                                        var isDone = (opsCompleted + i) % 2 == 0;

                                                        try
                                                        {
                                                            if (isDelete)
                                                            {
                                                                await taskManager.RemoveTaskFireAndForgetAsync(docId, taskId).ConfigureAwait(false);
                                                                deletesCompleted++;
                                                            }
                                                            else
                                                            {
                                                                await taskManager.SetTaskFireAndForgetAsync(docId, taskId, description: $"Hammered payload {opsCompleted + i}", isDone: isDone).ConfigureAwait(false);
                                                                setsCompleted++;
                                                            }
                                                        }
                                                        catch (TaskCanceledException) { }
                                                        catch (OperationCanceledException) { }

                                                        opsCompleted++;

                                                        var innerElapsedSec = reportSw.Elapsed.TotalSeconds;
                                                        if (innerElapsedSec >= 1.0)
                                                        {
                                                            var currentCps = (long)((opsCompleted - lastReportedOps) / innerElapsedSec);
                                                            var avgCps = sw.Elapsed.TotalSeconds > 0 ? (long)(opsCompleted / sw.Elapsed.TotalSeconds) : opsCompleted;
                                                            var currentTargetOps = (long)(sw.Elapsed.TotalSeconds * serialCps);
                                                            var backlog = Math.Max(0, currentTargetOps - opsCompleted);
                                                            var efficiencyPct = serialCps > 0 ? (currentCps * 100.0) / serialCps : 100.0;
                                                            lastReportedOps = opsCompleted;
                                                            reportSw.Restart();
                                                            WriteLineLocked($"[Hammer-Serial Progress | {sw.Elapsed:hh\\:mm\\:ss}] Rate: {currentCps:N0}/s (Avg: {avgCps:N0}/s, Target: {serialCps:N0}/s, {efficiencyPct:F1}%) | Total: {opsCompleted:N0} (Sets: {setsCompleted:N0}, Dels: {deletesCompleted:N0}) | Backlog: {backlog:N0}");
                                                        }
                                                    }
                                                }
                                                else
                                                {
                                                    await Task.Delay(1, token).ConfigureAwait(false);
                                                }

                                                var reportElapsedSec = reportSw.Elapsed.TotalSeconds;
                                                if (reportElapsedSec >= 1.0)
                                                {
                                                    var currentCps = (long)((opsCompleted - lastReportedOps) / reportElapsedSec);
                                                    var avgCps = sw.Elapsed.TotalSeconds > 0 ? (long)(opsCompleted / sw.Elapsed.TotalSeconds) : opsCompleted;
                                                    var currentTargetOps = (long)(sw.Elapsed.TotalSeconds * serialCps);
                                                    var backlog = Math.Max(0, currentTargetOps - opsCompleted);
                                                    var efficiencyPct = serialCps > 0 ? (currentCps * 100.0) / serialCps : 100.0;
                                                    lastReportedOps = opsCompleted;
                                                    reportSw.Restart();
                                                    WriteLineLocked($"[Hammer-Serial Progress | {sw.Elapsed:hh\\:mm\\:ss}] Rate: {currentCps:N0}/s (Avg: {avgCps:N0}/s, Target: {serialCps:N0}/s, {efficiencyPct:F1}%) | Total: {opsCompleted:N0} (Sets: {setsCompleted:N0}, Dels: {deletesCompleted:N0}) | Backlog: {backlog:N0}");
                                                }
                                            }
                                        }
                                        catch (OperationCanceledException)
                                        {
                                            // Expected during cancellation
                                        }
                                        catch (Exception ex)
                                        {
                                            WriteLineLocked($"[ERROR] ShowCase: Serial hammer generator failed.{Environment.NewLine}{ex}");
                                        }
                                    }, token);
                                }
                            }
                            else
                            {
                                WriteLineLocked("Usage: hammer-serial <changes_per_second> (use 0 to stop)");
                            }
                            break;

                        case "read":
                            if (parts.Length >= 2)
                                await ReadDocumentAsync(parts[1], orchestrator, taskManager, fleetManager, cts.Token).ConfigureAwait(false);
                            else
                                WriteLineLocked("Usage: read <docId>");
                            break;
                            
                        case "print":
                            await DrawStateAsync(replicaId, orchestrator, taskManager, fleetManager, cts.Token).ConfigureAwait(false);
                            break;

                        case "mem":
                            {
                                var showDetails = parts.Length >= 2 &&
                                    (string.Equals(parts[1], "details", StringComparison.OrdinalIgnoreCase) ||
                                     (bool.TryParse(parts[1], out var parsedDetails) && parsedDetails));
                                await DrawMemoryStatsAsync(replicaId, orchestrator, showDetails, cts.Token).ConfigureAwait(false);
                            }
                            break;

                        case "peers":
                        case "topology":
                            {
                                var showDetails = parts.Length >= 2 &&
                                    (string.Equals(parts[1], "details", StringComparison.OrdinalIgnoreCase) ||
                                     (bool.TryParse(parts[1], out var parsedDetails) && parsedDetails));
                                await DrawTopologyAndPeersAsync(replicaId, orchestrator, clusterTracker, shardDistributionManager, shardIdProvider, peerRegistry, showDetails, cts.Token).ConfigureAwait(false);
                            }
                            break;

                        case "clone":
                            int cloneCount = 1;
                            if (parts.Length >= 2 && int.TryParse(parts[1], out var parsedCount) && parsedCount > 0)
                            {
                                cloneCount = parsedCount;
                            }
                            CloneProcess(logger, cloneCount, seedDbFilePath);
                            break;

                        case "exit":
                            cts.Cancel();
                            break;

                        default:
                            WriteLineLocked("Unknown command.");
                            DrawMenu();
                            break;
                    }
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Error processing command.");
                }
            }
        }
        finally
        {
            logger.LogInformation("Shutting down orchestrated services...");
            foreach (var service in hostedServices)
            {
                await service.StopAsync(CancellationToken.None).ConfigureAwait(false);
            }

            ConsoleLogChannel.Writer.TryComplete();
            await logPumpTask.ConfigureAwait(false);
        }
    }

    private static void CloneProcess(ILogger logger, int count, string seedDbFilePath)
    {
        var processPath = Environment.ProcessPath;

        if (string.IsNullOrEmpty(processPath))
        {
            logger.LogWarning("Unable to determine process path for cloning.");
            return;
        }

        var startPort = currentPort + 4;
        for (var i = 0; i < count; i++)
        {
            var nextPort = GetNextAvailablePortBlock(startPort, 4);

            Process.Start(new ProcessStartInfo
            {
                FileName = processPath,
                Arguments = $"{nextPort} \"{seedDbFilePath}\"",
                UseShellExecute = true
            });

            logger.LogInformation("Cloned new cluster node on port {NextPort} using seed database '{SeedDbFilePath}'.", nextPort, seedDbFilePath);
            startPort = nextPort + 4;
        }
    }

    private static void DrawMenu()
    {
        lock (ConsoleLock)
        {
            Console.WriteLine("=================================================");
            Console.WriteLine($" Multi-CRDT Peer Node - Listening on Port {currentPort}");
            Console.WriteLine("=================================================");
            Console.WriteLine("Commands:");
            Console.WriteLine(" new-list <docId>                               - Creates a new Task List document");
            Console.WriteLine(" new-fleet <docId>                              - Creates a new Fleet List document");
            Console.WriteLine(" del-doc <docId>                                - Tombstones and removes an active document");
            Console.WriteLine(" tset <docId> <taskId> <desc> <true|false>      - Adds/Updates a task item");
            Console.WriteLine(" tdel <docId> <taskId>                          - Removes a task item");
            Console.WriteLine(" fset <docId> <deviceId> <true|false> <batt>    - Adds/Updates a fleet device");
            Console.WriteLine(" fdel <docId> <deviceId>                        - Removes a fleet device");
            Console.WriteLine(" fsearch <maxBatt> [onlineOnly]                 - Cluster-wide query for low-battery devices across all shards");
            Console.WriteLine(" fstats [onlineOnly]                            - Cluster-wide Map/Reduce statistical battery health report");
            Console.WriteLine(" fpurge <maxBatt>                               - In-place distributed purge of offline low-battery devices");
            Console.WriteLine(" gen-fleets <count> <devices>                   - Generates <count> fleets with <devices> devices each");
            Console.WriteLine(" gen-fleets-serial <count> <devices>            - Generates <count> fleets with <devices> devices sequentially");
            Console.WriteLine(" hammer <cps>                                   - Pumps <cps> changes/sec into 5 sharded documents (0 to stop)");
            Console.WriteLine(" hammer-serial <cps>                            - Pumps <cps> changes/sec sequentially without task lists (0 to stop)");
            Console.WriteLine(" read <docId>                                   - Reads and prints a specific document (local or remote shard)");
            Console.WriteLine(" print                                          - Prints the current state of documents hosted on this node");
            Console.WriteLine(" mem [details]                                  - Prints memory overview (add 'details' to list each document)");
            Console.WriteLine(" topology [details] / peers [details]           - Prints connected peers health and shard topology");
            Console.WriteLine(" clone [count]                                  - Spawns new node process(es) (default 1)");
            Console.WriteLine(" exit                                           - Shuts down the node");
            Console.WriteLine("=================================================\n");
        }
    }

    private static async Task DrawTopologyAndPeersAsync(
        string replicaId,
        ICrdtDocumentOrchestrator orchestrator,
        IClusterStateTracker clusterTracker,
        IShardDistributionManager shardDistributionManager,
        IShardIdProvider shardIdProvider,
        IPeerRegistry peerRegistry,
        bool showDetails,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(replicaId);
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(clusterTracker);
        ArgumentNullException.ThrowIfNull(shardDistributionManager);
        ArgumentNullException.ThrowIfNull(shardIdProvider);
        ArgumentNullException.ThrowIfNull(peerRegistry);

        var peerList = new List<PeerHealthDisplayDto>();
        var meshes = new[] { "internal", "admin" };
        var statuses = new[] { PeerStatus.Active, PeerStatus.Suspect, PeerStatus.Dead };

        foreach (var meshId in meshes)
        {
            foreach (var status in statuses)
            {
                var peers = await peerRegistry.GetPeersByStatusAsync(meshId, status, cancellationToken).ConfigureAwait(false);
                foreach (var peer in peers)
                {
                    var peerIdStr = peer.Id.Value.ToString();
                    var mappedReplicaId = clusterTracker.GetReplicaIdByPeerId(peerIdStr);
                    var trackedShards = 0;

                    if (!string.IsNullOrEmpty(mappedReplicaId))
                    {
                        var peerState = clusterTracker.TryGetPeerState(mappedReplicaId);
                        trackedShards = peerState?.Keys.Count ?? 0;
                    }

                    peerList.Add(new PeerHealthDisplayDto(
                        meshId,
                        peerIdStr,
                        mappedReplicaId ?? "(Unmapped)",
                        status,
                        peer.Endpoint.ToString() ?? "Unknown",
                        trackedShards));
                }
            }
        }

        var activeReplicaIds = clusterTracker.GetActiveReplicaIds();
        var exportedTrackerState = clusterTracker.ExportState();
        var tombstonedReplicas = exportedTrackerState.TombstonedReplicas;

        var regState = await orchestrator.Registry.GetDataAsync(cancellationToken).ConfigureAwait(false) ?? new CrdtRegistryState();

        var shardDocCounts = new Dictionary<string, int>(StringComparer.Ordinal)
        {
            [orchestrator.Registry.ShardId] = 1
        };

        var activeDocumentCount = 0;
        var deletedDocumentCount = 0;

        foreach (var kvp in regState.Documents)
        {
            var entry = kvp.Value;
            if (entry.IsDeleted)
            {
                deletedDocumentCount++;
                continue;
            }

            activeDocumentCount++;
            var shardId = ResolveShardIdForEntry(shardIdProvider, entry.DocumentId, entry.TypeAlias);
            if (shardDocCounts.TryGetValue(shardId, out var currentCount))
            {
                shardDocCounts[shardId] = currentCount + 1;
            }
            else
            {
                shardDocCounts[shardId] = 1;
            }
        }

        var shardTopologies = new List<ShardTopologyDisplayDto>(shardDocCounts.Count);
        var localShardCount = 0;
        var remoteShardCount = 0;

        foreach (var kvp in shardDocCounts.OrderBy(s => s.Key, StringComparer.Ordinal))
        {
            var isLocal = await shardDistributionManager.IsShardLocalAsync(kvp.Key, cancellationToken).ConfigureAwait(false);
            var targetReplicas = await shardDistributionManager.GetTargetNodesForShardAsync(kvp.Key, cancellationToken).ConfigureAwait(false);

            if (isLocal)
            {
                localShardCount++;
            }
            else
            {
                remoteShardCount++;
            }

            shardTopologies.Add(new ShardTopologyDisplayDto(kvp.Key, kvp.Value, isLocal, targetReplicas));
        }

        var localActiveDocsCount = orchestrator.GetActiveDocuments().Count;

        lock (ConsoleLock)
        {
            Console.WriteLine($"\n--- [Cluster Peers & Topology: {replicaId}] ---");
            Console.WriteLine($" Local Replica ID       : {replicaId} (TCP Port: {currentPort}, Admin Port: {currentAdminPort})");
            Console.WriteLine($" Active CRDT Replicas   : {activeReplicaIds.Count + 1} (Local: {replicaId}{(activeReplicaIds.Count > 0 ? ", Remote: " + string.Join(", ", activeReplicaIds.OrderBy(r => r, StringComparer.Ordinal)) : string.Empty)})");
            Console.WriteLine($" Tombstoned Replicas    : {tombstonedReplicas.Count}{(tombstonedReplicas.Count > 0 ? " (" + string.Join(", ", tombstonedReplicas.Keys.OrderBy(k => k, StringComparer.Ordinal)) + ")" : string.Empty)}");

            Console.WriteLine("\n [P2P Network Peers & Health]");
            if (peerList.Count == 0)
            {
                Console.WriteLine("   (No peers discovered across meshes)");
            }
            else
            {
                var aliveCount = peerList.Count(p => p.Status == PeerStatus.Active);
                var suspectedCount = peerList.Count(p => p.Status == PeerStatus.Suspect);
                var deadCount = peerList.Count(p => p.Status == PeerStatus.Dead);
                Console.WriteLine($"   Summary: Total={peerList.Count} | Alive={aliveCount} | Suspected={suspectedCount} | Dead={deadCount}");
                Console.WriteLine($"   {"Mesh",-10} | {"Status",-10} | {"Replica ID",-16} | {"Tracked Shards",14} | {"Peer ID",-36} | {"Endpoint"}");
                Console.WriteLine($"   {new string('-', 120)}");

                foreach (var peer in peerList.OrderBy(p => p.MeshId, StringComparer.Ordinal).ThenBy(p => p.Status).ThenBy(p => p.ReplicaId, StringComparer.Ordinal))
                {
                    Console.WriteLine($"   {peer.MeshId,-10} | {peer.Status,-10} | {peer.ReplicaId,-16} | {peer.TrackedShards,14} | {peer.PeerId,-36} | {peer.Endpoint}");
                }
            }

            Console.WriteLine("\n [CRDT Shard Topology Overview]");
            Console.WriteLine($"   Cluster Registry Docs  : {activeDocumentCount} Active, {deletedDocumentCount} Tombstoned (+1 System Registry)");
            Console.WriteLine($"   Local Hosted Documents : {localActiveDocsCount} in-memory");
            Console.WriteLine($"   Total Cluster Shards   : {shardTopologies.Count} (Hosted Locally: {localShardCount}, Remote Only: {remoteShardCount})");

            if (showDetails && shardTopologies.Count > 0)
            {
                Console.WriteLine($"\n   {"Shard ID",-28} | {"Docs",6} | {"Locality",-10} | {"Assigned Replicas"}");
                Console.WriteLine($"   {new string('-', 95)}");

                foreach (var shard in shardTopologies)
                {
                    var locality = shard.IsLocal ? "Local" : "Remote";
                    var replicasText = shard.TargetReplicas.Count > 0 ? string.Join(", ", shard.TargetReplicas) : "(None)";
                    Console.WriteLine($"   {shard.ShardId,-28} | {shard.DocumentCount,6} | {locality,-10} | {replicasText}");
                }
            }
            else if (!showDetails && shardTopologies.Count > 0)
            {
                Console.WriteLine("   (Run 'topology details' or 'peers details' to list individual shard assignments)");
            }

            Console.WriteLine("------------------------------------\n> ");
        }
    }

    private static string ResolveShardIdForEntry(IShardIdProvider shardIdProvider, string documentId, string typeAlias)
    {
        return typeAlias switch
        {
            "task-list" => shardIdProvider.GetShardId<TaskListState>(documentId),
            "fleet-list" => shardIdProvider.GetShardId<FleetState>(documentId),
            _ => documentId
        };
    }

    private static async Task ReadDocumentAsync(string documentId, ICrdtDocumentOrchestrator orchestrator, ITaskManager taskManager, IFleetManager fleetManager, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(documentId);
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(taskManager);
        ArgumentNullException.ThrowIfNull(fleetManager);

        var sw = Stopwatch.StartNew();

        if (string.Equals(documentId, orchestrator.Registry.DocumentId, StringComparison.Ordinal))
        {
            var regState = await orchestrator.Registry.GetDataAsync(cancellationToken).ConfigureAwait(false) ?? new CrdtRegistryState();
            sw.Stop();

            lock (ConsoleLock)
            {
                Console.WriteLine($"\n--- [Document: {documentId} (Registry)] ({sw.ElapsedMilliseconds} ms) ---");
                if (regState.Documents.Count == 0)
                {
                    Console.WriteLine("   (Empty)");
                }
                else
                {
                    foreach (var kvp in regState.Documents.OrderBy(d => d.Key, StringComparer.Ordinal))
                    {
                        Console.WriteLine($"   [{kvp.Value.DocumentId}]: Type={kvp.Value.TypeAlias}, Deleted={kvp.Value.IsDeleted}");
                    }
                }

                Console.WriteLine("------------------------------------\n> ");
            }

            return;
        }

        if (await orchestrator.DocumentExistsAsync<TaskListState>(documentId, cancellationToken).ConfigureAwait(false))
        {
            var tasks = await taskManager.GetTasksAsync(documentId, cancellationToken).ConfigureAwait(false);
            var isLocal = orchestrator.GetActiveDocuments().Any(d => string.Equals(d.DocumentId, documentId, StringComparison.Ordinal));
            sw.Stop();

            lock (ConsoleLock)
            {
                Console.WriteLine($"\n--- [Document: {documentId} (TaskList | {(isLocal ? "Local Shard" : "Remote Shard")})] ({sw.ElapsedMilliseconds} ms) ---");
                if (tasks.Count == 0)
                {
                    Console.WriteLine("   (Empty)");
                }
                else
                {
                    foreach (var task in tasks.OrderBy(t => t.Key, StringComparer.Ordinal))
                    {
                        Console.WriteLine($"   [{task.Key}]: {task.Value.Description} (Done: {task.Value.IsDone})");
                    }
                }

                Console.WriteLine("------------------------------------\n> ");
            }

            return;
        }

        if (await orchestrator.DocumentExistsAsync<FleetState>(documentId, cancellationToken).ConfigureAwait(false))
        {
            var devices = await fleetManager.GetDevicesAsync(documentId, cancellationToken).ConfigureAwait(false);
            var isLocal = orchestrator.GetActiveDocuments().Any(d => string.Equals(d.DocumentId, documentId, StringComparison.Ordinal));
            sw.Stop();

            lock (ConsoleLock)
            {
                Console.WriteLine($"\n--- [Document: {documentId} (FleetList | {(isLocal ? "Local Shard" : "Remote Shard")})] ({sw.ElapsedMilliseconds} ms) ---");
                if (devices.Count == 0)
                {
                    Console.WriteLine("   (Empty)");
                }
                else
                {
                    foreach (var device in devices.OrderBy(d => d.Key, StringComparer.Ordinal))
                    {
                        Console.WriteLine($"   [{device.Key}]: Online: {device.Value.IsOnline}, Battery: {device.Value.BatteryLevel}%");
                    }
                }

                Console.WriteLine("------------------------------------\n> ");
            }

            return;
        }

        WriteLineLocked($"[WARN] ShowCase: Document '{documentId}' was not found.");
    }

    private static async Task DrawMemoryStatsAsync(string replicaId, ICrdtDocumentOrchestrator orchestrator, bool showDetails, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(replicaId);
        ArgumentNullException.ThrowIfNull(orchestrator);

        var gcAllocatedBytes = GC.GetTotalMemory(forceFullCollection: false);
        var gcInfo = GC.GetGCMemoryInfo();
        var gcCommittedBytes = gcInfo.TotalCommittedBytes;
        using var currentProcess = Process.GetCurrentProcess();
        var privateBytes = currentProcess.PrivateMemorySize64;
        var workingSetBytes = Environment.WorkingSet;

        var docs = orchestrator.GetActiveDocuments();

        ReusableMemoryStatsList.Clear();
        ReusableShardDvvBytesCache.Clear();

        long totalDataBytes = 0;
        long totalMetadataBytes = 0;
        long totalStateBytes = 0;
        long totalWholeObjectBytes = 0;
        long totalGlobalStateBytes = 0;
        int activeDocsCount = 0;

        foreach (var doc in docs)
        {
            activeDocsCount++;
            var footprint = await doc.EstimateMemoryFootprintAsync(cancellationToken).ConfigureAwait(false);
            var dataBytes = footprint.DataBytes;
            var metadataBytes = footprint.MetadataBytes;
            var stateBytes = footprint.DataAndMetadataBytes;
            var wholeObjectBytes = footprint.WholeDocumentBytes;

            if (!ReusableShardDvvBytesCache.TryGetValue(doc.ShardId, out var globalStateBytes))
            {
                globalStateBytes = footprint.ShardVersionVectorBytes;
                ReusableShardDvvBytesCache[doc.ShardId] = globalStateBytes;
            }

            if (totalGlobalStateBytes == 0 && globalStateBytes > 0)
            {
                totalGlobalStateBytes = globalStateBytes;
            }

            totalDataBytes += dataBytes;
            totalMetadataBytes += metadataBytes;
            totalStateBytes += stateBytes;
            totalWholeObjectBytes += wholeObjectBytes;

            if (showDetails)
            {
                var docType = string.Equals(doc.DocumentId, orchestrator.Registry.DocumentId, StringComparison.Ordinal)
                    ? "Registry"
                    : doc switch
                    {
                        IDistributedCrdtDocument<TaskListState> => "TaskList",
                        IDistributedCrdtDocument<FleetState> => "FleetList",
                        _ => "Document"
                    };

                ReusableMemoryStatsList.Add(new DocumentMemoryStatsDto(doc.DocumentId, doc.ShardId, docType, dataBytes, metadataBytes, stateBytes, wholeObjectBytes, globalStateBytes));
            }
        }

        if (showDetails)
        {
            ReusableMemoryStatsList.Sort(MemoryStatsComparison);
        }

        long statsListBytes = 32L + 24L + ((long)ReusableMemoryStatsList.Capacity * 64L);
        long shardDvvCacheBytes = 80L + ((long)ReusableShardDvvBytesCache.Count * 32L);
        long reportBuffersBytes = statsListBytes + shardDvvCacheBytes;
        long orchestratorMapsBytes = (long)activeDocsCount * 224L;

        lock (ConsoleLock)
        {
            Console.WriteLine($"\n--- [Document Memory Footprint: {replicaId}] ---");
            if (showDetails)
            {
                Console.WriteLine($" {"Document ID",-25} | {"Type",-10} | {"Shard ID",-26} | {"Data Est.",14} | {"CRDT Meta Est.",14} | {"Data + Meta",14} | {"Whole Doc Est.",15} | {"Shard DVV Est.",14}");
                Console.WriteLine(TableSeparatorLine);

                for (int i = 0; i < ReusableMemoryStatsList.Count; i++)
                {
                    var stat = ReusableMemoryStatsList[i];
                    Console.WriteLine($" {stat.Id,-25} | {stat.DocumentType,-10} | {stat.ShardId,-26} | {FormatBytes(stat.DataSizeBytes),14} | {FormatBytes(stat.MetadataSizeBytes),14} | {FormatBytes(stat.StateSizeBytes),14} | {FormatBytes(stat.WholeObjectSizeBytes),15} | {FormatBytes(stat.GlobalStateSizeBytes),14}");
                }

                Console.WriteLine(TableSeparatorLine);
            }

            Console.WriteLine($" Total Active Documents : {activeDocsCount} (1 Registry + {Math.Max(0, activeDocsCount - 1)} Active)");
            Console.WriteLine($" Total Actual Data Est. : {FormatBytes(totalDataBytes)} ({totalDataBytes:N0} B)");
            Console.WriteLine($" Total CRDT Meta Est.   : {FormatBytes(totalMetadataBytes)} ({totalMetadataBytes:N0} B)");
            Console.WriteLine($" Total Data + Meta Est. : {FormatBytes(totalStateBytes)} ({totalStateBytes:N0} B)");
            Console.WriteLine($" Total Whole Doc Objs   : {FormatBytes(totalWholeObjectBytes)} ({totalWholeObjectBytes:N0} B)");
            Console.WriteLine($" Orchestrator & Pools   : {FormatBytes(orchestratorMapsBytes)} ({orchestratorMapsBytes:N0} B)");
            Console.WriteLine($" Total Shard DVV Est.   : {FormatBytes(totalGlobalStateBytes)} ({totalGlobalStateBytes:N0} B)");
            Console.WriteLine($" Mem Report Buffers Est.: {FormatBytes(reportBuffersBytes)} ({reportBuffersBytes:N0} B) [StatsList Cap={ReusableMemoryStatsList.Capacity:N0}: {FormatBytes(statsListBytes)}]");
            Console.WriteLine($" Total Live GC Heap     : {FormatBytes(gcAllocatedBytes)} ({gcAllocatedBytes:N0} B)");
            Console.WriteLine($" Total GC Committed     : {FormatBytes(gcCommittedBytes)} ({gcCommittedBytes:N0} B)");
            Console.WriteLine($" Process Private Bytes  : {FormatBytes(privateBytes)} ({privateBytes:N0} B)");
            Console.WriteLine($" Process Working Set    : {FormatBytes(workingSetBytes)} ({workingSetBytes:N0} B)");
            Console.WriteLine("------------------------------------\n> ");
        }

        if (ReusableMemoryStatsList.Capacity > 32)
        {
            ReusableMemoryStatsList.Clear();
            ReusableMemoryStatsList.TrimExcess();
        }
    }

    private static int CompareMemoryStats(DocumentMemoryStatsDto x, DocumentMemoryStatsDto y)
    {
        var xOrder = string.Equals(x.DocumentType, "Registry", StringComparison.Ordinal) ? 0 : 1;
        var yOrder = string.Equals(y.DocumentType, "Registry", StringComparison.Ordinal) ? 0 : 1;
        var cmp = xOrder.CompareTo(yOrder);
        return cmp != 0 ? cmp : string.CompareOrdinal(x.Id, y.Id);
    }

    private static string FormatBytes(long bytes)
    {
        if (bytes < 1024)
        {
            return $"{bytes} B";
        }

        var kb = bytes / 1024.0;
        if (kb < 1024.0)
        {
            return $"{kb:F2} KB";
        }

        var mb = kb / 1024.0;
        return $"{mb:F2} MB";
    }

    private static async Task DrawStateAsync(string replicaId, ICrdtDocumentOrchestrator orchestrator, ITaskManager taskManager, IFleetManager fleetManager, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(replicaId);
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(taskManager);
        ArgumentNullException.ThrowIfNull(fleetManager);

        var taskDocsInfo = new List<DocumentStateDto<TaskItem>>();
        foreach (var doc in orchestrator.GetActiveDocuments().OfType<IDistributedCrdtDocument<TaskListState>>())
        {
            var tasks = await taskManager.GetTasksAsync(doc.DocumentId, cancellationToken).ConfigureAwait(false);
            taskDocsInfo.Add(new DocumentStateDto<TaskItem>(doc.DocumentId, tasks));
        }

        var fleetDocsInfo = new List<DocumentStateDto<DeviceStatus>>();
        foreach (var doc in orchestrator.GetActiveDocuments().OfType<IDistributedCrdtDocument<FleetState>>())
        {
            var devices = await fleetManager.GetDevicesAsync(doc.DocumentId, cancellationToken).ConfigureAwait(false);
            fleetDocsInfo.Add(new DocumentStateDto<DeviceStatus>(doc.DocumentId, devices));
        }

        lock (ConsoleLock)
        {
            Console.WriteLine($"\n--- [Local Shard State: {replicaId}] ---");
            Console.WriteLine("   (Only documents assigned to this specific node are printed)");
            
            Console.WriteLine("\n [Tasks CRDT State]");
            if (taskDocsInfo.Count == 0)
            {
                Console.WriteLine("   (No task lists hosted locally)");
            }
            else
            {
                foreach (var info in taskDocsInfo)
                {
                    Console.WriteLine($"   => List [{info.Id}]:");
                    if (info.Items.Count == 0)
                    {
                        Console.WriteLine("      (Empty)");
                    }
                    else
                    {
                        foreach (var task in info.Items.OrderBy(t => t.Key))
                        {
                            Console.WriteLine($"      [{task.Key}]: {task.Value.Description} (Done: {task.Value.IsDone})");
                        }
                    }
                }
            }

            Console.WriteLine("\n [Fleet CRDT State]");
            if (fleetDocsInfo.Count == 0)
            {
                Console.WriteLine("   (No fleets hosted locally)");
            }
            else
            {
                foreach (var info in fleetDocsInfo)
                {
                    Console.WriteLine($"   => Fleet [{info.Id}]:");
                    if (info.Items.Count == 0)
                    {
                        Console.WriteLine("      (Empty)");
                    }
                    else
                    {
                        foreach (var device in info.Items.OrderBy(d => d.Key))
                        {
                            Console.WriteLine($"      [{device.Key}]: Online: {device.Value.IsOnline}, Battery: {device.Value.BatteryLevel}%");
                        }
                    }
                }
            }

            Console.WriteLine("------------------------------------\n> ");
        }
    }

    private static void WriteLineLocked(string message)
    {
        ConsoleLogChannel.Writer.TryWrite(message);
    }

    private static async Task RunConsoleLogPumpAsync()
    {
        var reader = ConsoleLogChannel.Reader;
        while (await reader.WaitToReadAsync().ConfigureAwait(false))
        {
            lock (ConsoleLock)
            {
                while (reader.TryRead(out var line))
                {
                    Console.WriteLine(line);
                }
            }
        }
    }

    private static int GetNextAvailablePort(int startingPort)
    {
        var ipGlobalProperties = IPGlobalProperties.GetIPGlobalProperties();
        
        var activeTcpPorts = ipGlobalProperties.GetActiveTcpListeners().Select(l => l.Port);
        var activeUdpPorts = ipGlobalProperties.GetActiveUdpListeners().Select(l => l.Port);

        var activePorts = activeTcpPorts.Concat(activeUdpPorts).ToHashSet();

        var port = startingPort;
        while (activePorts.Contains(port))
        {
            port++;
        }

        return port;
    }

    private static int GetNextAvailablePortBlock(int startingPort, int blockSize)
    {
        var ipGlobalProperties = IPGlobalProperties.GetIPGlobalProperties();

        var activeTcpPorts = ipGlobalProperties.GetActiveTcpListeners().Select(l => l.Port);
        var activeUdpPorts = ipGlobalProperties.GetActiveUdpListeners().Select(l => l.Port);

        var activePorts = activeTcpPorts.Concat(activeUdpPorts).ToHashSet();

        var port = startingPort;
        while (true)
        {
            var blockAvailable = true;
            for (var offset = 0; offset < blockSize; offset++)
            {
                if (activePorts.Contains(port + offset))
                {
                    port = port + offset + 1;
                    blockAvailable = false;
                    break;
                }
            }

            if (blockAvailable)
            {
                return port;
            }
        }
    }

    private static async Task<string?> ReadConsoleLineAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await Task.Run(Console.ReadLine, cancellationToken).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return null;
        }
    }

    private sealed class ConsoleRedrawObserver : IDocumentStateObserver<TaskListState>, IDocumentStateObserver<FleetState>, ICrdtOrchestratorObserver
    {
        public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
        {
            needsRedraw = true;
            return Task.CompletedTask;
        }

        public Task OnTopologyChangedAsync(CancellationToken cancellationToken = default)
        {
            needsRedraw = true;
            return Task.CompletedTask;
        }
    }

    private sealed class LockedConsoleLoggerProvider : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => new LockedConsoleLogger(categoryName);
        public void Dispose() { }
    }

    private sealed class LockedConsoleLogger(string categoryName) : ILogger
    {
        private readonly string shortCategory = categoryName.Split('.').LastOrDefault() ?? categoryName;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
            {
                return;
            }

            if (logLevel < LogLevel.Warning && Volatile.Read(ref isBulkGenerating) == 1 && !string.Equals(shortCategory, "ShowCase", StringComparison.Ordinal))
            {
                return;
            }

            var message = formatter(state, exception);
            if (string.IsNullOrEmpty(message) && exception is null)
            {
                return;
            }

            var logLine = $"[{logLevel.ToString().ToUpperInvariant()}] {shortCategory}: {message}";
            
            if (exception is not null)
            {
                logLine += Environment.NewLine + exception;
            }

            ConsoleLogChannel.Writer.TryWrite(logLine);
        }
    }
}