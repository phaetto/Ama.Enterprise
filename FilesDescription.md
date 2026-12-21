| File Path | Description |
| --- | --- |
| `$/.editorconfig` | No description provided. |
| `$/.github/scripts/Update-NuGetPackages.ps1` | No description provided. |
| `$/.github/workflows/ci.yml` | Added packing and verification steps to ensure `Ama.Enterprise.CRDT.Distributed.Analyzers.dll` is bundled inside the `Ama.Enterprise.CRDT.Distributed` NuGet package alongside the MessagePack analyzer check. |
| `$/.github/workflows/codeql.yml` | No description provided. |
| `$/.github/workflows/publish-preview-to-nuget.yml` | Updated prerelease unlisting step to query the NuGet V3 Registration API for listed-only packages (excluding the newly published preview version) and capped unlisting to the last 10 versions. |
| `$/.github/workflows/publish-release-to-nuget-manual.yml` | Updated release versioning to use user-entered `major_version` and `minor_version` with an automatically generated `YYMMDD` patch number and valid `< 65536` `AssemblyVersion` build/revision numbers. |
| `$/.github/workflows/update-nuget-packages.yml` | No description provided. |
| `$/.gitignore` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers.UnitTests/Ama.Enterprise.CRDT.Distributed.Analyzers.UnitTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers.UnitTests/CrdtReplicaAndMeshConfigurationAnalyzerTests.cs` | Configured `ReferenceAssemblies.Net.Net80` in `CreateTest` to ensure BCL metadata resolution on .NET 10+. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers/Ama.Enterprise.CRDT.Distributed.Analyzers.csproj` | Added `<Features>runtime-async=on</Features>`. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers/CrdtReplicaAndMeshConfigurationAnalyzer.cs` | Updated analyzer rules and invocation analysis to support the unified `AddDistributedCrdtReplica(replicaId, params meshIds)` and `BindCrdtReplica` APIs. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers/IsExternalInit.cs` | Polyfill for `System.Runtime.CompilerServices.IsExternalInit` to support primary constructor `record struct` properties on `netstandard2.0`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/Ama.Enterprise.CRDT.Distributed.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/AntiEntropyAndPullDecompositionTests.cs` | Registered AOT CRDT and JSON contexts for `PullTestDocument` in snapshot pull responder and ephemeral handoff tests. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/AntiEntropyStateSyncIntegrationTests.cs` | Trimmed the registry shard alongside data shards in busy-shard advisory isolation test and hardened debounce/stabilization windows under parallel execution. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/Architecture/StripePipelineDagArchitectureTests.cs` | Added compile-time stripe barrier attribute verification for `IDocumentPromoter` and `IStabilizedRingRebalanceScheduler`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/AssemblyInfo.cs` | Replaced obsolete `CollectionBehavior(DisableTestParallelization = true)` with `[assembly: Parallelization(Mode = ParallelizationMode.None)]`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ClusterMapReduceIntegrationTests.cs` | Updated Map/Reduce test handlers to read `context.Data` without unpacking metadata and added regression tests for on-demand shard hydration before background pulls drain and large-catalog `MemoryCrdtStorage` rebalancing without watchdog stalls. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ClusterStatePersistenceIntegrationTests.cs` | Added end-to-end real-storage GMVV maintenance trimming regression test verifying delta journal operations remain intact for connected and offline peers until `PeerEvictionTtlSeconds` expires. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ClusterTopologyObserverIntegrationTests.cs` | Recorded `IsTopologyAnnouncementOnly` on simulated wire sync envelopes and verified zero full data-shard syncs while inbound backlog deferral is active. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ConcurrencyIntegrationTests.cs` | Updated `MultiShardConcurrencyProvider` to return `Constants.SystemRegistryDocumentId` for `CrdtRegistryState` and `system-document-registry` operations so registry creations do not increment `stress-shard-0`'s version vector. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ConsistentHashShardDistributionManagerIntegrationTests.cs` | Added test verifying hot-path epoch caching avoids redundant `IPeerRegistry` scans and invalidates immediately when topology epochs change. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DeadPeerAndActiveSyncFaultIsolationIntegrationTests.cs` | Drained in-flight setup TCP patches and widened the active heartbeat interval before asserting the `Suspect` transition in `LiveTcpCrdtCluster_WhenSuspectPeerRecoversOnInboundHeartbeat_AutomaticallyReestablishesReplicaMappingAndActiveSync`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DistributedCrdtDocumentDecompositionTests.cs` | Tests covering `ActiveSyncBatchDebouncer`, `SnapshotCausalAdvanceEvaluator`, `DocumentStorageHydrator<TState>`, `IDocumentPostMutationHook<TState>`, and decoupling of `DistributedCrdtDocument<TState>` from registry/orchestrator types. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DistributedCrdtOptionsPresetsTests.cs` | Added tests verifying scope-level System Registry `IShardIdProvider` and `IDocumentIdProvider` decoration across registration orders and scoped provider lifetimes without `IServiceCollection` descriptor mutations. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DocumentDemotionCoordinatorTests.cs` | Registered AOT CRDT and JSON contexts for `DemotionTestState` in own-stripe demotion tests. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DocumentOrchestratorIntegrationTests.cs` | Added integration tests verifying fixed-window active sync throttling under sustained writes and immediate flushing when `ActiveSyncMaxBatchSize` is reached. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DocumentResidencyModeIntegrationTests.cs` | Added `EstimateMemoryFootprint_ShouldNeverUnpackOrTouchLruCache_AndShouldReflectCurrentInMemoryForm` verifying estimation never unpacks or touches the LRU cache and measures only the current in-memory form. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DvvExchangeAndOscillationIntegrationTests.cs` | Flushed node orchestrators inside `NetworkSimulationTracker.DrainAsync` and verified registry DVV convergence after identity reboot before steady-state assertions. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DynamicShardingTopologyIntegrationTests.cs` | Replaced fixed `Task.Delay` assumptions with deterministic workload progress checks across scale-out, blackholed RPC failover, and post-rebalance phases. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/EvictionIntegrationTests.cs` | Registered and resolved shared `MemoryCrdtStorage` via DI. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/GracefulShutdownIntegrationTests.cs` | Increased `ShutdownTimeoutMilliseconds` headroom in ephemeral single-target handoff test to avoid premature timeout under parallel load. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/JournalingAndSnapshottingIntegrationTests.cs` | Added integration test verifying partitioned clock-ordered `MemoryCrdtStorage` out-of-order inserts, range/dot queries, ring-buffer wrap-around trims, and per-document deletion. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/LiveMigrationIntegrationTests.cs` | Replaced fixed `Task.Delay(500)` with `WaitUntilAsync` in `MultiNodeP2pMeshes_LiveGossipOnMeshV1_FlowsThroughMediator_AndBroadcastsToRemoteNodeOnMeshV2_WithoutReversePollution` to reliably await asynchronous `CrdtPatchBroadcaster` delivery from `orchestratorPureV2` to `orchestratorMediatorV2`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/MapReduceDecompositionTests.cs` | Tests covering `MapReduceRoutingPlanner` across all three routing modes, `MapReduceRemoteBatchDispatcher` failover and short-circuit cancellation, and shared `IShardOnDemandHydrator` DI integration. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/MultiReplicaSyncIntegrationTests.cs` | Updated `CrdtMessageWrapper` instantiations to pass the mandatory `SenderReplicaId` parameter. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ObserversIntegrationTests.cs` | Used distinct advancing causal snapshots for acknowledged and fire-and-forget `MergeSnapshotAsync` observer lifecycle assertions. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/OrchestratorDecompositionTests.cs` | Tests covering `ActiveDocumentCatalog`, shared `DocumentPromoter` across orchestrator and topology reconciler, and `StabilizedRingRebalanceScheduler` bounded-deferral coalescing. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ScopeMemoryOverheadIntegrationTests.cs` | Updated pooled buffer reflection assertions to inspect `rentedBuffer` and `bufferLength` on `LruPooledDocumentBufferBase<TState>`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ScopeTopologyProviderIntegrationTests.cs` | Added regression test verifying that relaying patches across meshes from a default host replica scope does not stamp the host replica ID as a wire `ScopeId` or spawn phantom composite scopes. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ShardCatalogIndexAndHotPathTests.cs` | Used Epoch-0 `CrdtTimestamp` values on synthetic remote operations so subsequent local LWW intents advance `Label` during steady-state hot-path verification. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/StripePipelineGuardrailsIntegrationTests.cs` | Held `Monitor` locks on a single dedicated background thread without crossing `await` boundaries in `ShardVersionVectorManagerAndHandoffRegistry_UseDedicatedPrivateLock_NeverLockingOnSharedMapOrDvvInstances`. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Ama.Enterprise.CRDT.Distributed.ShowCase.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Constants.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Models/DeviceStatus.cs` | Data structure representing the status of an IoT device. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Models/FleetMapReduceModels.cs` | Query, accumulator, report, and command DTOs for cluster-wide fleet low-battery search, statistical battery health aggregation, and in-place offline device purging. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Models/FleetState.cs` | Root CRDT document model representing fleet devices status. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Models/ShowCaseCrdtAotContext.cs` | CRDT AOT reflection context mapping types used by the showcase documents. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Models/ShowCaseJsonContext.cs` | Registered Map/Reduce and cluster query DTOs in the showcase AOT JSON context. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Models/TaskItem.cs` | Data structure representing an individual task item. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Models/TaskListState.cs` | Root CRDT document model representing a task list. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Program.cs` | Updated `gen-fleets-serial` to use acknowledged `fleetManager.CreateFleetAsync` before populating devices on the newly created fleet document. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/FleetBatteryAnalyticsMapReduce.cs` | Updated `MapDocumentAsync` to read `context.Data` directly instead of `context.Document.Data`. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/FleetManager.cs` | Added acknowledged `CreateFleetAsync` method. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/IFleetManager.cs` | Added acknowledged `CreateFleetAsync` method to `IFleetManager`. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/ITaskManager.cs` | Added dedicated fire-and-forget methods `CreateTaskListFireAndForgetAsync`, `SetTaskFireAndForgetAsync`, and `RemoveTaskFireAndForgetAsync`. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/PurgeOfflineDevicesMapReduce.cs` | Updated `MapDocumentAsync` to read `context.Data` directly instead of `context.Document.Data`. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/ShowCaseCrdtStorage.cs` | Added optional read-only SQLite seed storage support when creating a brand-new replica database file. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/ShowCaseShardIdProvider.cs` | Updated `GetShardId<T>(CrdtDocument<T>)` to use runtime pattern matching (`document.Data is ...`) instead of `typeof(T)` so boxed `CrdtDocument<object>` calls from `CrdtPatcher` hash to the actual shard instead of colliding on `"shard-0"`. |
| `$/Ama.Enterprise.CRDT.Distributed.ShowCase/Services/TaskManager.cs` | Updated `GetTasksAsync` to use `GetDocumentDataAsync<TaskListState>`. |
| `$/Ama.Enterprise.CRDT.Distributed.TableStorage/Ama.Enterprise.CRDT.Distributed.TableStorage.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.Distributed.TableStorage/Extensions/ServiceCollectionExtensions.cs` | Simplified Table Storage DI extensions to strictly register a single unified scoped storage using `TryAddSingleton` to register default AOT JSON fallbacks safely bridging implementations. |
| `$/Ama.Enterprise.CRDT.Distributed.TableStorage/Models/CrdtTableEntity.cs` | Refactored into a static helper directly mapping chunks onto the dictionary-backed `TableEntity` avoiding reflection-heavy SDK deserialization limits ensuring AOT compatibility. |
| `$/Ama.Enterprise.CRDT.Distributed.TableStorage/Models/TableStorageCrdtOptions.cs` | Added `SeedConnectionString`, `SeedTableName`, and `SeedReplicaId` options to support read-only seed hydration from another table or storage account. |
| `$/Ama.Enterprise.CRDT.Distributed.TableStorage/Services/TableStorageDistributedCrdtStorage.cs` | Exposed `SeedStorage` backed by an internal read-only `TableClient` when seed options are configured. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Constants.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Models/DeviceStatus.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Models/FleetState.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Models/ShowCaseCrdtAotContext.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Models/ShowCaseJsonContext.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Models/ShowCaseNodeContext.cs` | Data structure encapsulating local session boundaries tracking active role and region. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Models/TaskItem.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Models/TaskListState.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Program.cs` | Updated registry inspection in `DrawTopologyAndPeersAsync` to use `GetDataAsync`. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/FleetManager.cs` | Updated `GetDevicesAsync` to use `GetDocumentDataAsync<FleetState>`. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/IFleetManager.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/IRbacScopeAccessEvaluator.cs` | Interface for evaluating role and regional access rules for CRDT scopes and physical P2P node flows. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/ITaskManager.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/RbacMeshRoutingPolicy.cs` | Injected `IRbacScopeAccessEvaluator` via DI to evaluate scope and physical node routing rules. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/RbacScopeAccessEvaluator.cs` | Implementation of `IRbacScopeAccessEvaluator` encapsulating scope role/region parsing and authorization rules. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/RbacScopeTopologyProvider.cs` | Delegated scope role and region authorization checks to the injected `IRbacScopeAccessEvaluator` and removed `IsPeerExpectedAsync`. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/ShowCaseCrdtStorage.cs` | Implemented `LoadSerializedDocumentAsync` and `LoadSerializedDocumentFromAnyShardAsync` over SQLite `Payload` blobs. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/ShowCaseTokenValidator.cs` | Refactored token validator evaluating structured session constraints to resolve Keyed DI construction limits. |
| `$/Ama.Enterprise.CRDT.Distributed.Topology.ShowCase/Services/TaskManager.cs` | Updated `GetTasksAsync` to use `GetDocumentDataAsync<TaskListState>`. |
| `$/Ama.Enterprise.CRDT.Distributed/Ama.Enterprise.CRDT.Distributed.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.Distributed/AssemblyInfo.cs` | Exposes internal members of `Ama.Enterprise.CRDT.Distributed` to `Ama.Enterprise.CRDT.Distributed.IntegrationTests` via `InternalsVisibleTo`. |
| `$/Ama.Enterprise.CRDT.Distributed/Constants.cs` | Global constants for the distributed CRDT module, including the reserved `SystemRegistryDocumentId` (`system-document-registry`). |
| `$/Ama.Enterprise.CRDT.Distributed/Extensions/DistributedCrdtOptionsExtensions.cs` | Simplified all configuration presets to delta-override `UseCommonUsage()` and initialized stripe guardrail and watchdog options cleanly. |
| `$/Ama.Enterprise.CRDT.Distributed/Extensions/DistributedCrdtStorageExtensions.cs` | Extension methods providing centralized `IsPureMemoryStorage` detection that unwraps both `BufferedDistributedCrdtStorageDecorator` and `SeedFallbackDistributedCrdtStorageDecorator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Extensions/DottedVersionVectorExtensions.cs` | Added `AreEqual(DottedVersionVector?, DottedVersionVector?)` overload for structural version vector equality and delegated `ShardVersionVectorMap` value comparison to it. |
| `$/Ama.Enterprise.CRDT.Distributed/Extensions/ServiceCollectionExtensions.cs` | Wrapped `CrdtApplicator`, `ICrdtApplicator`, `IAsyncCrdtApplicator`, and `ICrdtPatcher` alongside `CrdtPatcher` and `IAsyncCrdtPatcher` with `SystemRegistryServiceProvider` so system registry shard/document ID decorators apply regardless of custom provider registration order. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/AllowDetachedStripeDispatchAttribute.cs` | Escape-hatch marker attribute identifying verified detached `Task.Run` / `ExecutionContext.SuppressFlow()` dispatch boundaries from active stripe workers. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ClusterStateSnapshotDto.cs` | Updated to map tombstoned replicas to their eviction timestamp tracking the exact eviction moment for safe cooldown expirations. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CompositeDocumentKey.cs` | Added bounded O(1) allocation-free composite-key formatting and reverse split caching to eliminate transient string allocations on `CrdtRegistryEntry.GetRegistryKey` hot paths. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtAntiEntropyWorkLoadDto.cs` | Added `ActiveSnapshotPullLeases` and `RemainingSnapshotPullItems` properties to report active snapshot pull workload for adaptive anti-entropy throttling. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtCommandPriority.cs` | Enum defining `High`, `Normal`, and `Low` priority lanes for the shard-affinitized command stripe pool. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtDocumentResidencyMode.cs` | Enum defining `Unpacked`, `PackedMetadata`, and `FullySerialized` in-memory residency representations for distributed CRDT documents. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtEvictionRejectionMessage.cs` | Message broadcasted to forcefully reject and re-bootstrap nodes that have been tombstoned by the cluster, preventing amnesia edge cases. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtIntentForwardRequestDto.cs` | Added `DocumentTypeAlias` property to support lazy document instantiation on target shards when direct RPCs outrace registry gossip. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtIntentForwardResponseDto.cs` | Data structure representing the distinct evaluated result bounds of a remote intent proxy execution mapping success statuses securely. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtJournalMode.cs` | Enum defining `Direct`, `InMemoryBuffer`, and `DiskWal` operation journaling strategies. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtJournalTrimResultDto.cs` | Readonly record struct summarizing shard trim counts from a coordinated journal trimming pass. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMaintenanceGcMode.cs` | Enum defining `None`, `SoftOptimizedGen1`, `SoftBackgroundGen2`, and `AggressiveCompactingGen2` garbage collection strategies for the maintenance service. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMapContext.cs` | Updated `CrdtMapContext<TState>` to expose `TState Data` directly alongside `ReadFullDocument()` so Map/Reduce handlers operate on domain data without unpacking metadata in `PackedMetadata` mode. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMapReduceExecutionOutcomeDto.cs` | Internal DTO returned by `ICrdtMapReduceExecutor` for a local batch of evaluated documents. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMapReduceRequestDto.cs` | P2P RPC wire request DTO for `"CrdtMapReduceReq"`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMapReduceResponseDto.cs` | P2P RPC wire response DTO for `"CrdtMapReduceRes"`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMapReduceResultDto.cs` | Result wrapper containing the reduced output of a distributed Map/Reduce job along with execution diagnostics. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMapReduceRoutingMode.cs` | Enum defining `MinimalShardCover`, `PrimaryReplicaOnly`, and `AllReplicas` routing modes for distributed Map/Reduce jobs. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMapReduceScopeDto.cs` | DTO defining optional target shard IDs, target document IDs, routing mode, and partial result failure tolerance for a distributed Map/Reduce job. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMessageWrapper.cs` | Implemented `IEquatable<CrdtMessageWrapper>` using span `SequenceEqual` and `HashCode.AddBytes` on `Payload`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMigrationOptions.cs` | Configuration model for defining source/target replicas, type aliases, concurrency, shard partitioning, and tombstone propagation for live migrations. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMigrationStage.cs` | Enum defining the lifecycle stages (`NotStarted`, `Initializing`, `Backfilling`, `StreamingLive`, `Converged`, `Drained`) of a live CRDT migration bridge. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMigrationStatusDto.cs` | Readonly record struct reporting real-time migration metrics, queue depth, and convergence status. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtPatchMessage.cs` | Implemented `IEquatable<CrdtPatchMessage>` with deep sequence equality and hashing across `Patch.Operations`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtPulledDocumentSnapshotDto.cs` | Wire DTO representing an individual serialized CRDT document snapshot inside a paged shard pull response. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtReadRequestDto.cs` | Added `DocumentTypeAlias` property to support lazy document instantiation on remote read requests. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtReadResponseDto.cs` | DTO returning the isolated serialized materialized CRDT payload natively mapped against an RPC correlation boundary. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtRegistryEntry.cs` | Delegated composite key formatting to `CompositeDocumentKey.Format` and centralized `TryFindEntry` registry lookups. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtRegistryState.cs` | Pooled the `Id` property via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtScopeContext.cs` | Scoped context model tracking `ScopeId`, `HostReplicaId`, and composite `ReplicaId` (`{hostReplicaId}@{scopeId}`). |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtShutdownFlushMode.cs` | Enum defining `JournalOnly`, `JournalAndCheckpoints`, and `FullSyncAndCheckpoint` shutdown persistence strategies. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtSnapshotDataDto.cs` | DTO representing a serialized snapshot payload, avoiding tuple usage across generic bounds. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtSnapshotMessage.cs` | Added optional `ShardDocumentIds` property to carry the sender's expected shard snapshot batch document keys. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtSnapshotPullRequestDto.cs` | P2P RPC wire request DTO for paged receiver-driven shard snapshot pulls (`CrdtSnapshotPullReq`). |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtSnapshotPullResponseDto.cs` | Delegated shard version vector map equality to `DottedVersionVectorExtensions.AreEqual`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtSnapshotPullStatus.cs` | Enum defining `Ok`, `ShardNotAvailable`, and `Busy` admission statuses for paged snapshot pull responses. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtStateSyncMessage.cs` | Delegated shard version vector map equality to `DottedVersionVectorExtensions.AreEqual`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtTopologyReconcileOutcomeDto.cs` | Readonly record struct reporting promotion, demotion, deletion counts, and reconciled topology epoch for a topology reconciliation pass. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DemotedDocumentEntryDto.cs` | Readonly record struct pairing a composite registry key with an active CRDT document scheduled for shard demotion. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DemotedShardHandoffEntryDto.cs` | Readonly record struct storing the retained causal version vector and composite document keys for a locally demoted CRDT shard. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtOptions.cs` | Implemented `IEquatable<DistributedCrdtOptions>` with deep structural equality and hashing across all configuration properties including `ShutdownPosixSignals`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtOptionsValidator.cs` | Added positive boundary validation for `MaxCommandSpawnDepth` and `StripeWatchdogStallThresholdMilliseconds`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtP2pJsonContext.cs` | Registered `CrdtSnapshotPullStatus`, `CrdtPulledDocumentSnapshotDto`, `CrdtSnapshotPullRequestDto`, and `CrdtSnapshotPullResponseDto` for AOT serialization. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtP2pRegistration.cs` | Configuration record mapping a P2P mesh identifier to a local CRDT replica identifier. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtReplicaRegistration.cs` | Configuration record registering a local CRDT replica identifier to be initialized at startup. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtSystemAotContext.cs` | Added `ConcurrentDictionary<string, CrdtRegistryEntry>` to the AOT reflection context for the internal registry state. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtSystemJsonContext.cs` | Added `JournaledOperation` and `CrdtOperation` to the AOT JSON context to support `DiskWriteAheadBuffer` serialization. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DocumentDeltaExtractionResultDto.cs` | Readonly record struct representing extracted incremental delta keys and non-delta state version behavior for document post-mutation hooks. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DocumentMemoryFootprintDto.cs` | Clarified XmlDocs that the footprint reflects the document's current residency form without serializing or unpacking. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DocumentPostMutationMode.cs` | Enum defining `Default`, `QueueDeltaOnly`, and `SuppressInternalNotifications` routing modes for `IDocumentPostMutationHook<TState>`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DocumentPromotionResultDto.cs` | Readonly record struct representing the outcome of resolving, reclaiming, or promoting a local CRDT document into active memory. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DocumentStorageLoadResultDto.cs` | Internal readonly record struct carrying hydrated raw bytes, deserialized or orphaned CRDT documents, and migrated-shard/seed-storage provenance flags. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ForbidFromStripeContextAttribute.cs` | Compile-time marker attribute prohibiting cross-stripe synchronous waits, flush barriers, and acknowledged orchestrator entry points from being called inside stripe workers. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/IntentDeliveryMode.cs` | Enum specifying `Acknowledged` vs `FireAndForget` delivery modes when forwarding operation intents to distributed CRDT shards. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/MapReduceLocalCandidateDto.cs` | Readonly record struct representing a CRDT document candidate scheduled for local Map/Reduce evaluation. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/MapReduceRemoteDispatchOutcomeDto.cs` | Readonly record struct summarizing intermediate accumulators, evaluated counts, contacted peer counts, and short-circuit state from remote Map/Reduce batch dispatch. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/MapReduceRoutingPlanDto.cs` | Readonly record struct containing local and remote execution batches, failover candidate mappings, and unreachable document IDs for a Map/Reduce job. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ObserverCallbackScope.cs` | Readonly record struct scope marking active `AsyncLocal` execution frames with `IsInsideObserverCallback = true` and automatically detaching exited scopes. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/OrchestratorInitializationStage.cs` | Enum defining `NotStarted`, `Initializing`, and `Initialized` lifecycle stages for `ICrdtDocumentOrchestrator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/PooledDocumentCommand.cs` | Grouped optional nested spawn-lineage fields into `SpawnLineageInfo? SpawnLineage` to avoid resetting 7 lineage fields on root depth-0 commands. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/RegistryObserverTriggerMode.cs` | Internal enum controlling whether system registry mutations enqueue delta keys, schedule background delta commands, or suppress orchestrator observer triggers while notifying external state observers. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/RingTopologyEpochDto.cs` | Readonly record struct capturing peer registry, cluster state tracker, and system registry mutation versions for O(1) topology reconciliation guards. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ScopeAccessContext.cs` | Readonly record struct carrying `ScopeId`, `PeerNetworkId`, `MeshId`, and `MessageType` for `IScopeAccessPolicy` evaluations. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/SerializedDocumentCheckpointDto.cs` | Readonly record struct representing a pre-serialized CRDT document checkpoint payload for batch persistence. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ShardGmvvEvaluationDto.cs` | Readonly record struct encapsulating evaluated shard Global Minimum Version Vector (GMVV) bounds and peer participation status. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ShardHydrationResultDto.cs` | Readonly record struct carrying per-shard hydration status and a reusable tracked cluster peer snapshot across a Map/Reduce batch. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/SnapshotPullPeerCandidateDto.cs` | Readonly record struct representing an eligible remote peer candidate and causal score for paged shard snapshot pulls. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/SpawnLineageInfo.cs` | Readonly record struct grouping parent stripe execution metadata and multi-hop command lineage for nested stripe spawns. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/StripeExecutionContextAttribute.cs` | Compile-time marker attribute identifying methods executing on a `DocumentCommandStripePool` worker thread or synchronous observer callback. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/StripeExecutionFrame.cs` | Immutable `readonly record struct` capturing active worker stripe execution metadata, spawn depth, observer state, and lineage formatting. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/TrackedClusterPeerStateDto.cs` | Readonly record struct representing a tracked remote CRDT replica's active network peer ID (if connected) and shard version vector state for GMVV calculation. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/CrdtAntiEntropyCoordinator.cs` | Delegated departing-node ephemeral `MemoryCrdtStorage` shard verification and single-target fallback handoff to `IEphemeralDepartingHandoffCoordinator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/CrdtAntiEntropyService.cs` | Included `ActiveSnapshotPullLeases` and `RemainingSnapshotPullItems` in adaptive anti-entropy backoff interval calculation. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/CrdtSnapshotPullCoordinator.cs` | Delegated source peer scoring, departing-peer preference, and lease load balancing to `ISnapshotPullPeerSelector`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/DemotedShardHandoffRegistry.cs` | Removed `lockSource: true` locking on `DottedVersionVector` instances during `RecordDemotedShard`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/EphemeralDepartingHandoffCoordinator.cs` | Scoped implementation of `IEphemeralDepartingHandoffCoordinator` handling single-copy shard verification and single-target fallback snapshot handoff for pure in-memory replicas. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/ICrdtAntiEntropyCoordinator.cs` | Added `DispatchDepartingNodeHandoffAsync` to coordinate departing DVV advisories and ephemeral `MemoryCrdtStorage` single-target fallback during graceful shutdown. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/ICrdtSnapshotPullCoordinator.cs` | Added `NotifyLocalShardsPromoted` and `NotifyPeerTopologyChanged` to the snapshot pull coordinator contract. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/IDemotedShardHandoffRegistry.cs` | Scoped registry contract retaining demoted shard causal DVVs and document keys so new shard owners can pull stored checkpoints on demand. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/IEphemeralDepartingHandoffCoordinator.cs` | Scoped interface coordinating graceful shutdown shard handoff for departing replicas backed by pure in-memory storage. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/IShardVersionVectorManager.cs` | Changed `SyncRoot` from `object` to a dedicated `System.Threading.Lock`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/ISnapshotPullPeerSelector.cs` | Scoped interface for scoring, load-balancing, and selecting remote source peers for paged shard snapshot pulls. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/ShardVersionVectorManager.cs` | Replaced locking on `replicaContext.ShardVersionVectors` and individual `DottedVersionVector` instances with dedicated private `System.Threading.Lock` instances (`syncRoot` and `pendingSnapshotsLock`). |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/SnapshotPullPeerSelector.cs` | Scoped implementation of `ISnapshotPullPeerSelector` handling causal ahead checks, departing-peer prioritization, active lease counting, and mesh connectivity verification. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/DetachedTaskRunner.cs` | Centralized `[AllowDetachedStripeDispatch]` helper executing detached `Task.Run`, fire-and-forget, and timer creation with `ExecutionContext.SuppressFlow()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/DocumentCommandPipeline.cs` | Unified scope-level pending command accounting across both acknowledged and fire-and-forget commands and exposed the underlying `StripePool` internally for orchestrator pipeline sharing. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/DocumentCommandStripePool.cs` | Decomposed stripe pool to delegate priority queueing to `PriorityStripeQueue`, execution frame and deadlock guardrails to `StripeExecutionGuard`, and stall monitoring/diagnostics to `StripeWatchdogMonitor`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/IDocumentCommandPipeline.cs` | Annotated `EnqueueAndWaitAsync` and `FlushAsync` with `[ForbidFromStripeContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/IDocumentCommandStripePool.cs` | Removed superseded `TrySetObserverCallbackState` method from the stripe pool contract. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/IDocumentCommandTarget.cs` | Annotated `ExecuteCommandInternalAsync` with `[StripeExecutionContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/PriorityStripeQueue.cs` | Three-lane lock-free priority command queue per worker stripe with low-lane fairness quota enforcement and external bounded backpressure. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/StripeExecutionGuard.cs` | Manages `AsyncLocal` stripe execution frames, observer callback scopes, nested command spawn-depth validation, and cross-stripe/observer/initialization-gate deadlock guardrails. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/StripeWatchdogMonitor.cs` | Lock-free background stall watchdog timer and multi-stripe diagnostics dump formatter for `DocumentCommandStripePool`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/CrdtDocumentOrchestrator.cs` | Decomposed orchestrator delegating active document/shard caching and canonical registry lookups to `IActiveDocumentCatalog`, document promotion/reclaim to `IDocumentPromoter`, and ring stabilization debouncing to `IStabilizedRingRebalanceScheduler`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/DistributedCrdtScopeManager.cs` | Migrated idle dynamic scope eviction checkpointing from `GetActiveDocuments()` to `EnumerateActiveDocuments()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/ActiveSyncBatchDebouncer.cs` | Encapsulates fixed-window operation batching, `ActiveSyncMaxBatchSize` immediate flushing, suppressed-flow timer dispatch, and `FlushAsync` draining for active-sync broadcasts. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/CrdtMemoryEstimator.cs` | Migrated `syncRoot` from `object` to `.NET 10` `System.Threading.Lock`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/CrdtPackedBufferLruCache.cs` | Migrated `syncRoot` from `object` to `.NET 10` `System.Threading.Lock`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/FullySerializedDocumentBuffer.cs` | Refactored to inherit from `LruPooledDocumentBufferBase<TState>`, removing duplicated lock, pin, LRU eviction, and pooled byte buffer logic. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/ICrdtDocumentBuffer.cs` | Clarified `EstimateFootprint` XmlDocs that estimation inspects only the current in-memory form without unpacking, deserializing, or altering LRU residency. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/ICrdtMemoryEstimator.cs` | Clarified XmlDocs that memory estimation inspects only the document's current in-memory form without unpacking or serializing. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/ICrdtPackedBufferCacheable.cs` | Added `OnLruVersionAssigned` and `TryEvictFromLruCache` to coordinate versioned non-blocking LRU evictions. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/ICrdtPackedBufferLruCache.cs` | Interface for the O(1) Least Recently Used (LRU) cache managing unpacked state for hot `PackedMetadata` and `FullySerialized` document buffers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/LruPooledDocumentBufferBase.cs` | Abstract base class consolidating re-entrant locking, mutation pinning, versioned deferred LRU cache eviction, and `ArrayPool<byte>` buffer lifecycle for packed and serialized document buffers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/PackedMetadataDocumentBuffer.cs` | Refactored to inherit from `LruPooledDocumentBufferBase<TState>`, removing duplicated lock, pin, LRU eviction, and pooled byte buffer logic. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/Buffers/UnpackedDocumentBuffer.cs` | Migrated `bufferSyncRoot` from `object` (`Monitor`) to `.NET 10` `System.Threading.Lock`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/DistributedCrdtDocument.cs` | Decomposed document container delegating active-sync batching to `ActiveSyncBatchDebouncer`, storage hydration to `DocumentStorageHydrator<TState>`, snapshot advance checks to `SnapshotCausalAdvanceEvaluator`, and registry delta notifications to `IDocumentPostMutationHook<TState>`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/DocumentFactory.cs` | Delegated 4-step serialized document storage lookup to `DocumentStorageHydrator<TState>` and cached `IDocumentPostMutationHook<TState>` once per scope. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/DocumentFactoryRegistry.cs` | Default singleton implementation of `IDocumentFactoryRegistry` caching type-to-alias and alias-to-factory mappings across all scopes. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/DocumentStorageHydrator.cs` | Shared 4-step composite/raw/any-shard, orphaned-document, and read-only seed storage hydration helper used by `DistributedCrdtDocument<TState>` and `DocumentFactory<TState>`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDemotableCrdtDocument.cs` | Replaced blocking cross-stripe demotion preparation with `TryScheduleDemotionOnOwnStripe` for non-blocking own-stripe demotion draining and checkpoint finalization. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDistributedCrdtDocument.cs` | Clarified `EstimateObjectSizeAsync` and `EstimateMemoryFootprintAsync` XmlDocs that estimation never unpacks, serializes, or alters LRU residency. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDocumentFactory.cs` | Factory interface for AOT-friendly creation and deserialization of strongly-typed distributed CRDT document containers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDocumentFactoryRegistry.cs` | Singleton registry interface mapping document state types and string aliases to `IDocumentFactory` instances. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDocumentPostMutationHook.cs` | Optional generic hook interface for extracting incremental delta keys and filtering internal state observers after document mutations. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/RegistryPostMutationHook.cs` | Scoped `IDocumentPostMutationHook<CrdtRegistryState>` implementation extracting registry composite delta keys and routing O(k) reconciliation to `CrdtDocumentOrchestrator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/SnapshotCausalAdvanceEvaluator.cs` | Stateless helper evaluating causal advances across CRDT document metadata, seen exceptions, and shard dotted version vectors. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/SystemRegistryDocumentIdProviderDecorator.cs` | Simplified into a pure immutable `IDocumentIdProvider` decorator without `ServiceDescriptor` activation or `IEnumerable` re-scanning. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/SystemRegistryServiceProvider.cs` | Consolidated System Registry provider decoration into a single scoped `IServiceProvider` wrapper with lock-free fast-path reads and `ResolveOrWrap` reuse. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/SystemRegistryShardIdProviderDecorator.cs` | Simplified into a pure immutable `IShardIdProvider` decorator without `ServiceDescriptor` activation or `IEnumerable` re-scanning. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/ICrdtDocumentOrchestrator.cs` | Exposed `ActiveDocumentCount` and `EnumerateActiveDocuments(bool includeRegistry = true)` on `ICrdtDocumentOrchestrator` to avoid intermediate list allocations. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtCheckpointService.cs` | Used `ICrdtDocumentOrchestrator.EnumerateActiveDocuments` across both concrete and custom orchestrators. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtCompactionService.cs` | Used `ICrdtDocumentOrchestrator.EnumerateActiveDocuments()` directly without concrete downcasting. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtInitializationService.cs` | Replaced `GetActiveDocuments()` allocations with `ActiveDocumentCount` and `EnumerateActiveDocuments()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtJournalFlushService.cs` | Multiplexed WAL batch flushing across active scopes with `PendingCount > 0` instead of spawning permanent per-scope background loops. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtMaintenanceService.cs` | Delegated pure memory storage checks to `IsPureMemoryStorage()` and unified GMVV/threshold journal trimming through `ICrdtJournalTrimService`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtShutdownCoordinator.cs` | Moved public `Dispose()` ahead of private helper methods alongside `System.Threading.Lock` synchronization. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtShutdownService.cs` | Updated `StartAsync` and `StopAsync` to idempotently initialize shutdown signal handlers and execute the scope flush pipeline when running in AOT slim or `IHostedService`-only contexts where `IHostedLifecycleService` methods (`StartingAsync`/`StoppingAsync`) are not invoked. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/DistributedCrdtTelemetry.cs` | Simplified OpenTelemetry counter descriptions and centralized snapshot pull, document, orchestrator, and scope metrics. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/ICrdtShutdownCoordinator.cs` | Added `ShutdownToken` to expose a cancellation token triggered as soon as a shutdown or scope flush begins. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/IDistributedCrdtTelemetry.cs` | Added snapshot pull telemetry recording methods (`RecordSnapshotPullRequestSent`, `RecordSnapshotPullPageMerged`, `RecordSnapshotPullFailover`, and `RecordSnapshotPullBusyRejection`). |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/CrdtMapReduceCoordinator.cs` | Decomposed coordinator delegating candidate discovery and routing modes to `IMapReduceRoutingPlanner`, on-demand shard pulls to `IShardOnDemandHydrator`, and remote RPC fan-out/failover to `IMapReduceRemoteBatchDispatcher`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/CrdtMapReduceExecutor.cs` | Resolved shared scoped `IShardOnDemandHydrator` via DI with per-batch hydration caching instead of instantiating `ShardOnDemandHydrator` directly. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtClusterQuery.cs` | Specialization of `ICrdtMapReduce` where the intermediate accumulator and final result types are identical. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtMapReduce.cs` | Core interface for distributed Map -> Combine -> Reduce computations over in-memory CRDT documents. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtMapReduceCoordinator.cs` | Interface for coordinating distributed Map/Reduce jobs and cluster queries across local and remote CRDT shards. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtMapReduceExecutor.cs` | Internal non-generic AOT execution adapter interface for keyed DI resolution of Map/Reduce handlers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/IMapReduceRemoteBatchDispatcher.cs` | Scoped interface for parallel remote Map/Reduce batch fan-out, early short-circuit cancellation, and multi-round replica failover. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/IMapReduceRoutingPlanner.cs` | Scoped interface for Map/Reduce candidate discovery, routing-mode batch assignment, and connected fallback replica selection. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/IShardOnDemandHydrator.cs` | Scoped interface shared by Map/Reduce coordinator and executor for on-demand hydration of empty locally owned shards behind connected peers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/MapReduceRemoteBatchDispatcher.cs` | Scoped implementation of `IMapReduceRemoteBatchDispatcher` handling concurrent P2P RPC batch dispatch, `CanShortCircuit` cancellation, and retry failover. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/MapReduceRoutingPlanner.cs` | Restricted unreachable-owner remote fallbacks when shard owners are known to connected peers actively advertising the target shard in their tracked version vectors. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ShardOnDemandHydrator.cs` | Promoted to a stateless, thread-safe scoped `IShardOnDemandHydrator` service using caller-scoped `ShardHydrationResultDto` caching across multi-document batches. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/CrdtMigrationBridgeService.cs` | Delegated composite document key raw ID extraction to `CompositeDocumentKey.ExtractRawDocumentId`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/CrdtMigrationManager.cs` | Default implementation of `ICrdtMigrationManager` aggregating status and drain operations across all registered migration bridges. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/ICrdtDocumentMigrator.cs` | Added `previousSourceDocument` parameter to `MigrateDocumentAsync` to support three-way merging during live migrations. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/ICrdtMigrationBridge.cs` | Interface for inspecting status, enqueueing live document changes, and draining a specific migration bridge. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/ICrdtMigrationManager.cs` | Coordinator interface for checking cluster-wide migration convergence and draining all active migration bridges before cutover. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/IClusterStateObserver.cs` | Annotated `OnClusterTopologyChanged` with `[StripeExecutionContext]` and added XmlDoc example. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/ICrdtOrchestratorObserver.cs` | Observer interface notifying subscribers when active CRDT documents are registered, promoted, demoted, or deleted. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/IDocumentPatchObserver.cs` | Added default `FlushAsync` method to `IDocumentPatchObserver`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/IDocumentStateObserver.cs` | Generic observer interface notifying subscribers when a CRDT document state changes. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/MigrationSourceStateObserver.cs` | Resolved `ICrdtMigrationBridge` instances lazily to avoid circular DI resolution when `DistributedCrdtScopeManager` initializes replica scopes in its constructor. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/OrchestratorClusterStateObserver.cs` | Annotated `OnClusterTopologyChanged` with `[StripeExecutionContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/OrchestratorRegistryStateObserver.cs` | Passed `CancellationToken.None` when scheduling fire-and-forget catalog/topology reconciliation from registry observer notifications. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/ActiveDocumentCatalog.cs` | Scoped implementation of `IActiveDocumentCatalog` owning `ActiveDocuments`, `ShardIdCache`, `IShardCatalogIndex` integration, and canonical system registry lookups. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/CrdtRemoteProxyClient.cs` | Eliminated hot-path `IServiceProvider` lookups by constructor-injecting `IScopeMeshResolver`, `IP2pRpcCorrelator`, `IDirectMessageSender`, and `IP2pAlgorithm`, and caching keyed mesh algorithms once per scope. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/CrdtTopologyReconciler.cs` | Delegated active document promotion, in-flight demotion reclamation, handoff DVV restoration, and snapshot pull promotion notifications to the shared `IDocumentPromoter`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/DocumentDemotionCoordinator.cs` | Scoped implementation of `IDocumentDemotionCoordinator` encapsulating in-flight document demotion state, stripe scheduling, handoff DVV recording, and external wait barriers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/DocumentPromoter.cs` | Scoped implementation of `IDocumentPromoter` unifying local document promotion, in-flight demotion reclamation, handoff DVV restoration, and snapshot pull notifications across `CrdtDocumentOrchestrator` and `CrdtTopologyReconciler`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/IActiveDocumentCatalog.cs` | Scoped interface managing active local CRDT documents, shard identifier caching, and canonical system registry lookups. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/ICrdtRemoteProxyClient.cs` | Removed `PushDemotedDocumentSnapshotToTargetPeersAsync` from `ICrdtRemoteProxyClient`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/ICrdtTopologyReconciler.cs` | Annotated stripe reconciliation methods with `[StripeExecutionContext]` and external demotion wait barriers with `[ForbidFromStripeContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/IDocumentDemotionCoordinator.cs` | Scoped interface for coordinating asynchronous in-flight CRDT document demotions across worker stripes. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/IDocumentPromoter.cs` | Scoped interface centralizing local CRDT document promotion, demotion reclamation, handoff DVV restoration, and pull notifications. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/IShardCatalogIndex.cs` | Scoped interface for the O(1) secondary `ShardId -> CompositeKeys` catalog index. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/IStabilizedRingRebalanceScheduler.cs` | Scoped interface scheduling debounced shard ring rebalancing with bounded maximum deferral. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/ShardCatalogIndex.cs` | Thread-safe scoped implementation of `IShardCatalogIndex` providing lock-free fast-path lookups and version-guarded synchronization with the system registry. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/StabilizedRingRebalanceScheduler.cs` | Scoped implementation of `IStabilizedRingRebalanceScheduler` coalescing rapid topology bursts with a 5x bounded deferral cap. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtP2pPayloadHandler.cs` | Consolidated isolated peer relay sends onto `IIsolatedPeerDispatcher`, scope/mesh resolution onto `ScopeMeshResolver`, and DVV cloning onto `DottedVersionVectorExtensions`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtPatchBroadcaster.cs` | Eliminated hot-path `IServiceProvider` lookups by constructor-injecting `IScopeMeshResolver`, `IIsolatedPeerDispatcher`, `IPeerRegistry`, and `IDirectMessageSender`, and caching the circular orchestrator and keyed mesh algorithms once per scope. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtRpcPayloadProcessor.cs` | Delegated inbound `CrdtSnapshotPullReq` processing to `ICrdtSnapshotPullResponder`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtSnapshotPullResponder.cs` | Singleton implementation of `ICrdtSnapshotPullResponder` managing server-side snapshot pull admission slots, catalog-indexed shard candidate resolution, and paged snapshot assembly. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtStateSyncPayloadProcessor.cs` | Added explicit ordinal `IEquatable<>` implementations on internal `SnapshotDispatchKey` and `SnapshotDispatchState` structs and moved private nested types to the end of the file. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtTopologyObserver.cs` | Delegated detached stabilization dispatch to `DetachedTaskRunner.FireAndForget` and scope authorization checks to `ScopeMeshResolver`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/ICrdtRpcPayloadProcessor.cs` | Updated XmlDocs to include `CrdtSnapshotPullReq` and `CrdtSnapshotPullRes` envelope processing. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/ICrdtSnapshotPullResponder.cs` | Interface for handling inbound `CrdtSnapshotPullReq` envelopes with bounded concurrency admission and paged snapshot responses. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/ICrdtStateSyncPayloadProcessor.cs` | Updated XmlDocs to reflect metadata-only topology announcements, contiguous delta patch dispatch, and pull-coordination DVV advisories. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/IIsolatedPeerDispatcher.cs` | Scoped interface for sending direct P2P payloads to remote peers with per-peer timeout isolation and failure-detector reporting. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/IsolatedPeerDispatcher.cs` | Cached mesh-keyed `IFailureDetector` lookups per scope to avoid repeated `GetKeyedService` calls during outbound direct sends. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/DistributedCrdtScopeFactory.cs` | Simplified scope initialization to resolve the scoped `SystemRegistryServiceProvider` directly and removed `DecorateScopeSystemRegistryProviders`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/IDistributedCrdtScope.cs` | Added `IsPinnedHostScope`, `LastActivityTimestamp`, and `TouchActivity()` to track scope lifecycle and activity. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/IDistributedCrdtScopeFactory.cs` | Added `isPinnedHostScope` parameter to `CreateScope(string scopeId, string hostReplicaId, bool isPinnedHostScope = false)`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/IScopeMeshResolver.cs` | Scoped interface for resolving bound P2P mesh IDs, logical/wire scope IDs, and scope-level peer replication authorization. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/ScopeMeshResolver.cs` | Constructor-injected `ReplicaContext`, `CrdtScopeContext`, `IScopeTopologyProvider`, and mesh registrations with O(1) bound-mesh caching to remove hot-path `IServiceProvider` lookups. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ClusterStateTracker.cs` | Migrated `syncRoot` to `Lock` and replaced internal DVV/map cloning helpers with `DottedVersionVectorExtensions.Clone`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ConsistentHashShardDistributionManager.cs` | Migrated `syncRoot` to `Lock`, reused `ScopeMeshResolver.GetBoundMeshIds`, and removed the redundant nested condition in `ResolveTargetsFromSnapshot`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/CrdtEvictionService.cs` | Simplified XmlDocs and metric descriptions on `CrdtEvictionService`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/DefaultScopeTopologyProvider.cs` | Implemented `CanAcceptScopeFromPeerAsync` and `CanReplicateScopeToPeerAsync` directly on `DefaultScopeTopologyProvider`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/IClusterStateTracker.cs` | Added `TopologyVersion` and `GetTrackedPeerStates()` to expose topology epochs and connected/offline peer states for GMVV trimming. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ICrdtEvictionService.cs` | Added `IntentDeliveryMode` overload for `EvictPeersAsync`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/IRingEpochGuardedShardDistributionManager.cs` | Interface indicating whether a shard distribution manager supports peer-registry and cluster-tracker topology epoch guarding, enabling decorators to preserve O(1) epoch fast paths. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/IScopeTopologyProvider.cs` | Removed unused `IsPeerExpectedAsync` method from `IScopeTopologyProvider`, leaving `CanAcceptScopeFromPeerAsync` and `CanReplicateScopeToPeerAsync` as the core contract. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/IShardDistributionManager.cs` | Converted targeted explicit evaluation structures natively executing `ValueTask` dynamically mapping active peer registries asynchronously. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/BufferedDistributedCrdtStorageDecorator.cs` | Replaced internal ValueTuples with `ShardReplicaKey` and `ShardDocumentKey` readonly record structs and delegated raw document ID extraction to `CompositeDocumentKey`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/CrdtJournalTrimService.cs` | Unified scoped implementation of `ICrdtJournalTrimService` providing topology-aware, shard-ring-aware GMVV evaluation and coordinated journal trimming. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/CrdtTrimCoordinator.cs` | Converted `CrdtTrimCoordinator` from a static global lock into an injectable per-node singleton service so parallel test nodes do not block one another. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/CrdtWalCapacityLimiter.cs` | Host-scoped singleton managing bounded WAL capacity semaphores per DI container, eliminating cross-host static semaphore coupling. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/DiskWriteAheadBuffer.cs` | Delegated in-memory queue staging, capacity limiting, and batch signaling to `WriteAheadQueueCore` while retaining sequential disk segment persistence and recovery. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/ICrdtJournalTrimService.cs` | Scoped interface unifying topology-aware, shard-ring-aware GMVV calculation and journal trimming across maintenance and reactive WAL forwarders. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/ICrdtWriteAheadBuffer.cs` | Inherited `IDisposable` alongside `IAsyncDisposable` on `ICrdtWriteAheadBuffer`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/IDistributedCrdtReadOnlyStorage.cs` | New read-only storage contract for hydrating CRDT documents, shard version vectors, cluster state, and journaled operations from a local or remote seed database. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/IDistributedCrdtStorage.cs` | Unified storage and operation journaling contract for distributed CRDT documents, shard version vectors, and cluster state. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/InMemoryWriteAheadBuffer.cs` | Refactored into a thin wrapper delegating queue staging, backpressure, and batch reads to `WriteAheadQueueCore`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/MemoryCrdtStorage.cs` | Partitioned in-memory journal operations by `(ShardId, OriginReplicaId)` using clock-ordered ring buffers for binary-searched range/dot queries and front-pointer GMVV trims without full-shard copies. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/SeedFallbackDistributedCrdtStorageDecorator.cs` | Decorator pairing a primary `IDistributedCrdtStorage` with a read-only `IDistributedCrdtReadOnlyStorage` seed provider. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/StorageJournalForwarder.cs` | Simplified XmlDocs, metric descriptions, and comments on `StorageJournalForwarder`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/WriteAheadQueueCore.cs` | Internal shared capacity-bounded lock-free queue and asynchronous batch-signaling core used by `InMemoryWriteAheadBuffer` and `DiskWriteAheadBuffer`. |
| `$/Ama.Enterprise.CRDT.MessagePack.IntegrationTests/Ama.Enterprise.CRDT.MessagePack.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.MessagePack.IntegrationTests/Models/IntegrationTestModels.cs` | Added `ConcurrentDictionaryModel` to test `ConcurrentDictionary<TKey, TValue>` AOT MessagePack serialization. |
| `$/Ama.Enterprise.CRDT.MessagePack.IntegrationTests/Services/MessagePackSerializerIntegrationTests.cs` | Added integration test verifying `ConcurrentDictionary<TKey, TValue>` serialization and deserialization. |
| `$/Ama.Enterprise.CRDT.MessagePack.IntegrationTests/Services/TolerantReaderIntegrationTests.cs` | Integration tests validating standard STJ contextual mappings and MessagePack arrays tracking tolerant reader capabilities and executing DI resolutions. |
| `$/Ama.Enterprise.CRDT.MessagePack.SourceGenerators.UnitTests/Ama.Enterprise.CRDT.MessagePack.SourceGenerators.UnitTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.MessagePack.SourceGenerators.UnitTests/Architecture/KnownContextsArchitectureTests.cs` | No description provided. |
| `$/Ama.Enterprise.CRDT.MessagePack.SourceGenerators/Ama.Enterprise.CRDT.MessagePack.SourceGenerators.csproj` | Added `<Features>runtime-async=on</Features>`. |
| `$/Ama.Enterprise.CRDT.MessagePack.SourceGenerators/Generators/MessagePackFormatterGenerator.cs` | Updated generated MessagePack deserializers to pool deserialized `string` properties and constructor arguments via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.CRDT.MessagePack.UnitTests/Ama.Enterprise.CRDT.MessagePack.UnitTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.MessagePack.UnitTests/Formatters/CrdtPolymorphicMessagePackFormatterTests.cs` | Unit tests for `CrdtPolymorphicMessagePackFormatter` verifying array formatting logic and unregistered polymorphic bounds throwing. |
| `$/Ama.Enterprise.CRDT.MessagePack.UnitTests/Formatters/CrdtPolymorphicMessagePackRegistryTests.cs` | Unit tests verifying generic AOT delegate caching and resolution bounded in CrdtPolymorphicMessagePackRegistry. |
| `$/Ama.Enterprise.CRDT.MessagePack.UnitTests/Models/TestModel.cs` | Test model simulating a binary serializable DTO utilizing `MessagePackObject` annotations. |
| `$/Ama.Enterprise.CRDT.MessagePack.UnitTests/Services/MessagePackCrdtSerializerTests.cs` | Appended structural serialization boundaries verifying `byte[]` arrays convert to MessagePack BIN formats rather than polymorphic generics. |
| `$/Ama.Enterprise.CRDT.MessagePack/Ama.Enterprise.CRDT.MessagePack.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.MessagePack/Extensions/ServiceCollectionExtensions.cs` | Dependency injection extensions bootstrapping the decoupled custom `MessagePackCrdtSerializer` instance globally. Exposed `params` overload bridging multi-assembly mapped bounds and chaining execution fallback boundaries. |
| `$/Ama.Enterprise.CRDT.MessagePack/Formatters/CrdtPolymorphicMessagePackFormatter.cs` | Pooled polymorphic type discriminators and deserialized string payloads via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.CRDT.MessagePack/Formatters/CrdtPolymorphicMessagePackRegistry.cs` | Centralized registry caching typed AOT polymorphic serialization delegates for MessagePack. |
| `$/Ama.Enterprise.CRDT.MessagePack/MessagePackCrdtSerializer.cs` | Replaced `bytes.ToArray()` allocations in `DeserializeFromBytes` with `ArrayPool<byte>.Shared` buffers. |
| `$/Ama.Enterprise.FeatureFlags.IntegrationTests/Ama.Enterprise.FeatureFlags.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.FeatureFlags.IntegrationTests/Services/FeatureFlagDomainIntegrationTests.cs` | Added test assertions verifying that identically named feature flags across different product/tenant documents do not overwrite one another in `GetAllFlagsAsync`. |
| `$/Ama.Enterprise.FeatureFlags.ShowCase/Ama.Enterprise.FeatureFlags.ShowCase.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.FeatureFlags.ShowCase/Program.cs` | Redrew feature flags immediately after `set` and `del` commands, observed `CrdtRegistryState` changes for cross-shard redraws, and lowered showcase `GossipInterval` to 250ms. |
| `$/Ama.Enterprise.FeatureFlags.ShowCase/start-azurite.bat` | Windows batch script that automatically discovers and executes natively installed Azurite instances (via Visual Studio or NPM) bypassing Docker requirements, explicitly detached via PowerShell to prevent MSBuild hangs. |
| `$/Ama.Enterprise.FeatureFlags/Ama.Enterprise.FeatureFlags.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.FeatureFlags/Constants.cs` | Removed `GlobalDocumentId` and `DefaultScope`; updated `GetDocumentId(productId, tenantId)` to require non-empty `productId` and `tenantId`. |
| `$/Ama.Enterprise.FeatureFlags/Extensions/ServiceCollectionExtensions.cs` | Removed `FeatureFlagBootstrapper` registration as feature flag documents are now lazily created per product and tenant shard. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlag.cs` | Represents a single enterprise feature flag in the system incorporating audit and ownership structures. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagAudit.cs` | Audit trace structure tracking temporal modifications for a specific feature flag. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagMetadata.cs` | Metadata structure encapsulating enterprise multi-tenancy and product domain boundaries. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagOwnership.cs` | Ownership details specifying team contact routing for a feature flag. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagQueryDto.cs` | Request DTO for filtering feature flags by product and tenant across sharded cluster documents. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagQueryResultDto.cs` | Result DTO containing aggregated feature flags collected across sharded product and tenant documents. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagState.cs` | Defaulted `Id` to `string.Empty` instead of a global singleton document ID. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagsCrdtAotContext.cs` | Registered `FeatureFlagQueryDto` and `FeatureFlagQueryResultDto` in the AOT reflection context. |
| `$/Ama.Enterprise.FeatureFlags/Models/FeatureFlagsJsonContext.cs` | Registered `FeatureFlagQueryDto` and `FeatureFlagQueryResultDto` in the AOT JSON serialization context. |
| `$/Ama.Enterprise.FeatureFlags/Services/FeatureFlagClusterQuery.cs` | Updated `MapDocumentAsync` to read `context.Data` directly instead of `context.Document.Data`. |
| `$/Ama.Enterprise.FeatureFlags/Services/FeatureFlagCrdtManager.cs` | Updated flag and registry reads to use `GetDocumentDataAsync<FeatureFlagState>` and `Registry.GetDataAsync`. |
| `$/Ama.Enterprise.FeatureFlags/Services/FeatureFlagStateObserver.cs` | Suppressed `ExecutionContext` flow around detached `Task.Run` domain observer notifications so background feature flag callbacks do not inherit active stripe or observer execution frames. |
| `$/Ama.Enterprise.FeatureFlags/Services/IFeatureFlagCrdtManager.cs` | Updated contract to require `productId` and `tenantId` on `SetFlagAsync`, `RemoveFlagAsync`, and `GetFlagsAsync`, plus `GetAllFlagsAsync` for cluster-wide queries. |
| `$/Ama.Enterprise.FeatureFlags/Services/IFeatureFlagStateObserver.cs` | Dedicated Feature Flag domain observer contract enabling consumer systems explicitly routing decoupled tracking dynamically perfectly securely. |
| `$/Ama.Enterprise.Licensing.UnitTests/Ama.Enterprise.Licensing.UnitTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.Licensing.UnitTests/Services/CertificateLoaderTests.cs` | Unit tests verifying certificate loading capabilities from multiple inputs evaluating null constraints and cryptographic formats. |
| `$/Ama.Enterprise.Licensing.UnitTests/Services/HonorLicenseManagerTests.cs` | Evaluates generic honor checks mapping cryptography bounds. Updated constructor payloads mapping new structural bounds matching the expanded payload fields evaluating assertions. |
| `$/Ama.Enterprise.Licensing/Ama.Enterprise.Licensing.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.Licensing/Extensions/ServiceCollectionExtensions.cs` | Redesigned configuration pipeline splitting Open Source and Enterprise declarations into distinct APIs. Applied `[UnsupportedOSPlatform("browser")]` to the Enterprise configuration to enforce compile-time compiler warnings/errors on Blazor WebAssembly. |
| `$/Ama.Enterprise.Licensing/Models/DeclaredLicenseType.cs` | Enum defining user choices for license declaration (OpenSource, Enterprise, Unknown). |
| `$/Ama.Enterprise.Licensing/Models/LicenseOptions.cs` | Configuration structure holding license strings and extended options. Adjusted `DeclaredLicenseType` to utilize an internal set preventing external bypasses to the DI assignment bounds. |
| `$/Ama.Enterprise.Licensing/Models/LicensePayload.cs` | DTO representing the parsed JSON structure contained within an Enterprise license cryptographic payload defining boundaries. Added expanded fields such as LicenseId, ExpirationDate, Tier, and MaxNodes. |
| `$/Ama.Enterprise.Licensing/Models/LicensingJsonContext.cs` | Source-generated AOT JSON serialization context ensuring parsing for licensing JSON payload structures. |
| `$/Ama.Enterprise.Licensing/Services/CertificateLoader.cs` | Simplified embedded resource loading explicitly dropping `.pfx` bounds, supporting only public `.cer` structures securely. |
| `$/Ama.Enterprise.Licensing/Services/HonorLicenseManager.cs` | Implementation evaluating honor-based constraints. Refactored null assignments into a cleaner `SetLicenseState` method bypassing redundant code lines and mapping the expanded payload fields. |
| `$/Ama.Enterprise.Licensing/Services/ICertificateLoader.cs` | Removed password parameter from `LoadFromEmbeddedResource` to enforce public-only embedded certificates. |
| `$/Ama.Enterprise.Licensing/Services/ILicenseManager.cs` | Interface separating generic honor-based logic capabilities avoiding tightly coupled bounds. Added explicit getters matching the expanded structured bounds. |
| `$/Ama.Enterprise.Licensing/Services/LicenseStartupService.cs` | Starts up evaluations executing internal generic licensing checks. |
| `$/Ama.Enterprise.Licensing/ama-license.cer` | No description provided. |
| `$/Ama.Enterprise.Monitoring.Cli/Ama.Enterprise.Monitoring.Cli.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.Monitoring.Cli/Program.cs` | Refactored internal architecture mapping UI generation explicitly bounded to modular distinct generic boundaries decoupled from program setups traversing dependencies explicitly. |
| `$/Ama.Enterprise.Monitoring.Cli/Services/IUserInterfaceOrchestrator.cs` | Contract decoupling terminal GUI orchestrations avoiding inline Program allocations and generic boundaries. |
| `$/Ama.Enterprise.Monitoring.Cli/Services/UserInterfaceOrchestrator.cs` | Implements CLI user interface initializations managing standard generic window layouts. |
| `$/Ama.Enterprise.Monitoring.Cli/UI/CommandPane.cs` | Terminal UI frame evaluating input controls decoupling internal commands traversing text inputs. |
| `$/Ama.Enterprise.Monitoring.Cli/UI/DashboardPane.cs` | Terminal UI frame managing the dashboards generic bounds. |
| `$/Ama.Enterprise.Monitoring.Cli/UI/MainWindow.cs` | Standard application main layout structure binding command inputs. |
| `$/Ama.Enterprise.Monitoring/Ama.Enterprise.Monitoring.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.Monitoring/Constants.cs` | Global constants for the monitoring module, defining default identifiers. |
| `$/Ama.Enterprise.Monitoring/Extensions/ServiceCollectionExtensions.cs` | Updated `AddMonitoringMesh` builder transparently executing explicit internal MessagePack pipeline executions mapping injected DI delegations decoupled. |
| `$/Ama.Enterprise.Monitoring/Models/MonitoringOptions.cs` | Added explicit decoupled properties `UseBinarySerialization` and `ConfigureBinarySerialization` exposing format orchestration hooks directly within the monitoring DI bounds. |
| `$/Ama.Enterprise.Monitoring/Services/WebRtcMonitoringBootstrapper.cs` | Background hosted service managing automatic out-of-band WebRTC signaling connections discovering a central monitoring aggregator node. |
| `$/Ama.Enterprise.P2p.AspNetCore.IntegrationTests/Ama.Enterprise.P2p.AspNetCore.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.AspNetCore.IntegrationTests/Models/AspNetCoreDiscoveryTargetTests.cs` | Replaced retired `AspNetCoreDiscoveryTarget` tests with `AspNetCoreHandshakeOptions` and `AspNetCorePeerHandshaker` `HandshakeAddress` advertisement, normalization, and scheme filtering tests. |
| `$/Ama.Enterprise.P2p.AspNetCore.IntegrationTests/Services/AspNetCorePeerDiscoveryIntegrationTests.cs` | Migrated discovery integration tests to `StaticPeerDiscovery` + `AspNetCorePeerHandshaker` across Standalone HTTP/HTTPS, Integrated mode, 3-node multi-target convergence, one-way bidirectional registration, and custom reverse-proxy path prefixes. |
| `$/Ama.Enterprise.P2p.AspNetCore.IntegrationTests/Services/AspNetCorePeerHandshakeIntegrationTests.cs` | Migrated direct handshake integration tests to `HandshakeAddress` (bare `host:port` and full HTTP/HTTPS URLs) and added an inbound authentication rejection test. |
| `$/Ama.Enterprise.P2p.AspNetCore.IntegrationTests/Services/AspNetCoreTransportIntegrationTests.cs` | Upgraded end-to-end multi-mesh generic routing tests evaluating ASP.NET Core and Standalone structures. |
| `$/Ama.Enterprise.P2p.AspNetCore/Ama.Enterprise.P2p.AspNetCore.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.AspNetCore/Extensions/AspNetCoreDiscoveryServiceCollectionExtensions.cs` | Injected `IPeerRegistry` into `AspNetCorePeerDiscovery` for bidirectional inbound peer registration. |
| `$/Ama.Enterprise.P2p.AspNetCore/Extensions/EndpointRouteBuilderExtensions.cs` | Refactored ASP.NET Core endpoint routing to use `RequestDelegate` handlers extracting routing context, resolving AOT serialization and trimming warnings. |
| `$/Ama.Enterprise.P2p.AspNetCore/Extensions/ServiceCollectionExtensions.cs` | Removed `IPeerRegistry` injection from `AspNetCoreTransport` DI registration. |
| `$/Ama.Enterprise.P2p.AspNetCore/Models/AspNetCoreHandshakeOptions.cs` | Added optional `AdvertisedAddress` and `AdvertisedHost` properties for advertising public HTTP/HTTPS handshake URLs. |
| `$/Ama.Enterprise.P2p.AspNetCore/Models/AspNetCoreHostingMode.cs` | Determines whether the ASP.NET Core P2P transport relies on the host application's HTTP pipeline routed via MapP2pMeshEndpoints() or spins up an isolated Standalone Kestrel web server decoupled internally. |
| `$/Ama.Enterprise.P2p.AspNetCore/Models/AspNetCoreJsonContext.cs` | Generates isolated interoperability processing structured models. Appended Kestrel bounds resolving AOT serialization bounds. |
| `$/Ama.Enterprise.P2p.AspNetCore/Models/AspNetCorePeerEndpoint.cs` | Identifies and bridges standard inbound external mapping boundaries and routed ports. |
| `$/Ama.Enterprise.P2p.AspNetCore/Models/AspNetCoreTransportOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound HTTP transport requests. |
| `$/Ama.Enterprise.P2p.AspNetCore/Models/HttpPayloadProcessResult.cs` | Enumeration identifying deterministic HTTP processing outcomes. Consolidated from removed Http.Core package. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/AspNetCoreTransport.cs` | Migrated outbound HTTP wire framing onto `PooledByteBufferWriter` and `ReadOnlyMemoryContent` to eliminate intermediate byte array allocations. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/AspNetCoreTransportListener.cs` | Refactored standalone listener initialization formatting standard library path constraints guaranteeing distinct execution spaces. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/Discovery/AspNetCorePeerHandshaker.cs` | Migrated to `HandshakeAddress` supporting full HTTP/HTTPS URLs and bare `host:port` targets, disposed `HttpClient`, used zero-copy `MemoryStream.TryGetBuffer` span deserialization with `RequestAborted`, and authenticated inbound peers before returning `200 OK`. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/HttpInboundDispatcher.cs` | Delegated protocol header version checks and inbound payload decoding/validation to `Constants.IsMajorVersionCompatible` and `InboundPayloadValidator`. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/IHttpInboundDispatcher.cs` | Contract decoupling generic abstract HTTP routing frameworks. Consolidated from removed Http.Core package. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/CertificateNetworkIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/Handlers/TestMessageHandler.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/Models/TestNode.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/P2pAdvancedIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/P2pNetworkIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/P2pVersioningIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/PushPullGossipIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/QuicNetworkIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/SessionRoutingIntegrationTests.cs` | Updated `CreateSessionNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/TcpNetworkIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/UdpNetworkIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/UdpPeerDiscoveryIntegrationTests.cs` | Added integration test verifying `StaticPeerDiscovery` paired with `UdpPeerHandshaker` and bidirectional registration. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/WireEncryptionIntegrationTests.cs` | Updated `CreateTestNode` to resolve `IP2pAlgorithm` as a keyed service per `TestMeshId`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Ama.Enterprise.P2p.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Architecture/VersioningArchitectureTests.cs` | Architectural tests that parse the CI/CD deployment files ensuring specific deployed versions possess test coverage. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Discovery/DnsPeerDiscoveryIntegrationTests.cs` | Migrated DNS discovery integration tests to `IPeerHandshakeCoordinator` and `HandshakeAddress`, and added an end-to-end `DnsPeerDiscovery` + `UdpPeerHandshaker` test. |
| `$/Ama.Enterprise.P2p.Mqtt.IntegrationTests/Ama.Enterprise.P2p.Mqtt.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.Mqtt.IntegrationTests/Services/MqttPeerDiscoveryIntegrationTests.cs` | Removed legacy `HandshakePort` configuration, asserted zero IP/port `mqtt://` handshake addresses, and added tests for explicit `LocalTargetId`, `StaticPeerDiscovery` + `MqttPeerHandshaker`, and cross-protocol `MqttPeerDiscovery` + `UdpPeerHandshaker`. |
| `$/Ama.Enterprise.P2p.Mqtt.IntegrationTests/Services/MqttTransportIntegrationTests.cs` | Integration tests verifying end-to-end MQTT transport functionality evaluating isolated inbound subscriptions. |
| `$/Ama.Enterprise.P2p.Mqtt/Ama.Enterprise.P2p.Mqtt.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.Mqtt/Extensions/MqttDiscoveryServiceCollectionExtensions.cs` | Updated `AddMqttPeerDiscovery` to inject keyed `IPeerHandshakeCoordinator` and pooled mesh IDs via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p.Mqtt/Extensions/ServiceCollectionExtensions.cs` | Removed `IPeerRegistry` injection from `MqttTransport` DI registration. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttDiscoveryJsonContext.cs` | JSON serialization context for Phase 1 and Phase 2 generic discovery primitives in MQTT. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttDiscoveryMessage.cs` | Replaced `IpAddress` and `HandshakePort` with opaque `HandshakeAddress` string. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttDiscoveryOptions.cs` | Configuration options for tuning active MQTT peer discovery broadcast intervals and topic suffixes. Now decoupled from the generic MQTT transports, providing isolated broker connection settings for discovery architectures. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttHandshakeMessage.cs` | Data structure representing the Phase 2 MQTT network handshake payload exchange. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttHandshakeOptions.cs` | Replaced `HandshakePort` pseudo-port with optional `LocalTargetId` for `mqtt://{targetId}` routing. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttJsonContext.cs` | Source-generated AOT JSON serialization context for the MQTT endpoint model structure. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttPeerEndpoint.cs` | Inherited PeerEndpoint model representing an isolated MQTT destination node defined by its internal client identity identifier. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttRoutingEndPoint.cs` | Custom end point representing an MQTT routing target identifying a client. |
| `$/Ama.Enterprise.P2p.Mqtt/Models/MqttTransportOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound MQTT publish operations. |
| `$/Ama.Enterprise.P2p.Mqtt/Services/Discovery/MqttPeerDiscovery.cs` | Migrated to advertise `HandshakeAddress`, removed local IP probing, and delegated active and reverse Phase 2 handshakes to `IPeerHandshakeCoordinator`. |
| `$/Ama.Enterprise.P2p.Mqtt/Services/Discovery/MqttPeerHandshaker.cs` | Migrated to `mqtt://{targetId}` `HandshakeAddress` locators, removed local IP probing, and authenticated inbound peers before replying. |
| `$/Ama.Enterprise.P2p.Mqtt/Services/IMqttClientManager.cs` | Interface establishing lifecycle controls for individual MQTT client subscriptions and active payloads publications. |
| `$/Ama.Enterprise.P2p.Mqtt/Services/MqttClientManager.cs` | Updated to isolate topic subscriptions and client connection IDs by injecting the `meshId`, preventing cross-mesh broker collisions. |
| `$/Ama.Enterprise.P2p.Mqtt/Services/MqttTransport.cs` | Removed `IPeerRegistry` and `RemoveDeadPeerAsync`, and distinguished publish timeouts (`TimeoutException`) from caller cancellations. |
| `$/Ama.Enterprise.P2p.Mqtt/Services/MqttTransportListener.cs` | Extracted the deserialization bridging directly via generic decoders handling incoming payloads. |
| `$/Ama.Enterprise.P2p.Telemetry.Cli/Ama.Enterprise.P2p.Telemetry.Cli.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.Telemetry.Cli/Program.cs` | Refactored internal architecture replacing `Spectre.Console` bounds with `Terminal.Gui` structural mappings. Addressed UI framerate stuttering by shifting string building and data sorting to background threads avoiding blocking UI capabilities, while standardizing single-assignment `IList<string>` data sources circumventing layout recalculation storms present in `ObservableCollection`. Enforced standard coding practices removing prefixed fields, introducing null guard checks, and utilizing interfaces. |
| `$/Ama.Enterprise.P2p.Telemetry.IntegrationTests/Ama.Enterprise.P2p.Telemetry.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.Telemetry.IntegrationTests/Services/TelemetryNetworkIntegrationTests.cs` | Updated to test custom meter boundaries by asserting on custom metric scopes configurations. |
| `$/Ama.Enterprise.P2p.Telemetry.UnitTests/Ama.Enterprise.P2p.Telemetry.UnitTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.Telemetry.UnitTests/Services/ClusterMetricsAggregatorTests.cs` | Unit tests validating the `ClusterMetricsAggregator` tracking time series histories calculating deltas avoiding logic errors. Appended verification bounds securing standard behavior mappings across Histograms, UpDownCounters, and monotonic metric bounds. |
| `$/Ama.Enterprise.P2p.Telemetry/Ama.Enterprise.P2p.Telemetry.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.Telemetry/Constants.cs` | Defines the core meter names evaluated by the telemetry network listeners isolating generic algorithms. |
| `$/Ama.Enterprise.P2p.Telemetry/Extensions/ServiceCollectionExtensions.cs` | Updated DI to map singletons for the `TelemetryPushProtocol` ensuring generic instance isolation matching background network hooks. |
| `$/Ama.Enterprise.P2p.Telemetry/Models/ClusterMetricAggregation.cs` | Data structure representing the computed aggregated statistics for a specific metric across a cluster of nodes. |
| `$/Ama.Enterprise.P2p.Telemetry/Models/MetricSnapshotDto.cs` | Pooled `Name` and `Type` strings via `CrdtStringPool.Shared` in constructor and `init` accessors. |
| `$/Ama.Enterprise.P2p.Telemetry/Models/MetricTagDto.cs` | Pooled `Key` and `Value` strings via `CrdtStringPool.Shared` in constructor and `init` accessors. |
| `$/Ama.Enterprise.P2p.Telemetry/Models/TelemetryJsonContext.cs` | AOT generic bindings resolving metric serialization evaluating pure DTO constraints. |
| `$/Ama.Enterprise.P2p.Telemetry/Models/TelemetryOptions.cs` | Updated to expose tracking configuration enabling generic meter dimension scopes via an `IEquatable` bounds implementation. |
| `$/Ama.Enterprise.P2p.Telemetry/Models/TelemetryPayloadDto.cs` | Appended `MagicHeader` constant enabling fast-path binary stream identification prior to entering deserialization pipelines. |
| `$/Ama.Enterprise.P2p.Telemetry/Services/ClusterMetricsAggregator.cs` | Pooled repeatable metric names, metric types, tag keys/values, and composite metric keys using `ICrdtStringPool`. |
| `$/Ama.Enterprise.P2p.Telemetry/Services/IClusterMetricsAggregator.cs` | Contract for aggregating cluster-wide telemetry metrics across active nodes tracking mathematical trends. |
| `$/Ama.Enterprise.P2p.Telemetry/Services/ITelemetryAggregator.cs` | Interface for centrally aggregating and retrieving in-memory telemetry network states. |
| `$/Ama.Enterprise.P2p.Telemetry/Services/TelemetryAggregator.cs` | Removed post-creation mutation of `init`-only metric properties now that `MetricSnapshotDto` and `MetricTagDto` pool strings upon construction. |
| `$/Ama.Enterprise.P2p.Telemetry/Services/TelemetryForwarderService.cs` | Prepended the fixed `MagicHeader` bytes to outgoing metric broadcasts ensuring compatibility with the fast-path telemetry boundary evaluation mechanism. |
| `$/Ama.Enterprise.P2p.Telemetry/Services/TelemetryPayloadHandler.cs` | Implemented binary header slicing, evaluating payloads for magic bytes and dropping unknown streams, bypassing heavy `MessagePackSerializationException` CPU spikes. |
| `$/Ama.Enterprise.P2p.Telemetry/Services/TelemetryPushAlgorithm.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.UnitTests/Ama.Enterprise.P2p.UnitTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.UnitTests/Models/Core/HandshakeAddressTests.cs` | Added WebSocket (`ws`/`wss`) default-port and path-normalization coverage for `HandshakeAddress`. |
| `$/Ama.Enterprise.P2p.UnitTests/Models/Core/P2pCoreModelsEqualityTests.cs` | Unit tests verifying deterministic `IMeshMessage.MessageId` contract, `PeerNode` and `PeerHandshakePayload` `readonly record struct` equality/serialization, `SessionAuthenticatorOptions` equality and registration tracking, and strengthened `GetHashCode()` on `CertificateAuthenticatorOptions` and `GossipMessage`. |
| `$/Ama.Enterprise.P2p.UnitTests/Models/P2pOptionsValidatorsTests.cs` | Added validation coverage for `UdpTransportOptions.MaxConcurrentDatagrams`. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Algorithms/BoundedTtlCacheAndGossipAlgorithmTests.cs` | Updated `PushPullGossipAlgorithm` unit test to mock `IPeerRegistry.TryGetPeerAsync` and construct `PeerNode` with its two-parameter `readonly record struct` constructor. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/InMemoryPeerRegistryTests.cs` | Added unit tests covering mesh-partitioned O(1) `TryGetPeerAsync` and `TryGetPeerByEndpointAsync` lookups, endpoint takeover, default interface fallbacks, `DirectMessageSender`, and `PolicyEnforcingTransportRouter`. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/InMemoryPeerSessionRegistryTests.cs` | Unit tests verifying per-mesh sliding `SessionEvictionTimeout`, proactive periodic sweeping of inactive and token-expired sessions, `IPeerTopologyObserver` immediate departure eviction, and DI registration. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/InboundPayloadValidatorTests.cs` | Unit tests covering allocation-free `Constants.IsMajorVersionCompatible`, `Constants.TryParseMajorVersion`, `InboundPayloadValidator`, and `P2pHostedService` inbound filtering. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/MeshWireEncoderTests.cs` | Unit tests covering `MeshWireEncoder` key caching, `IOptionsMonitor.OnChange` invalidation, bounded `AesGcm` pooling, stream-direct `IBufferWriter<byte>` encoding, concurrency under live key rotation, and `PooledByteBufferWriter`. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/MessageDispatcherTests.cs` | Updated `ApplicationPayloadDispatcher` constructor tests and added `DispatchAsync` null/whitespace `meshId` guard tests. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/P2pLifecycleServicesTests.cs` | Kept active peer outbound timestamps refreshed during health monitor polling to deterministically verify idle-only heartbeat suppression. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/P2pParameterGuardsAndRpcCorrelatorTests.cs` | Unit tests covering null/empty parameter guards across P2P DI extensions and core services, as well as `P2pRpcCorrelator` validation and `TimeoutException` handling. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/PeerHandshakeCoordinatorTests.cs` | Used struct object initialization to test inbound handshake rejection when a `PeerNode` carries a null endpoint. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/PeerHealthReporterTests.cs` | Unit tests covering `PeerHealthReporter`, `IFailureDetector.ForgetPeer`, `IPeerRegistry.TryUpdatePeerStatusAsync` default and in-memory implementations, and keyed DI registration. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/RandomPeerSelectorTests.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/TimeBasedFailureDetectorTests.cs` | Replaced wall-clock `Task.Delay` waits with deterministic monotonic `TimeProvider` unit tests and added coverage verifying immunity to forward and backward NTP/VM wall-clock skew. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Discovery/DnsPeerDiscoveryTests.cs` | Added SRV zero-port, WebSocket scheme, unbracketed IPv6, invalid bracketed IPv4, wildcard host, and URL out-of-range port tests for `DnsDiscoveryTarget`. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Discovery/StaticPeerDiscoveryTests.cs` | Updated `StaticPeerDiscovery` unit tests to verify batch discovery orchestration through `PeerHandshakeCoordinator.HandshakeBatchAsync`. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/ListenerAndUdpDiscoveryConcurrencyTests.cs` | Registered `P2pJsonSerializerContext.Default` in `CreateSerializer()` for AOT JSON serialization of UDP discovery and handshake payloads. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/P2pHostedServiceEpic2Tests.cs` | Added unit tests verifying heterogeneous multi-mesh keyed `IP2pAlgorithm` isolation, cross-mesh/zero-low-64-bit `MessageId` non-collision with per-mesh deduplication, and `processCts.Token` propagation to `IInboundMessageQueue.WriteAsync`. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Transports/TransportResourceManagementTests.cs` | Unit tests verifying `UdpTransport` long-lived socket reuse, `TcpTransport`/`QuicTransport`/`TransportRouter` departed-peer connection, lock, and timestamp eviction, and non-blocking `QuicTransport`/`QuicTransportListener` disposal. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore.IntegrationTests/Ama.Enterprise.P2p.WebRTC.AspNetCore.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore.IntegrationTests/Services/WebRtcSignalingIntegrationTests.cs` | Extended integration coverage to assess strict ASP.NET Core WSS (Secure WebSockets) Standalone and Integrated HTTPS WebRTC out-of-band signaling negotiation tracking local X.509 definitions and avoiding handshake drops. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Ama.Enterprise.P2p.WebRTC.AspNetCore.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Extensions/EndpointRouteBuilderExtensions.cs` | Maps inbound WebRTC signaling endpoints managing WebSocket isolated handshakes negotiating SDP descriptors, reading route prefixes directly from injected settings. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Extensions/ServiceCollectionExtensions.cs` | Updated the dependency injection setup matching the newly integrated zero-trust dependencies (`IPeerAuthenticator`, `P2pNodeOptions`, `PeerEndpoint`, `IFailureDetector`) securing ASP.NET Core WebRTC components explicitly. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Models/WebRtcSignalingAction.cs` | Added `AuthRequest` and `AuthResponse` protocol actions orchestrating strict zero-trust explicit out-of-band WebSockets signaling. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Models/WebRtcSignalingOptions.cs` | Removed `IsEnabled` explicitly delegating standard activation directly through DI bounds ensuring decoupled tracking. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Services/IWebRtcHttpPeerDiscovery.cs` | Contract for a service that orchestrates the out-of-band WebRTC signaling workflow against a specific remote HTTP endpoint. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Services/IWebRtcSignalingClient.cs` | Updated negotiation signatures requiring local zero-trust generic authentication payloads. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Services/WebRtcHttpPeerDiscovery.cs` | Extended WebRTC HTTP peer discovery to construct mapped local payloads and extract `PeerId`, preventing connection-based amnesia bugs. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Services/WebRtcSignalingClient.cs` | Injected local `AuthRequest` mappings prior to signaling bounds, returning dynamic remote configurations. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Services/WebRtcSignalingServer.cs` | Bound zero-trust evaluations mapping incoming `AuthRequest`, tracking client `PeerId` and dropping disconnected `ConnectionId` references. |
| `$/Ama.Enterprise.P2p.WebRTC.AspNetCore/Services/WebRtcSignalingWsHelper.cs` | Internal helper wrapping WebSockets bounds isolating generic out-of-band envelope negotiations. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling.IntegrationTests/Ama.Enterprise.P2p.WebRTC.DistributedSignaling.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling.IntegrationTests/Services/WebRtcDistributedSignalingIntegrationTests.cs` | Replaced `AddDistributedCrdtP2p` with `AddDistributedCrdtReplica(replicaId, meshId)`. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Ama.Enterprise.P2p.WebRTC.DistributedSignaling.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Constants.cs` | Defines global constants such as document type aliases and default IDs for the WebRTC CRDT distributed signaling components. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Extensions/EndpointRouteBuilderExtensions.cs` | Refactored routes to require `replicaId` mapping distinct localized `ICrdtSignalingManager` from `DistributedCrdtScopeManager`, bypassing global mesh boundaries. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Extensions/ServiceCollectionExtensions.cs` | Updated WebRTC Distributed Signaling DI pipeline replacing global singleton tracking with `AddDistributedCrdtService`, scoping the manager to local CRDT replica bounds, bypassing multi-mesh overlap limits. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Models/CrdtSignalingState.cs` | Root CRDT document model representing the WebRTC out-of-band signaling state drop-box updating definitions reflecting dynamic target tracking properties matching presence scopes. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Models/DistributedSignalingAotContext.cs` | Appended standard CRDT payload structs (CrdtDocument, JournaledOperation, DottedVersionVector) exposing explicit AOT-friendly serialization mappings. Cleaned up duplicate Dictionary definitions and adjusted class to `public sealed`. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Models/DistributedSignalingCrdtAotContext.cs` | Native AOT mapping explicitly bounding WebRTC DTOs and multidimensional dictionary topologies securing the distributed serialization pipeline. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Services/CrdtSignalingManager.cs` | Updated `GetJoinIntentsAsync`, `GetOffersAsync`, and `GetAnswersAsync` to use `GetDocumentDataAsync<CrdtSignalingState>`. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Services/ICrdtSignalingManager.cs` | Added overloads accepting `IntentDeliveryMode` for join intents, offers, and answers. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Services/IWebRtcDistributedSignalingClient.cs` | Replaced `meshId` generic parameters with strict `replicaId` mappings matching isolated CRDT localized multi-replica bounds. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Services/IWebRtcSignalingOrchestrator.cs` | Appended `replicaId` tracking executing constraints alongside `meshId` tracking bounds matching local CRDT generic orchestrations. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Services/WebRtcDistributedSignalingClient.cs` | Updated HTTP signaling boundaries executing `replicaId` targeted bounds tracking multi-replica architectural routes avoiding unstructured multi-mesh amnesia limits. |
| `$/Ama.Enterprise.P2p.WebRTC.DistributedSignaling/Services/WebRtcSignalingOrchestrator.cs` | Updated `replicaId` injection scoping active background multi-party synchronization evaluations against multi-mesh tracking states targeting explicit bounds. |
| `$/Ama.Enterprise.P2p.WebRTC.IntegrationTests/Ama.Enterprise.P2p.WebRTC.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.WebRTC.IntegrationTests/Services/WebRtcTransportIntegrationTests.cs` | Updated `TestMessage` implementing the newly enforced `ProtocolVersion` satisfying `IMeshMessage`. |
| `$/Ama.Enterprise.P2p.WebRTC/Ama.Enterprise.P2p.WebRTC.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p.WebRTC/Extensions/ServiceCollectionExtensions.cs` | Removed `IPeerRegistry` injection from `WebRtcTransport` DI registration. |
| `$/Ama.Enterprise.P2p.WebRTC/Models/WebRtcHandshakeMessage.cs` | In-band signaling structure notifying local identity topologies through initialized WebRTC channels. |
| `$/Ama.Enterprise.P2p.WebRTC/Models/WebRtcInvitationAnswer.cs` | DTO representing a WebRTC invitation answer containing the connection identifier and the SDP answer string. |
| `$/Ama.Enterprise.P2p.WebRTC/Models/WebRtcInvitationOffer.cs` | DTO representing a WebRTC invitation offer containing the connection identifier and the SDP offer string. |
| `$/Ama.Enterprise.P2p.WebRTC/Models/WebRtcJsonContext.cs` | Updated to `public` to ensure source generators can securely discover and synthesize formatters across decoupled assembly bounds. |
| `$/Ama.Enterprise.P2p.WebRTC/Models/WebRtcOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound WebRTC Data Channel sends. |
| `$/Ama.Enterprise.P2p.WebRTC/Models/WebRtcPeerEndpoint.cs` | WebRTC data channel connection endpoint identifying uniquely scoped connection states. |
| `$/Ama.Enterprise.P2p.WebRTC/Services/IWebRtcConnectionManager.cs` | Interface isolating abstract signaling scopes exposing Data Channel inbound references. Updated to expose `IsConnectionActive` querying native state tracking. |
| `$/Ama.Enterprise.P2p.WebRTC/Services/IWebRtcInvitationService.cs` | Generic mechanism exchanging SDP structures. Updated to use DTOs instead of tuples for SDP exchange. |
| `$/Ama.Enterprise.P2p.WebRTC/Services/WebRtcConnectionManager.cs` | Implements the management of WebRTC connections and out-of-band signaling. Exposes local real-time `IsConnectionActive` boolean checks based on the internal managed active states. |
| `$/Ama.Enterprise.P2p.WebRTC/Services/WebRtcFailureDetector.cs` | Implemented `RecordSendFailureAsync` (evaluating live Data Channel state) and `RecordSendSuccessAsync`. |
| `$/Ama.Enterprise.P2p.WebRTC/Services/WebRtcTransport.cs` | Removed `IPeerRegistry` and `RemoveDeadPeerAsync`, and distinguished Data Channel timeouts (`TimeoutException`) from caller cancellations. |
| `$/Ama.Enterprise.P2p.WebRTC/Services/WebRtcTransportListener.cs` | Transformed evaluation pipeline mapping directly generic structural decryption. |
| `$/Ama.Enterprise.P2p/Ama.Enterprise.P2p.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.P2p/Constants.cs` | Added cached `ProtocolMajorVersion` and allocation-free `IsMajorVersionCompatible` / `TryParseMajorVersion` span helpers. |
| `$/Ama.Enterprise.P2p/Extensions/CertificateAuthenticatorServiceCollectionExtensions.cs` | Pooled `meshId` and registration keys via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/DnsDiscoveryServiceCollectionExtensions.cs` | Updated `AddDnsPeerDiscovery` to inject keyed `IPeerHandshakeCoordinator`. |
| `$/Ama.Enterprise.P2p/Extensions/GossipNetworkServiceCollectionExtensions.cs` | Registered `GossipAlgorithm` as a `meshId`-keyed `IP2pAlgorithm` singleton scoped to the target mesh. |
| `$/Ama.Enterprise.P2p/Extensions/IP2pMeshBuilder.cs` | Added `<example>` XmlDoc block and simplified member documentation for building P2P mesh profiles. |
| `$/Ama.Enterprise.P2p/Extensions/MeshWireEncoderExtensions.cs` | Extension method `EncodeToBuffer` bridging `IMeshWireEncoder` and `PooledByteBufferWriter` across production encoders, custom implementations, and test mocks. |
| `$/Ama.Enterprise.P2p/Extensions/P2pMeshBuilder.cs` | Pooled `MeshId` on `P2pMeshBuilder` initialization via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/P2pMeshRegistrationTracker.cs` | Pooled `meshId` and composite registration keys via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/PushPullGossipNetworkServiceCollectionExtensions.cs` | Registered `PushPullGossipAlgorithm` as a `meshId`-keyed `IP2pAlgorithm` singleton scoped to the target mesh. |
| `$/Ama.Enterprise.P2p/Extensions/QuicTransportServiceCollectionExtensions.cs` | Wired instantiated `QuicTransport` instances into the mesh's `TransportRouter` for departed-peer endpoint eviction. |
| `$/Ama.Enterprise.P2p/Extensions/ServiceCollectionExtensions.cs` | Registered keyed per-mesh `IPeerHealthMonitor`, `IPeerDiscoveryScheduler`, `IGracefulGoodbyeBroadcaster`, and `IInboundMessagePipeline` services and topology observers. |
| `$/Ama.Enterprise.P2p/Extensions/SessionAuthenticationServiceCollectionExtensions.cs` | Registered `InMemoryPeerSessionRegistry` as a shared singleton bound to both `IPeerSessionRegistry` and `IPeerTopologyObserver`. |
| `$/Ama.Enterprise.P2p/Extensions/StaticDiscoveryServiceCollectionExtensions.cs` | Extension methods registering protocol-agnostic `StaticPeerDiscovery` and `StaticPeerDiscoveryOptions` per mesh. |
| `$/Ama.Enterprise.P2p/Extensions/TcpTransportServiceCollectionExtensions.cs` | Wired instantiated `TcpTransport` instances into the mesh's `TransportRouter` for departed-peer endpoint eviction. |
| `$/Ama.Enterprise.P2p/Extensions/UdpDiscoveryServiceCollectionExtensions.cs` | Injected keyed `IPeerHandshakeCoordinator` into `UdpPeerHandshaker` in `AddUdpPeerHandshake`. |
| `$/Ama.Enterprise.P2p/Extensions/UdpTransportServiceCollectionExtensions.cs` | Registered `UdpTransportOptionsValidator` (`IValidateOptions<UdpTransportOptions>`). |
| `$/Ama.Enterprise.P2p/Extensions/WireEncoderServiceCollectionExtensions.cs` | Registered `WireEncoderOptionsValidator` (`IValidateOptions<WireEncoderOptions>`). |
| `$/Ama.Enterprise.P2p/Extensions/ZeroTrustRoutingServiceCollectionExtensions.cs` | Shared idempotent `InMemoryPeerSessionRegistry` (`IPeerSessionRegistry` + `IPeerTopologyObserver`) registration with session authentication extensions. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipMessage.cs` | Strengthened `GetHashCode()` to hash all `DigestIds` elements and full `Payload` byte spans via `HashCode.AddBytes`. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipMessageType.cs` | Added `Heartbeat` and `Goodbye` control message types for lightweight liveness keepalives and instant graceful disconnect eviction. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipOptions.cs` | Added `SeenMessageRetention`, `MaxSeenMessages`, and `MaxOutboundQueueSize` to bound gossip memory usage. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipOptionsValidator.cs` | AOT-friendly `IValidateOptions<GossipOptions>` validator enforcing positive intervals, fanout, TTL, and cache limits. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipRuntimeOptions.cs` | Readonly record struct encapsulating normalized per-mesh gossip runtime parameters for rumor-mongering ticks and bounded TTL caching. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/PushPullGossipOptions.cs` | Added `MessageCacheRetention`, `MaxCachedMessages`, and `MaxOutboundQueueSize` to bound push-pull gossip memory usage. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/PushPullGossipOptionsValidator.cs` | AOT-friendly `IValidateOptions<PushPullGossipOptions>` validator enforcing positive intervals, fanout, TTL, digest limits, and cache bounds. |
| `$/Ama.Enterprise.P2p/Models/Core/CertificateAuthenticatorOptions.cs` | Strengthened `GetHashCode()` to hash full `LocalCertificateBytes` spans and unordered case-insensitive `AllowedThumbprints` sets. |
| `$/Ama.Enterprise.P2p/Models/Core/FailureDetectorOptions.cs` | Added `ConsecutiveSendFailuresForSuspect` (default 2) and `ConsecutiveSendFailuresForDead` (default 5) thresholds. |
| `$/Ama.Enterprise.P2p/Models/Core/FailureDetectorOptionsValidator.cs` | AOT-friendly `IValidateOptions<FailureDetectorOptions>` validator enforcing positive heartbeat intervals and consistent suspicion/dead thresholds. |
| `$/Ama.Enterprise.P2p/Models/Core/HandshakeAddress.cs` | Delegated URI scheme, authority, IPv6, port, path, and wildcard host parsing/formatting to `HandshakeAddressParser`. |
| `$/Ama.Enterprise.P2p/Models/Core/HandshakeAddressParser.cs` | Internal static parser and formatter centralizing scheme, authority, bracketed/unbracketed IPv6, port, path, and wildcard host primitives for `HandshakeAddress` and `DnsDiscoveryTarget`. |
| `$/Ama.Enterprise.P2p/Models/Core/IExtensibleDistributedPayload.cs` | Added `[JsonIgnore]` attribute to the `BinaryExtensionData` property explicitly avoiding System.Text.Json serializing empty or unmapped internal binary structures, correctly encapsulating STJ from MessagePack behaviors. |
| `$/Ama.Enterprise.P2p/Models/Core/IMeshMessage.cs` | Made `MessageId` a required getter property (removing the `Guid.NewGuid()` default getter) and added XmlDoc example. |
| `$/Ama.Enterprise.P2p/Models/Core/InboundPayloadValidationStatus.cs` | Enum representing inbound wire payload validation outcomes (`Valid`, `NullOrCorruptPayload`, `IncompatibleProtocolVersion`, `ForeignMesh`). |
| `$/Ama.Enterprise.P2p/Models/Core/P2pMeshMetadata.cs` | Metadata record registering a specific mesh identifier into the global dependency container for orchestration. |
| `$/Ama.Enterprise.P2p/Models/Core/P2pNodeOptions.cs` | Lowered default `MaxDiscoveryInterval` to 30 seconds and added `EnableGracefulGoodbye` and `GoodbyeTimeout` options. |
| `$/Ama.Enterprise.P2p/Models/Core/P2pNodeOptionsValidator.cs` | Added positive `TimeSpan` validation for `GoodbyeTimeout`. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerEndpoint.cs` | Abstract base record for peer endpoints, configured with JSON polymorphic attributes mapping same-assembly derivatives to support standard AOT serialization. Updated tolerant reader payload properties to be nullable avoiding record equality reference failures. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerHandshakePayload.cs` | Replaced `[JsonExtensionData]` with `[JsonIgnore]` on the immutable `readonly record struct` `JsonExtensionData` property for .NET 10 `System.Text.Json` constructor-binding compatibility. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerId.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerNode.cs` | Replaced `[JsonExtensionData]` with `[JsonIgnore]` on the immutable `readonly record struct` `JsonExtensionData` property for .NET 10 `System.Text.Json` constructor-binding compatibility. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerRegistryEntry.cs` | Readonly record struct pairing a `PeerNode` with its tracked `PeerStatus` for O(1) single-peer registry lookups. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerStatus.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Models/Core/SessionAuthenticatorOptions.cs` | Implemented `IEquatable<SessionAuthenticatorOptions>` for structural options comparison and mesh registration tracking. |
| `$/Ama.Enterprise.P2p/Models/Core/SessionAuthenticatorOptionsValidator.cs` | AOT-friendly `IValidateOptions<SessionAuthenticatorOptions>` validator enforcing positive session eviction timeouts. |
| `$/Ama.Enterprise.P2p/Models/Core/SessionContext.cs` | DTO representing an authenticated session context with explicit claims extracted from the network handshakes. |
| `$/Ama.Enterprise.P2p/Models/Core/WireEncoderOptions.cs` | Configuration options explicitly enforcing data-in-transit wire formatting and optional generic cryptographic bounds. |
| `$/Ama.Enterprise.P2p/Models/Core/WireEncoderOptionsValidator.cs` | AOT-friendly `IValidateOptions<WireEncoderOptions>` validator verifying Base64-encoded 256-bit (32-byte) AES-GCM keys. |
| `$/Ama.Enterprise.P2p/Models/Discovery/DnsDiscoveryOptions.cs` | Added `Targets` collection, fluent `AddTarget`/`AddTargets` helpers for multiple URL/port combinations, and structural equality/copy handling while retaining backwards compatibility with `Hostname` and `TargetPort`. |
| `$/Ama.Enterprise.P2p/Models/Discovery/DnsDiscoveryTarget.cs` | Refactored URL, authority, IPv6, port, and bracketed host formatting onto `HandshakeAddressParser`. |
| `$/Ama.Enterprise.P2p/Models/Discovery/SrvRecordTarget.cs` | Data structure representing a resolved target hostname and port from a DNS SRV query. |
| `$/Ama.Enterprise.P2p/Models/Discovery/StaticPeerDiscoveryOptions.cs` | Configuration options for protocol-agnostic static peer discovery with `HandshakeAddress` targets and structural equality. |
| `$/Ama.Enterprise.P2p/Models/Discovery/UdpDiscoveryMessage.cs` | Replaced `HandshakePort` with opaque `HandshakeAddress` string. |
| `$/Ama.Enterprise.P2p/Models/Discovery/UdpDiscoveryOptions.cs` | Added `MaxConcurrentReverseHandshakes` option (default 64) to bound concurrent reverse/forward UDP discovery handshakes. |
| `$/Ama.Enterprise.P2p/Models/Discovery/UdpHandshakeOptions.cs` | Added `MaxConcurrentHandshakes` option (default 64) to bound concurrent inbound UDP handshake processing. |
| `$/Ama.Enterprise.P2p/Models/P2pJsonSerializerContext.cs` | Appended explicit `PeerHandshakePayload` mappings directly evaluating JSON boundaries. |
| `$/Ama.Enterprise.P2p/Models/Transports/QuicPeerEndpoint.cs` | Represents an isolated QUIC network address enabling the resolution of specific distributed multiplexed targets explicitly. |
| `$/Ama.Enterprise.P2p/Models/Transports/QuicTransportOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound QUIC streams. |
| `$/Ama.Enterprise.P2p/Models/Transports/QuicTransportOptionsValidator.cs` | AOT-friendly `IValidateOptions<QuicTransportOptions>` validator enforcing host, port range, ALPN, max message size, and send timeout bounds. |
| `$/Ama.Enterprise.P2p/Models/Transports/TcpPeerEndpoint.cs` | Represents a TCP network address endpoint. |
| `$/Ama.Enterprise.P2p/Models/Transports/TcpTransportOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound TCP connections and writes. |
| `$/Ama.Enterprise.P2p/Models/Transports/TcpTransportOptionsValidator.cs` | AOT-friendly `IValidateOptions<TcpTransportOptions>` validator enforcing host, port range, max message size, and send timeout bounds. |
| `$/Ama.Enterprise.P2p/Models/Transports/UdpPeerEndpoint.cs` | Represents a UDP network address endpoint. |
| `$/Ama.Enterprise.P2p/Models/Transports/UdpTransportOptions.cs` | Added `MaxConcurrentDatagrams` option (default 256) to bound concurrent inbound UDP datagram processing. |
| `$/Ama.Enterprise.P2p/Models/Transports/UdpTransportOptionsValidator.cs` | Added positive boundary validation for `MaxConcurrentDatagrams`. |
| `$/Ama.Enterprise.P2p/README.md` | Documented decoupled `HandshakeAddress` two-phase discovery and added a `StaticPeerDiscovery` + `AspNetCorePeerHandshaker` configuration example. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/BoundedTtlCache.cs` | Thread-safe bounded TTL cache with lock-free reads, FIFO capacity eviction, monotonic `TimeProvider` expiration sweeps, and bounded key sampling. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/GossipAlgorithm.cs` | Refactored rumor-mongering `GossipAlgorithm` onto `GossipAlgorithmBase<GossipMeshState<byte>, byte>`. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/GossipAlgorithmBase.cs` | Abstract base orchestrator consolidating rumor-mongering loops, bounded outbound queue management, broadcast distribution, peer health reporting, and message caching across gossip protocols. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/GossipMeshState.cs` | Per-mesh runtime state container holding transport routing, peer selection, payload dispatch, health reporting, outbound queue, and `BoundedTtlCache` state. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/PushPullGossipAlgorithm.cs` | Updated `TryFindPeerWithEndpointAsync` to perform O(1) `IPeerRegistry.TryGetPeerAsync` lookups instead of allocating and scanning all mesh peers. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/PushPullMeshState.cs` | Extended per-mesh gossip state adding `IPeerRegistry` and push-pull background loop tracking for `PushPullGossipAlgorithm`. |
| `$/Ama.Enterprise.P2p/Services/Core/ApplicationPayloadDispatcher.cs` | Removed the unused shadowed `meshId` constructor field and added `meshId` null/whitespace validation to `DispatchAsync`. |
| `$/Ama.Enterprise.P2p/Services/Core/CertificatePeerAuthenticator.cs` | Moved `RecordRejection` after `Dispose()` to comply with private method ordering standards. |
| `$/Ama.Enterprise.P2p/Services/Core/DirectMessageSender.cs` | Replaced O(N) `GetPeersByStatusAsync` list scans with O(1) `TryGetPeerAsync` lookups and cached `IPeerRegistry` and per-mesh transport/health dispatch contexts. |
| `$/Ama.Enterprise.P2p/Services/Core/GracefulGoodbyeBroadcaster.cs` | Keyed per-mesh broadcaster dispatching best-effort graceful `Goodbye` control frames within `GoodbyeTimeout` during node shutdown. |
| `$/Ama.Enterprise.P2p/Services/Core/IApplicationPayloadDispatcher.cs` | Added `<example>` XmlDoc block and simplified documentation for dispatching inbound application payloads. |
| `$/Ama.Enterprise.P2p/Services/Core/IApplicationPayloadHandler.cs` | Added `<example>` XmlDoc block and simplified documentation for handling inbound application payloads. |
| `$/Ama.Enterprise.P2p/Services/Core/IDirectMessageSender.cs` | Added `<example>` XmlDoc block and simplified documentation for point-to-point direct message delivery. |
| `$/Ama.Enterprise.P2p/Services/Core/IFailureDetector.cs` | Promoted `ForgetPeer` onto `IFailureDetector` with a default interface implementation. |
| `$/Ama.Enterprise.P2p/Services/Core/IGracefulGoodbyeBroadcaster.cs` | Interface for broadcasting best-effort graceful `Goodbye` control frames to mesh peers during shutdown. |
| `$/Ama.Enterprise.P2p/Services/Core/IInboundMessagePipeline.cs` | Interface managing inbound transport listeners, bounded message queue consumption, control-frame interception, and protocol dispatch for a P2P mesh. |
| `$/Ama.Enterprise.P2p/Services/Core/IInboundMessageQueue.cs` | Added `PendingCount` property to expose the number of unprocessed inbound network messages waiting in the queue. |
| `$/Ama.Enterprise.P2p/Services/Core/IMeshRoutingPolicy.cs` | Interface for defining zero-trust routing policies that accept or reject messages based on session contexts. |
| `$/Ama.Enterprise.P2p/Services/Core/IMeshWireEncoder.cs` | Added `Encode(IMeshMessage, IBufferWriter<byte>)` overload with a backwards-compatible default interface implementation. |
| `$/Ama.Enterprise.P2p/Services/Core/IP2pAlgorithm.cs` | Added `<example>` XmlDoc block and simplified documentation for P2P distribution algorithms. |
| `$/Ama.Enterprise.P2p/Services/Core/IP2pRpcCorrelator.cs` | Documented parameter validation and `TimeoutException` behavior on `IP2pRpcCorrelator`. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerAuthenticator.cs` | Added `<example>` XmlDoc block and simplified documentation for peer handshake authentication. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerDiscovery.cs` | Added `<example>` XmlDoc block and simplified documentation for passive and active peer discovery. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerDiscoveryScheduler.cs` | Interface scheduling adaptive exponential-backoff peer discovery polling with immediate wake-up signaling on peer loss. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerHandshakeCoordinator.cs` | Extended `IPeerHandshakeCoordinator` with `CreateLocalPayloadAsync`, `AuthenticateInboundHandshakeAsync`, and `HandshakeBatchAsync`. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerHandshaker.cs` | Replaced `LocalHandshakePort` and `IPEndPoint` with `HandshakeAddress` control-plane locators and added XmlDoc examples. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerHealthMonitor.cs` | Interface monitoring peer health via periodic liveness checks and idle-link lightweight heartbeats. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerHealthReporter.cs` | Keyed core interface coordinating peer heartbeat, send success/failure, health evaluation, and cleanup between `IFailureDetector` and `IPeerRegistry`. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerRegistry.cs` | Added `TryGetPeerAsync` and `TryGetPeerByEndpointAsync` with backwards-compatible default interface implementations. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerSelector.cs` | Added `<example>` XmlDoc block and simplified documentation for active peer subset selection. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerSessionRegistry.cs` | Added `<example>` XmlDoc block and simplified documentation for tracking authenticated peer sessions. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerTopologyObserver.cs` | Added `<example>` XmlDoc block and simplified documentation for peer topology lifecycle callbacks. |
| `$/Ama.Enterprise.P2p/Services/Core/ISessionTokenValidator.cs` | Interface for validating session authorization tokens like JWTs during peer handshakes. |
| `$/Ama.Enterprise.P2p/Services/Core/ITransport.cs` | Added `<example>` XmlDoc block and simplified documentation for outbound network transports. |
| `$/Ama.Enterprise.P2p/Services/Core/ITransportListener.cs` | Added `<example>` XmlDoc block and simplified documentation for inbound network transport listeners. |
| `$/Ama.Enterprise.P2p/Services/Core/ITransportRouter.cs` | Added `<example>` XmlDoc block and simplified documentation for routing outbound mesh messages. |
| `$/Ama.Enterprise.P2p/Services/Core/InMemoryPeerRegistry.cs` | Added `[ActivatorUtilitiesConstructor]` DI constructor that resolves `IPeerTopologyObserver` instances lazily on notification to eliminate circular DI resolution with `IPeerHealthMonitor`, `IPeerDiscoveryScheduler`, and `DistributedCrdtScopeManager`. |
| `$/Ama.Enterprise.P2p/Services/Core/InMemoryPeerSessionRegistry.cs` | Enforced per-mesh sliding `SessionEvictionTimeout`, implemented `IPeerTopologyObserver` for immediate departed/dead peer session cleanup, and added on-demand periodic expired-session sweeping. |
| `$/Ama.Enterprise.P2p/Services/Core/InboundMessagePipeline.cs` | Keyed per-mesh inbound pipeline connecting transport listeners to the bounded inbound queue, `Heartbeat`/`Goodbye` control-frame handlers, and mesh protocol. |
| `$/Ama.Enterprise.P2p/Services/Core/InboundMessageQueue.cs` | Added null guard on `message` in `InboundMessageQueue<TMessage>.WriteAsync`. |
| `$/Ama.Enterprise.P2p/Services/Core/InboundPayloadValidator.cs` | Centralized inbound wire decoding, protocol major version compatibility validation, and mesh isolation checks. |
| `$/Ama.Enterprise.P2p/Services/Core/MeshWireEncoder.cs` | Cached decoded 32-byte AES-GCM keys with `IOptionsMonitor<WireEncoderOptions>.OnChange` invalidation and cryptographic zeroing, pooled `AesGcm` instances per key, and eliminated intermediate plaintext array allocations via `IBufferWriter<byte>` streaming. |
| `$/Ama.Enterprise.P2p/Services/Core/P2pRpcCorrelator.cs` | Added `correlationId`, `timeout`, and `payload` validation and updated `RegisterRequestAsync` to throw `TimeoutException` via `Task.WaitAsync` when the internal timeout expires. |
| `$/Ama.Enterprise.P2p/Services/Core/PassThroughPeerAuthenticator.cs` | Implemented required generic local array boundaries resolving mapping. |
| `$/Ama.Enterprise.P2p/Services/Core/PeerDiscoveryScheduler.cs` | Keyed per-mesh discovery scheduler implementing adaptive exponential backoff and `IPeerTopologyObserver` immediate wake-up signaling. |
| `$/Ama.Enterprise.P2p/Services/Core/PeerHandshakeCoordinator.cs` | Implemented `CreateLocalPayloadAsync`, `AuthenticateInboundHandshakeAsync`, `HandshakeBatchAsync`, and lock-free lazy `IPeerHandshaker` resolution. |
| `$/Ama.Enterprise.P2p/Services/Core/PeerHealthMonitor.cs` | Keyed per-mesh health monitor running periodic health evaluations, idle-peer heartbeat transmission, and `IPeerTopologyObserver` departed-peer state cleanup. |
| `$/Ama.Enterprise.P2p/Services/Core/PeerHealthReporter.cs` | Default keyed implementation of `IPeerHealthReporter` unifying send failure/success reporting, periodic health reconciliation, and suspect-peer recovery. |
| `$/Ama.Enterprise.P2p/Services/Core/PolicyEnforcingPayloadDispatcher.cs` | Simplified XmlDocs, exception message, and warning logs, and added null/whitespace guard on `mappedMeshId`. |
| `$/Ama.Enterprise.P2p/Services/Core/PolicyEnforcingTransportRouter.cs` | Removed unused `System.Linq` import and simplified XmlDocs and policy rejection log messages. |
| `$/Ama.Enterprise.P2p/Services/Core/PooledByteBufferWriter.cs` | `ArrayPool<byte>.Shared`-backed `IBufferWriter<byte>` supporting zero-allocation wire framing, in-place length header patching, and optional cryptographic zeroing on disposal. |
| `$/Ama.Enterprise.P2p/Services/Core/RandomPeerSelector.cs` | Added constructor XmlDoc summary. |
| `$/Ama.Enterprise.P2p/Services/Core/SessionPeerAuthenticator.cs` | Simplified XmlDocs, empty `PeerId` exception message, and session authentication log messages. |
| `$/Ama.Enterprise.P2p/Services/Core/TimeBasedFailureDetector.cs` | Exposed `ForgetPeer` publicly to satisfy `IFailureDetector.ForgetPeer` and added empty `PeerId` validation. |
| `$/Ama.Enterprise.P2p/Services/Core/TransportRouter.cs` | Implemented `IPeerTopologyObserver` to evict departed/dead/re-addressed peer endpoints from `lastOutboundTimestamps` and cascade eviction to active mesh transports. |
| `$/Ama.Enterprise.P2p/Services/Discovery/DnsPeerDiscovery.cs` | Delegated concurrent target handshakes to `IPeerHandshakeCoordinator.HandshakeBatchAsync` and removed `lock (discoveredPeers)`. |
| `$/Ama.Enterprise.P2p/Services/Discovery/IDnsSrvResolver.cs` | Added `<example>` XmlDoc block and simplified documentation for DNS SRV record resolution. |
| `$/Ama.Enterprise.P2p/Services/Discovery/LocalNetworkAddressCache.cs` | Monotonic TTL-cached lookup of local NIC unicast IP addresses to detect self-originated multicast traffic without per-packet OS interface enumeration. |
| `$/Ama.Enterprise.P2p/Services/Discovery/StaticPeerDiscovery.cs` | Delegated concurrent static target probing to `IPeerHandshakeCoordinator.HandshakeBatchAsync`. |
| `$/Ama.Enterprise.P2p/Services/Discovery/UdpPeerDiscovery.cs` | Delegated active multicast pong batch handshakes to `IPeerHandshakeCoordinator.HandshakeBatchAsync` with bounded `maxConcurrency`. |
| `$/Ama.Enterprise.P2p/Services/Discovery/UdpPeerHandshaker.cs` | Delegated inbound payload authentication, registry/heartbeat updates, and local response payload creation to `IPeerHandshakeCoordinator`. |
| `$/Ama.Enterprise.P2p/Services/P2pHostedService.cs` | Refactored into a thin lifecycle orchestrator delegating mesh health, discovery scheduling, goodbye broadcasting, and inbound message processing to keyed core services. |
| `$/Ama.Enterprise.P2p/Services/Transports/ListenHostResolver.cs` | Internal helper resolving IP literals, bracketed IPv6 literals, `"localhost"`, and DNS hostnames for transport listener bindings. |
| `$/Ama.Enterprise.P2p/Services/Transports/QuicTransport.cs` | Coalesced 4-byte length framing and wire encoding into a single `PooledByteBufferWriter` stream write and removed per-send metric tag array allocations. |
| `$/Ama.Enterprise.P2p/Services/Transports/QuicTransportListener.cs` | Simplified XmlDocs and structured log messages and added constructor XmlDoc summary. |
| `$/Ama.Enterprise.P2p/Services/Transports/TcpTransport.cs` | Framed 4-byte length headers and wire payloads directly inside `PooledByteBufferWriter` without intermediate byte array copies and removed per-send metric tag array allocations. |
| `$/Ama.Enterprise.P2p/Services/Transports/TcpTransportListener.cs` | Simplified XmlDocs and structured log messages and added constructor XmlDoc summary. |
| `$/Ama.Enterprise.P2p/Services/Transports/UdpTransport.cs` | Added constructor XmlDoc summary. |
| `$/Ama.Enterprise.P2p/Services/Transports/UdpTransportListener.cs` | Added constructor XmlDoc summary. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/Ama.Enterprise.Project.Analyzers.UnitTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/DirectSerializationUsageAnalyzerTests.cs` | Set `ReferenceAssemblies = ReferenceAssemblies.Net.Net80` on `CSharpAnalyzerTest` to resolve BCL types on .NET 10. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/JsonSerializableExtensiblePayloadAnalyzerTests.cs` | Set `ReferenceAssemblies = ReferenceAssemblies.Net.Net80` on `CSharpAnalyzerTest` to resolve `JsonSerializerContext` and BCL types on .NET 10. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/PropertyInfoUsageAnalyzerTests.cs` | Set `ReferenceAssemblies = ReferenceAssemblies.Net.Net80` on `CSharpAnalyzerTest` to resolve BCL types on .NET 10. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/StripeCommandBarrierAnalyzerTests.cs` | Unit tests covering `CRDTPROJ0010`, `CRDTPROJ0011`, `CRDTPROJ0012`, `CRDTPROJ0013`, `[AllowDetachedStripeDispatch]`, and `IntentDeliveryMode.FireAndForget` observer compliance. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/SystemConvertUsageAnalyzerTests.cs` | Set `ReferenceAssemblies = ReferenceAssemblies.Net.Net80` on `CSharpAnalyzerTest` to resolve BCL types on .NET 10. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/TaskDelayWithoutOptionsAnalyzerTests.cs` | Set `ReferenceAssemblies = ReferenceAssemblies.Net.Net80` on `CSharpAnalyzerTest` to resolve BCL types on .NET 10. |
| `$/Ama.Enterprise.Project.Analyzers.UnitTests/ThreadSleepUsageAnalyzerTests.cs` | Set `ReferenceAssemblies = ReferenceAssemblies.Net.Net80` on `CSharpAnalyzerTest` to resolve BCL types on .NET 10. |
| `$/Ama.Enterprise.Project.Analyzers/Ama.Enterprise.Project.Analyzers.csproj` | Added `<Features>runtime-async=on</Features>`. |
| `$/Ama.Enterprise.Project.Analyzers/DirectSerializationUsageAnalyzer.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Analyzers/JsonSerializableExtensiblePayloadAnalyzer.cs` | Roslyn diagnostic analyzer enforcing that all models injected into P2P `JsonSerializerContext` classes correctly implement the `IExtensibleDistributedPayload` interface, identifying options structures erroneously injected into AOT mapping arrays explicitly. |
| `$/Ama.Enterprise.Project.Analyzers/PropertyInfoUsageAnalyzer.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Analyzers/StripeCommandBarrierAnalyzer.cs` | Roslyn diagnostic analyzer enforcing compile-time stripe execution barriers (`CRDTPROJ0010`–`CRDTPROJ0013`) across stripe handlers, transitive helpers, queue writes, and observer callbacks. |
| `$/Ama.Enterprise.Project.Analyzers/SystemConvertUsageAnalyzer.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Analyzers/TaskDelayWithoutOptionsAnalyzer.cs` | Fixed a bug where `TimeSpan` static methods (like `FromSeconds`) parameterized with dynamically bound variables (e.g. nested calls like `Math.Max` acting on options) were incorrectly flagged as hardcoded constants. |
| `$/Ama.Enterprise.Project.Analyzers/ThreadSleepUsageAnalyzer.cs` | Roslyn diagnostic analyzer enforcing the prohibition of synchronous `Thread.Sleep` invocations to prevent thread starvation and poor asynchronous performance. |
| `$/Ama.Enterprise.Project.Tests.Common/Ama.Enterprise.Project.Tests.Common.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.Project.Tests.Common/Attributes/IntegrationFactAttribute.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Tests.Common/Attributes/TestedProtocolVersionAttribute.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Tests.Common/Extensions/XunitLoggingBuilderExtensions.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Tests.Common/Logging/XunitLogger.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Tests.Common/Logging/XunitLoggerProvider.cs` | No description provided. |
| `$/Ama.Enterprise.Project.Tests.Common/Networking/NetworkResourceManager.cs` | No description provided. |
| `$/Ama.Enterprise.slnx` | Updated solution structure definitions tracking explicitly configured bounds explicitly modifying renamed structural instances. |
| `$/CodingStandards.md` | No description provided. |
| `$/CrdtInitializationAndShardingBootstrapDesign.md` | Architectural design and phased remediation plan for fixing `CrdtInitializationService` memory/sharding startup bugs, covering streaming WAL recovery, two-stage registry-first batched journal replay, explicit shard `#N` seeding, and 5-minute active cluster state discovery. |
| `$/FilesDescription.md` | No description provided. |
| `$/Images/Enterprise CRDTs - Distributed CRDTs.png` | No description provided. |
| `$/Images/Enterprise CRDTs - End Products Overview.png` | No description provided. |
| `$/Images/Enterprise CRDTs - P2P.png` | No description provided. |
| `$/Images/ReadFF_B1_Run_NoPipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/ReadFF_B1_Run_NoPipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/Images/ReadFF_B1_Run_Pipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/ReadFF_B1_Run_Pipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/Images/ReadFF_P0V3_Run_NoPipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/ReadFF_P0V3_Run_NoPipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/Images/ReadFF_P0V3_Run_Pipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/ReadFF_P0V3_Run_Pipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/Images/SetFF_B1_Run_NoPipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/SetFF_B1_Run_NoPipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/Images/SetFF_B1_Run_Pipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/SetFF_B1_Run_Pipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/Images/SetFF_P0V3_Run_NoPipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/SetFF_P0V3_Run_NoPipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/Images/SetFF_P0V3_Run_Pipelining_Msgpack_Encrypt_Http_01.png` | No description provided. |
| `$/Images/SetFF_P0V3_Run_Pipelining_Msgpack_Encrypt_Http_02.png` | No description provided. |
| `$/LICENSE` | Dual-license agreement detailing the revenue-capped Community and Enterprise honor-based terms, updated to enforce strictly constrained GPLv3 or standard license bounds for forks and derivative works. |
| `$/README.md` | Updated peer discovery overview to describe `HandshakeAddress` control-plane onboarding across UDP Multicast, DNS, MQTT, and static seed targets. |
| `$/ReadStoreProjectionPipeline.md` | Architectural specification and implementation guide for building a debounced, primary-shard-deduplicated `ICrdtReadStoreProjector<TState>` CQRS read-store projection pipeline with tombstone hooks and cluster-wide rebuild triggers. |
| `$/TechnicalDebt.md` | Marked `CrdtSnapshotPullResponder`, `SnapshotPullPeerSelector`, and `EphemeralDepartingHandoffCoordinator` decomposition items as completed. |
| `$/TestIsolationAndCiInvestigation.md` | Detailed root-cause investigation and prioritized remediation plan for integration test behavioral differences when running together vs. alone and locally vs. on CI. |
| `$/global.json` | No description provided. |
| `$/performance.md` | Contains comprehensive load testing scenarios, architecture setups, and performance metrics validating the system's resilience and throughput under different Azure App Service plans. |
| `$/solution.settings.json` | Added `--ignore-exit-code 8` to `testCommand` so `Microsoft.Testing.Platform` exits cleanly on analyzer and source-generator test assemblies when filtered out. |
