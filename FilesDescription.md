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
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers.UnitTests/CrdtReplicaAndMeshConfigurationAnalyzerTests.cs` | Set `ReferenceAssemblies = ReferenceAssemblies.Net.Net80` on `CSharpAnalyzerTest` to resolve BCL types when running analyzer tests on .NET 10. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers/Ama.Enterprise.CRDT.Distributed.Analyzers.csproj` | Added `<Features>runtime-async=on</Features>`. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers/CrdtReplicaAndMeshConfigurationAnalyzer.cs` | Updated analyzer rules and invocation analysis to support the unified `AddDistributedCrdtReplica(replicaId, params meshIds)` and `BindCrdtReplica` APIs. |
| `$/Ama.Enterprise.CRDT.Distributed.Analyzers/IsExternalInit.cs` | Polyfill for `System.Runtime.CompilerServices.IsExternalInit` to support primary constructor `record struct` properties on `netstandard2.0`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/Ama.Enterprise.CRDT.Distributed.IntegrationTests.csproj` | Scoped `<Features>runtime-async=on</Features>` to `net11.0` only. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/AntiEntropyStateSyncIntegrationTests.cs` | Trimmed the registry shard alongside data shards in busy-shard advisory isolation test and hardened debounce/stabilization windows under parallel execution. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/Architecture/StripePipelineDagArchitectureTests.cs` | Permitted lock-free `EnumerateActiveDocuments` and `ActiveDocumentCount` inspections on `ICrdtDocumentOrchestrator` inside stripe contexts. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/AssemblyInfo.cs` | Replaced obsolete `CollectionBehavior(DisableTestParallelization = true)` with `[assembly: Parallelization(Mode = ParallelizationMode.None)]`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ClusterMapReduceIntegrationTests.cs` | Updated Map/Reduce test handlers to read `context.Data` without unpacking metadata and added regression tests for on-demand shard hydration before background pulls drain and large-catalog `MemoryCrdtStorage` rebalancing without watchdog stalls. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ClusterStatePersistenceIntegrationTests.cs` | Added end-to-end real-storage GMVV maintenance trimming regression test verifying delta journal operations remain intact for connected and offline peers until `PeerEvictionTtlSeconds` expires. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ClusterTopologyObserverIntegrationTests.cs` | Recorded `IsTopologyAnnouncementOnly` on simulated wire sync envelopes and verified zero full data-shard syncs while inbound backlog deferral is active. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ConcurrencyIntegrationTests.cs` | Updated `MultiShardConcurrencyProvider` to return `Constants.SystemRegistryDocumentId` for `CrdtRegistryState` and `system-document-registry` operations so registry creations do not increment `stress-shard-0`'s version vector. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ConsistentHashShardDistributionManagerIntegrationTests.cs` | Added test verifying hot-path epoch caching avoids redundant `IPeerRegistry` scans and invalidates immediately when topology epochs change. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DeadPeerAndActiveSyncFaultIsolationIntegrationTests.cs` | Drained in-flight setup TCP patches and widened the active heartbeat interval before asserting the `Suspect` transition in `LiveTcpCrdtCluster_WhenSuspectPeerRecoversOnInboundHeartbeat_AutomaticallyReestablishesReplicaMappingAndActiveSync`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DistributedCrdtOptionsPresetsTests.cs` | Created the CRDT replica DI scope via `ICrdtScopeFactory` in `CrdtDocumentOrchestrator_InDiScope_ShouldShareSingleScopedDocumentCommandPipeline`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DocumentOrchestratorIntegrationTests.cs` | Added integration tests verifying fixed-window active sync throttling under sustained writes and immediate flushing when `ActiveSyncMaxBatchSize` is reached. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DocumentResidencyModeIntegrationTests.cs` | Added `EstimateMemoryFootprint_ShouldNeverUnpackOrTouchLruCache_AndShouldReflectCurrentInMemoryForm` verifying estimation never unpacks or touches the LRU cache and measures only the current in-memory form. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DvvExchangeAndOscillationIntegrationTests.cs` | Flushed node orchestrators inside `NetworkSimulationTracker.DrainAsync` and verified registry DVV convergence after identity reboot before steady-state assertions. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/DynamicShardingTopologyIntegrationTests.cs` | Replaced fixed `Task.Delay` assumptions with deterministic workload progress checks across scale-out, blackholed RPC failover, and post-rebalance phases. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/EvictionIntegrationTests.cs` | Registered and resolved shared `MemoryCrdtStorage` via DI. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/GracefulShutdownIntegrationTests.cs` | Increased `ShutdownTimeoutMilliseconds` headroom in ephemeral single-target handoff test to avoid premature timeout under parallel load. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/JournalingAndSnapshottingIntegrationTests.cs` | Added integration tests covering `IsPureMemoryStorage` decorator unwrapping, per-host `CrdtWalCapacityLimiter` isolation, and unified topology/offline-aware GMVV trimming in `StorageJournalForwarder`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/LiveMigrationIntegrationTests.cs` | Replaced fixed `Task.Delay(500)` with `WaitUntilAsync` in `MultiNodeP2pMeshes_LiveGossipOnMeshV1_FlowsThroughMediator_AndBroadcastsToRemoteNodeOnMeshV2_WithoutReversePollution` to reliably await asynchronous `CrdtPatchBroadcaster` delivery from `orchestratorPureV2` to `orchestratorMediatorV2`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/MultiReplicaSyncIntegrationTests.cs` | Updated `CrdtMessageWrapper` instantiations to pass the mandatory `SenderReplicaId` parameter. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ObserversIntegrationTests.cs` | Used distinct advancing causal snapshots for acknowledged and fire-and-forget `MergeSnapshotAsync` observer lifecycle assertions. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ScopeMemoryOverheadIntegrationTests.cs` | Updated pooled buffer reflection assertions to inspect `rentedBuffer` and `bufferLength` on `LruPooledDocumentBufferBase<TState>`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ScopeTopologyProviderIntegrationTests.cs` | Added regression test verifying that relaying patches across meshes from a default host replica scope does not stamp the host replica ID as a wire `ScopeId` or spawn phantom composite scopes. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/ShardCatalogIndexAndHotPathTests.cs` | Integration and hot-path allocation tests verifying zero-allocation cached `CompositeDocumentKey` formatting/parsing and O(K) single-shard snapshot pull resolution via `IShardCatalogIndex`. |
| `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests/StripePipelineGuardrailsIntegrationTests.cs` | Fixed cascade snapshot count assertion, suppressed background delta promotion race during observer test setup, and used `ReadOnlyMemory<byte>` Moq matcher in patch observer test. |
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
| `$/Ama.Enterprise.CRDT.Distributed/Extensions/DottedVersionVectorExtensions.cs` | Centralized extension methods for `DottedVersionVector` and `ShardVersionVectorMap` emptiness checks, deep cloning with string pooling, and structural equality. |
| `$/Ama.Enterprise.CRDT.Distributed/Extensions/ServiceCollectionExtensions.cs` | Registered scoped `IShardCatalogIndex` (`ShardCatalogIndex`) in DI. |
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
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMessageWrapper.cs` | Made `SenderReplicaId` a mandatory positional parameter on `CrdtMessageWrapper`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMigrationOptions.cs` | Configuration model for defining source/target replicas, type aliases, concurrency, shard partitioning, and tombstone propagation for live migrations. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMigrationStage.cs` | Enum defining the lifecycle stages (`NotStarted`, `Initializing`, `Backfilling`, `StreamingLive`, `Converged`, `Drained`) of a live CRDT migration bridge. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtMigrationStatusDto.cs` | Readonly record struct reporting real-time migration metrics, queue depth, and convergence status. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtPatchMessage.cs` | Transmission model conveying replicated CRDT patches targeted asynchronously across active nodes. |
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
| `$/Ama.Enterprise.CRDT.Distributed/Models/DemotedShardHandoffEntryDto.cs` | Readonly record struct storing the retained causal version vector and composite document keys for a locally demoted CRDT shard. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtOptions.cs` | Updated `ThrowOnCrossStripeSynchronousWait` XmlDocs to document fail-fast enforcement against synchronous acknowledged pipeline re-entry inside observer callbacks. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtOptionsValidator.cs` | Added positive boundary validation for `MaxCommandSpawnDepth` and `StripeWatchdogStallThresholdMilliseconds`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtP2pJsonContext.cs` | Registered `CrdtSnapshotPullStatus`, `CrdtPulledDocumentSnapshotDto`, `CrdtSnapshotPullRequestDto`, and `CrdtSnapshotPullResponseDto` for AOT serialization. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtP2pRegistration.cs` | Configuration payload explicitly mapping a P2P mesh to a local CRDT replica for targeted topological evaluations. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtReplicaRegistration.cs` | Represents a dynamically registered Replica ID enforcing discrete CRDT multi-mesh state architectures. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtSystemAotContext.cs` | Added `ConcurrentDictionary<string, CrdtRegistryEntry>` to the AOT reflection context for the internal registry state. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtSystemJsonContext.cs` | Added `JournaledOperation` and `CrdtOperation` to the AOT JSON context to support `DiskWriteAheadBuffer` serialization. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DocumentMemoryFootprintDto.cs` | Clarified XmlDocs that the footprint reflects the document's current residency form without serializing or unpacking. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ForbidFromStripeContextAttribute.cs` | Compile-time marker attribute prohibiting cross-stripe synchronous waits, flush barriers, and acknowledged orchestrator entry points from being called inside stripe workers. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/IntentDeliveryMode.cs` | Enum specifying `Acknowledged` vs `FireAndForget` delivery modes when forwarding operation intents to distributed CRDT shards. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ObserverCallbackScope.cs` | Readonly record struct scope marking active `AsyncLocal` execution frames with `IsInsideObserverCallback = true` and automatically detaching exited scopes. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/OrchestratorInitializationStage.cs` | Enum defining `NotStarted`, `Initializing`, and `Initialized` lifecycle stages for `ICrdtDocumentOrchestrator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/PooledDocumentCommand.cs` | Added idempotent scoped `DocumentCommandPipeline` pending-count tracking (`TrackScopePending` / `ReleaseScopePendingTracking`) released automatically on pool reset. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/RegistryObserverTriggerMode.cs` | Internal enum controlling whether system registry mutations enqueue delta keys, schedule background delta commands, or suppress orchestrator observer triggers while notifying external state observers. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/RingTopologyEpochDto.cs` | Readonly record struct capturing peer registry, cluster state tracker, and system registry mutation versions for O(1) topology reconciliation guards. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ScopeAccessContext.cs` | Readonly record struct carrying `ScopeId`, `PeerNetworkId`, `MeshId`, and `MessageType` for `IScopeAccessPolicy` evaluations. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/SerializedDocumentCheckpointDto.cs` | Readonly record struct representing a pre-serialized CRDT document checkpoint payload for batch persistence. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/ShardGmvvEvaluationDto.cs` | Readonly record struct encapsulating evaluated shard Global Minimum Version Vector (GMVV) bounds and peer participation status. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/StripeExecutionContextAttribute.cs` | Compile-time marker attribute identifying methods executing on a `DocumentCommandStripePool` worker thread or synchronous observer callback. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/StripeExecutionFrame.cs` | Immutable `readonly record struct` capturing active worker stripe execution metadata, spawn depth, observer state, and lineage formatting. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/TrackedClusterPeerStateDto.cs` | Readonly record struct representing a tracked remote CRDT replica's active network peer ID (if connected) and shard version vector state for GMVV calculation. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/CrdtAntiEntropyCoordinator.cs` | Eliminated O(S × N) departing handoff scans via `IShardCatalogIndex` and replaced `GetActiveDocuments()` list copies with `TryGetActiveOrDemotingDocument` and `EnumerateActiveDocuments()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/CrdtAntiEntropyService.cs` | Included `ActiveSnapshotPullLeases` and `RemainingSnapshotPullItems` in adaptive anti-entropy backoff interval calculation. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/CrdtSnapshotPullCoordinator.cs` | Awaited in-flight Stage 1 registry bootstrap leases inside `RunEvaluationLoopAsync` so background evaluations deterministically proceed to Stage 2 without relying on sharding promotion re-triggers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/DemotedShardHandoffRegistry.cs` | Replaced internal DVV cloning/emptiness helpers with `DottedVersionVectorExtensions` and migrated `RetainedShardState.SyncRoot` to `System.Threading.Lock`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/ICrdtAntiEntropyCoordinator.cs` | Added `DispatchDepartingNodeHandoffAsync` to coordinate departing DVV advisories and ephemeral `MemoryCrdtStorage` single-target fallback during graceful shutdown. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/ICrdtSnapshotPullCoordinator.cs` | Added `NotifyLocalShardsPromoted` and `NotifyPeerTopologyChanged` to the snapshot pull coordinator contract. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/IDemotedShardHandoffRegistry.cs` | Scoped registry contract retaining demoted shard causal DVVs and document keys so new shard owners can pull stored checkpoints on demand. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/IShardVersionVectorManager.cs` | Fixed duplicate XmlDoc `<param>` tags and summary sentences and added an XmlDoc `<example>` block. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/AntiEntropy/ShardVersionVectorManager.cs` | Consolidated `DottedVersionVector` deep cloning via `DottedVersionVectorExtensions.Clone`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/DetachedTaskRunner.cs` | Centralized `[AllowDetachedStripeDispatch]` helper executing detached `Task.Run`, fire-and-forget, and timer creation with `ExecutionContext.SuppressFlow()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/DocumentCommandPipeline.cs` | Unified scope-level pending command accounting across both acknowledged and fire-and-forget commands and exposed the underlying `StripePool` internally for orchestrator pipeline sharing. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/DocumentCommandStripePool.cs` | Delegated suppressed-flow worker and watchdog timer startup to `DetachedTaskRunner`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/IDocumentCommandPipeline.cs` | Annotated `EnqueueAndWaitAsync` and `FlushAsync` with `[ForbidFromStripeContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/IDocumentCommandStripePool.cs` | Annotated `EnqueueAndWaitAsync` and `FlushScopeAsync` with `[ForbidFromStripeContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Commands/IDocumentCommandTarget.cs` | Annotated `ExecuteCommandInternalAsync` with `[StripeExecutionContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/CrdtDocumentOrchestrator.cs` | Integrated incremental `IShardCatalogIndex` updates across promotions/deletions and implemented `ActiveDocumentCount` and `EnumerateActiveDocuments(bool includeRegistry)`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/DistributedCrdtScopeManager.cs` | Migrated idle dynamic scope eviction checkpointing from `GetActiveDocuments()` to `EnumerateActiveDocuments()`. |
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
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/DistributedCrdtDocument.cs` | Migrated `debounceSyncRoot` to `Lock`, delegated suppressed-flow timer arming to `DetachedTaskRunner` and DVV checks to `DottedVersionVectorExtensions`, and removed unused `GetActiveDocumentIdsForShard`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/DocumentFactory.cs` | Simplified `ShardIdProvider` resolution in `ScopedDocumentDependencies` to use the decorated service provider directly. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/DocumentFactoryRegistry.cs` | Default singleton implementation of `IDocumentFactoryRegistry` caching type-to-alias and alias-to-factory mappings across all scopes. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDemotableCrdtDocument.cs` | Replaced blocking cross-stripe demotion preparation with `TryScheduleDemotionOnOwnStripe` for non-blocking own-stripe demotion draining and checkpoint finalization. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDistributedCrdtDocument.cs` | Clarified `EstimateObjectSizeAsync` and `EstimateMemoryFootprintAsync` XmlDocs that estimation never unpacks, serializes, or alters LRU residency. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDocumentFactory.cs` | Factory interface for AOT-friendly creation and deserialization of strongly-typed distributed CRDT document containers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/IDocumentFactoryRegistry.cs` | Singleton registry interface mapping document state types and string aliases to `IDocumentFactory` instances. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/SystemRegistryDocumentIdProviderDecorator.cs` | Updated `EnsureInnerResolved` to inspect `IEnumerable<IDocumentIdProvider>` and wrap the latest custom provider registered in DI. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/SystemRegistryServiceProvider.cs` | Fixed `GetService` to resolve the latest registered `IShardIdProvider` and `IDocumentIdProvider` rather than sticking on the first `SystemRegistry*Decorator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Documents/SystemRegistryShardIdProviderDecorator.cs` | Updated `EnsureInnerResolved` to only override the inner provider when a custom or decorated provider was registered after the current decorator instance. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/ICrdtDocumentOrchestrator.cs` | Exposed `ActiveDocumentCount` and `EnumerateActiveDocuments(bool includeRegistry = true)` on `ICrdtDocumentOrchestrator` to avoid intermediate list allocations. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtCheckpointService.cs` | Used `ICrdtDocumentOrchestrator.EnumerateActiveDocuments` across both concrete and custom orchestrators. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtCompactionService.cs` | Used `ICrdtDocumentOrchestrator.EnumerateActiveDocuments()` directly without concrete downcasting. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtInitializationService.cs` | Replaced `GetActiveDocuments()` allocations with `ActiveDocumentCount` and `EnumerateActiveDocuments()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtJournalFlushService.cs` | Multiplexed WAL batch flushing across active scopes with `PendingCount > 0` instead of spawning permanent per-scope background loops. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtMaintenanceService.cs` | Delegated pure memory storage checks to `IsPureMemoryStorage()` and unified GMVV/threshold journal trimming through `ICrdtJournalTrimService`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtShutdownCoordinator.cs` | Migrated scope shutdown document flushing from `GetActiveDocuments()` to `EnumerateActiveDocuments()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtShutdownService.cs` | Updated `StartAsync` and `StopAsync` to idempotently initialize shutdown signal handlers and execute the scope flush pipeline when running in AOT slim or `IHostedService`-only contexts where `IHostedLifecycleService` methods (`StartingAsync`/`StoppingAsync`) are not invoked. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/DistributedCrdtTelemetry.cs` | Added `crdt.pull.requests_sent`, `crdt.pull.pages_merged`, `crdt.pull.failovers`, `crdt.pull.busy_rejections`, and `crdt.pull.page_bytes` OpenTelemetry instruments. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/ICrdtShutdownCoordinator.cs` | Added `ShutdownToken` to expose a cancellation token triggered as soon as a shutdown or scope flush begins. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/IDistributedCrdtTelemetry.cs` | Added snapshot pull telemetry recording methods (`RecordSnapshotPullRequestSent`, `RecordSnapshotPullPageMerged`, `RecordSnapshotPullFailover`, and `RecordSnapshotPullBusyRejection`). |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/CrdtMapReduceCoordinator.cs` | Leveraged `IShardCatalogIndex` for targeted-shard Map/Reduce candidate discovery and `EnumerateActiveDocuments(includeRegistry: false)` for active document enumeration. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/CrdtMapReduceExecutor.cs` | Replaced duplicated on-demand shard hydration helpers with `ShardOnDemandHydrator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtClusterQuery.cs` | Specialization of `ICrdtMapReduce` where the intermediate accumulator and final result types are identical. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtMapReduce.cs` | Core interface for distributed Map -> Combine -> Reduce computations over in-memory CRDT documents. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtMapReduceCoordinator.cs` | Interface for coordinating distributed Map/Reduce jobs and cluster queries across local and remote CRDT shards. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ICrdtMapReduceExecutor.cs` | Internal non-generic AOT execution adapter interface for keyed DI resolution of Map/Reduce handlers. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/MapReduce/ShardOnDemandHydrator.cs` | Shared per-execution helper detecting unhydrated local shards behind tracked peers and hydrating them on demand via `ICrdtSnapshotPullCoordinator`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/CrdtMigrationBridgeService.cs` | Delegated composite document key raw ID extraction to `CompositeDocumentKey.ExtractRawDocumentId`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/CrdtMigrationManager.cs` | Default implementation of `ICrdtMigrationManager` aggregating status and drain operations across all registered migration bridges. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/ICrdtDocumentMigrator.cs` | Added `previousSourceDocument` parameter to `MigrateDocumentAsync` to support three-way merging during live migrations. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/ICrdtMigrationBridge.cs` | Interface for inspecting status, enqueueing live document changes, and draining a specific migration bridge. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Migrations/ICrdtMigrationManager.cs` | Coordinator interface for checking cluster-wide migration convergence and draining all active migration bridges before cutover. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/IClusterStateObserver.cs` | Annotated `OnClusterTopologyChanged` with `[StripeExecutionContext]` and added XmlDoc example. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/ICrdtOrchestratorObserver.cs` | Observer interface tracking global document matrix bounding topologies dynamically tracking generic promotions and explicit structural tombstones natively isolating logic seamlessly smoothly exactly smoothly intelligently. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/IDocumentPatchObserver.cs` | Added default `FlushAsync` method to `IDocumentPatchObserver`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/IDocumentStateObserver.cs` | Generic structural evaluation observer securely signaling document modifications bypassing legacy rigid event memory leak vulnerabilities explicitly efficiently safely gracefully successfully exactly securely. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/MigrationSourceStateObserver.cs` | Resolved `ICrdtMigrationBridge` instances lazily to avoid circular DI resolution when `DistributedCrdtScopeManager` initializes replica scopes in its constructor. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/OrchestratorClusterStateObserver.cs` | Annotated `OnClusterTopologyChanged` with `[StripeExecutionContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Observers/OrchestratorRegistryStateObserver.cs` | Passed `CancellationToken.None` when scheduling fire-and-forget catalog/topology reconciliation from registry observer notifications. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/CrdtRemoteProxyClient.cs` | Replaced duplicated wire scope resolution with `ScopeMeshResolver.GetWireScopeId`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/CrdtTopologyReconciler.cs` | Guarded `NotifyPromotedShardsForPull` on `options.EnableSharding` so peer state updates and registry catalog reconciliations in non-sharded clusters do not trigger unsolicited background shard-promotion pulls. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/ICrdtRemoteProxyClient.cs` | Removed `PushDemotedDocumentSnapshotToTargetPeersAsync` from `ICrdtRemoteProxyClient`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/ICrdtTopologyReconciler.cs` | Annotated stripe reconciliation methods with `[StripeExecutionContext]` and external demotion wait barriers with `[ForbidFromStripeContext]`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/IShardCatalogIndex.cs` | Scoped interface for the O(1) secondary `ShardId -> CompositeKeys` catalog index. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Orchestration/ShardCatalogIndex.cs` | Thread-safe scoped implementation of `IShardCatalogIndex` providing lock-free fast-path lookups and version-guarded synchronization with the system registry. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtP2pPayloadHandler.cs` | Consolidated isolated peer relay sends onto `IIsolatedPeerDispatcher`, scope/mesh resolution onto `ScopeMeshResolver`, and DVV cloning onto `DottedVersionVectorExtensions`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtPatchBroadcaster.cs` | Made `IP2pAlgorithm` optional in `CrdtPatchBroadcaster` so standalone CRDT replicas without a bound P2P mesh activate cleanly. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtRpcPayloadProcessor.cs` | Eliminated O(N) full-catalog scans on unpinned `CrdtSnapshotPullReq` requests via `IShardCatalogIndex` and replaced `GetActiveDocuments()` linear scans on `CrdtReadReq`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtStateSyncPayloadProcessor.cs` | Used `IShardCatalogIndex`, `TryGetActiveOrDemotingDocument`, and `EnumerateActiveDocuments()` during state sync evaluation to avoid full document list copies and linear scans. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/CrdtTopologyObserver.cs` | Delegated detached stabilization dispatch to `DetachedTaskRunner.FireAndForget` and scope authorization checks to `ScopeMeshResolver`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/ICrdtRpcPayloadProcessor.cs` | Updated XmlDocs to include `CrdtSnapshotPullReq` and `CrdtSnapshotPullRes` envelope processing. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/ICrdtStateSyncPayloadProcessor.cs` | Updated XmlDocs to reflect metadata-only topology announcements, contiguous delta patch dispatch, and pull-coordination DVV advisories. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/IIsolatedPeerDispatcher.cs` | Scoped interface for sending direct P2P payloads to remote peers with per-peer timeout isolation and failure-detector reporting. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/P2p/IsolatedPeerDispatcher.cs` | Default implementation of `IIsolatedPeerDispatcher` consolidating per-peer timeout isolation and `IFailureDetector` escalation across patch broadcasting and relaying. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/DistributedCrdtScopeFactory.cs` | Wrapped `DistributedCrdtScope.ServiceProvider` with `SystemRegistryServiceProvider` so all scope resolutions of `IShardIdProvider` and `IDocumentIdProvider` are decorated even when custom providers are registered after `AddDistributedCrdtCore()`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/IDistributedCrdtScope.cs` | Added `IsPinnedHostScope`, `LastActivityTimestamp`, and `TouchActivity()` to track scope lifecycle and activity. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/IDistributedCrdtScopeFactory.cs` | Added `isPinnedHostScope` parameter to `CreateScope(string scopeId, string hostReplicaId, bool isPinnedHostScope = false)`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/IScopeMeshResolver.cs` | Scoped interface for resolving bound P2P mesh IDs, logical/wire scope IDs, and scope-level peer replication authorization. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Scopes/ScopeMeshResolver.cs` | Default implementation and static helper suite for `IScopeMeshResolver`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ClusterStateTracker.cs` | Migrated `syncRoot` to `Lock` and replaced internal DVV/map cloning helpers with `DottedVersionVectorExtensions.Clone`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ConsistentHashShardDistributionManager.cs` | Migrated `syncRoot` to `Lock`, reused `ScopeMeshResolver.GetBoundMeshIds`, and removed the redundant nested condition in `ResolveTargetsFromSnapshot`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/CrdtEvictionService.cs` | Migrated peer eviction and identity reboot loops from `GetActiveDocuments()` to `EnumerateActiveDocuments()`. |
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
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/IDistributedCrdtStorage.cs` | Inherited `IDistributedCrdtReadOnlyStorage` and added an optional `SeedStorage` property for read-only seed hydration. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/InMemoryWriteAheadBuffer.cs` | Refactored into a thin wrapper delegating queue staging, backpressure, and batch reads to `WriteAheadQueueCore`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/MemoryCrdtStorage.cs` | Migrated `syncRoot` to `Lock` and delegated raw document ID extraction to `CompositeDocumentKey`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/SeedFallbackDistributedCrdtStorageDecorator.cs` | Decorator pairing a primary `IDistributedCrdtStorage` with a read-only `IDistributedCrdtReadOnlyStorage` seed provider. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/StorageJournalForwarder.cs` | Replaced local suppressed-flow helper with `DetachedTaskRunner.Run`. |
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
| `$/Ama.Enterprise.P2p.AspNetCore/Services/AspNetCoreTransport.cs` | Removed `IPeerRegistry` and `RemoveDeadPeerAsync`, and distinguished HTTP timeouts (`TimeoutException`) from caller cancellations. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/AspNetCoreTransportListener.cs` | Refactored standalone listener initialization formatting standard library path constraints guaranteeing distinct execution spaces. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/Discovery/AspNetCorePeerHandshaker.cs` | Migrated to `HandshakeAddress` supporting full HTTP/HTTPS URLs and bare `host:port` targets, disposed `HttpClient`, used zero-copy `MemoryStream.TryGetBuffer` span deserialization with `RequestAborted`, and authenticated inbound peers before returning `200 OK`. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/HttpInboundDispatcher.cs` | Used `MemoryStream.TryGetBuffer` to pass a `ReadOnlySpan<byte>` to `IMeshWireEncoder.Decode` without allocating a duplicate byte array. |
| `$/Ama.Enterprise.P2p.AspNetCore/Services/IHttpInboundDispatcher.cs` | Contract decoupling generic abstract HTTP routing frameworks. Consolidated from removed Http.Core package. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/CertificateNetworkIntegrationTests.cs` | Integration tests verifying network connectivity and drop routines mapping dynamically evaluated certificate authentication boundaries resolving decentralized topological rules. Appended E2E end-to-end multi-node tests verifying deduplication mechanics and dynamic adaptability when nodes join and drop using strict certificate authentication. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/Handlers/TestMessageHandler.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/Models/TestNode.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/P2pAdvancedIntegrationTests.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/P2pNetworkIntegrationTests.cs` | Contains complex integration tests validating TCP binding, deduplications, and payload distributions. Removed obsolete direct `HttpClient` testing replacing it with `ITransportRouter`. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/P2pVersioningIntegrationTests.cs` | Updated `Network_ShouldAcceptMessages_WithCurrentYamlProtocolVersion_0_1_to_0_2` to exchange a mix of `0.1.0` and `0.2.0` protocol version messages between two nodes. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/PushPullGossipIntegrationTests.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/QuicNetworkIntegrationTests.cs` | Added integration testing evaluating multiplexed encrypted QUIC TLS 1.3 behaviors validating standard networking flows. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/SessionRoutingIntegrationTests.cs` | Integration tests verifying end-to-end multi-mesh Zero-Trust routing policies tracking token validations, outbound drops, and inbound structural rejections implicitly. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/TcpNetworkIntegrationTests.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/UdpNetworkIntegrationTests.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/UdpPeerDiscoveryIntegrationTests.cs` | Added integration test verifying `StaticPeerDiscovery` paired with `UdpPeerHandshaker` and bidirectional registration. |
| `$/Ama.Enterprise.P2p.IntegrationTests/Algorithms/WireEncryptionIntegrationTests.cs` | Integration tests validating End-to-End (E2E) AES-GCM data-in-transit wire encryption logic mapping dynamically without topology drops across shared network configurations. |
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
| `$/Ama.Enterprise.P2p.UnitTests/Models/Core/HandshakeAddressTests.cs` | Unit tests covering `HandshakeAddress` parsing, normalization, IPv6 handling, scheme/host/port/path extraction, and wildcard fallback substitution. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/InMemoryPeerRegistryTests.cs` | Added unit test verifying `TopologyVersion` increments only on actual membership or status transitions. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/MessageDispatcherTests.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/PeerHandshakeCoordinatorTests.cs` | Unit tests covering `PeerHandshakeCoordinator` handshake orchestration, self/empty ID rejection, authentication checks, heartbeat recording, and optional peer registration. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/RandomPeerSelectorTests.cs` | No description provided. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Core/TimeBasedFailureDetectorTests.cs` | Added unit tests covering transient send failure absorption, `RecordSendSuccessAsync` reset, and `Active -> Suspect -> Dead` failure escalation. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Discovery/DnsPeerDiscoveryTests.cs` | Migrated `DnsPeerDiscovery` unit tests to `PeerHandshakeCoordinator` and `HandshakeAddress`, and added IPv6 literal target coverage. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/Discovery/StaticPeerDiscoveryTests.cs` | Unit tests covering `StaticPeerDiscoveryOptions`, concurrent target polling, self-address skipping, failure/timeout isolation, and DI registration. |
| `$/Ama.Enterprise.P2p.UnitTests/Services/P2pHostedServiceEpic2Tests.cs` | Updated `DirectMessageSender` test to verify caller cancellation isolation and gradual `Active -> Suspect -> Dead` eviction via `IFailureDetector`. |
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
| `$/Ama.Enterprise.P2p/Constants.cs` | Global constants for the P2P module, including protocol versions and payload size limits. |
| `$/Ama.Enterprise.P2p/Extensions/CertificateAuthenticatorServiceCollectionExtensions.cs` | Pooled `meshId` and registration keys via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/DnsDiscoveryServiceCollectionExtensions.cs` | Updated `AddDnsPeerDiscovery` to inject keyed `IPeerHandshakeCoordinator`. |
| `$/Ama.Enterprise.P2p/Extensions/GossipNetworkServiceCollectionExtensions.cs` | Pooled `meshId` via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/IP2pMeshBuilder.cs` | Interface for building and configuring specific Keyed DI mesh profiles. |
| `$/Ama.Enterprise.P2p/Extensions/P2pMeshBuilder.cs` | Pooled `MeshId` on `P2pMeshBuilder` initialization via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/P2pMeshRegistrationTracker.cs` | Pooled `meshId` and composite registration keys via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/PushPullGossipNetworkServiceCollectionExtensions.cs` | Pooled `meshId` via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/QuicTransportServiceCollectionExtensions.cs` | Removed `IPeerRegistry` injection from `QuicTransport` DI registration. |
| `$/Ama.Enterprise.P2p/Extensions/ServiceCollectionExtensions.cs` | Registered `P2pHostedService` as both `IHostedService` and `IPeerTopologyObserver`, and exposed `TransportRouter` for outbound activity timestamp tracking. |
| `$/Ama.Enterprise.P2p/Extensions/SessionAuthenticationServiceCollectionExtensions.cs` | Pooled `meshId` and keyed service identifiers via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/StaticDiscoveryServiceCollectionExtensions.cs` | Extension methods registering protocol-agnostic `StaticPeerDiscovery` and `StaticPeerDiscoveryOptions` per mesh. |
| `$/Ama.Enterprise.P2p/Extensions/TcpTransportServiceCollectionExtensions.cs` | Removed `IPeerRegistry` injection from `TcpTransport` DI registration. |
| `$/Ama.Enterprise.P2p/Extensions/UdpDiscoveryServiceCollectionExtensions.cs` | Updated `AddUdpPeerDiscovery` to inject keyed `IPeerHandshakeCoordinator`. |
| `$/Ama.Enterprise.P2p/Extensions/UdpTransportServiceCollectionExtensions.cs` | Removed `IPeerRegistry` injection from `UdpTransport` DI registration. |
| `$/Ama.Enterprise.P2p/Extensions/WireEncoderServiceCollectionExtensions.cs` | Pooled `meshId` and registration keys via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Extensions/ZeroTrustRoutingServiceCollectionExtensions.cs` | Pooled `meshId` and keyed service identifiers via `CrdtStringPool.Shared`. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipMessage.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipMessageType.cs` | Added `Heartbeat` and `Goodbye` control message types for lightweight liveness keepalives and instant graceful disconnect eviction. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/GossipOptions.cs` | Added `SeenMessageRetention`, `MaxSeenMessages`, and `MaxOutboundQueueSize` to bound gossip memory usage. |
| `$/Ama.Enterprise.P2p/Models/Algorithms/PushPullGossipOptions.cs` | Added `MessageCacheRetention`, `MaxCachedMessages`, and `MaxOutboundQueueSize` to bound push-pull gossip memory usage. |
| `$/Ama.Enterprise.P2p/Models/Core/CertificateAuthenticatorOptions.cs` | Added `RevocationMode` property allowing configuration of X509 certificate revocation checks (e.g., NoCheck for air-gapped environments). |
| `$/Ama.Enterprise.P2p/Models/Core/FailureDetectorOptions.cs` | Added `ConsecutiveSendFailuresForSuspect` (default 2) and `ConsecutiveSendFailuresForDead` (default 5) thresholds. |
| `$/Ama.Enterprise.P2p/Models/Core/HandshakeAddress.cs` | Readonly record struct representing a normalized control-plane handshake address with URI, bare `host:port`, IPv6, and wildcard fallback host support. |
| `$/Ama.Enterprise.P2p/Models/Core/IExtensibleDistributedPayload.cs` | Added `[JsonIgnore]` attribute to the `BinaryExtensionData` property explicitly avoiding System.Text.Json serializing empty or unmapped internal binary structures, correctly encapsulating STJ from MessagePack behaviors. |
| `$/Ama.Enterprise.P2p/Models/Core/IMeshMessage.cs` | Added required standardized `SenderId` bounding origin payloads decoupled traversing generic algorithms. |
| `$/Ama.Enterprise.P2p/Models/Core/P2pMeshMetadata.cs` | Metadata record registering a specific mesh identifier into the global dependency container for orchestration. |
| `$/Ama.Enterprise.P2p/Models/Core/P2pNodeOptions.cs` | Lowered default `MaxDiscoveryInterval` to 30 seconds and added `EnableGracefulGoodbye` and `GoodbyeTimeout` options. |
| `$/Ama.Enterprise.P2p/Models/Core/P2pNodeOptionsValidator.cs` | Added positive `TimeSpan` validation for `GoodbyeTimeout`. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerEndpoint.cs` | Abstract base record for peer endpoints, configured with JSON polymorphic attributes mapping same-assembly derivatives to support standard AOT serialization. Updated tolerant reader payload properties to be nullable avoiding record equality reference failures. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerHandshakePayload.cs` | DTO encapsulating the peer identity and its specific authentication handshake payload during Phase 2 generic negotiations. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerId.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerNode.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Models/Core/PeerStatus.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Models/Core/SessionAuthenticatorOptions.cs` | Configuration structure for tuning session and token-based authentication capabilities within a Zero-Trust P2P mesh architecture. |
| `$/Ama.Enterprise.P2p/Models/Core/SessionContext.cs` | DTO representing an authenticated session context with explicit claims extracted from the network handshakes. |
| `$/Ama.Enterprise.P2p/Models/Core/WireEncoderOptions.cs` | Configuration options explicitly enforcing data-in-transit wire formatting and optional generic cryptographic bounds. |
| `$/Ama.Enterprise.P2p/Models/Discovery/DnsDiscoveryOptions.cs` | Added `Targets` collection, fluent `AddTarget`/`AddTargets` helpers for multiple URL/port combinations, and structural equality/copy handling while retaining backwards compatibility with `Hostname` and `TargetPort`. |
| `$/Ama.Enterprise.P2p/Models/Discovery/DnsDiscoveryTarget.cs` | Readonly record struct representing a normalized DNS hostname/URL, port, and SRV flag target for peer discovery. |
| `$/Ama.Enterprise.P2p/Models/Discovery/SrvRecordTarget.cs` | Data structure representing a resolved target hostname and port from a DNS SRV query. |
| `$/Ama.Enterprise.P2p/Models/Discovery/StaticPeerDiscoveryOptions.cs` | Configuration options for protocol-agnostic static peer discovery with `HandshakeAddress` targets and structural equality. |
| `$/Ama.Enterprise.P2p/Models/Discovery/UdpDiscoveryMessage.cs` | Replaced `HandshakePort` with opaque `HandshakeAddress` string. |
| `$/Ama.Enterprise.P2p/Models/Discovery/UdpDiscoveryOptions.cs` | Removed the AdvertisedHandshakePort, standardizing decoupled generic mesh boundaries. |
| `$/Ama.Enterprise.P2p/Models/Discovery/UdpHandshakeOptions.cs` | Added optional `AdvertisedHost` property for advertising an explicit UDP handshake host. |
| `$/Ama.Enterprise.P2p/Models/P2pJsonSerializerContext.cs` | Appended explicit `PeerHandshakePayload` mappings directly evaluating JSON boundaries. |
| `$/Ama.Enterprise.P2p/Models/Transports/QuicPeerEndpoint.cs` | Represents an isolated QUIC network address enabling the resolution of specific distributed multiplexed targets explicitly. |
| `$/Ama.Enterprise.P2p/Models/Transports/QuicTransportOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound QUIC streams. |
| `$/Ama.Enterprise.P2p/Models/Transports/TcpPeerEndpoint.cs` | Represents a TCP network address endpoint. |
| `$/Ama.Enterprise.P2p/Models/Transports/TcpTransportOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound TCP connections and writes. |
| `$/Ama.Enterprise.P2p/Models/Transports/UdpPeerEndpoint.cs` | Represents a UDP network address endpoint. |
| `$/Ama.Enterprise.P2p/Models/Transports/UdpTransportOptions.cs` | Added configurable `SendTimeout` (default 5 seconds) for outbound UDP datagram sends. |
| `$/Ama.Enterprise.P2p/README.md` | Documented decoupled `HandshakeAddress` two-phase discovery and added a `StaticPeerDiscovery` + `AspNetCorePeerHandshaker` configuration example. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/GossipAlgorithm.cs` | Reported outbound gossip send failures/successes through `IFailureDetector` instead of relying on transport-level peer eviction. |
| `$/Ama.Enterprise.P2p/Services/Algorithms/PushPullGossipAlgorithm.cs` | Reported outbound push-pull send failures/successes through `IFailureDetector` instead of relying on transport-level peer eviction. |
| `$/Ama.Enterprise.P2p/Services/Core/ApplicationPayloadDispatcher.cs` | Composite orchestrator dispatching to abstract domain observers. |
| `$/Ama.Enterprise.P2p/Services/Core/CertificatePeerAuthenticator.cs` | Updated certificate chain validation to respect the configured `RevocationMode` from options, enabling offline support. |
| `$/Ama.Enterprise.P2p/Services/Core/DirectMessageSender.cs` | Replaced immediate peer removal with `IFailureDetector.RecordSendFailureAsync`/`RecordSendSuccessAsync` reporting and ignored caller-initiated cancellations. |
| `$/Ama.Enterprise.P2p/Services/Core/IApplicationPayloadDispatcher.cs` | Dispatches targeted application payloads. |
| `$/Ama.Enterprise.P2p/Services/Core/IApplicationPayloadHandler.cs` | Defines a domain-level consumer decoupling underlying distribution protocols. |
| `$/Ama.Enterprise.P2p/Services/Core/IDirectMessageSender.cs` | Defines a targeted point-to-point payload delivery contract decoupling anti-entropy processes from gossip epidemic broadcasts honoring the Single Responsibility Principle. |
| `$/Ama.Enterprise.P2p/Services/Core/IFailureDetector.cs` | Added `RecordSendFailureAsync` and `RecordSendSuccessAsync` with default implementations for gradual outbound failure suspicion and confirmation. |
| `$/Ama.Enterprise.P2p/Services/Core/IInboundMessageQueue.cs` | Added `PendingCount` property to expose the number of unprocessed inbound network messages waiting in the queue. |
| `$/Ama.Enterprise.P2p/Services/Core/IMeshRoutingPolicy.cs` | Interface for defining zero-trust routing policies that accept or reject messages based on session contexts. |
| `$/Ama.Enterprise.P2p/Services/Core/IMeshWireEncoder.cs` | Updated `Decode` to accept `ReadOnlySpan<byte>` instead of `byte[]`. |
| `$/Ama.Enterprise.P2p/Services/Core/IP2pAlgorithm.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Services/Core/IP2pRpcCorrelator.cs` | Contract for correlating asynchronous outbound P2P requests with inbound network responses enforcing strict stateless async mappings. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerAuthenticator.cs` | Expanded evaluating explicit outgoing local data arrays actively traversing generic topologies. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerDiscovery.cs` | Defines mechanisms for discovering other peers. Refactored to decouple active discovery probes and internal passive listeners from local background loops. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerHandshakeCoordinator.cs` | Interface consolidating Phase 2 handshake execution, identity validation, authentication, heartbeat recording, and optional peer registration. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerHandshaker.cs` | Replaced `LocalHandshakePort` and `IPEndPoint` with `HandshakeAddress` control-plane locators and added XmlDoc examples. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerRegistry.cs` | Added `TopologyVersion` property to expose a monotonically increasing peer topology epoch stamp. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerSelector.cs` | Interface for algorithms that select a generic subset of peers for communication. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerSessionRegistry.cs` | Contract mapping active Peer identifiers to their authenticated Session Context tracking live untrusted multi-mesh topologies. |
| `$/Ama.Enterprise.P2p/Services/Core/IPeerTopologyObserver.cs` | No description provided. |
| `$/Ama.Enterprise.P2p/Services/Core/ISessionTokenValidator.cs` | Interface for validating session authorization tokens like JWTs during peer handshakes. |
| `$/Ama.Enterprise.P2p/Services/Core/ITransport.cs` | Generic interface defining the outbound network transport capabilities, augmented with endpoint routing capabilities. |
| `$/Ama.Enterprise.P2p/Services/Core/ITransportListener.cs` | Generic interface defining the inbound network listener capabilities for receiving protocol messages. |
| `$/Ama.Enterprise.P2p/Services/Core/ITransportRouter.cs` | Interface for routing outgoing messages to the appropriate transport based on the endpoint type. |
| `$/Ama.Enterprise.P2p/Services/Core/InMemoryPeerRegistry.cs` | Added atomic `TryUpdatePeerStatusAsync` so peers are marked `Suspect` or `Active` without resurrecting already-removed peers. |
| `$/Ama.Enterprise.P2p/Services/Core/InMemoryPeerSessionRegistry.cs` | Thread-safe singleton mapping dynamically extracted session contexts per Peer across partitioned boundaries. |
| `$/Ama.Enterprise.P2p/Services/Core/InboundMessageQueue.cs` | Changed `InboundMessageQueue<TMessage>` from an unbounded channel to a bounded channel (capacity 8,192) to apply TCP backpressure during multi-node bursts. |
| `$/Ama.Enterprise.P2p/Services/Core/MeshWireEncoder.cs` | Eliminated intermediate `byte[]` allocations for encryption keys, nonces, unencrypted payload slices, and decrypted buffers by using `ReadOnlySpan<byte>`, `stackalloc`, and `ArrayPool<byte>.Shared`. |
| `$/Ama.Enterprise.P2p/Services/Core/P2pRpcCorrelator.cs` | Updated payload deserialization invoking correct `DeserializeFromBytes<T>` boundaries executing dynamically extracted generic spans. |
| `$/Ama.Enterprise.P2p/Services/Core/PassThroughPeerAuthenticator.cs` | Implemented required generic local array boundaries resolving mapping. |
| `$/Ama.Enterprise.P2p/Services/Core/PeerHandshakeCoordinator.cs` | Default implementation of `IPeerHandshakeCoordinator` centralizing Phase 2 handshake and authentication orchestration. |
| `$/Ama.Enterprise.P2p/Services/Core/PolicyEnforcingPayloadDispatcher.cs` | Decorator implementation over the application dispatcher executing strict inbound policy boundaries preventing unauthorized data evaluation. |
| `$/Ama.Enterprise.P2p/Services/Core/PolicyEnforcingTransportRouter.cs` | Decorator implementation over the outbound transport router preventing malicious or unauthorized broadcasts to generic client sessions explicitly. |
| `$/Ama.Enterprise.P2p/Services/Core/RandomPeerSelector.cs` | Implementation of IPeerSelector utilizing random distribution selection. |
| `$/Ama.Enterprise.P2p/Services/Core/SessionPeerAuthenticator.cs` | Peer authenticator establishing and tracking zero-trust session-based boundaries via tokens instead of traditional mutual TLS certificates. |
| `$/Ama.Enterprise.P2p/Services/Core/TimeBasedFailureDetector.cs` | Tracked consecutive outbound send failures per peer to transition `Active -> Suspect -> Dead` without topology storms on transient transport errors. |
| `$/Ama.Enterprise.P2p/Services/Core/TransportRouter.cs` | Tracked per-endpoint `Stopwatch` timestamps for outbound messages to suppress redundant active heartbeats on busy links. |
| `$/Ama.Enterprise.P2p/Services/Discovery/DnsPeerDiscovery.cs` | Migrated to emit `HandshakeAddress` targets (preserving single-IP hostnames for TLS SNI while expanding multi-IP headless DNS records), deduplicate candidates, and delegate Phase 2 handshaking to `IPeerHandshakeCoordinator`. |
| `$/Ama.Enterprise.P2p/Services/Discovery/IDnsSrvResolver.cs` | Interface defining the contract for resolving DNS SRV records, allowing abstraction over third-party DNS packages. |
| `$/Ama.Enterprise.P2p/Services/Discovery/StaticPeerDiscovery.cs` | Protocol-agnostic `IPeerDiscovery` polling deduplicated `HandshakeAddress` targets concurrently with per-target timeout and failure isolation. |
| `$/Ama.Enterprise.P2p/Services/Discovery/UdpPeerDiscovery.cs` | Migrated to advertise `HandshakeAddress`, apply `WithFallbackHost` on observed source IPs, and delegate Phase 2 handshaking to `IPeerHandshakeCoordinator`. |
| `$/Ama.Enterprise.P2p/Services/Discovery/UdpPeerHandshaker.cs` | Migrated to `HandshakeAddress` (`LocalHandshakeAddress` and `HandshakeAsync`), added DNS resolution for host-based UDP targets, and authenticated inbound peers before responding. |
| `$/Ama.Enterprise.P2p/Services/P2pHostedService.cs` | Reported lightweight heartbeat send failures/successes through `IFailureDetector` and used atomic `TryUpdatePeerStatusAsync` during health ticks. |
| `$/Ama.Enterprise.P2p/Services/Transports/QuicTransport.cs` | Removed `IPeerRegistry` and `RemoveDeadPeerAsync`, unlocked QUIC stream multiplexing outside the connection-establishment lock, added stale connection retry, and threw `TimeoutException` on send timeouts. |
| `$/Ama.Enterprise.P2p/Services/Transports/QuicTransportListener.cs` | Passed the rented buffer slice directly as `ReadOnlySpan<byte>` to `IMeshWireEncoder.Decode` and pooled the 4-byte length buffer. |
| `$/Ama.Enterprise.P2p/Services/Transports/TcpTransport.cs` | Removed `IPeerRegistry` and `RemoveDeadPeerAsync`, added one-shot fresh reconnect retry for stale pooled sockets, and distinguished internal timeouts (`TimeoutException`) from caller cancellations. |
| `$/Ama.Enterprise.P2p/Services/Transports/TcpTransportListener.cs` | Passed the rented buffer slice directly as `ReadOnlySpan<byte>` to `IMeshWireEncoder.Decode` and pooled the 4-byte length buffer. |
| `$/Ama.Enterprise.P2p/Services/Transports/UdpTransport.cs` | Removed `IPeerRegistry` and `RemoveDeadPeerAsync`, and distinguished send timeouts (`TimeoutException`) from caller cancellations. |
| `$/Ama.Enterprise.P2p/Services/Transports/UdpTransportListener.cs` | Overhauled byte extraction evaluating mapped decryptions via injected structural `IMeshWireEncoder` dependencies. |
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
| `$/TechnicalDebt.md` | Marked Part I Phase 4 secondary shard index and hot-path allocation items as completed. |
| `$/global.json` | No description provided. |
| `$/performance.md` | Contains comprehensive load testing scenarios, architecture setups, and performance metrics validating the system's resilience and throughput under different Azure App Service plans. |
| `$/solution.settings.json` | No description provided. |
