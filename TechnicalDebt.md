# Ama.Enterprise.CRDT.Distributed — Technical Debt & Refactoring Inventory

# Ama.Enterprise — Technical Debt & Refactoring Inventory

This document catalogs architectural, maintainability, concurrency, performance, and coding-standard technical debt across core modules:

- **Part I — `Ama.Enterprise.CRDT.Distributed`** (command stripe pool, guardrails, paged snapshot pulls, multi-residency buffers, dynamic scopes)
- **Part II — `Ama.Enterprise.P2p`** (mesh orchestration, gossip & push-pull algorithms, transports, two-phase discovery, wire encoding, zero-trust routing)

---

# Part I: `Ama.Enterprise.CRDT.Distributed`

This document catalogs architectural, maintainability, concurrency, performance, and coding-standard technical debt accumulated in `Ama.Enterprise.CRDT.Distributed` during the rollout of the shard-affinitized command stripe pool, stripe deadlock guardrails, receiver-driven paged snapshot pulls, multi-residency document buffers, and dynamic multi-scope isolation.

---

## Executive Summary & Priority Matrix

| Priority | Category | Primary Impact | Effort |
| --- | --- | --- | --- |
| **P0** | Subtle correctness & cross-node coupling bugs (`IsPureMemoryStorage` unwrapping, static WAL semaphores, GMVV trim divergence, sync-over-async) | Data consistency, test isolation, thread-pool starvation | Low |
| **P1** | Pervasive duplicated helpers (DVV helpers, scope/mesh resolution, composite key parsing, `SuppressFlow` dispatch) | Maintenance drag, inconsistent locking/pooling bugs | Low–Medium |

## 1. Monolithic Classes & Responsibilities to Break Down

Several core services have grown past 850–2,900 lines as new capabilities (stripes, guardrails, pull-based snapshots, residency modes, and delta reconciliation) were layered on top of existing coordinators.

### 1.1 `Services/CrdtDocumentOrchestrator.cs` *(Completed)*
- ~~Currently combines **five distinct responsibilities**:~~
  1. ~~**Public API gateway** for CRUD, reads, writes, Map/Reduce, and anti-entropy delegation.~~
  2. ~~**Active document & shard catalog index** (`activeDocuments`, `shardIdCache`, `TryGetLocalDocument`, `TryGetLocalDocumentFast`, `TryGetActiveOrDemotingDocument`, `TryFindRegistryEntry`).~~
  3. ~~**Stripe command target & initialization gate** (`IDocumentCommandTarget`, `initializeLock`, `initializationGate`).~~
  4. ~~**Ring stabilization timer & coalescing flags** (`ringStabilizationCts`, `ScheduleStabilizedRingRebalance`, `ExecuteStabilizedRingRebalanceTimerAsync`, `deltaSyncPending`, `catalogSyncPending`, `ringRebalancePending`).~~
  5. ~~**Local document promotion engine** (`ProcessPromoteDocumentInternalAsync`, `PromoteSingleDocumentAsync`, `EnsureLocalDocumentRegisteredForFireAndForgetAsync`), which duplicates promotion/handoff-reclaim logic already implemented in `CrdtTopologyReconciler.TryPromoteDocumentEntryAsync`.~~
- *(Done — extracted `IActiveDocumentCatalog` / `ActiveDocumentCatalog` to own `activeDocuments`, `shardIdCache`, `ShardCatalogIndex` coordination, and canonical registry lookups; extracted shared `IDocumentPromoter` / `DocumentPromoter` + `DocumentPromotionResultDto` reused by both `CrdtDocumentOrchestrator` and `CrdtTopologyReconciler`; and extracted `IStabilizedRingRebalanceScheduler` / `StabilizedRingRebalanceScheduler` for bounded-deferral ring stabilization timers.)*

### 1.2 `Services/Documents/DistributedCrdtDocument.cs` *(Completed)*
- ~~Currently mixes **six distinct concerns** inside one generic type:~~
  1. ~~Command stripe execution target & initialization gate.~~
  2. ~~**Active-sync fixed-window batching/debouncing** (`debounceSyncRoot`, `debounceBuffer`, `debounceTimer`, `inFlightDebounceBroadcast`, `ArmDebounceTimerLocked`, `OnDebounceTimerFired`).~~
  3. ~~**Storage hydration & fallback orchestration** (`TryLoadFromReadOnlyStorageAsync`, `ProcessInitializeInternalAsync`, seed storage fallback, migrated-shard lookup, orphaned-document merge).~~
  4. ~~**Causal snapshot advance detection** (`HasIncomingSnapshotAdvance`, `DoesVectorAdvanceOver`, `CombineVersionVectors`, `MergeDotsAboveVersion`, `CreateDottedVersionVectorFromMetadata`).~~
  5. ~~**`CrdtRegistryState`-specific special casing** (`typeof(TState) == typeof(CrdtRegistryState)`, `TryExtractRegistryDeltaKeysForIntent`, `TryExtractRegistryDeltaKeysFromPatch`, `HandlePostMutationNotificationsAsync`, `RegistryObserverTriggerMode`).~~
  6. ~~**Operation shard/clock normalization** (`NormalizeGeneratedOperationShardAndClock`, `NormalizePatchShardId`).~~
- *(Done — extracted `ActiveSyncBatchDebouncer`, `SnapshotCausalAdvanceEvaluator`, `DocumentStorageHydrator<TState>` (shared with `DocumentFactory<TState>`), and `IDocumentPostMutationHook<TState>` / `RegistryPostMutationHook` so `DistributedCrdtDocument<TState>` has zero awareness of `CrdtRegistryState`, `CrdtDocumentOrchestrator`, or `OrchestratorRegistryStateObserver`.)*

### 1.3 `Services/Commands/DocumentCommandStripePool.cs` *(Completed)*
- ~~Combines **four concerns** in ~1,500 lines:~~
    1. ~~Core striped priority queue (`PriorityStripeQueue` nested class) and worker processing loop.~~
    2. ~~`AsyncLocal` execution frame & observer callback scope tracking (`CurrentExecutionFrameLocal`, `ExecutionFrameHolder`, `EnterObserverCallbackScope`).~~
    3. ~~Runtime deadlock & cascade guardrails (cross-stripe wait, observer re-entry, same-stripe init-gate deadlock tracking via `pendingStripeInitializes` / `activeInitGateWaitTargets` / `activeInitGateAbortSignals`, spawn-depth lineage validation).~~
    4. ~~Stall watchdog timer & diagnostic dump formatting (`OnWatchdogTimerTick`, `InspectStalledStripes`, `BuildStripeDiagnosticsDump`).~~
- *(Done — extracted `PriorityStripeQueue`, `StripeExecutionGuard`, and `StripeWatchdogMonitor` into dedicated files under `Services/Commands/`, leaving `DocumentCommandStripePool` focused on command pooling, stripe routing, worker dispatch, and telemetry.)*

### 1.4 `Services/Orchestration/CrdtTopologyReconciler.cs` *(Completed)*
- ~~Mixes registry delta/catalog reconciliation, ring rebalancing, tombstone deletion, stale DVV pruning, and an entire **asynchronous in-flight document demotion state machine** (`PendingDocumentDemotionState`, `inFlightDemotions`, `inFlightDemotionCountsByShard`, `ScheduleDemotionsOnDocumentStripes`, `RunDetachedFallbackDemotion`, `FinalizeScheduledDocumentDemotionAsync`, `TryReclaimInFlightDemotedDocument`, `WaitForPendingDemotionsAsync`, `WaitForDocumentDemotionIfPendingAsync`).~~
- *(Done — extracted `IDocumentDemotionCoordinator` / `DocumentDemotionCoordinator` and `DemotedDocumentEntryDto` to encapsulate all in-flight demotion tracking, own-stripe scheduling, ring-flap reclamation, causal handoff recording, and external demotion wait barriers.)*

### 1.5 `Services/AntiEntropy/CrdtSnapshotPullCoordinator.cs` & `CrdtAntiEntropyCoordinator.cs` *(Completed)*
- ~~`CrdtSnapshotPullCoordinator` (~1,750 lines) mixes Stage-1/Stage-2 scheduling, shard lease lifecycle (`ShardPullLeaseState`), peer scoring/load balancing (`SelectBestSourcePeerAsync`, `activePeerLeaseCounts`), pagination + conservative DVV floor intersection (`PullAllPagesFromPeerAsync`, `IntersectShardStateFloor`), and snapshot merge persistence.~~
- ~~`CrdtAntiEntropyCoordinator` (~1,590 lines) mixes adaptive workload estimation, per-shard anti-entropy locks, identity echo suppression (`lastOutboundIdentityTicks`), legacy push-based `ProvideSnapshotAsync`, and departing-node ephemeral `MemoryCrdtStorage` single-copy fallback handoff (`ExecuteLastResortSingleTargetEphemeralHandoffAsync`).~~
- *(Done — extracted `ISnapshotPullPeerSelector` / `SnapshotPullPeerSelector` + `SnapshotPullPeerCandidateDto` for peer scoring, departing-peer preference, lease-count load balancing, and topology authorization; and extracted `IEphemeralDepartingHandoffCoordinator` / `EphemeralDepartingHandoffCoordinator` from `CrdtAntiEntropyCoordinator`.)*

### 1.6 `Services/MapReduce/CrdtMapReduceCoordinator.cs` & `CrdtMapReduceExecutor.cs` *(Completed)*
- ~~`CrdtMapReduceCoordinator.ExecuteMapReduceAsync` is a single ~550-line method performing candidate discovery, 3 routing modes, local on-demand hydration, local mapping, parallel remote fan-out, short-circuit cancellation, and multi-round failover.~~
- ~~Both `CrdtMapReduceCoordinator` and `CrdtMapReduceExecutor` duplicate `IsLocalShardEmptyBehindTrackedPeers`, `IsVersionVectorEmpty`, and `EnsureLocalShardHydratedAsync`.~~
- *(Done — extracted `IShardOnDemandHydrator` / `ShardOnDemandHydrator` + `ShardHydrationResultDto` shared via DI across `CrdtMapReduceCoordinator` and `CrdtMapReduceExecutor`, split candidate discovery and routing modes into `IMapReduceRoutingPlanner` / `MapReduceRoutingPlanner`, and extracted parallel RPC fan-out, short-circuit cancellation, and multi-round failover into `IMapReduceRemoteBatchDispatcher` / `MapReduceRemoteBatchDispatcher`.)*

### 1.7 `Services/P2p/CrdtRpcPayloadProcessor.cs` *(Completed)*
- ~~Handles four distinct RPC protocols (`Read`, `Intent`, `MapReduce`, `SnapshotPull`) in one `if/else if` chain, with `SnapshotPull` server-side admission control and pagination accounting for ~600 lines.~~
- *(Done — extracted `ICrdtSnapshotPullResponder` / `CrdtSnapshotPullResponder` owning `activeServingSnapshotPulls`, admission slots, and paged snapshot assembly, and delegated `"CrdtSnapshotPullReq"` to it.)*

### 1.8 `Models/PooledDocumentCommand.cs` (God Command Envelope)
`PooledDocumentCommand` previously carried **25+ mutable fields** covering 20 unrelated `DocumentCommandType` operations (document intents, patches, snapshots, evictions, resets, orchestrator promotions, topology reconciliations, demotion callbacks, spawn lineage, and return outputs).

**Recommended refinement:**
- ~~Group optional diagnostic fields (`ParentStripeIndex`, `ParentCommandType`, `ParentDocumentId`, `ParentShardId`, `ParentScopeReplicaId`, `ParentWasInsideObserverCallback`, `CommandLineage`) into a nullable `SpawnLineageInfo` struct/reference (null for root depth-0 commands, eliminating 7 field writes on the common external hot path).~~ *(Done via `SpawnLineageInfo? SpawnLineage` and `ClearSpawnLineage()`)*
- Separate payload unions or lightweight command structs where feasible, keeping only universal fields (`Target`, `Type`, `PriorityOverride`, `CancellationToken`, `IsFireAndForget`) on the base pooled envelope.

---

## 2. Files & Abstractions to Merge or Consolidate

### 2.1 Redundant `DocumentCommandPipeline` Facade vs `DocumentCommandStripePool`
- `Services/Commands/DocumentCommandPipeline.cs` (108 lines) is now a thin forwarding facade over `IDocumentCommandStripePool` that only tracks `scopePendingCommandCount` and binds `scopeReplicaId` for `FlushAsync`.
- Meanwhile, `CrdtDocumentOrchestrator` bypasses `IDocumentCommandPipeline`, injects `IDocumentCommandStripePool` directly, and maintains a *second* `scopePendingCommandCount`.
- Consequently:
  - `CrdtAntiEntropyCoordinator` must manually sum `orchestratorPending + commandPipeline.PendingCommandCount`.
  - `CrdtShutdownCoordinator.FlushSingleScopeAsync` calls *both* `orchestrator.FlushAsync()` and `documentPipeline.FlushAsync()`, issuing two full cross-stripe flush barriers against the exact same `DocumentCommandStripePool`.

**Consolidation plan:**
- Have `CrdtDocumentOrchestrator` and `DistributedCrdtDocument<TState>` share a single scoped `IDocumentCommandPipeline` (owning one unified `PendingCommandCount` and one `FlushAsync`), OR track per-scope pending command counts inside `DocumentCommandStripePool` directly and remove `DocumentCommandPipeline`.

### 2.2 Duplicated Concurrency/LRU/Buffer Engine in Packed Document Buffers
`Services/Documents/Buffers/PackedMetadataDocumentBuffer.cs` (545 lines) and `FullySerializedDocumentBuffer.cs` (505 lines) duplicate ~200 lines of subtle, lock-sensitive code:
- `EnterLock`, `ExitLock`, `Pin`, `Unpin`, `IsPinned`
- `OnLruVersionAssigned`, `EvictUnpackedFromLruCache`, `TryEvictFromLruCache` (including the double `Monitor.TryEnter` deferred-eviction dance)
- `DrainPendingEvictionUnderLock`, `SetPendingEvictionVersion`
- `ArrayPool<byte>.Shared` rent/grow/return buffer management (`CopyIntoPooledBuffer`)

**Consolidation plan:**
- Extract an internal abstract base class **`LruPooledDocumentBufferBase<TState>`** (or a shared **`PooledByteArrayBuffer`** struct + **`LruEvictionGate`**) so locking, pinning, versioned eviction deferral, and `ArrayPool<byte>` lifecycle exist in a single well-tested implementation.

### 2.3 Duplicated Queue & Signaling Core in Write-Ahead Buffers
`Services/Storage/InMemoryWriteAheadBuffer.cs` (282 lines) and `DiskWriteAheadBuffer.cs` (586 lines) duplicate ~180 lines verbatim:
- `queue`, `capacitySemaphore`, `signalLock`, `itemAvailableTcs`, `pendingCount`, `isCompleted`
- `ReadNextBatchAsync`, `DrainUpTo`, `WaitToReadAsync`, `WaitWithCancellationAsync`, `SignalItemAvailable`
- Capacity-bounded enqueue loop and signal transitions.

**Consolidation plan:**
- Extract an internal **`WriteAheadQueueCore`** (or `WriteAheadBufferBase`) containing all queue, batch-read, timeout, and signaling logic. `InMemoryWriteAheadBuffer` becomes a thin wrapper and `DiskWriteAheadBuffer` focuses strictly on segment I/O, framing, and crash recovery.

### 2.4 Tiny Related Attribute & Registration Marker Files
Several 6–14 line marker files can be cleanly grouped by domain concern to reduce file scatter:
- **Merge into `Models/StripeExecutionAttributes.cs`**:
  - `Models/StripeExecutionContextAttribute.cs` (14 lines)
  - `Models/ForbidFromStripeContextAttribute.cs` (12 lines)
  - `Models/AllowDetachedStripeDispatchAttribute.cs` (13 lines)
- **Merge into `Models/DistributedCrdtRegistrations.cs`**:
  - `Models/DistributedCrdtP2pRegistration.cs` (6 lines)
  - `Models/DistributedCrdtReplicaRegistration.cs` (6 lines)
- **Consider grouping internal-only DTOs** (e.g., `CrdtMapReduceExecutionOutcomeDto.cs` at 20 lines alongside internal Map/Reduce executor types) while keeping public contracts one-per-file where required by coding standards.

### 2.5 Complex System Registry Provider Decoration Chain *(Completed)*
- ~~Three dedicated classes plus two DI rewriting helpers exist solely to wrap `IShardIdProvider` and `IDocumentIdProvider` regardless of registration order:~~
  - ~~`Services/Documents/SystemRegistryServiceProvider.cs`~~
  - ~~`Services/Documents/SystemRegistryShardIdProviderDecorator.cs`~~
  - ~~`Services/Documents/SystemRegistryDocumentIdProviderDecorator.cs`~~
  - ~~`ServiceCollectionExtensions.DecorateSystemRegistryProviders` (called defensively in 6 separate `AddDistributed...` methods) and `DecorateCrdtPatcherWithSystemRegistryProviders`.~~
- *(Done — removed `DecorateSystemRegistryProviders` descriptor mutations across all 6 DI extension methods, stripped `ServiceDescriptor` activation and `EnsureInnerResolved` `IEnumerable` re-scanning from the immutable `SystemRegistryShardIdProviderDecorator` and `SystemRegistryDocumentIdProviderDecorator`, and consolidated decoration onto a single scoped `SystemRegistryServiceProvider` registration.)*

### 2.6 Divergent GMVV Journal Trimming Logic
Both `Services/Lifecycle/CrdtMaintenanceService.cs` and `Services/Storage/StorageJournalForwarder.cs` implement GMVV calculation + journal trimming independently—with **divergent semantics**:
- `CrdtMaintenanceService` uses `ClusterTracker.GetTrackedPeerStates()` (preserving offline peers within TTL), respects `IScopeTopologyProvider`, and filters peers by `distributionManager.GetTargetNodesForShardAsync` in sharded clusters.
- `StorageJournalForwarder.ExecuteAggressiveTrimAsync` uses `clusterTracker.GetClusterStates()` directly, ignoring `IScopeTopologyProvider` and shard ring ownership.

**Consolidation plan:**
- Extract a single scoped **`ICrdtJournalTrimService`** used by both `CrdtMaintenanceService` and `StorageJournalForwarder`.

---

## 3. Pervasive Duplicated Helpers to Centralize

| Duplicated Helper / Pattern | Occurrences | Affected Files | Target Consolidation |
| --- | --- | --- | --- |
| `IsVersionVectorEmpty(DottedVersionVector)` | **7 copies** | `CrdtAntiEntropyCoordinator`, `CrdtSnapshotPullCoordinator`, `DemotedShardHandoffRegistry`, `DistributedCrdtDocument`, `CrdtMapReduceCoordinator`, `CrdtMapReduceExecutor`, `CrdtStateSyncPayloadProcessor` | `DottedVersionVectorExtensions.IsEmpty(...)` |
| `CloneDvv` / `CloneShardMap` | **6 copies** (inconsistent locking & pooling!) | `ShardVersionVectorManager`, `DemotedShardHandoffRegistry`, `CrdtSnapshotPullCoordinator`, `CrdtP2pPayloadHandler`, `CrdtStateSyncPayloadProcessor`, `ClusterStateTracker` | `DottedVersionVectorExtensions.Clone(...)` / `CloneShardMap(...)` |
| `GetBoundMeshIds`, `GetLogicalScopeId`, `GetWireScopeId`, scope auth checks | **9 files** | `CrdtAntiEntropyCoordinator`, `CrdtSnapshotPullCoordinator`, `CrdtP2pPayloadHandler`, `CrdtPatchBroadcaster`, `CrdtRemoteProxyClient`, `CrdtRpcPayloadProcessor`, `CrdtStateSyncPayloadProcessor`, `CrdtMapReduceCoordinator`, `ConsistentHashShardDistributionManager` | Scoped `IScopeRoutingContext` / `ScopeMeshResolver` |
| `SplitCompositeKey` / `ExtractRawDocumentId` | **6 copies** | `CrdtAntiEntropyCoordinator`, `CrdtRpcPayloadProcessor`, `CrdtStateSyncPayloadProcessor`, `CrdtMigrationBridgeService`, `BufferedDistributedCrdtStorageDecorator`, `MemoryCrdtStorage` | Static methods on `CrdtRegistryEntry` (or `CompositeDocumentKey` struct) |
| `IsPureMemoryStorage(IDistributedCrdtStorage)` | **6 copies** (4 miss `SeedFallback`!) | `CrdtAntiEntropyCoordinator`, `DistributedCrdtDocument`, `CrdtCheckpointService`, `CrdtMaintenanceService`, `DistributedCrdtScopeManager`, `StorageJournalForwarder` | `DistributedCrdtStorageExtensions.IsPureMemoryStorage(...)` |
| `ExecutionContext.SuppressFlow()` + detached `Task.Run` | **7 copies** | `DocumentCommandStripePool`, `CrdtDocumentOrchestrator`, `CrdtTopologyReconciler`, `DistributedCrdtDocument`, `CrdtPatchBroadcaster`, `CrdtTopologyObserver`, `StorageJournalForwarder` | `DetachedTaskRunner.Run(...)` marked `[AllowDetachedStripeDispatch]` |
| `TryFindRegistryEntry` | **2 copies** (subtle behavior drift) | `CrdtDocumentOrchestrator`, `CrdtTopologyReconciler` | `CrdtRegistryLookup.TryFindEntry(...)` |
| `AreShardMapsEqual` | **2 copies** | `CrdtSnapshotPullResponseDto`, `CrdtStateSyncMessage` | `DottedVersionVectorExtensions.AreEqual(...)` |
| Isolated per-peer send with timeout + `ReportPeerSendFailureAsync` | **2 copies** (~80 lines each) | `CrdtP2pPayloadHandler`, `CrdtPatchBroadcaster` | Scoped `IIsolatedPeerDispatcher` |
| `IsLocalShardEmptyBehindTrackedPeers` + `EnsureLocalShardHydratedAsync` | **2 copies** | `CrdtMapReduceCoordinator`, `CrdtMapReduceExecutor` | `ShardOnDemandHydrator` |

---

## 4. Correctness, Concurrency & Stability Debt

### 4.1 Inconsistent `IsPureMemoryStorage` Unwrapping Bug (P0)
- `CrdtAntiEntropyCoordinator` and `DistributedCrdtDocument` unwrap both `BufferedDistributedCrdtStorageDecorator` **and** `SeedFallbackDistributedCrdtStorageDecorator`.
- `CrdtCheckpointService`, `CrdtMaintenanceService`, `DistributedCrdtScopeManager`, and `StorageJournalForwarder` **only** unwrap `BufferedDistributedCrdtStorageDecorator`.
- **Risk**: Pairing `MemoryCrdtStorage` with a seed storage (`SeedFallbackDistributedCrdtStorageDecorator`) causes checkpoint, maintenance, and journal trim services to treat ephemeral RAM storage as durable storage, re-introducing periodic byte serialization spikes and duplicate heap memory.

### 4.2 Process-Global Static WAL Semaphores (P0)
- Both `InMemoryWriteAheadBuffer` and `DiskWriteAheadBuffer` hold:
  ```csharp
  private static readonly ConcurrentDictionary<int, SemaphoreSlim> SharedCapacitySemaphores = new();
  ```
- **Risk**: Couples unrelated DI containers / hosts / parallel integration test nodes inside the same process (the same defect recently fixed in `CrdtTrimCoordinator`), and never disposes or evicts semaphores for distinct capacity values.
- **Fix**: Inject a per-host singleton `CrdtWalCapacityLimiter` via DI (matching `CrdtTrimCoordinator`).

### 4.3 Sync-over-Async Blocking Calls (P0)
- `CrdtAntiEntropyCoordinator.IsPeerConnectedInBoundMeshes` calls `.GetAwaiter().GetResult()` on `peerRegistry.GetPeersByStatusAsync(...)` even though its only caller (`ProvideSnapshotAsync`) is already `async Task`.
- `BufferedDistributedCrdtStorageDecorator.Dispose()` and `DiskWriteAheadBuffer.Dispose()` call `.DisposeAsync().AsTask().GetAwaiter().GetResult()`.
- **Fix**: Make `IsPeerConnectedInBoundMeshesAsync` async (`ValueTask<bool>`), and ensure synchronous `Dispose()` paths do not synchronously block on async stream flushes.

### 4.4 Locking on Public/Externally Shared Mutable Objects *(Completed)*
- ~~`ShardVersionVectorManager` locks directly on `replicaContext.ShardVersionVectors` (`public object SyncRoot => replicaContext.ShardVersionVectors`) and on individual `DottedVersionVector` instances (`lock (dvv)`).~~
- ~~`DemotedShardHandoffRegistry.CloneDvv` also executes `lock (dvv)`.~~
- ~~**Risk**: Any external or core `Ama.CRDT` code locking on those objects or taking locks in reverse order can trigger subtle deadlocks or inconsistent reads. Standardize on private dedicated `Lock` instances.~~ *(Done — replaced `replicaContext.ShardVersionVectors` and `DottedVersionVector` locking with private dedicated `System.Threading.Lock` instances across `IShardVersionVectorManager`, `ShardVersionVectorManager`, `DistributedCrdtDocument`, `DemotedShardHandoffRegistry`, and `DottedVersionVectorExtensions`.)*

### 4.5 Fallback `new` Instantiation in Constructors (Hidden Resource Leaks)
Several services create fallback instances directly when optional constructor parameters are omitted:
- `CrdtDocumentOrchestrator` constructs `new DocumentCommandStripePool(...)` (which spawns `Math.Max(4, Environment.ProcessorCount * 2)` background worker threads and a watchdog timer!) and `new CrdtTopologyReconciler(...)`.
- `CrdtMaintenanceService` and `StorageJournalForwarder` construct `new CrdtTrimCoordinator()`.
- `DistributedCrdtDocument` constructs `new CrdtMemoryEstimator()`.
- **Fix**: Require registered DI dependencies directly (enforcing pure DI per coding standards) and move test-convenience wiring into test builders.

### 4.6 Silent Exception Swallowing
Multiple empty `catch` blocks drop diagnostic visibility completely:
- `CrdtAntiEntropyCoordinator.GetPendingInboundNetworkQueueDepth()` & `EstimatePendingAntiEntropyItemsAsync()`
- `CrdtSnapshotPullCoordinator.HasHeavyInboundNetworkBacklog()`
- `CrdtP2pPayloadHandler.IsLocalLoopbackSender()`
- `CrdtTopologyObserver.GetActiveMeshPeerSetAsync()`
- `DistributedCrdtScopeManager.EvictIdleDynamicScopesAsync()`
- **Fix**: Catch specific expected exceptions (e.g., `ObjectDisposedException`) and log unexpected errors at `Debug`/`Warning` level.

### 4.7 Redundant `TrySetObserverCallbackState` API *(Completed)*
- ~~`IDocumentCommandStripePool` exposes both `TrySetObserverCallbackState(bool, out bool)` and `EnterObserverCallbackScope(IDocumentCommandTarget?)`. The older `TrySetObserverCallbackState` is superseded by the disposable `ObserverCallbackScope` pattern (which handles nested scopes and `MarkExited()` cleanly) and should be removed if unused.~~ *(Done — removed `TrySetObserverCallbackState` from `IDocumentCommandStripePool` and `DocumentCommandStripePool` in favor of `EnterObserverCallbackScope`.)*

---

## 5. Performance & Scalability Hotspots

### 5.1 O(N) Catalog Scans on Single-Shard Operations
- **`CrdtRpcPayloadProcessor.CollectOrderedShardCandidatesAsync`**: When serving an unpinned `CrdtSnapshotPullReq` for a single shard, it scans the *entire* `registryEntries.Values` dictionary and awaits `TryGetShardIdAsync` for every document in the cluster (`O(total_docs)` per pull request).
- **`CrdtSnapshotPullCoordinator.DiscoverStage2PullShardsAsync`**: Iterates the entire `orchestrator.Registry.ReadData().Documents.Values` dictionary on every background pull evaluation pass.
- **`CrdtAntiEntropyCoordinator.ExecuteLastResortSingleTargetEphemeralHandoffAsync`**: Loops over `unpulledShards` and inside the loop scans both `orchestrator.GetActiveDocuments()` and `registryEntries.Values` — **`O(S × N)`**.
- **Fix**: Maintain an O(1) secondary `ConcurrentDictionary<string, HashSet<string>>` index (`ShardId -> CompositeKeys`) updated incrementally by `ActiveDocumentCatalog` / registry delta reconciliation.

### 5.2 Per-Call String Allocation Before Pool Lookup in `CrdtRegistryEntry.GetRegistryKey`
```csharp
return CrdtStringPool.Shared.GetOrAdd($"{typeAlias}:{documentId}");
```
- Called on virtually every read, write, lookup, and reconciliation step. Even when the composite key is already pooled, `$"{typeAlias}:{documentId}"` allocates a transient `string` on the heap before `GetOrAdd` deduplicates it.
- **Fix**: Use an allocation-free composite lookup key (`readonly record struct RegistryCompositeKey(string TypeAlias, string DocumentId)`) for internal dictionary lookups (`activeDocuments`, `shardIdCache`), or pool via a `ReadOnlySpan<char>` / `AlternateLookup<ReadOnlySpan<char>>` on .NET 10+.

### 5.3 Repeated `GetActiveDocuments()` Full List Allocations
`CrdtDocumentOrchestrator.GetActiveDocuments()` allocates and copies a full `List<IDistributedCrdtDocument>` on every call. While `CrdtCompactionService` and `CrdtCheckpointService` were updated to use `EnumerateActiveDocuments()`, several hot or periodic callers still allocate full copies:
- `CrdtAntiEntropyCoordinator.ProvideSnapshotAsync` and `ExecuteLastResortSingleTargetEphemeralHandoffAsync`
- `CrdtStateSyncPayloadProcessor.ProcessStateSyncAsync`
- `CrdtInitializationService.InitializeScopeAsync` and `PruneStaleShardVersionVectors`
- `CrdtEvictionService.EvictPeersAsync` and `RebootLocalIdentityAsync`
- `CrdtShutdownCoordinator.FlushSingleScopeAsync`
- `DistributedCrdtScopeManager.EvictIdleDynamicScopesAsync`
- **Fix**: Expose `IEnumerable<IDistributedCrdtDocument> EnumerateActiveDocuments()` on `ICrdtDocumentOrchestrator` (or `IReadOnlyCollection` view) and migrate callers.

### 5.4 Hot-Path Service Locator Lookups (`IServiceProvider.GetService<T>()`) *(Completed)*
- ~~Services such as `CrdtDocumentOrchestrator`, `DistributedCrdtDocument<TState>`, `CrdtAntiEntropyCoordinator`, `CrdtSnapshotPullCoordinator`, `CrdtPatchBroadcaster`, and `CrdtRemoteProxyClient` repeatedly resolve `IServiceProvider.GetService<T>()` / `GetRequiredService<T>()` inside per-message or per-operation methods (`GetBoundMeshIds`, `GetWireScopeId`, `ProcessApplyRemoteIntentInternalAsync`, `DispatchAntiEntropyStateAsync`, `TouchParentScopeActivity`).~~
- ~~**Fix**: Constructor-inject non-circular scoped services (`ReplicaContext`, `CrdtScopeContext`, `IShardVersionVectorManager`, `ICrdtSerializer`, `IDirectMessageSender`, `IP2pRpcCorrelator`) and cache genuinely circular references once upon first resolution.~~ *(Done — constructor-injected non-circular scoped and singleton services across `CrdtDocumentOrchestrator`, `DistributedCrdtDocument<TState>`, `DocumentFactory<TState>`, `CrdtAntiEntropyCoordinator`, `CrdtSnapshotPullCoordinator`, `CrdtPatchBroadcaster`, `CrdtRemoteProxyClient`, `ScopeMeshResolver`, and `IsolatedPeerDispatcher`, and cached genuinely circular or keyed mesh references once per scope.)*

### 5.5 `MemoryCrdtStorage` Linear Journal Scans & Lock Contention *(Completed)*
- ~~`GetOperationsByRangeAsync` and `GetOperationsByDotsAsync` copy the entire shard list (`shardList.ToList()`) under `lock (syncRoot)` and run LINQ `.Where(...)` linearly.~~
- ~~`TrimAsync` calls `shardList.RemoveAll(...)`, which is `O(N)` under `syncRoot`.~~
- ~~**Fix**: Partition `shardedOperations` by `(ShardId, OriginReplicaId)` or maintain clock-sorted structures so range queries and trims avoid full-shard copies.~~ *(Done — partitioned `MemoryCrdtStorage` journals by `ShardId` -> `OriginReplicaId` using power-of-two clock-ordered ring buffers (`ReplicaJournalPartition`) with O(1) tail appends/front trims, binary-searched range slices and dot lookups, and lock-free post-snapshot sorting in `GetAllJournaledOperationsAsync`.)*

---

## 6. Coding Standards, Hygiene & Dead Code

### 6.1 ValueTuple Usage (Violates "Never use tuples, only construct DTOs")
Replace internal ValueTuples with `readonly record struct` DTOs in:
- ~~`Services/Lifecycle/CrdtInitializationService.cs`: `Dictionary<(string DocKey, string ShardId), List<CrdtOperation>>`~~ *(Done via `DocumentShardKey`)*
- `Services/P2p/CrdtPatchBroadcaster.cs`: `Dictionary<(string DocumentId, string? DocumentTypeAlias), List<CrdtOperation>>`
- ~~`Services/P2p/CrdtStateSyncPayloadProcessor.cs`: `GroupBy(x => (Key: ..., ShardId: ...))` and `Dictionary<(string Key, string ShardId), IDistributedCrdtDocument>`~~ *(Done via `DocumentShardKey`)*
- ~~`Services/Storage/BufferedDistributedCrdtStorageDecorator.cs`: `ConcurrentDictionary<(string ShardId, string OriginReplicaId), long>` and `ConcurrentDictionary<(string ShardId, string RawDocId), long>`~~ *(Done via `ShardReplicaKey` and `ShardDocumentKey`)*

### 6.2 Dead & Redundant Code
- **`DistributedCrdtDocument<TState>.GetActiveDocumentIdsForShard()`**: Unused private method; safe to delete.
- **`ConsistentHashShardDistributionManager.ResolveTargetsFromSnapshot`**: Redundant nested `if` condition where the outer `|| replicationFactor >= snapshot.AllReplicas.Count` check produces no early return when `AllReplicas.Count > 1` (falls through to ring lookup anyway).
- **`CrdtDocumentOrchestrator.TryGetLocalDocument`**: Contains a redundant fallback linear scan when `typeAlias` is null alongside `TryGetLocalDocumentFast`.

### 6.3 Mixed Lock Primitives (`.NET 10 Lock` vs `object`) *(Completed)*
- ~~Standardize legacy `private readonly object syncRoot = new();` to `private readonly Lock syncRoot = new();` across `ClusterStateTracker.cs`, `CrdtMemoryEstimator.cs`, `CrdtPackedBufferLruCache.cs`, `PackedMetadataDocumentBuffer.cs`, `FullySerializedDocumentBuffer.cs`, `UnpackedDocumentBuffer.cs`, `CrdtShutdownCoordinator.cs`, `MemoryCrdtStorage.cs`, `DemotedShardHandoffRegistry.cs`, `DistributedCrdtDocument.cs` (`debounceSyncRoot`), `ConsistentHashShardDistributionManager.cs`, `InMemoryWriteAheadBuffer.cs`, `DiskWriteAheadBuffer.cs`.~~ *(Done — migrated all synchronizers to `System.Threading.Lock`, including `LruPooledDocumentBufferBase<TState>` and `WriteAheadQueueCore`.)*

### 6.4 Missing `IEquatable<>` & Structural Equality on Models *(Completed)*
- ~~`Models/DistributedCrdtOptions.cs`: Does not implement `IEquatable<DistributedCrdtOptions>`.~~ *(Done — implemented deep structural `IEquatable<DistributedCrdtOptions>` and `GetHashCode()` including `ShutdownPosixSignals`.)*
- ~~`Models/CrdtMessageWrapper.cs`: Positional `record` containing `byte[]? Payload` relies on reference equality instead of `SequenceEqual`.~~ *(Done — implemented `IEquatable<CrdtMessageWrapper>` with span `SequenceEqual` and `HashCode.AddBytes` on `Payload`.)*
- ~~`Models/CrdtPatchMessage.cs`: Relies on default record equality without custom `IEquatable` validation for deep structures.~~ *(Done — implemented `IEquatable<CrdtPatchMessage>` with deep sequence equality over `Patch.Operations`.)*

### 6.5 Options Preset Maintenance Drift (`Extensions/DistributedCrdtOptionsExtensions.cs`) *(Completed)*
- ~~At ~1,256 lines, all 11 presets manually re-assign ~45 properties verbatim.~~
- ~~None of the presets configure the 5 newer stripe guardrail/watchdog options (`ThrowOnCrossStripeSynchronousWait`, `MaxCommandSpawnDepth`, `ThrowOnMaxCommandSpawnDepthExceeded`, `EnableStripeWatchdog`, `StripeWatchdogStallThresholdMilliseconds`), and adding any future option requires editing 11 methods manually.~~
- ~~**Fix**: Have every preset start from `options.UseCommonUsage()` and override **only** the delta properties relevant to that workload profile (already partially done by `UseShardedReadHeavy` and `UseDurableWriteHeavy`).~~ *(Done — all presets start from `UseCommonUsage()` with stripe guardrail/watchdog defaults and override only workload-specific delta settings.)*

### 6.6 Documentation, Formatting & Warning Cleanups *(Completed)*
- ~~**`IShardVersionVectorManager.cs`**: Duplicate `<param name="incomingState">` and `<param name="activeShardDocumentIds">` XML tags on `RecordDocumentSnapshotMerge`, plus duplicate summary sentences on `GetShardSnapshot` and `RestoreFullState`.~~ *(Done)*
- ~~**Verbose/garbled legacy XmlDocs and log messages**: Clean up overly wordy auto-generated phrasing in `CrdtEvictionService.cs`, `ICrdtOrchestratorObserver.cs`, `IDocumentStateObserver.cs`, `IDistributedCrdtStorage.cs`, `StorageJournalForwarder.cs`, `DistributedCrdtTelemetry.cs`, and `DistributedCrdtP2pRegistration.cs` / `DistributedCrdtReplicaRegistration.cs`.~~ *(Done)*
- ~~**Missing `<example>` XmlDoc blocks on interfaces**: `ICrdtOrchestratorObserver`, `IDocumentStateObserver<TState>`, `IShardVersionVectorManager`, `IDistributedCrdtStorage`.~~ *(Done)*
- ~~**`Services/DistributedCrdtScopeManager.cs`**: Move `using Ama.Enterprise.CRDT.Distributed.Services.Scopes;` inside the file-scoped namespace to match coding standards.~~ *(Done)*
- ~~**`Services/AntiEntropy/CrdtSnapshotPullCoordinator.cs`**: Fix extra indentation on `PruneExpiredLeases()`.~~ *(Done)*

---

## 7. Recommended Phased Execution Plan

1. **Phase 1 — P0 Correctness & Isolation Fixes (Low Risk, High Value)** *(Completed)*
   - ~~Centralize `IsPureMemoryStorage(...)` (unwrapping both `Buffered` and `SeedFallback` decorators).~~ *(Done via `DistributedCrdtStorageExtensions.IsPureMemoryStorage`)*
   - ~~Replace static `SharedCapacitySemaphores` in WAL buffers with an injectable per-node limiter.~~ *(Done via `CrdtWalCapacityLimiter`)*
   - ~~Remove sync-over-async in `CrdtAntiEntropyCoordinator.IsPeerConnectedInBoundMeshes`.~~ *(Done — converted to `IsPeerConnectedInBoundMeshesAsync`, and removed sync-over-async in `BufferedDistributedCrdtStorageDecorator.Dispose()` and `DiskWriteAheadBuffer.Dispose()`)*
   - ~~Unify GMVV trimming logic between `CrdtMaintenanceService` and `StorageJournalForwarder`.~~ *(Done via scoped `ICrdtJournalTrimService` / `CrdtJournalTrimService`)*
2. **Phase 2 — Shared Utilities & Duplication Removal** *(Completed)*
   - ~~Introduce `DottedVersionVectorExtensions`, `ScopeMeshResolver`, `CompositeDocumentKey`, `DetachedTaskRunner`, `IIsolatedPeerDispatcher`, and `ShardOnDemandHydrator`.~~ *(Done — centralized across AntiEntropy, Orchestration, P2P, MapReduce, Migrations, Commands, Documents, Sharding, and Storage)*
   - ~~Remove dead code, tuples, duplicate XML tags, and legacy `object` locks.~~ *(Done — removed unused `GetActiveDocumentIdsForShard`, redundant ring condition, redundant local doc fallback scan, ValueTuples in initialization/broadcaster/state-sync/buffered-storage, duplicate XML tags in `IShardVersionVectorManager`, and standardized `.NET 10 Lock` across all core services)*
3. **Phase 3 — Buffer, WAL & Pipeline Consolidation** *(Completed)*
   - ~~Extract `LruPooledDocumentBufferBase<TState>` and `WriteAheadQueueCore`.~~ *(Done — consolidated lock/pin/LRU/pooled-buffer engine across `PackedMetadataDocumentBuffer<TState>` and `FullySerializedDocumentBuffer<TState>`, and shared queue/capacity/batch-signaling engine across `InMemoryWriteAheadBuffer` and `DiskWriteAheadBuffer`)*
   - ~~Unify `DocumentCommandPipeline` and `CrdtDocumentOrchestrator` stripe tracking/flushing.~~ *(Done — `CrdtDocumentOrchestrator` shares the scoped `IDocumentCommandPipeline`, unified pending accounting covers both acknowledged and fire-and-forget commands, and `CrdtShutdownCoordinator` / `CrdtAntiEntropyCoordinator` avoid duplicate flush barriers and double-counting)*
   - ~~Simplify `DistributedCrdtOptionsExtensions` presets to delta-override `UseCommonUsage()`.~~ *(Done — all presets start from `UseCommonUsage()` with explicit stripe guardrail/watchdog defaults and override only workload-specific delta settings)*
4. **Phase 4 — Secondary Shard Index & Hot-Path Allocations** *(Completed)*
   - ~~Add `ShardId -> CompositeKeys` index to eliminate O(N) scans in `CrdtRpcPayloadProcessor`, `CrdtSnapshotPullCoordinator`, and `CrdtAntiEntropyCoordinator`.~~ *(Done via scoped `IShardCatalogIndex` / `ShardCatalogIndex` maintained incrementally by `CrdtDocumentOrchestrator` and `CrdtTopologyReconciler`, and consumed by `CrdtRpcPayloadProcessor`, `CrdtSnapshotPullCoordinator`, `CrdtAntiEntropyCoordinator`, `CrdtMapReduceCoordinator`, and `CrdtStateSyncPayloadProcessor`)*
   - ~~Eliminate transient string allocations in `GetRegistryKey` lookups and migrate callers from `GetActiveDocuments()` to `EnumerateActiveDocuments()`.~~ *(Done — added zero-allocation cached composite-key lookup/parsing on `CompositeDocumentKey`, exposed `ActiveDocumentCount` and `EnumerateActiveDocuments(includeRegistry)` on `ICrdtDocumentOrchestrator`, and migrated all hot and periodic callers)*
5. **Phase 5 — Monolith Decomposition** *(Completed)*
   - ~~Extract `ActiveDocumentCatalog`, `DocumentPromoter`, and `StabilizedRingRebalanceScheduler` from `CrdtDocumentOrchestrator` and `CrdtTopologyReconciler`.~~ *(Done — extracted `IActiveDocumentCatalog` / `ActiveDocumentCatalog`, `IDocumentPromoter` / `DocumentPromoter`, and `IStabilizedRingRebalanceScheduler` / `StabilizedRingRebalanceScheduler`)*
   - ~~Extract `ActiveSyncBatchDebouncer`, `DocumentStorageHydrator<TState>`, and `IDocumentPostMutationHook<TState>` from `DistributedCrdtDocument<TState>`.~~ *(Done — extracted `ActiveSyncBatchDebouncer`, `SnapshotCausalAdvanceEvaluator`, `DocumentStorageHydrator<TState>`, and `IDocumentPostMutationHook<TState>` / `RegistryPostMutationHook`)*
   - ~~Extract `DocumentDemotionCoordinator` from `CrdtTopologyReconciler`.~~ *(Done — extracted `IDocumentDemotionCoordinator` / `DocumentDemotionCoordinator` and `DemotedDocumentEntryDto`)*
   - ~~Extract `PriorityStripeQueue`, `StripeExecutionGuard`, and `StripeWatchdogMonitor` from `DocumentCommandStripePool`.~~ *(Done — extracted into dedicated `Services/Commands/` files)*
   - ~~Extract `MapReduceRoutingPlanner`, `MapReduceRemoteBatchDispatcher`, and shared `IShardOnDemandHydrator` from `CrdtMapReduceCoordinator` and `CrdtMapReduceExecutor`.~~ *(Done — extracted into dedicated `Services/MapReduce/` services and `Models/` DTOs)*
   - ~~Extract `CrdtSnapshotPullResponder` from `CrdtRpcPayloadProcessor` and `EphemeralDepartingHandoffCoordinator` from `CrdtAntiEntropyCoordinator`.~~ *(Done — extracted `ICrdtSnapshotPullResponder` / `CrdtSnapshotPullResponder`, `ISnapshotPullPeerSelector` / `SnapshotPullPeerSelector`, and `IEphemeralDepartingHandoffCoordinator` / `EphemeralDepartingHandoffCoordinator`)*

---

# Part II: `Ama.Enterprise.P2p`

This section catalogs architectural, correctness, concurrency, performance, duplication, and coding-standard technical debt accumulated in `Ama.Enterprise.P2p` across multi-mesh orchestration, gossip/push-pull algorithms, TCP/UDP/QUIC transports, two-phase `HandshakeAddress` discovery, wire encoding, and Zero-Trust session routing.

---

## Executive Summary & Priority Matrix (`Ama.Enterprise.P2p`)

| Priority | Category | Primary Impact | Effort |
| --- | --- | --- | --- |
| **P0** | Subtle correctness & behavioral bugs (Zero-Trust `TransportRouter` instance split, `DirectMessageSender` ignoring `TimeoutException`, cross-mesh `seenMessagesCache`, global `IP2pAlgorithm` registration conflict, un-enforced session eviction) | Broken heartbeat suppression, stalled dead-peer eviction, cross-mesh message drops, memory leaks | Low |
| **P1** | Concurrency, socket & resource leaks (`UdpTransport` per-send socket creation, unbounded `endpointLocks` / `lastOutboundTimestamps`, unbounded fire-and-forget `Task.Run` in listeners & UDP discovery, sync-over-async `QuicTransport.Dispose`, sequential UDP handshake loop) | Ephemeral port exhaustion, memory leaks under pod churn, thread-pool saturation | Medium |
| **P1** | Pervasive code duplication (`GossipAlgorithm` vs `PushPullGossipAlgorithm`, 4x `ReportPeerSendFailureAsync` + downcasting, 3x–4x version compatibility checks, duplicated inbound handshake auth/response, duplicated `HandshakeAddress` vs `DnsDiscoveryTarget` parsing) | High bug drift when modifying failure handling, gossip, or discovery | Medium |
| **P2** | Hot-path performance & O(N) scans (`InMemoryPeerRegistry` flat dictionary scans on single-peer lookups, `MeshWireEncoder` per-packet Base64 decode & `AesGcm` instantiation, `PolicyEnforcingTransportRouter` O(N) send lookup, `RandomPeerSelector` full shuffle, per-metric tag array allocations) | Tail latency, CPU spikes under encryption, GC pressure | Medium |
| **P2** | Monolith decomposition (`P2pHostedService`, `HandshakeAddress`, `PushPullGossipAlgorithm`, `DnsPeerDiscovery` / `UdpPeerDiscovery`) | High cognitive load and tight coupling of lifecycle, health, discovery, and routing | Medium–High |
| **P3** | File consolidation, options validation & coding-standard hygiene (missing `IValidateOptions`, missing `IEquatable` / `readonly record struct`, 15 interfaces missing `<example>` XmlDocs, private method placement, garbled legacy XmlDocs/logs, missing null guards, `IMeshMessage.MessageId` default trap) | API safety, maintainability, analyzer & documentation quality | Low–Medium |

---

## 1. Correctness, Concurrency & Resource-Leak Debt

### 1.1 `EnableZeroTrustRouting` Breaks Idle-Heartbeat Suppression & Drops Telemetry (P0)
- In `Extensions/ServiceCollectionExtensions.cs`, `AddP2pMesh` registers a keyed `TransportRouter` singleton (with `IMeterFactory`) and forwards `ITransportRouter` to it. `P2pHostedService` resolves that concrete keyed `TransportRouter` (`state.ConcreteRouter`) to read `TryGetLastOutboundTimestamp(...)` and avoid sending redundant heartbeats on active links.
- In `Extensions/ZeroTrustRoutingServiceCollectionExtensions.cs`:
  - `EnableZeroTrustRouting` removes `ITransportRouter` and constructs a **new, separate** `new TransportRouter(sp.GetKeyedServices<ITransport>(key))` (omitting `IMeterFactory`), leaving the registered keyed `TransportRouter` unused. Consequently, `P2pHostedService` never observes outbound traffic on Zero-Trust meshes and transmits unnecessary heartbeats on busy links.
  - The idempotency guard checks `routerDescriptor.ImplementationType != typeof(PolicyEnforcingTransportRouter)`, which is always `true` for factory-registered descriptors (`ImplementationType` is `null`).
- **Fix**: Resolve `sp.GetRequiredKeyedService<TransportRouter>(key)` as the `inner` router inside `PolicyEnforcingTransportRouter`, and track idempotency via `P2pMeshRegistrationTracker`.

### 1.2 `DirectMessageSender` Swallows `TimeoutException` Without Reporting Send Failure (P0) *(Completed)*
- ~~All transports (`TcpTransport`, `QuicTransport`, `UdpTransport`) throw `TimeoutException` when internal `SendTimeout` elapses (distinct from caller cancellation).~~
- ~~`GossipAlgorithm`, `PushPullGossipAlgorithm`, and `P2pHostedService` report `TimeoutException` to `IFailureDetector.RecordSendFailureAsync(...)`.~~
- ~~However, `Services/Core/DirectMessageSender.cs` explicitly catches `TimeoutException` and rethrows **before** `ReportSendFailureAsync`, meaning blackholed peers that only receive direct messages (e.g., CRDT anti-entropy/RPCs) never increment `ConsecutiveSendFailures`.~~
- ~~**Fix**: Report `TimeoutException` to `ReportSendFailureAsync` (while continuing to ignore caller-initiated `OperationCanceledException`).~~ *(Done — `DirectMessageSender` now reports transport `TimeoutException` failures to `ReportSendFailureAsync` before rethrowing while ignoring caller-initiated `OperationCanceledException`.)*

### 1.3 Cross-Mesh `seenMessagesCache` Collisions & Unbounded Shutdown Wait in `P2pHostedService` (P0) *(Completed)*
- ~~`Services/P2pHostedService.cs` holds a single `long[131072]` `seenMessagesCache` shared across **all** meshes:~~
  - ~~No mesh isolation (same `MessageId` across meshes collides).~~
  - ~~Zero-initialized slots silently drop any message whose lower 64 bits hash to `0`.~~
  - ~~Non-atomic `Volatile.Read` followed by `Volatile.Write`.~~
  - ~~Duplicates deduplication already performed by `GossipAlgorithm.SeenMessages` and `PushPullGossipAlgorithm.MessageCache`.~~
- ~~Inside the `ITransportListener.StartListeningAsync` callback, `await targetQueue.WriteAsync(msg, default)` passes `CancellationToken.None` instead of `processCts.Token`, risking a shutdown hang if the bounded `InboundMessageQueue` (capacity 8,192) is full while stopping.~~
- ~~**Fix**: Move deduplication strictly to the algorithm/pipeline layer (partitioned per mesh), and pass `processCts.Token` to `targetQueue.WriteAsync`.~~ *(Done — removed shared `seenMessagesCache` from `P2pHostedService` so per-mesh algorithm caches handle deduplication without cross-mesh or zero-slot collisions, and passed `processCts.Token` to `targetQueue.WriteAsync`.)*

### 1.4 Global `IP2pAlgorithm` Singleton Conflict Across Heterogeneous Meshes (P0) *(Completed)*
- ~~`Extensions/GossipNetworkServiceCollectionExtensions.cs` and `Extensions/PushPullGossipNetworkServiceCollectionExtensions.cs` both call `builder.Services.TryAddSingleton<IP2pAlgorithm, ...>()`.~~
- ~~If a single host configures Mesh A with `AddGossipNetwork()` and Mesh B with `AddPushPullGossipNetwork()`, the second registration is silently ignored, and the first algorithm boots across *all* `IEnumerable<P2pMeshMetadata>` meshes.~~
- ~~**Fix**: Register `IP2pAlgorithm` as a **keyed singleton per `meshId`** (or map each `meshId` to its configured algorithm strategy) and have `P2pHostedService` resolve the keyed algorithm per mesh.~~ *(Done — registered `IP2pAlgorithm` as a `meshId`-keyed singleton scoped strictly to its own mesh in `GossipNetworkServiceCollectionExtensions` and `PushPullGossipNetworkServiceCollectionExtensions`, and updated `P2pHostedService` and `CrdtPatchBroadcaster` to resolve keyed `IP2pAlgorithm` instances per mesh.)*

### 1.5 Un-Enforced `SessionEvictionTimeout` & Session Memory Leak (P0) *(Completed)*
- ~~`Models/Core/SessionAuthenticatorOptions.cs` defines `SessionEvictionTimeout` (default 1 hour), but it is never read anywhere in the codebase.~~
- ~~`Services/Core/InMemoryPeerSessionRegistry.cs` only removes expired sessions lazily when `GetSessionAsync` is called for that exact `PeerId` and never subscribes to `IPeerTopologyObserver.OnPeerDepartedAsync`, leaking departed peers' `SessionContext` entries indefinitely.~~
- ~~**Fix**: Implement `IPeerTopologyObserver` on `InMemoryPeerSessionRegistry` (or evict in `P2pHostedService.OnPeerDepartedAsync`) and add periodic sweeping of expired sessions.~~ *(Done — `InMemoryPeerSessionRegistry` now enforces per-mesh sliding `SessionEvictionTimeout`, implements `IPeerTopologyObserver` for immediate peer-departure/dead-peer eviction, and runs an on-demand periodic sweep timer.)*

### 1.6 Unbounded Dictionary & Socket Resource Leaks in Transports and Router (P1) *(Completed)*
- ~~**`Services/Transports/UdpTransport.cs`**: Allocates, binds, and disposes a new `UdpClient` on **every single `SendAsync` call**, causing ephemeral port exhaustion and heavy kernel socket churn under sustained throughput. Reuse pooled/long-lived dual-mode `UdpClient` instance(s) per `UdpTransport`.~~ *(Done — `UdpTransport` now lazily initializes and reuses long-lived IPv4 and DualMode IPv6 `UdpClient` instances with Windows `SIO_UDP_CONNRESET` protection and thread-safe disposal.)*
- ~~**`Services/Transports/TcpTransport.cs` & `QuicTransport.cs`**: `endpointLocks` (`ConcurrentDictionary<..., SemaphoreSlim>`) never evicts or disposes locks for departed peers, leaking a `SemaphoreSlim` per unique historical endpoint in dynamic/containerized clusters.~~ *(Done — implemented ref-counted `EndpointLock` eviction and `IPeerTopologyObserver` / `EvictEndpoint` cleanup across `TcpTransport` and `QuicTransport` so departed peer connections and `SemaphoreSlim` instances are evicted and disposed safely without racing in-flight sends.)*
- ~~**`Services/Core/TransportRouter.cs`**: `lastOutboundTimestamps` only removes endpoints on `Goodbye`, leaking entries for crashed or evicted peers. Evict entries on `IPeerTopologyObserver.OnPeerDepartedAsync` (or prune periodically).~~ *(Done — `TransportRouter` implements `IPeerTopologyObserver` and evicts departed/dead/re-addressed peer endpoints from `lastOutboundTimestamps` while cascading eviction to active mesh transports.)*
- ~~**`Services/Transports/QuicTransport.cs`**: `Dispose()` calls `connection.DisposeAsync().AsTask().GetAwaiter().GetResult()` (sync-over-async starvation/deadlock risk). Implement `IAsyncDisposable`.~~ *(Done — implemented `IAsyncDisposable` on `QuicTransport` and removed sync-over-async blocking from `Dispose()`.)*
- ~~**`Services/Transports/QuicTransportListener.cs`**: `Dispose()` does not dispose `quicListener` if `StopListeningAsync` was not awaited first.~~ *(Done — implemented `IAsyncDisposable` and updated `Dispose()` / `StopListeningAsync()` on `QuicTransportListener` to atomically exchange and dispose `quicListener`.)*

### 1.7 Unbounded Fire-and-Forget Tasks & Sequential Bottlenecks in Listeners and Discovery (P1) *(Completed)*
- ~~**`Services/Transports/UdpTransportListener.cs`**: Spawns `_ = Task.Run(() => ProcessDatagramAsync(...))` for every received UDP datagram with no concurrency cap or backpressure.~~ *(Done — bounded concurrent datagram processing via `UdpTransportOptions.MaxConcurrentDatagrams` semaphore backpressure and in-flight task draining on `StopListeningAsync`.)*
- ~~**`Services/Discovery/UdpPeerDiscovery.cs`**: Spawns `_ = Task.Run(...)` for every inbound multicast ping with no deduplication of in-flight reverse handshakes to the same address (multicast storm amplification risk). Also `IsSelfAddress` only checks loopback/any IPs, so non-loopback LAN NIC multicast echoes trigger wasted self-handshakes.~~ *(Done — deduplicated in-flight reverse handshakes per `HandshakeAddress`, capped concurrent reverse/forward handshakes via `UdpDiscoveryOptions.MaxConcurrentReverseHandshakes`, and matched local non-loopback NIC unicast addresses via monotonic TTL-cached `LocalNetworkAddressCache`.)*
- ~~**`Services/Discovery/UdpPeerHandshaker.cs`**: Processes inbound handshakes strictly sequentially inside `ListenLoopAsync`. A slow `IPeerAuthenticator` (e.g., online X.509 revocation check or remote JWT validation) stalls handshakes for all peers. Additionally, `nodeOptionsMonitor.Get(meshId)` is read once outside the loop, ignoring live option reloads.~~ *(Done — parallelized inbound handshakes up to `UdpHandshakeOptions.MaxConcurrentHandshakes` with graceful shutdown draining and per-handshake `nodeOptionsMonitor.Get(meshId)` evaluation.)*
- ~~**`TcpTransportListener`, `QuicTransportListener`, `UdpTransportListener`**: Call `IPAddress.Parse(options.ListenHost)` when `ListenHost != "+"`, which throws `FormatException` for `"localhost"` or hostnames (inconsistent with transport extensions that map `"+"` to `"localhost"`).~~ *(Done — added `ListenHostResolver` supporting IP literals, bracketed IPv6, `"localhost"`, and DNS hostnames across TCP, UDP, and QUIC listeners.)*

### 1.8 Wall-Clock Sensitivity in `TimeBasedFailureDetector` (P1) *(Completed)*
- ~~`Services/Core/TimeBasedFailureDetector.cs` measures elapsed heartbeat intervals with `DateTimeOffset.UtcNow` instead of monotonic `Stopwatch.GetTimestamp()` or `TimeProvider`, making liveness checks vulnerable to NTP/VM clock skew (unlike `TransportRouter` and `P2pHostedService`, which already use `Stopwatch.GetTimestamp()`).~~ *(Done — `TimeBasedFailureDetector` now records and evaluates elapsed heartbeat intervals via monotonic `TimeProvider.GetTimestamp()` / `TimeProvider.GetElapsedTime(...)`, backed by `Stopwatch` on `TimeProvider.System`.)*

---

## 2. Monolithic Classes & Responsibilities to Break Down

### 2.1 `Services/P2pHostedService.cs` (871 lines) *(Completed)*
~~Currently merges **six separate responsibilities** in one class:~~
1. ~~Mesh startup/shutdown orchestration across listeners, handshakers, discovery providers, and `IP2pAlgorithm`.~~
2. ~~Inbound message queue loop, cross-mesh deduplication cache, and `Heartbeat`/`Goodbye` control-frame interception.~~
3. ~~Periodic peer health evaluation (`HealthCheckLoopAsync`).~~
4. ~~Idle-peer lightweight heartbeat transmission (`HeartbeatLoopAsync`, `SendIdleHeartbeatsAsync`, `SendHeartbeatIsolatedAsync`).~~
5. ~~Graceful shutdown `Goodbye` broadcast (`BroadcastGoodbyeToAllMeshesAsync`, `SendGoodbyeIsolatedAsync`).~~
6. ~~Adaptive exponential-backoff discovery loop with peer-departure wake-up signaling (`DiscoveryLoopAsync`, `OnPeerDepartedAsync`, `OnPeerStatusChangedAsync`, `MeshState` wake lock).~~

**Recommended breakdown:**
- ~~Extract **`PeerHealthMonitor`** (health-check loop + idle heartbeat loop + unified failure reporting).~~ *(Done — extracted `IPeerHealthMonitor` / `PeerHealthMonitor` in `Services/Core/`)*
- ~~Extract **`PeerDiscoveryScheduler`** (adaptive backoff loop + `MeshState` wake-up signaling).~~ *(Done — extracted `IPeerDiscoveryScheduler` / `PeerDiscoveryScheduler` in `Services/Core/`)*
- ~~Extract **`GracefulGoodbyeBroadcaster`** (shutdown goodbye dispatch).~~ *(Done — extracted `IGracefulGoodbyeBroadcaster` / `GracefulGoodbyeBroadcaster` in `Services/Core/`)*
- ~~Extract **`InboundMessagePipeline`** (queue pump + control-frame handling + algorithm dispatch).~~ *(Done — extracted `IInboundMessagePipeline` / `InboundMessagePipeline` in `Services/Core/`)*
- ~~Leave `P2pHostedService` as a thin lifecycle coordinator (<150 lines).~~ *(Done — reduced `P2pHostedService` to a thin ~145-line lifecycle orchestrator)*

### 2.2 `Models/Core/HandshakeAddress.cs` (813 lines) *(Completed)*
~~Combines the immutable `HandshakeAddress` value object with ~450 lines of hand-rolled URI, scheme, IPv6 bracket, port, path, and wildcard parsing/normalization helpers.~~

**Recommended breakdown:**
- ~~Extract an internal static **`HandshakeAddressParser`** (and share its authority/IPv6/port parsing primitives with `Models/Discovery/DnsDiscoveryTarget.cs`, which currently re-implements ~120 lines of similar parsing logic).~~ *(Done — extracted internal static `HandshakeAddressParser` and reused its scheme, authority, bracketed IPv6, port, and host-formatting primitives in `HandshakeAddress` and `DnsDiscoveryTarget`.)*

### 2.3 `Services/Algorithms/PushPullGossipAlgorithm.cs` (708 lines) & `GossipAlgorithm.cs` (491 lines) *(Completed)*
~~`PushPullGossipAlgorithm` bundles rumor-mongering, bounded-TTL message caching, digest push scheduling, pull-request fulfillment, and failure reporting in one class while duplicating ~350–400 lines from `GossipAlgorithm`.~~

**Recommended breakdown:**
- ~~Extract **`GossipAlgorithmBase`** (or merge into a single `GossipAlgorithm` with an optional pluggable `IPushPullAntiEntropyStrategy`) and a reusable **`BoundedTtlCache<TKey, TValue>`** so both rumor-mongering and push-pull share one tested core.~~ *(Done — extracted `BoundedTtlCache<TKey, TValue>`, `GossipMeshState<TCacheValue>`, `PushPullMeshState`, `GossipRuntimeOptions`, and `GossipAlgorithmBase<TMeshState, TCacheValue>`, consolidating rumor-mongering loops, outbound queue management, broadcast distribution, peer health reporting, and monotonic TTL message caching across `GossipAlgorithm` and `PushPullGossipAlgorithm`.)*

---

## 3. Files & Duplicated Code to Merge or Centralize

| Duplicated Code / Pattern | Occurrences | Affected Files | Target Consolidation |
| --- | --- | --- | --- |
| ~~`ReportPeerSendFailureAsync` + `TimeBasedFailureDetector.ForgetPeer` + `InMemoryPeerRegistry.TryUpdatePeerStatusAsync` downcasting~~ | **5 copies** (~160 lines) | `GossipAlgorithm`, `PushPullGossipAlgorithm`, `DirectMessageSender`, `P2pHostedService` (`ReportPeerSendFailureAsync` + `HealthCheckLoopAsync`) | ~~Promote `ForgetPeer` onto `IFailureDetector` and `TryUpdatePeerStatusAsync` onto `IPeerRegistry`; extract keyed `IPeerHealthReporter`~~ *(Completed)* |
| ~~Core Gossip loop, `PerformGossipTickAsync`, `BroadcastAsync`, `EnqueueOutboundMessage`, bounded TTL cache~~ | **2 copies** (~350 lines) | `GossipAlgorithm`, `PushPullGossipAlgorithm` | ~~`GossipAlgorithmBase` + `BoundedTtlCache<TKey, TValue>`~~ *(Completed)* |
| ~~`IsMajorVersionCompatible` (allocating `.Split('.')[0]`) & inbound decode/mesh validation~~ | **4 copies** (divergent behavior!) | `TcpTransportListener`, `QuicTransportListener`, `UdpTransportListener`, `P2pHostedService` (`Version.Parse`) (plus `HttpInboundDispatcher`) | ~~Allocation-free `Constants.IsMajorVersionCompatible(ReadOnlySpan<char>)` (caching local major version once) + shared `InboundPayloadValidator`~~ *(Completed)* |
| ~~Local `PeerHandshakePayload` construction & inbound auth + heartbeat + registry update~~ | **2+ copies** | `PeerHandshakeCoordinator`, `UdpPeerHandshaker` (and external ASP.NET Core / MQTT handshakers) | ~~Add `CreateLocalPayloadAsync` and `AuthenticateInboundHandshakeAsync` to `IPeerHandshakeCoordinator`~~ *(Completed)* |
| ~~Concurrent per-target handshake with linked timeout CTS~~ | **3 copies** | `StaticPeerDiscovery`, `DnsPeerDiscovery`, `UdpPeerDiscovery` | ~~Shared `HandshakeBatchAsync` helper on `IPeerHandshakeCoordinator`~~ *(Completed)* |
| ~~Bracketed IPv6 / `host:port` / URL authority parsing~~ | **2 copies** | `HandshakeAddress`, `DnsDiscoveryTarget` | ~~Internal `HandshakeAddressParser`~~ *(Completed)* |
| Keyed descriptor removal loop in DI extensions | **3 copies** | `CertificateAuthenticatorServiceCollectionExtensions`, `WireEncoderServiceCollectionExtensions`, `SessionAuthenticationServiceCollectionExtensions` | Internal `ServiceCollectionHelpers.ReplaceKeyedSingleton(...)` |
| Transport DI boilerplate (`"+"` -> `"localhost"`, tracker key, listener/transport wiring) | **3 files** | `TcpTransportServiceCollectionExtensions`, `UdpTransportServiceCollectionExtensions`, `QuicTransportServiceCollectionExtensions` | Shared internal registration helper + consistent `P2pMeshRegistrationTracker` keys |
| Tiny 8-line transport endpoint records | **3 files** (8 lines each) | `TcpPeerEndpoint.cs`, `UdpPeerEndpoint.cs`, `QuicPeerEndpoint.cs` | Optional consolidation into `Models/Transports/TransportPeerEndpoints.cs` |

---

## 4. Performance & Scalability Hotspots

### 4.1 `MeshWireEncoder` Per-Packet Base64 Decoding & `AesGcm` Native Handle Allocation *(Completed)*
- ~~In `Services/Core/MeshWireEncoder.cs`, every single `Encode()` and `Decode()` call fetches `WireEncoderOptions`, calls `Convert.TryFromBase64String(...)`, and creates + disposes a new `AesGcm` instance (allocating and releasing native OS cryptographic handles on every packet).~~
- ~~Even when encryption is disabled, `Encode()` allocates a fresh `byte[plaintext.Length + 1]` and copies the entire serialized payload just to prepend `0x00`.~~
- ~~**Fix**: Cache the decoded 32-byte key (invalidated via `optionsMonitor.OnChange`) and pool/reuse `AesGcm` instances per key. Add an `ArrayPool<byte>` / `IBufferWriter<byte>` encoding overload to avoid the extra copy on unencrypted and encrypted frames alike.~~ *(Done — cached decoded 32-byte AES-GCM keys with `IOptionsMonitor<WireEncoderOptions>.OnChange` invalidation and cryptographic key zeroing, added ref-counted bounded `AesGcm` pooling per key, streamed serialization directly via pooled `IBufferWriter<byte>`, and migrated TCP, UDP, QUIC, and ASP.NET Core transports onto `PooledByteBufferWriter`.)*

### 4.2 `InMemoryPeerRegistry` O(N) Cross-Mesh Scans & List Allocations on Single-Peer Lookups *(Completed)*
- ~~`Services/Core/InMemoryPeerRegistry.cs` stores all meshes in one flat `ConcurrentDictionary<PeerRegistryKey, PeerEntry>` and materializes a new `List<PeerNode>` via `peers.Values.Where(...)` on every `GetAllPeersAsync` / `GetPeersByStatusAsync`.~~
- ~~Hot-path callers (`DirectMessageSender.SendDirectAsync`, `PushPullGossipAlgorithm.HandleDigestAsync` / `HandlePullRequestAsync`, `PolicyEnforcingTransportRouter.SendAsync`) fetch all peers and linearly scan via LINQ `.FirstOrDefault(...)` just to find **one** peer by `PeerId` or `PeerEndpoint`.~~
- ~~**Fix**: Partition peers by `meshId` (`ConcurrentDictionary<string, ConcurrentDictionary<PeerId, PeerEntry>>`), expose O(1) `TryGetPeerAsync(string meshId, PeerId peerId)` and endpoint-to-peer lookup on `IPeerRegistry` (with default interface methods for backwards compatibility).~~ *(Done — partitioned `InMemoryPeerRegistry` by `meshId` with lock-free `PeersById` and `PeerIdsByEndpoint` reverse-index dictionaries, added `PeerRegistryEntry`, `TryGetPeerAsync`, and `TryGetPeerByEndpointAsync` on `IPeerRegistry`, and migrated `DirectMessageSender`, `PushPullGossipAlgorithm`, and `PolicyEnforcingTransportRouter` to O(1) lookups.)*

### 4.3 Hot-Path Allocations & Service Locator Lookups
- ~~**`DirectMessageSender.cs`**: Resolves `IPeerRegistry`, `ITransportRouter`, and `IFailureDetector` via `IServiceProvider` on every single direct message send instead of caching per-mesh state.~~ *(Done — cached `IPeerRegistry` and per-mesh `(ITransportRouter, IPeerHealthReporter)` dispatch contexts and switched metric recording to single-tag `KeyValuePair<string, object?>` overloads.)*
- ~~**`P2pHostedService.cs`**: Calls `Version.Parse(Constants.ProtocolVersion)` and allocates `new Version(0, 0, 0)` on every inbound message.~~ *(Done — replaced with allocation-free `InboundPayloadValidator.IsValid` and cached `Constants.ProtocolMajorVersion`.)*
- **Metrics tag array allocations**: `GossipAlgorithm`, `PushPullGossipAlgorithm`, `DirectMessageSender`, `RandomPeerSelector`, `DnsPeerDiscovery`, `StaticPeerDiscovery`, `UdpPeerDiscovery`, `UdpPeerHandshaker`, `TcpTransport`, `TcpTransportListener`, `QuicTransport`, `QuicTransportListener`, `UdpTransport`, `UdpTransportListener` allocate `new KeyValuePair<string, object?>[] { ... }` on every send/receive instead of using single-tag `KeyValuePair<string, object?>` overloads or stack-allocated `TagList`.
- **`RandomPeerSelector.cs`**: Performs a full O(N) Fisher-Yates shuffle over all active peers and allocates a second list via `.Take(count).ToList()`. A partial Fisher-Yates shuffle of `Math.Min(count, peerList.Count)` elements reduces work to O(k).

---

## 5. Coding Standards, API Hygiene & Validation Debt

### 5.1 Dangerous Default Property on `IMeshMessage` *(Completed)*
- ~~`Models/Core/IMeshMessage.cs` defines `Guid MessageId => Guid.NewGuid();`. Any custom implementation that omits `MessageId` silently generates a **different random `Guid` on every property read**, breaking deduplication, logging, and diagnostics. Make `MessageId` an abstract required member (or default to `Guid.Empty`).~~ *(Done — `IMeshMessage.MessageId` is now an explicit required getter `Guid MessageId { get; }`.)*

### 5.2 Missing `IValidateOptions<T>` Validators *(Completed)*
- ~~Only `P2pNodeOptions` has an `IValidateOptions<T>` validator (`P2pNodeOptionsValidator`). The remaining options classes silently accept invalid configurations (e.g., `Fanout <= 0`, `GossipInterval <= TimeSpan.Zero`, `MaxMessageSize <= 0`, `HeartbeatInterval <= TimeSpan.Zero`, invalid Base64 `EncryptionKeyBase64`) until runtime failure: `GossipOptions`, `PushPullGossipOptions`, `FailureDetectorOptions`, `WireEncoderOptions`, `TcpTransportOptions`, `UdpTransportOptions`, `QuicTransportOptions`, `SessionAuthenticatorOptions`.~~ *(Done — added and registered AOT-friendly `IValidateOptions<T>` validators across all 8 options types.)*

### 5.3 Model Equality, Immutability & Struct Hygiene
- ~~`Models/Core/SessionAuthenticatorOptions.cs`: Missing `IEquatable<SessionAuthenticatorOptions>` (also prevents registration via `P2pMeshRegistrationTracker.TryRegister<TOptions>`).~~ *(Done — implemented `IEquatable<SessionAuthenticatorOptions>` and wired `P2pMeshRegistrationTracker.TryRegister` in `SessionAuthenticationServiceCollectionExtensions`.)*
- ~~`Models/Core/PeerHandshakePayload.cs` & `Models/Core/PeerNode.cs`: Declared as mutable `record struct` instead of `readonly record struct`; `PeerHandshakePayload` lacks custom `IEquatable` using `SequenceEqual` on `byte[] HandshakeData`.~~ *(Done — converted both to `readonly record struct` with `SequenceEqual` and `HashCode.AddBytes` on `PeerHandshakePayload.HandshakeData`.)*
- ~~`Models/Core/CertificateAuthenticatorOptions.cs` & `Models/Algorithms/GossipMessage.cs`: Weak `GetHashCode()` implementations (hashing only collection `.Count` / `.Length`).~~ *(Done — strengthened `GetHashCode()` with full byte-span hashing via `HashCode.AddBytes`, order-independent case-insensitive thumbprint hashing, and full `DigestIds` hashing.)*
- `Extensions/P2pMeshRegistrationTracker.cs`: Callers inconsistently pass raw `meshId` vs pre-suffixed strings (`$"{meshId}_TcpTransport"`), producing double-suffixed keys (`mesh1_TcpTransport_TcpTransportOptions`) and confusing exception messages (`P2P Mesh 'mesh1_TcpTransport' is already registered...`).

### 5.4 Missing Null/Empty Guards & Minor Bugs
- ~~`Extensions/ServiceCollectionExtensions.cs`: `ConfigureFailureDetector` does not check `ArgumentNullException.ThrowIfNull(builder)`.~~ *(Done — added null/whitespace guards on `services`, `builder`, `builder.Services`, and `builder.MeshId` across `AddP2pMesh` and `ConfigureFailureDetector`.)*
- ~~`Services/Core/ApplicationPayloadDispatcher.cs`: Contains an unused primary-constructor field `private readonly string meshId` (shadowed by parameter `meshId` in `DispatchAsync`) and lacks null/empty guards on `meshId`.~~ *(Done — removed shadowed `meshId` constructor parameter/field and added `ArgumentException.ThrowIfNullOrWhiteSpace(meshId)` in `DispatchAsync`.)*
- ~~`Services/Core/PolicyEnforcingTransportRouter.cs`: `CanHandle` and `SendAsync` lack null guards on `endpoint` and `message`.~~ *(Done — added `ArgumentNullException.ThrowIfNull` guards on `endpoint` and `message`.)*
- ~~`Services/Core/P2pRpcCorrelator.cs`: Lacks `correlationId == Guid.Empty` and `timeout <= TimeSpan.Zero` validation, and throws `TaskCanceledException` instead of `TimeoutException` when the internal timeout expires.~~ *(Done — added `correlationId`, `timeout`, and `payload` validation and migrated to `Task.WaitAsync(timeout, cancellationToken)` so internal timeouts throw `TimeoutException`.)*
- ~~`Services/Core/InboundMessageQueue.cs`: `WriteAsync` lacks `ArgumentNullException.ThrowIfNull(message)`.~~ *(Done — added `ArgumentNullException.ThrowIfNull(message)` in `WriteAsync`.)*
- ~~`Services/Core/InMemoryPeerSessionRegistry.cs`: `GetSessionAsync` and `RemoveSessionAsync` do not validate `peerId.Value == Guid.Empty` (inconsistent with `AddOrUpdateSessionAsync`).~~ *(Done — added empty `PeerId` validation in `GetSessionAsync` and `RemoveSessionAsync`.)*
- ~~`Services/Core/DirectMessageSender.cs`: Does not guard `payload.IsEmpty` (inconsistent with `GossipAlgorithm.BroadcastAsync`).~~ *(Done — added `payload.IsEmpty` validation in both `SendDirectAsync` overloads.)*
- ~~`Services/Discovery/DnsPeerDiscovery.cs`: Locks on the collection instance `lock (discoveredPeers)` instead of returning `PeerNode?` from `PerformHandshakeAsync` (as `StaticPeerDiscovery` cleanly does) or using a private `Lock`.~~ *(Done — delegated concurrent batch handshakes to lock-free `IPeerHandshakeCoordinator.HandshakeBatchAsync`.)*

### 5.5 Private Method Placement, Missing `<example>` XmlDocs & Verbose Legacy Comments *(Completed)*
- ~~**Private methods placed before `public void Dispose()`** (violating coding standard): `CertificatePeerAuthenticator.cs`, `RandomPeerSelector.cs`, `TcpTransportListener.cs`, `QuicTransportListener.cs`, `UdpTransportListener.cs`.~~ *(Done — all private methods placed after `Dispose()` across all five classes.)*
- ~~**15 interfaces missing `<example>` XmlDoc blocks**: `IP2pMeshBuilder`, `IMeshMessage`, `IApplicationPayloadDispatcher`, `IApplicationPayloadHandler`, `IDirectMessageSender`, `IP2pAlgorithm`, `IPeerAuthenticator`, `IPeerDiscovery`, `IPeerSelector`, `IPeerSessionRegistry`, `IPeerTopologyObserver`, `ITransport`, `ITransportListener`, `ITransportRouter`, `IDnsSrvResolver`.~~ *(Done — added `<example>` XmlDoc blocks and simplified descriptions across all 15 P2P interfaces.)*
- ~~**Verbose / garbled legacy XmlDocs and log messages**: Clean up non-idiomatic phrasing (e.g., *"explicitly explicitly decoupled"*, *"maps invalid architectural blanks dynamically"*, *"Enforced dropped constraints routing untracked missing sessions implicitly"*) in `UdpTransport.cs`, `UdpTransportListener.cs`, `PolicyEnforcingTransportRouter.cs`, `PolicyEnforcingPayloadDispatcher.cs`, `SessionPeerAuthenticator.cs`, `TcpTransportServiceCollectionExtensions.cs`, `UdpTransportServiceCollectionExtensions.cs`, `QuicTransportServiceCollectionExtensions.cs`, `PeerHandshakePayload.cs`, and `IPeerDiscovery.cs`.~~ *(Done — simplified XmlDocs, exception messages, and structured log messages across P2P core services, authenticators, policy decorators, and transport listeners.)*

---

## 6. Recommended Phased Execution Plan (`Ama.Enterprise.P2p`)

1. **Phase 1 — P0 Correctness & Multi-Mesh Fixes**
   - Fix `EnableZeroTrustRouting` to wrap the registered keyed `TransportRouter` singleton and track idempotency cleanly.
   - ~~Report `TimeoutException` in `DirectMessageSender` to `IFailureDetector`.~~ *(Done)*
   - ~~Scope `IP2pAlgorithm` registration per `meshId` (keyed singleton) and fix `P2pHostedService` inbound queue shutdown cancellation + per-mesh deduplication.~~ *(Done)*
   - ~~Evict departed/expired sessions in `InMemoryPeerSessionRegistry` and enforce `SessionEvictionTimeout`.~~ *(Done)*
2. **Phase 2 — Resource Leak & Concurrency Hardening** *(Completed)*
   - ~~Reuse long-lived socket(s) in `UdpTransport`, evict `endpointLocks` / `lastOutboundTimestamps` for departed peers, and implement `IAsyncDisposable` on `QuicTransport` / `QuicTransportListener`.~~ *(Done)*
   - ~~Bound concurrency in `UdpTransportListener`, deduplicate/throttle reverse handshakes in `UdpPeerDiscovery`, and parallelize/bound inbound handshakes in `UdpPeerHandshaker`.~~ *(Done)*
   - ~~Switch `TimeBasedFailureDetector` to monotonic `Stopwatch` / `TimeProvider`.~~ *(Done)*
3. **Phase 3 — Duplication Removal & Shared Core** *(Completed)*
   - ~~Extract `IPeerHealthReporter` (and promote `ForgetPeer` / `TryUpdatePeerStatusAsync` to interfaces) to delete 5 copies of failure/registry logic.~~ *(Done)*
   - ~~Consolidate `GossipAlgorithm` and `PushPullGossipAlgorithm` onto `GossipAlgorithmBase` + `BoundedTtlCache<TKey, TValue>`.~~ *(Done — extracted `BoundedTtlCache<TKey, TValue>`, `GossipMeshState<TCacheValue>`, `PushPullMeshState`, `GossipRuntimeOptions`, and `GossipAlgorithmBase<TMeshState, TCacheValue>` and refactored `GossipAlgorithm` and `PushPullGossipAlgorithm` onto the shared core)*
   - ~~Unify `IPeerHandshakeCoordinator` inbound auth helpers.~~ *(Done — added `CreateLocalPayloadAsync`, `AuthenticateInboundHandshakeAsync`, and `HandshakeBatchAsync` onto `IPeerHandshakeCoordinator` and refactored `UdpPeerHandshaker`, `StaticPeerDiscovery`, `DnsPeerDiscovery`, and `UdpPeerDiscovery`, alongside `HandshakeAddressParser`, `Constants.IsMajorVersionCompatible`, and `InboundPayloadValidator`)*
4. **Phase 4 — Hot-Path Performance Optimizations**
   - ~~Partition `InMemoryPeerRegistry` by `meshId` and add O(1) `TryGetPeerAsync` / endpoint reverse index.~~ *(Done)*
   - ~~Cache decoded AES-GCM keys and pool `AesGcm` instances in `MeshWireEncoder`; eliminate unnecessary plaintext copy when unencrypted.~~ *(Done)*
   - Eliminate per-metric tag array allocations. *(Note: per-call `IServiceProvider` lookups in `DirectMessageSender` and per-packet `Version.Parse` in `P2pHostedService` eliminated)*
5. **Phase 5 — Monolith Decomposition & Standards Cleanup** *(Completed)*
   - ~~Split `P2pHostedService` into `PeerHealthMonitor`, `PeerDiscoveryScheduler`, `GracefulGoodbyeBroadcaster`, and `InboundMessagePipeline`.~~ *(Done)*
   - ~~Add `IValidateOptions<T>` validators, fix `IMeshMessage.MessageId`, add missing `IEquatable<>` / `readonly record struct` / null guards, reorder private methods, and clean up XmlDocs/log messages.~~ *(Done)*
5. **Phase 5 — Monolith Decomposition & Standards Cleanup**
   - ~~Split `P2pHostedService` into `PeerHealthMonitor`, `PeerDiscoveryScheduler`, `GracefulGoodbyeBroadcaster`, and `InboundMessagePipeline`.~~ *(Done)*
   - Add `IValidateOptions<T>` validators, fix `IMeshMessage.MessageId`, add missing `IEquatable<>` / `readonly record struct` / null guards, reorder private methods, and clean up XmlDocs/log messages.