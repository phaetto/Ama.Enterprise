# `CrdtInitializationService` Scaling, Sharding Bootstrap & Batched Journal Loading Design

## 1. Executive Summary

During node startup, `CrdtInitializationService` is responsible for recovering local Write-Ahead Log (WAL) segments, restoring causal `ShardVersionVectorMap` and `ClusterStateSnapshotDto` metadata, hydrating active CRDT documents from primary or seed storage, and replaying uncheckpointed journal operations.

In large datasets or sharded clusters, the current startup pipeline exhibits two critical memory-exhaustion (OOM) failure modes and several secondary correctness/performance bottlenecks:

1. **Unbounded Full-Journal Materialization:** `CrdtInitializationService` and `DiskWriteAheadBuffer.RecoverAsync` buffer **100% of all journaled operations across every shard and document** into in-memory `List<CrdtOperation>` collections and an unbounded `HashSet<Guid>` before replaying a single operation.
2. **Sharding Cold-Start "Single-Node Ring Illusion":** When `EnableSharding = true`, `CrdtInitializationService.StartAsync` runs *before* P2P discovery populates `IPeerRegistry` or maps live `PeerId <-> ReplicaId` sessions in `ClusterStateTracker`. Consequently, `ConsistentHashShardDistributionManager` builds a 1-node hash ring containing only `localReplicaId`, causing `IsShardLocalAsync` to return `true` for **100% of all shards in the cluster** and hydrating the entire cluster dataset into a single node's RAM.

This document specifies the architectural design to make `CrdtInitializationService` strictly bounded in memory ($O(B)$ per replay batch), shard-aware at cold boot (via explicit shard/slot seeding or 5-minute active cluster document discovery), and two-stage ordered (replaying the system registry before hydrating data shards).

---

## 2. Root-Cause Analysis of Current Bugs

### 2.1. Unbounded Journal Materialization & Duplicate Indexing
In `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtInitializationService.cs`:
- `InitializeScopeAsync` allocates three unbounded collections across the entire storage backend:
  - `Dictionary<DocumentShardKey, List<CrdtOperation>> operationsByDocAndShard`
  - `Dictionary<string, List<CrdtOperation>> operationsByDocOnly` (duplicating list references for every operation)
  - `HashSet<Guid> seenOperationIds` (unbounded `Guid` set across all historical operations)
- `CollectJournalOperationsAsync` drains `GetAllJournaledOperationsAsync` to completion into RAM before any document applies a patch.
- Once collected, each document receives **one giant `CrdtPatch(docOps)`** via `ApplyJournaledPatchAsync`. A document with 250,000 uncheckpointed operations allocates a massive contiguous array on the Large Object Heap (LOH) and holds the document buffer lock on a single stripe worker long enough to trip the 5,000ms `StripeWatchdog`.
- In `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/DiskWriteAheadBuffer.cs`, `RecoverAsync` similarly reads every `*_wal_*.log` segment into a single `List<JournaledOperation> recoveredOps` before chunking writes to `targetStorage.AppendBatchAsync`.

### 2.2. Sharding Cold-Start Loads 100% of Cluster Documents
In `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ConsistentHashShardDistributionManager.cs`:
- `EnsureRingUpdatedAsync` computes ring membership solely from `localReplicaId` plus `peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active)` cross-referenced with `clusterTracker.GetReplicaIdByPeerId(peerId)`.
- During `CrdtInitializationService.StartAsync`:
  1. `ClusterStateTracker.InitializeState` intentionally clears `networkIdToReplicaId` and `replicaIdToNetworkId` because network `PeerId`s are ephemeral session GUIDs.
  2. `P2pHostedService` has either not started handshaking yet or has not exchanged `CrdtSync` topology announcements.
  3. Therefore, `snapshot.AllReplicas` contains **only `[localReplicaId]`**.
- When `orchestrator.InitializeAsync()` runs `topologyReconciler.RebalanceShardRingAsync(Registry, ...)`, `IsShardLocalAsync(shardId)` returns `true` for every entry in `CrdtRegistryState.Documents`.
- A node provisioned for $1/N$ of the cluster (e.g., 4 GB RAM in a 10-node cluster holding 25 GB of CRDT state) attempts to deserialize and materialize all 25 GB from shared storage or `SeedStorage`, crashing with `OutOfMemoryException`.
- Even if the node survives startup, as soon as the other 9 peers connect seconds later, the node must demote 70%+ of those documents, triggering massive checkpoint I/O and LOH churn.

### 2.3. Out-of-Order Registry Replay vs. Data Hydration
Currently, `InitializeScopeAsync` executes:
1. `await orchestrator.InitializeAsync()` — loads the `CrdtRegistryState` checkpoint and immediately hydrates all data documents listed in that checkpoint.
2. `CollectJournalOperationsAsync(...)` — reads the entire journal.
3. Replays journal operations on `orchestrator.Registry`, followed by `await orchestrator.ReevaluateTopologyAsync()`.

If documents were **deleted (tombstoned)** in the uncheckpointed registry journal, Step 1 needlessly loads and deserializes those deleted documents from storage into RAM, only for Step 3 to immediately dispose and delete them. Conversely, if shard ownership depends on registry state, replaying the registry journal *first* avoids double topology scans.

### 2.4. Redundant Replay of Already-Checkpointed Operations
`GetAllJournaledOperationsAsync` returns operations that were appended *before* a document's latest checkpoint if background GMVV journal trimming has not yet pruned them (e.g., because an offline peer still needed them within `PeerEvictionTtlSeconds`). Replaying operations whose `(ReplicaId, Clock)` is already $\le$ the loaded checkpoint's `Metadata.VersionVector` wastes CPU, deserialization allocations, and lock time.

### 2.5. Premature `PruneStaleShardVersionVectors` & Blanket Seed Checkpointing
- `PruneStaleShardVersionVectors` removes any shard from `IShardVersionVectorManager` that does not have an in-memory instance in `orchestrator.EnumerateActiveDocuments()`. If local documents are hydrated lazily on demand, or if an owned shard currently has zero materialized documents, its persisted DVV is erroneously wiped.
- `PersistHydratedSeedStateToPrimaryStorageAsync` calls `RestoreDirtyAfterFailedCheckpoint()` on *every* active document whenever `replayedFromSeedJournal == true`, forcing full checkpoint serialization of untouched documents.

---

## 3. Target Startup Pipeline Architecture

Startup is redesigned into a **five-stage streaming pipeline** with bounded memory at every step:

```text
Stage 0: Streaming DiskWal Recovery
  └── Stream WAL segments frame-by-frame in chunks of WalMaxBatchSize
      └── Flush each chunk to InnerStorage.AppendBatchAsync & delete segment immediately

Stage 1: Metadata & System Registry Bootstrap (Registry-First)
  ├── Load ShardVersionVectorMap & ClusterStateSnapshotDto (Primary -> Seed fallback)
  ├── Initialize ONLY Registry document (Constants.SystemRegistryDocumentId)
  └── Stream & replay ONLY Registry shard journal in batches of JournalReplayBatchSize
      └── Populate IShardCatalogIndex (ShardId -> CompositeKeys) without instantiating data docs

Stage 2: Pre-Warmed Sharding Ring Resolution (When EnableSharding == true)
  ├── Mode A: Explicit Shard / Partition / Ring-Slot Seeding (Options or Env Vars)
  ├── Mode B: Active Cluster State Discovery (Scan storage for replicas active in last 5 min)
  └── Install BootstrapRingLease into ConsistentHashShardDistributionManager
      (prevents 1-node ring collapse until live P2P mesh stabilizes or lease TTL expires)

Stage 3: Scoped Data Document Hydration
  ├── Filter IShardCatalogIndex strictly to Bootstrap-Local Shards (skipping tombstones)
  ├── Eager Mode: Hydrate owned documents in bounded concurrency/batches
  └── Lazy Mode (Optional): Keep cold documents unpromoted until accessed or pulled

Stage 4: Shard-Filtered, Watermark-Aware Batched Journal Replay
  ├── Iterate owned local shards one shard (or page) at a time
  ├── Compute shard floor watermark from checkpointed DVVs where safe
  ├── Stream journal pages (PageSize = JournalReplayBatchSize) from Primary/Seed storage
  ├── Skip operations already covered by target document's Metadata.VersionVector
  └── Apply micro-batches (<= JournalReplayBatchSize ops per CrdtPatch) to documents

Stage 5: Targeted Seed Persistence & Catalog-Aware DVV Pruning
  ├── Persist checkpoints ONLY for documents actually hydrated/mutated from SeedStorage
  └── Prune DVVs only for shards absent from BOTH active documents AND owned IShardCatalogIndex
```

---

## 4. Detailed Design: Sharding Bootstrap & Seeding Options

### 4.1. Startup Sharding Bootstrap Modes

We introduce `CrdtStartupShardBootstrapMode` in `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtStartupShardBootstrapMode.cs`:

```csharp
namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Defines how a sharded CRDT replica determines local shard ownership during startup initialization
/// before live P2P peer discovery has converged.
/// </summary>
public enum CrdtStartupShardBootstrapMode
{
    /// <summary>
    /// Uses the current live ring if peers are already known, or falls back to local-only ring ownership.
    /// Suitable only for small datasets or single-node development clusters.
    /// </summary>
    LiveRingOnly = 0,

    /// <summary>
    /// Seeds only explicitly configured shard identifiers, shard numbers, or deterministic modulo/ring-slot partitions
    /// provided via options or environment variables.
    /// </summary>
    ExplicitShardSeed = 1,

    /// <summary>
    /// Discovers all cluster replicas active within a recent time window (default 5 minutes) by reading persisted
    /// cluster state documents from primary or seed storage, reconstructs the consistent hash ring, and seeds only
    /// the shards assigned to this replica.
    /// </summary>
    DiscoverRecentClusterState = 2,

    /// <summary>
    /// Combines explicit shard/replica seeding with recent persisted cluster state discovery, preferring discovered
    /// active cluster topology and falling back to explicit partition/slot bounds when storage has no recent cluster states.
    /// </summary>
    Auto = 3,

    /// <summary>
    /// Initializes only the system document registry at startup without eagerly hydrating data documents into memory;
    /// data documents are hydrated lazily on first local read/write or background anti-entropy pull.
    /// </summary>
    RegistryOnlyLazyData = 4
}
```

### 4.2. Option A: Deterministic "Seed for Shard #N" & Slot Configuration

To support Kubernetes StatefulSets (`app-0`, `app-1`, `app-2`), container orchestrators, CLI flags, and deterministic shard seeding, we add configuration properties to `DistributedCrdtOptions` (with automatic environment variable fallback during options post-configuration):

| Option Property | Environment Variable Fallback | Purpose |
| --- | --- | --- |
| `StartupShardBootstrapMode` | `AMA_CRDT_STARTUP_BOOTSTRAP_MODE` | Selects `LiveRingOnly`, `ExplicitShardSeed`, `DiscoverRecentClusterState`, `Auto`, or `RegistryOnlyLazyData`. |
| `SeedShardNumber` (`int?`) | `AMA_CRDT_SEED_SHARD_NUMBER` | Seeds a specific shard number `N` (matches shard ID `"shard-{N}"`, `"{N}"`, or modulo partition `ConsistentHash(shardId) % SeedTotalShardPartitions == N`). |
| `SeedTotalShardPartitions` (`int?`) | `AMA_CRDT_SEED_SHARD_PARTITIONS` | Total partition modulus $P$ when `SeedShardNumber` represents partition slot $N \in [0, P-1]$ (e.g., Node `#2` of `5` seeds $1/5$ or $R/5$ of shards). |
| `SeedShardIds` (`IList<string>`) | `AMA_CRDT_SEED_SHARD_IDS` | Comma-separated explicit shard IDs to hydrate on startup (e.g., `"shard-0,shard-4,tenant-eu"`). |
| `BootstrapExpectedReplicaIds` (`IList<string>`) | `AMA_CRDT_BOOTSTRAP_REPLICAS` | Known static replica IDs in the cluster (e.g., `"node-0,node-1,node-2"`), allowing exact consistent-hash ring calculation at `t = 0` with zero network traffic. |
| `StartupClusterDiscoveryActiveWindowSeconds` (`int`) | `AMA_CRDT_DISCOVERY_WINDOW_SECONDS` | Lookback window (default `300` seconds = **5 minutes**) for considering persisted cluster replicas active during `DiscoverRecentClusterState`. |
| `BootstrapRingLeaseDurationSeconds` (`int`) | `AMA_CRDT_BOOTSTRAP_LEASE_SECONDS` | Duration (default `60` seconds, or until expected peers connect) during which the pre-warmed ring prevents premature 1-node ring collapse. |
| `HydrateLocalDocumentsOnStartup` (`bool`) | `AMA_CRDT_HYDRATE_ON_STARTUP` | Default `true`. When `false`, only `system-document-registry` is loaded into RAM at startup; owned data documents load lazily on first access. |
| `StartupMaxConcurrentDocumentHydrations` (`int`) | — | Default `8`. Caps concurrent storage reads during Stage 3 document hydration. |
| `JournalReplayBatchSize` (`int`) | — | Default `500`. Maximum journaled operations loaded per storage page and applied per `CrdtPatch` during startup replay. |

#### How "Seed for Shard #N" Evaluates Ownership
When `StartupShardBootstrapMode` uses `ExplicitShardSeed` (or `Auto` fallback):
1. **Exact Shard ID / Number Match:** If `SeedShardIds` is non-empty, only `Constants.SystemRegistryDocumentId` and shards in `SeedShardIds` are hydrated. If `SeedShardNumber = N` is set *without* `SeedTotalShardPartitions`, it matches `"shard-{N}"` or `"{N}"` (plus an optional `SeedShardPrefix`, defaulting to `"shard-"`).
2. **Partition Slot Match (`SeedShardNumber = N`, `SeedTotalShardPartitions = P`):** Generates virtual ring placeholders (or evaluates ` jump/modulo hash` across `[0..P-1]` with `ShardReplicationFactor`) so node `N` deterministically seeds its assigned $R/P$ slice of shards.
3. **Expected Replica Ring (`BootstrapExpectedReplicaIds`):** Pre-populates the virtual consistent-hash ring with the exact replica IDs so `ConsistentHashShardDistributionManager` computes the identical vnode ring that the cluster will converge to once all pods finish booting.

### 4.3. Option B: Active Cluster State Discovery (5-Minute Window)

When replicas run against a shared storage backend (such as Azure Table Storage, Cosmos DB, SQL/PostgreSQL) or hydrate from a `SeedStorage` snapshot/backup, storage already contains persisted `ClusterStateSnapshotDto` and/or `ShardVersionVectorMap` records written by `CrdtCheckpointService` (default every 30s).

#### Discovery Algorithm
1. **Enumerate Persisted Cluster Documents:**
   - Call `storage.GetRecentClusterStatesAsync(cutoffUtc, cancellationToken)` (falling back to `seedStorage.GetRecentClusterStatesAsync(...)` and `storage.LoadClusterStateAsync(localReplicaId)`).
   - Each persisted record yields a `PersistedReplicaClusterStateDto(string ReplicaId, DateTime LastUpdatedUtc, ClusterStateSnapshotDto? ClusterState, ShardVersionVectorMap? ShardVectors)`.
2. **Extract All Active Replicas (Last 5 Minutes):**
   - Let `cutoffUtc = utcNow - TimeSpan.FromSeconds(options.StartupClusterDiscoveryActiveWindowSeconds)` (default 5 minutes).
   - Build `discoveredReplicas = new HashSet<string>(StringComparer.Ordinal) { localReplicaId }`.
   - Build `tombstonedReplicas = new HashSet<string>(StringComparer.Ordinal)` from non-expired tombstones across the loaded `ClusterStateSnapshotDto`s.
   - For every persisted cluster state document:
     - If `record.LastUpdatedUtc >= cutoffUtc` and `!tombstonedReplicas.Contains(record.ReplicaId)`, add `record.ReplicaId` to `discoveredReplicas`.
     - Inspect `record.ClusterState.PeerStates`: for every `(peerReplicaId, peerDto)` where `peerDto.LastSeen >= cutoffUtc` and `!tombstonedReplicas.Contains(peerReplicaId)`, add `peerReplicaId` to `discoveredReplicas`.
3. **Seed Calculated Shards Only:**
   - Pass `discoveredReplicas` into `IShardDistributionManager` as a **Bootstrap Ring Lease**.
   - Reconstruct the consistent-hash vnode ring across `discoveredReplicas`.
   - Evaluate `IShardCatalogIndex` (built from Stage 1's `CrdtRegistryState`) against `IsShardLocalAsync(shardId)`:
     - **Owned shards** ($R / |discoveredReplicas|$ of the catalog) are hydrated in Stage 3 and have their journals replayed in Stage 4.
     - **Unowned shards** are **never loaded into memory** and their journals are **never read**.

### 4.4. Preventing Post-Startup Ring Collapse (`BootstrapRingLease`)

A subtle race occurs right after `CrdtInitializationService.StartAsync` finishes:
- If `CrdtInitializationService` used a temporary list of 5 discovered replicas during `StartAsync`, and then discarded that list while `IPeerRegistry` still has `0` connected TCP/HTTP peers for the next 3 seconds, the very first `EnsureRingUpdatedAsync` call would collapse the ring back to `[localReplicaId]` and promote the remaining 80% of documents!

To prevent this:
- `ConsistentHashShardDistributionManager` will accept a `SetBootstrapReplicas(IReadOnlyCollection<string> replicaIds, TimeSpan leaseDuration)` lease.
- While `Stopwatch.GetElapsedTime(leaseStart) < leaseDuration`:
  - `EnsureRingUpdatedAsync` unions `liveActiveReplicaIds` with `bootstrapReplicaIds` (excluding any replica explicitly tombstoned in `ClusterStateTracker`).
  - Once live P2P connections match `bootstrapReplicaIds` OR `leaseDuration` expires, the bootstrap lease automatically clears and normal `IPeerRegistry` + `ClusterStateTracker` epoch caching takes over seamlessly.

---

## 5. Detailed Design: Streaming & Batched Journal Loading

### 5.1. Storage Contract Enhancements (`IDistributedCrdtReadOnlyStorage`)

To avoid breaking existing custom `IDistributedCrdtReadOnlyStorage` implementations, new methods are added with safe default interface implementations (while built-in providers override them with native indexed queries):

1. **Paged, Shard-Scoped, Watermark-Filtered Journal Streaming:**
   - `GetShardJournaledOperationsAsync(string shardId, IReadOnlyDictionary<string, long>? minExclusiveShardClocks, int pageSize, CancellationToken cancellationToken)`
   - Streams `JournaledOperation` items **for a single `shardId`**, ordered by `(ShardClock, Clock)`, skipping any operation where `minExclusiveShardClocks.TryGetValue(op.ReplicaId, out var floorClock) && op.ShardClock <= floorClock`.
   - Storage adapters (SQLite, Azure Table Storage, etc.) execute indexed range queries (`PartitionKey == shardId`) in pages of `pageSize` (`JournalReplayBatchSize`, default `500`) instead of scanning the entire journal table into memory.
2. **Enumerating Persisted Journal Shard IDs:**
   - `GetJournaledShardIdsAsync(CancellationToken cancellationToken)`
   - Returns the distinct `shardId`s that currently have unpruned rows in the journal, allowing Stage 4 to skip shards with 0 journal entries in $O(1)$.
3. **Enumerating Persisted Cluster States for 5-Minute Discovery:**
   - `GetPersistedClusterStatesAsync(CancellationToken cancellationToken)`
   - Streams `PersistedClusterStateRecordDto` entries saved by replicas sharing the storage or seed database. Default implementation yields the local replica's `LoadClusterStateAsync(replicaId)` if present; shared storage backends (such as `TableStorageDistributedCrdtStorage` and `ShowCaseCrdtStorage`) query the cluster-state partition/table for all replica rows updated recently.

### 5.2. Causal Watermark Filtering (Skipping Already-Checkpointed Operations)

When a document `doc` is loaded from its persisted checkpoint in Stage 1 or Stage 3:
- Its `CrdtMetadata.VersionVector` already records the contiguous per-document `op.Clock` applied up to the moment that checkpoint was serialized, and `CrdtMetadata.SeenExceptions` records out-of-order dots.
- Before staging a `JournaledOperation` into a document's replay micro-batch:
  1. Check `IsOperationCoveredByCheckpoint(docCheckpointVector, op)`:
     - If `!string.IsNullOrEmpty(op.ReplicaId)` and `op.Clock > 0` and `docCheckpointVector.TryGetValue(op.ReplicaId, out var checkpointClock) && op.Clock <= checkpointClock`, **skip the operation immediately** without allocating or applying a `CrdtPatch`.
  2. For deduplication between `PrimaryStorage` and `SeedStorage` when both are consulted for a shard:
     - Maintain a **per-shard** bounded ring/set of `(OriginReplicaId, ShardClock)` (or `HashSet<Guid>` scoped *only to the single shard currently being replayed* and cleared immediately after the shard finishes), reducing deduplication memory from $O(|AllShardsJournal|)$ to $O(|SingleShardUncheckpointedDelta|)$.

### 5.3. Micro-Batched Replay Execution (`JournalReplayBatchSize`)

Instead of collecting all operations for a document and calling `ApplyJournaledPatchAsync` once with 100,000 operations:

1. Replay processes **one local shard at a time** (or up to `MaxConcurrentShardReplays` independent stripes).
2. Within a shard stream, a small per-document accumulator buffers operations per `DocumentId` up to `options.JournalReplayBatchSize` (default `500`).
3. As soon as any document's buffer reaches `JournalReplayBatchSize` (or when the shard stream finishes):
   - Dispatch `await document.ApplyJournaledPatchAsync(new CrdtPatch(batchCopy), cancellationToken)`.
   - Clear and reuse the pooled `List<CrdtOperation>` buffer!
4. **Benefits:**
   - No `List<CrdtOperation>` ever exceeds `500` items (never touches LOH; $< 4\text{ KB}$ array).
   - Each `ApplyJournaledPatch` command executes on its stripe in $< 5\text{ ms}$, keeping `DocumentCommandStripePool` responsive and never triggering `StripeWatchdog` false-positive stall dumps.
   - Tombstoned documents (`entry.IsDeleted == true` in `Registry`) are skipped immediately without buffering.

### 5.4. Legacy Shard-Migration Fallback Without Double Buffering

Previously, `CrdtInitializationService` built `operationsByDocOnly` across the entire database just in case an `IShardIdProvider` implementation changed across deployments.

To preserve shard-migration safety **without** loading all shards into RAM:
- **Fast Path ( Default `AllowCrossShardJournalFallbackOnStartup = false`):** Only query `GetShardJournaledOperationsAsync(ownedShardId, ...)`. Complexity is strictly proportional to owned local shards.
- **Migration Opt-In (`AllowCrossShardJournalFallbackOnStartup = true`):** Stream `GetAllJournaledOperationsAsync` in bounded windows of `JournalReplayBatchSize`, routing each operation in-flight via `orchestrator.TryGetShardIdAsync(docId, typeAlias)`. If the resolved current shard is **not** locally owned, discard the operation immediately in-flight; if locally owned, append to that document's 500-op micro-batch buffer and flush when full. Memory remains strictly $O(D_{local\_active\_batch} \times B)$.

### 5.5. Streaming `DiskWriteAheadBuffer.RecoverAsync`

In `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/DiskWriteAheadBuffer.cs`:
- Replace `var recoveredOps = new List<JournaledOperation>()` across all segment files with a single reusable `var batch = new List<JournaledOperation>(batchSize)` per segment file:
  1. Open segment file `i` sequentially (`FileOptions.SequentialScan`).
  2. Rent a reusable payload `byte[]` buffer from `ArrayPool<byte>.Shared` (growing only if `frameLength` exceeds current rented size, instead of `new byte[frameLength]` per operation!).
  3. Deserialize `JournaledOperation` into `batch`.
  4. Whenever `batch.Count == batchSize`, call `await targetStorage.AppendBatchAsync(batch, cancellationToken)` and `batch.Clear()`.
  5. At EOF of segment file `i`, flush any remaining items in `batch`, close the stream, and delete segment file `i` before opening segment file `i + 1`.
- **Result:** Crash recovery of a 5 GB local WAL uses $< 1\text{ MB}$ of managed heap and zero LOH allocations.

---

## 6. Proposed File Map, Models & Interface Contracts

### 6.1. New & Updated Files

| File Path | Action | Responsibility |
| --- | --- | --- |
| `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtStartupShardBootstrapMode.cs` | **New** | Enum defining startup shard ownership resolution strategies. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/PersistedClusterStateRecordDto.cs` | **New** | `readonly record struct` representing a replica's persisted cluster state & timestamp read during 5-minute discovery. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/StartupShardBootstrapPlanDto.cs` | **New** | `readonly record struct` encapsulating pre-warmed ring replicas, explicit shard filters, and lazy/eager hydration flags. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtOptions.cs` | **Modify** | Add startup sharding bootstrap options, environment-variable seed options, and `JournalReplayBatchSize`. |
| `$/Ama.Enterprise.CRDT.Distributed/Models/DistributedCrdtOptionsValidator.cs` | **Modify** | Validate `SeedShardNumber`, `SeedTotalShardPartitions`, `StartupClusterDiscoveryActiveWindowSeconds`, and `JournalReplayBatchSize`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/IShardBootstrapPlanner.cs` | **New** | Interface computing the startup shard ownership plan from options, environment variables, and persisted 5-minute cluster states. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ShardBootstrapPlanner.cs` | **New** | Default AOT-friendly implementation of `IShardBootstrapPlanner`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/IBootstrapAwareShardDistributionManager.cs` | **New** | Optional interface implemented by `ConsistentHashShardDistributionManager` to install temporary bootstrap ring leases and explicit shard seed filters. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Sharding/ConsistentHashShardDistributionManager.cs` | **Modify** | Support `BootstrapRingLease` and explicit shard/partition seed filters without collapsing to a 1-node ring prior to P2P stabilization. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/IDistributedCrdtReadOnlyStorage.cs` | **Modify** | Add default-implemented `GetShardJournaledOperationsAsync`, `GetJournaledShardIdsAsync`, and `GetPersistedClusterStatesAsync`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/DiskWriteAheadBuffer.cs` | **Modify** | Stream WAL segment recovery in `WalMaxBatchSize` chunks using `ArrayPool<byte>.Shared`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/MemoryCrdtStorage.cs` | **Modify** | Implement shard-scoped paged `GetShardJournaledOperationsAsync`, `GetJournaledShardIdsAsync`, and `GetPersistedClusterStatesAsync`. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Storage/BufferedDistributedCrdtStorageDecorator.cs` | **Modify** | Forward and merge in-flight operations for `GetShardJournaledOperationsAsync` and `GetJournaledShardIdsAsync`. |
| `$/Ama.Enterprise.CRDT.Distributed.TableStorage/Services/TableStorageDistributedCrdtStorage.cs` | **Modify** | Implement native partition-scoped Table Storage queries for `GetShardJournaledOperationsAsync` and cluster state partition scans for 5-minute discovery. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/CrdtDocumentOrchestrator.cs` | **Modify** | Support two-stage initialization (`InitializeRegistryOnlyAsync` + `HydrateBootstrapShardsAsync`) so registry journal replays before data documents hydrate. |
| `$/Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtInitializationService.cs` | **Modify** | Execute the 5-stage bounded startup pipeline, watermark filtering, micro-batched journal replay, and catalog-aware DVV pruning. |

### 6.2. Key DTOs & Interfaces (Coding Standards Compliant)

#### `PersistedClusterStateRecordDto.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Represents a persisted cluster state snapshot and last-updated timestamp for a replica discovered in storage during startup.
/// </summary>
/// <param name="ReplicaId">The identifier of the replica that persisted the cluster state.</param>
/// <param name="LastUpdatedUtc">The UTC timestamp when the cluster state record was written or last seen.</param>
/// <param name="State">The deserialized cluster state snapshot.</param>
public readonly record struct PersistedClusterStateRecordDto(
    string ReplicaId,
    DateTime LastUpdatedUtc,
    ClusterStateSnapshotDto State) : IEquatable<PersistedClusterStateRecordDto>;
```

#### `StartupShardBootstrapPlanDto.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Describes the resolved shard ownership and document hydration plan used during node startup before live P2P discovery converges.
/// </summary>
public readonly record struct StartupShardBootstrapPlanDto : IEquatable<StartupShardBootstrapPlanDto>
{
    /// <summary>
    /// Gets the effective bootstrap mode used to construct this plan.
    /// </summary>
    public CrdtStartupShardBootstrapMode EffectiveMode { get; }

    /// <summary>
    /// Gets the set of active replica identifiers used to pre-warm the consistent hash ring, if applicable.
    /// </summary>
    public IReadOnlySet<string>? PreWarmedRingReplicas { get; }

    /// <summary>
    /// Gets an optional explicit allow-list of shard identifiers to seed on this node, or <see langword="null"/> when ring hashing governs ownership.
    /// </summary>
    public IReadOnlySet<string>? ExplicitAllowedShardIds { get; }

    /// <summary>
    /// Gets the optional deterministic modulo partition slot index (<c>0..TotalPartitions-1</c>).
    /// </summary>
    public int? PartitionIndex { get; }

    /// <summary>
    /// Gets the optional deterministic modulo partition count.
    /// </summary>
    public int? TotalPartitions { get; }

    /// <summary>
    /// Gets a value indicating whether owned data documents should be hydrated eagerly during startup.
    /// </summary>
    public bool HydrateDataDocumentsEagerly { get; }

    /// <summary>
    /// Gets the duration for which the pre-warmed bootstrap ring lease remains active while waiting for live P2P handshakes.
    /// </summary>
    public TimeSpan BootstrapLeaseDuration { get; }

    public StartupShardBootstrapPlanDto(
        CrdtStartupShardBootstrapMode effectiveMode,
        IReadOnlySet<string>? preWarmedRingReplicas,
        IReadOnlySet<string>? explicitAllowedShardIds,
        int? partitionIndex,
        int? totalPartitions,
        bool hydrateDataDocumentsEagerly,
        TimeSpan bootstrapLeaseDuration)
    {
        EffectiveMode = effectiveMode;
        PreWarmedRingReplicas = preWarmedRingReplicas;
        ExplicitAllowedShardIds = explicitAllowedShardIds;
        PartitionIndex = partitionIndex;
        TotalPartitions = totalPartitions;
        HydrateDataDocumentsEagerly = hydrateDataDocumentsEagerly;
        BootstrapLeaseDuration = bootstrapLeaseDuration;
    }

    /// <inheritdoc />
    public bool Equals(StartupShardBootstrapPlanDto other)
    {
        return EffectiveMode == other.EffectiveMode &&
               PartitionIndex == other.PartitionIndex &&
               TotalPartitions == other.TotalPartitions &&
               HydrateDataDocumentsEagerly == other.HydrateDataDocumentsEagerly &&
               BootstrapLeaseDuration == other.BootstrapLeaseDuration &&
               SetsEqual(PreWarmedRingReplicas, other.PreWarmedRingReplicas) &&
               SetsEqual(ExplicitAllowedShardIds, other.ExplicitAllowedShardIds);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            EffectiveMode,
            PreWarmedRingReplicas?.Count ?? 0,
            ExplicitAllowedShardIds?.Count ?? 0,
            PartitionIndex,
            TotalPartitions,
            HydrateDataDocumentsEagerly,
            BootstrapLeaseDuration);
    }

    private static bool SetsEqual(IReadOnlySet<string>? left, IReadOnlySet<string>? right)
    {
        if (ReferenceEquals(left, right)) return true;
        if (left is null || right is null || left.Count != right.Count) return false;
        foreach (var item in left)
        {
            if (!right.Contains(item)) return false;
        }

        return true;
    }
}
```

#### `IShardBootstrapPlanner.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Services.Sharding;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;

/// <summary>
/// Computes the startup shard bootstrap plan for a replica scope using configured shard seeds,
/// environment variables, or recent cluster state documents persisted in storage.
/// </summary>
/// <example>
/// <code>
/// var planner = scope.ServiceProvider.GetRequiredService&lt;IShardBootstrapPlanner&gt;();
/// var plan = await planner.BuildStartupPlanAsync(scope.ReplicaId, scope.Storage, cancellationToken);
/// </code>
/// </example>
public interface IShardBootstrapPlanner
{
    /// <summary>
    /// Builds the startup shard ownership and hydration plan for the specified replica before data documents are loaded.
    /// </summary>
    /// <param name="localReplicaId">The local replica identifier.</param>
    /// <param name="storage">The primary storage (including any attached read-only seed storage).</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The resolved <see cref="StartupShardBootstrapPlanDto"/>.</returns>
    Task<StartupShardBootstrapPlanDto> BuildStartupPlanAsync(
        string localReplicaId,
        IDistributedCrdtStorage storage,
        CancellationToken cancellationToken = default);
}
```

#### `IDistributedCrdtReadOnlyStorage` Additions
```csharp
/// <summary>
/// Retrieves the distinct shard identifiers that currently have persisted entries in the operation journal.
/// </summary>
/// <param name="cancellationToken">The cancellation token.</param>
/// <returns>A read-only collection of shard identifiers present in the journal.</returns>
/// <example>
/// <code>
/// var journalShards = await storage.GetJournaledShardIdsAsync(cancellationToken);
/// </code>
/// </example>
async Task<IReadOnlyCollection<string>> GetJournaledShardIdsAsync(CancellationToken cancellationToken = default)
{
    var shards = new HashSet<string>(StringComparer.Ordinal);
    await foreach (var op in GetAllJournaledOperationsAsync(cancellationToken).ConfigureAwait(false))
    {
        if (!string.IsNullOrWhiteSpace(op.Operation.ShardId))
        {
            shards.Add(op.Operation.ShardId);
        }
    }

    return shards;
}

/// <summary>
/// Streams persisted journaled operations for a specific shard in causal clock order, optionally filtering out
/// operations at or below known contiguous checkpoint floor clocks.
/// </summary>
/// <param name="shardId">The target shard identifier.</param>
/// <param name="minExclusiveShardClocks">Optional map of origin replica IDs to contiguous shard clocks already persisted in checkpoints.</param>
/// <param name="cancellationToken">The cancellation token.</param>
/// <returns>An asynchronous stream of journaled operations for the requested shard.</returns>
/// <example>
/// <code>
/// await foreach (var jOp in storage.GetShardJournaledOperationsAsync("shard-0", floorClocks, cancellationToken))
/// {
///     // Buffer up to JournalReplayBatchSize and apply
/// }
/// </code>
/// </example>
async IAsyncEnumerable<JournaledOperation> GetShardJournaledOperationsAsync(
    string shardId,
    IReadOnlyDictionary<string, long>? minExclusiveShardClocks = null,
    [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
{
    ArgumentException.ThrowIfNullOrWhiteSpace(shardId);

    await foreach (var jOp in GetAllJournaledOperationsAsync(cancellationToken).ConfigureAwait(false))
    {
        if (!string.Equals(jOp.Operation.ShardId, shardId, StringComparison.Ordinal))
        {
            continue;
        }

        if (minExclusiveShardClocks != null &&
            !string.IsNullOrEmpty(jOp.Operation.ReplicaId) &&
            jOp.Operation.ShardClock > 0 &&
            minExclusiveShardClocks.TryGetValue(jOp.Operation.ReplicaId, out var floorClock) &&
            jOp.Operation.ShardClock <= floorClock)
        {
            continue;
        }

        yield return jOp;
    }
}

/// <summary>
/// Streams persisted cluster state snapshots across replicas stored in this database.
/// Used during sharded cold-start bootstrap to discover replicas active within the last 5 minutes.
/// </summary>
/// <param name="localReplicaId">The local replica identifier used as a fallback lookup key.</param>
/// <param name="cancellationToken">The cancellation token.</param>
/// <returns>An asynchronous stream of persisted cluster state records.</returns>
/// <example>
/// <code>
/// await foreach (var record in storage.GetPersistedClusterStatesAsync(replicaId, cancellationToken))
/// {
///     // Evaluate active replicas
/// }
/// </code>
/// </example>
async IAsyncEnumerable<PersistedClusterStateRecordDto> GetPersistedClusterStatesAsync(
    string localReplicaId,
    [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
{
    if (!string.IsNullOrWhiteSpace(localReplicaId))
    {
        var localState = await LoadClusterStateAsync(localReplicaId, cancellationToken).ConfigureAwait(false);
        if (localState != null)
        {
            var latestSeen = DateTime.MinValue;
            foreach (var peer in localState.PeerStates.Values)
            {
                if (peer.LastSeen > latestSeen)
                {
                    latestSeen = peer.LastSeen;
                }
            }

            yield return new PersistedClusterStateRecordDto(localReplicaId, latestSeen, localState);
        }
    }
}
```

---

## 7. Complexity & Memory Footprint Comparison

Let:
- $D$ = total documents in cluster, $S$ = total shards in cluster, $N$ = cluster node count, $R$ = `ShardReplicationFactor`
- $J$ = total journaled operations across all shards in storage, $J_{uncheckpointed\_local}$ = uncheckpointed journal operations on locally owned shards
- $B$ = `JournalReplayBatchSize` (default `500`), $W$ = `WalMaxBatchSize` (default `500`)

| Startup Phase | Current Behavior | New Design Behavior |
| --- | --- | --- |
| **`DiskWal` Crash Recovery** | $O(J_{wal})$ RAM — loads all WAL segments into one `List<JournaledOperation>` + per-frame `new byte[]`. | **$O(W)$ RAM** — streams 1 segment at a time with `ArrayPool<byte>` and flushes every 500 ops. |
| **Sharded Cold-Start Document Hydration** | **$O(D)$ RAM** — 1-node ring illusion hydrates **100% of cluster documents** before peers connect. | **$O(\frac{R}{N} \cdot D)$ RAM** (Eager) or **$O(1)$ Data Docs** (`RegistryOnlyLazyData`), hydrating strictly calculated local shards. |
| **Post-Boot Demotion Network/Disk Churn** | Demotes $(1 - \frac{R}{N}) \cdot D$ documents seconds after peers join. | **Zero unnecessary demotions** when pre-warmed ring matches active cluster or explicit slot seed. |
| **Journal Loading Memory** | **$O(2 \cdot J)$ RAM** — buffers 100% of all shards' operations in 2 dictionaries + global `HashSet<Guid>`. | **$O(B)$ RAM per active shard stream** — streams shard-by-shard and applies micro-batches of 500 ops. |
| **Already-Checkpointed Journal Ops** | Deserialized, buffered in RAM, and re-applied via `ApplyJournaledPatchAsync`. | **Filtered at storage query / stream boundary** via contiguous checkpoint clock watermarks. |
| **Tombstoned Documents in Uncheckpointed Registry** | Hydrated from storage in Step 3, then immediately deleted & disposed in Step 4. | **Never hydrated** — Stage 1 replays registry journal *before* Stage 3 hydrates data shards. |
| **Stripe Watchdog Stability** | Giant single `CrdtPatch` of $10^5+$ ops blocks stripe worker $> 5\text{s}$. | 500-op micro-batches execute in milliseconds per command without stalling stripes or LOH. |

---

## 8. Phased Implementation & Verification Plan

### Phase 1: Streaming WAL Recovery & Batched Shard-Scoped Journal Replay
1. Refactor `DiskWriteAheadBuffer.RecoverAsync` to use `ArrayPool<byte>.Shared` and flush every `WalMaxBatchSize` operations per segment file.
2. Add `GetJournaledShardIdsAsync` and `GetShardJournaledOperationsAsync` to `IDistributedCrdtReadOnlyStorage`, `MemoryCrdtStorage`, `BufferedDistributedCrdtStorageDecorator`, `TableStorageDistributedCrdtStorage`, and SQLite showcase storages.
3. Split `CrdtDocumentOrchestrator.InitializeAsync` internally so `CrdtInitializationService` can initialize `Registry`, replay the `system-document-registry` journal in `JournalReplayBatchSize` micro-batches, and only then reconcile/hydrate local data shards and stream per-shard data journals with checkpoint watermark filtering.
4. Fix `PruneStaleShardVersionVectors` to preserve shards present in `IShardCatalogIndex` that are owned locally, and track an explicit `HashSet<string> seedDirtyDocumentKeys` so Step 5 only checkpoints documents actually hydrated or mutated from `SeedStorage`.

### Phase 2: Sharding Bootstrap Modes (Explicit Shard Seed & 5-Minute Cluster Discovery)
1. Add `CrdtStartupShardBootstrapMode`, `PersistedClusterStateRecordDto`, `StartupShardBootstrapPlanDto`, and the new options + validator rules on `DistributedCrdtOptions` (including environment variable fallbacks for containerized deployments).
2. Add `GetPersistedClusterStatesAsync` to `IDistributedCrdtReadOnlyStorage` and storage providers (including `TableStorageDistributedCrdtStorage`).
3. Implement `IShardBootstrapPlanner` / `ShardBootstrapPlanner` supporting:
   - `ExplicitShardSeed` (`SeedShardNumber`, `SeedTotalShardPartitions`, `SeedShardIds`, `BootstrapExpectedReplicaIds`)
   - `DiscoverRecentClusterState` (deserializing cluster state records active within the last 5 minutes and extracting all active replicas)
   - `RegistryOnlyLazyData` / `HydrateLocalDocumentsOnStartup = false`
4. Implement `BootstrapRingLease` on `ConsistentHashShardDistributionManager` so pre-warmed ring membership holds steady while P2P handshakes converge.

### Phase 3: Integration & Fault-Injection Test Matrix
Add dedicated integration tests in `$/Ama.Enterprise.CRDT.Distributed.IntegrationTests` (and Table Storage tests):
1. **Batched Journal Replay & Watermark Filtering Test:** Persist 25,000 journaled operations across 10 shards with `JournalReplayBatchSize = 250` and `EnableStripeWatchdog = true`; verify zero watchdog stalls, bounded allocation delta, and zero re-application of operations already below checkpoint clocks.
2. **Large DiskWal Streaming Crash-Recovery Test:** Write multiple unacknowledged `DiskWal` segment files exceeding `WalChannelCapacity`, simulate restart recovery, and verify batch-by-batch persistence and segment deletion.
3. **Explicit Shard `#N` Seeding Test:** Populate seed/shared storage with 100 documents across 10 shards; boot a node with `EnableSharding = true`, `StartupShardBootstrapMode = ExplicitShardSeed`, `SeedShardNumber = 3` (and another test with `SeedShardNumber = 1, SeedTotalShardPartitions = 4` + env var override); verify *only* registry + targeted shard documents load into `ActiveDocumentCount`.
4. **5-Minute Active Cluster Discovery Test:** Populate shared storage with `ClusterStateSnapshotDto` documents for 4 active nodes (seen 2 minutes ago) and 2 stale nodes (seen 20 minutes ago) across 200 sharded documents; cold-boot Node-1 with `DiscoverRecentClusterState` before P2P connects; verify the pre-warmed ring includes only the 4 recent nodes, hydrates only Node-1's calculated shards, and experiences zero demotions when the 3 peers subsequently connect over P2P.
5. **Registry-First Tombstone Replay Test:** Checkpoint a document and registry, append a registry tombstone (`IsDeleted = true`) to the journal without checkpointing, restart the node, and verify `LoadDocumentAsync` is **never** called for the tombstoned data document during startup.