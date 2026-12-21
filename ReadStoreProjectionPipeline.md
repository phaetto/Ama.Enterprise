# CRDT Read-Store Projection Pipeline Specification & Implementation Guide

## 1. Why a Projection Pipeline Beats Distributed Map/Reduce for Read Workloads

`ICrdtMapReduce` and `ICrdtClusterQuery` are designed for ad-hoc, in-memory cluster computations and bulk administrative operations. Using them to serve application read queries (filtering, sorting, pagination, full-text search, or relational joins) has inherent architectural limits:

| Dimension | Distributed Map/Reduce (`ICrdtClusterQuery`) | Read-Store Projection Pipeline (`ICrdtReadStoreProjector<TState>`) |
| --- | --- | --- |
| **Query Complexity** | $O(N)$ linear scan across all matching documents in the cluster on every request. | $O(\log N)$ or $O(1)$ indexed lookup in PostgreSQL, SQL Server, Elasticsearch, Redis, or Cosmos DB. |
| **Tail Latency & Availability** | Coupled to live P2P RPC fan-out across shard owners; a slow peer degrades p99 read latency. | Decoupled from P2P mesh health; reads hit the read database directly with sub-millisecond latency. |
| **Query Expressiveness** | Custom C# accumulator DTOs per query shape; painful for dynamic sorting, facets, and cursor pagination. | Full SQL, secondary indexes, full-text search, vector search, and standard BI/reporting tools. |
| **CPU & GC Impact on CRDT Nodes** | Repeatedly allocates accumulators and serializes RPC batches on read spikes. | Zero CRDT work on read requests; mutations are coalesced asynchronously off the command stripes. |
| **Residency Compatibility** | Forces deserialization on `FullySerialized` cold documents during scans. | Reads `liveDoc.ReadData()` in $O(1)$ without unpacking `CrdtMetadata` in `PackedMetadata` mode. |

The CRDT mesh remains the **authoritative, conflict-free write and state-convergence engine**, while `ICrdtReadStoreProjector<TState>` materializes converged state asynchronously into purpose-built read stores (CQRS).

---

## 2. Architectural Principles & Stripe Guardrail Compliance

Any projection pipeline built inside `Ama.Enterprise.CRDT.Distributed` **must** obey the command stripe execution DAG enforced by `DocumentCommandStripePool` and `StripeCommandBarrierAnalyzer` (`CRDTPROJ0010`–`CRDTPROJ0013`):

1. **Zero Blocking Inside Observer Callbacks**
   `IDocumentStateObserver<TState>.OnStateChangedAsync` and `ICrdtOrchestratorObserver.OnTopologyChangedAsync` execute inside `commandPipeline.EnterObserverCallbackScope(...)` (`StripeExecutionFrame.IsInsideObserverCallback == true`).
   - **Never** perform database I/O inside `OnStateChangedAsync`.
   - **Never** invoke `[ForbidFromStripeContext]` methods (such as `orchestrator.GetDocumentDataAsync`, `orchestrator.GetDocumentStateAsync`, or `orchestrator.FlushAsync`) inside an observer callback.
   - Observers must only record the dirty document key into a lock-free `ConcurrentDictionary<ProjectionDirtyKey, byte>` and signal an unbounded channel or timer in $O(1)$ time.

2. **Detached Background Workers (`ExecutionContext.SuppressFlow()`)**
   All projection batching timers and background consumer loops must be started via `DetachedTaskRunner.Run(...)` or `DetachedTaskRunner.RunWithSuppressedFlow(...)` so background database writes never inherit an active `AsyncLocal<StripeExecutionFrame>`.

3. **Zero Metadata Unpacking on Hot Reads**
   When reading live state on the background worker, resolve `orchestrator.TryGetLocalDocument<TState>(documentId)` and call `liveDoc.ReadData()`. In `CrdtDocumentResidencyMode.PackedMetadata` (used by `UseReadHeavy()` and `UseLowMemory()`), `ReadData()` returns the materialized `TState` reference in $O(1)$ without unpacking binary `CrdtMetadata`. Only call `ReadFullDocument()` if the projector explicitly opts into causal version vector inspection.

4. **Primary-Owner Deduplication Across Both Sharded and Unsharded Clusters**
   - **Sharded clusters (`EnableSharding == true`)**: `IShardDistributionManager.GetTargetNodesForShardAsync(shardId)` returns the ordered replica list `[Primary, Secondary1, Secondary2]`. Only `targetNodes[0] == localReplicaId` projects changes by default.
   - **Unsharded clusters (`EnableSharding == false`, e.g., `UseReadHeavy()`)**: Every node holds every shard, and `GetTargetNodesForShardAsync` returns all active replicas sorted ordinally. Without deterministic partitioning, replica `node-a` would project *100%* of documents while other nodes sit idle—or worse, all $R$ nodes would write duplicate upserts to the database. The projection coordinator must deterministically hash `(typeAlias, shardId)` across the active replica set so projection write load is evenly distributed across all healthy nodes while still guaranteeing a **single active writer per shard**.

---

## 3. Target Filesystem Layout

Following repository conventions (`Models/` for DTOs and options, `Services/` for interfaces and implementations, `Extensions/` for DI registration):

```text
$/Ama.Enterprise.CRDT.Distributed/
├── Extensions/
│   └── ServiceCollectionExtensions.cs                      (Add AddDistributedCrdtProjector<TState, TProjector> overloads)
├── Models/
│   ├── CrdtProjectionDeduplicationMode.cs                  (Enum: PrimaryOwnerOnly, AllLocalReplicas)
│   ├── CrdtProjectionDeleteItemDto.cs                      (readonly record struct for tombstone/delete batch items)
│   ├── CrdtProjectionItemDto.cs                            (readonly record struct carrying TState, ScopeId, ShardId, FencingVersion)
│   ├── CrdtProjectionOptions.cs                            (IEquatable<CrdtProjectionOptions> configuration model)
│   ├── CrdtProjectionOptionsValidator.cs                   (AOT-friendly IValidateOptions<CrdtProjectionOptions>)
│   ├── CrdtProjectionRebuildRequestDto.cs                  (Wire DTO for cluster-wide rebuild trigger)
│   ├── CrdtProjectionRebuildResultDto.cs                   (readonly record struct summarizing local/cluster rebuild metrics)
│   └── CrdtProjectionStatusDto.cs                          (readonly record struct exposing queue depth, lag, and error counts)
└── Services/
    └── Projections/
        ├── CrdtProjectionBridgeService.cs                  (Hosted background batching, deduplication, and retry engine)
        ├── CrdtProjectionClusterRebuildJob.cs              (ICrdtClusterQuery adapter for cluster-wide primary-owner rebuilds)
        ├── CrdtProjectionManager.cs                        (Singleton coordinator implementing ICrdtProjectionManager)
        ├── CrdtProjectionStateObserver.cs                  (Scoped O(1) observer for TState, CrdtRegistryState, and topology shifts)
        ├── ICrdtProjectionBridge.cs                        (Non-generic control & inspection contract per registered projector)
        ├── ICrdtProjectionManager.cs                       (Cluster/node-wide rebuild, flush, and health status API)
        └── ICrdtReadStoreProjector.cs                      (Developer-facing interface for upserting and deleting read models)
```

> Note: If `Projections` services are placed directly under `Services` to strictly match flat service rules, place interfaces and classes in `$/Ama.Enterprise.CRDT.Distributed/Services/`. Using a feature subfolder `Services/Projections/` matches existing subfolders (`Services/Migrations/`, `Services/MapReduce/`, `Services/AntiEntropy/`).

---

## 4. Public Contracts & Data Structures

### 4.1. Data Transfer Objects (`readonly record struct` & `IEquatable<T>`)

#### `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtProjectionDeduplicationMode.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Controls which cluster nodes execute read-store projections for a given shard.
/// </summary>
public enum CrdtProjectionDeduplicationMode
{
    /// <summary>
    /// Only the deterministic primary replica for the document's shard writes to the external read store.
    /// Recommended when all nodes project into a shared database (PostgreSQL, SQL Server, Elasticsearch, Redis).
    /// Automatically fails over to the next replica on the ring if the primary peer disconnects.
    /// </summary>
    PrimaryShardOwnerOnly = 0,

    /// <summary>
    /// Every replica hosting the document locally projects updates independently.
    /// Recommended when each node maintains a node-local embedded read store (e.g., local SQLite index or in-process search index).
    /// </summary>
    AllLocalReplicas = 1
}
```

#### `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtProjectionItemDto.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Represents a single materialized CRDT document state ready to be projected into an external read store.
/// </summary>
/// <typeparam name="TState">The CRDT document domain state type.</typeparam>
/// <param name="ScopeId">The logical CRDT scope or tenant compartment identifier.</param>
/// <param name="ReplicaId">The local replica identifier executing the projection.</param>
/// <param name="ShardId">The shard identifier owning the document.</param>
/// <param name="DocumentId">The raw logical document identifier.</param>
/// <param name="TypeAlias">The registered document type alias.</param>
/// <param name="Data">The materialized domain data read without unpacking packed CRDT metadata.</param>
/// <param name="FencingVersion">
/// A monotonic causal version sum derived from the document or shard version vector.
/// External stores can use <c>WHERE fencing_version &lt;= @FencingVersion</c> to reject stale out-of-order writes during ring failover.
/// </param>
/// <param name="IsRebuild">Indicates whether this item was emitted by an explicit rebuild pass rather than a live mutation.</param>
public readonly record struct CrdtProjectionItemDto<TState>(
    string ScopeId,
    string ReplicaId,
    string ShardId,
    string DocumentId,
    string TypeAlias,
    TState Data,
    long FencingVersion,
    bool IsRebuild) : IEquatable<CrdtProjectionItemDto<TState>>
    where TState : class, new()
{
    /// <inheritdoc />
    public bool Equals(CrdtProjectionItemDto<TState> other)
    {
        return string.Equals(ScopeId, other.ScopeId, StringComparison.Ordinal) &&
               string.Equals(ReplicaId, other.ReplicaId, StringComparison.Ordinal) &&
               string.Equals(ShardId, other.ShardId, StringComparison.Ordinal) &&
               string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal) &&
               string.Equals(TypeAlias, other.TypeAlias, StringComparison.Ordinal) &&
               FencingVersion == other.FencingVersion &&
               IsRebuild == other.IsRebuild &&
               EqualityComparer<TState>.Default.Equals(Data, other.Data);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            StringComparer.Ordinal.GetHashCode(ScopeId ?? string.Empty),
            StringComparer.Ordinal.GetHashCode(ShardId ?? string.Empty),
            StringComparer.Ordinal.GetHashCode(DocumentId ?? string.Empty),
            FencingVersion,
            IsRebuild);
    }
}
```

#### `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtProjectionDeleteItemDto.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Represents a tombstoned CRDT document whose corresponding projection rows or documents must be removed from the read store.
/// </summary>
/// <param name="ScopeId">The logical CRDT scope or tenant compartment identifier.</param>
/// <param name="ReplicaId">The local replica identifier executing the delete projection.</param>
/// <param name="ShardId">The resolved shard identifier for the tombstoned document.</param>
/// <param name="DocumentId">The raw logical document identifier.</param>
/// <param name="TypeAlias">The registered document type alias.</param>
/// <param name="FencingVersion">The causal shard or registry clock at the time the tombstone was observed.</param>
public readonly record struct CrdtProjectionDeleteItemDto(
    string ScopeId,
    string ReplicaId,
    string ShardId,
    string DocumentId,
    string TypeAlias,
    long FencingVersion) : IEquatable<CrdtProjectionDeleteItemDto>;
```

---

### 4.2. Developer-Facing Projector Interface

#### `$/Ama.Enterprise.CRDT.Distributed/Services/Projections/ICrdtReadStoreProjector.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Services.Projections;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Projects converged CRDT document states and tombstones in coalesced batches into an external read store
/// such as PostgreSQL, SQL Server, Elasticsearch, Redis, or Azure Cosmos DB.
/// </summary>
/// <typeparam name="TState">The CRDT document state type to observe and project.</typeparam>
/// <remarks>
/// Implementations must be idempotent. During consistent-hash ring failovers or explicit cluster rebuilds,
/// a batch may contain documents that were already projected at the same or a newer <see cref="CrdtProjectionItemDto{TState}.FencingVersion"/>.
/// </remarks>
/// <example>
/// <code>
/// public sealed class FleetSqlReadProjector : ICrdtReadStoreProjector&lt;FleetState&gt;
/// {
///     private readonly IFleetReadRepository repository;
///
///     public FleetSqlReadProjector(IFleetReadRepository repository)
///     {
///         this.repository = repository;
///     }
///
///     public Task ProjectUpsertBatchAsync(
///         IReadOnlyList&lt;CrdtProjectionItemDto&lt;FleetState&gt;&gt; items,
///         CancellationToken cancellationToken = default)
///     {
///         return this.repository.BulkUpsertFleetsAsync(items, cancellationToken);
///     }
///
///     public Task ProjectDeleteBatchAsync(
///         IReadOnlyList&lt;CrdtProjectionDeleteItemDto&gt; deletedItems,
///         CancellationToken cancellationToken = default)
///     {
///         return this.repository.BulkDeleteFleetsAsync(deletedItems, cancellationToken);
///     }
/// }
/// </code>
/// </example>
public interface ICrdtReadStoreProjector<TState>
    where TState : class, new()
{
    /// <summary>
    /// Writes a debounced, deduplicated batch of created or updated CRDT documents to the external read store.
    /// </summary>
    /// <param name="items">The batch of materialized document states to upsert.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous write operation.</param>
    /// <returns>A task representing the asynchronous batch upsert.</returns>
    Task ProjectUpsertBatchAsync(
        IReadOnlyList<CrdtProjectionItemDto<TState>> items,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes or marks deleted a batch of tombstoned CRDT documents in the external read store.
    /// Triggered when <c>orchestrator.DeleteDocumentAsync(...)</c> tombstones an entry in <see cref="CrdtRegistryState"/>.
    /// </summary>
    /// <param name="deletedItems">The batch of tombstoned document identifiers.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous delete operation.</param>
    /// <returns>A task representing the asynchronous batch delete.</returns>
    Task ProjectDeleteBatchAsync(
        IReadOnlyList<CrdtProjectionDeleteItemDto> deletedItems,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Optional hook invoked on the coordinating node immediately before a full read-store rebuild begins
    /// (for example, to create a shadow index alias or truncate a staging table).
    /// </summary>
    /// <param name="scopeId">The optional logical scope filter being rebuilt, or <see langword="null"/> for all scopes.</param>
    /// <param name="cancellationToken">A token to cancel the preparation step.</param>
    /// <returns>A task representing the asynchronous preparation step.</returns>
    Task OnBeforeRebuildAsync(string? scopeId, CancellationToken cancellationToken = default)
        => Task.CompletedTask;

    /// <summary>
    /// Optional hook invoked on the coordinating node after all participating shard owners finish projecting a rebuild
    /// (for example, to atomically swap an Elasticsearch alias).
    /// </summary>
    /// <param name="result">Diagnostics summarizing the completed rebuild pass.</param>
    /// <param name="cancellationToken">A token to cancel the finalization step.</param>
    /// <returns>A task representing the asynchronous finalization step.</returns>
    Task OnAfterRebuildAsync(CrdtProjectionRebuildResultDto result, CancellationToken cancellationToken = default)
        => Task.CompletedTask;
}
```

---

### 4.3. Configuration Options

#### `$/Ama.Enterprise.CRDT.Distributed/Models/CrdtProjectionOptions.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using Ama.CRDT.Services.Pooling;

/// <summary>
/// Configuration settings for a registered <c>ICrdtReadStoreProjector&lt;TState&gt;</c> pipeline.
/// </summary>
public sealed class CrdtProjectionOptions : IEquatable<CrdtProjectionOptions>
{
    private string projectorId = string.Empty;
    private string documentTypeAlias = string.Empty;
    private string? targetReplicaId;

    /// <summary>
    /// Gets or sets the unique wire and diagnostics identifier for this projector registration.
    /// </summary>
    public string ProjectorId
    {
        get => projectorId;
        set => projectorId = string.IsNullOrWhiteSpace(value) ? string.Empty : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets or sets the registered CRDT document type alias observed by this projector.
    /// </summary>
    public string DocumentTypeAlias
    {
        get => documentTypeAlias;
        set => documentTypeAlias = string.IsNullOrWhiteSpace(value) ? string.Empty : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets or sets an optional host replica ID filter. When <see langword="null"/>, observes all matching scopes on the host.
    /// </summary>
    public string? TargetReplicaId
    {
        get => targetReplicaId;
        set => targetReplicaId = string.IsNullOrWhiteSpace(value) ? null : CrdtStringPool.Shared.GetOrAdd(value);
    }

    /// <summary>
    /// Gets or sets the shard-owner deduplication strategy.
    /// Defaults to <see cref="CrdtProjectionDeduplicationMode.PrimaryShardOwnerOnly"/>.
    /// </summary>
    public CrdtProjectionDeduplicationMode DeduplicationMode { get; set; } = CrdtProjectionDeduplicationMode.PrimaryShardOwnerOnly;

    /// <summary>
    /// Gets or sets the fixed coalescing window in milliseconds before flushing dirty documents to the projector.
    /// Rapid mutations to the same document within this window collapse into a single read-store upsert.
    /// Defaults to <c>100</c> milliseconds.
    /// </summary>
    public int BatchWindowMilliseconds { get; set; } = 100;

    /// <summary>
    /// Gets or sets the maximum number of dirty documents per batch. Reaching this count flushes immediately
    /// without waiting for <see cref="BatchWindowMilliseconds"/> to elapse.
    /// Defaults to <c>250</c>.
    /// </summary>
    public int MaxBatchSize { get; set; } = 250;

    /// <summary>
    /// Gets or sets the maximum number of concurrent batches dispatched to the underlying read store.
    /// Defaults to <c>2</c>.
    /// </summary>
    public int MaxConcurrentBatches { get; set; } = 2;

    /// <summary>
    /// Gets or sets the maximum retry attempts for transient external read-store failures before re-queueing for the next reconciliation tick.
    /// Defaults to <c>3</c>.
    /// </summary>
    public int MaxRetryAttempts { get; set; } = 3;

    /// <summary>
    /// Gets or sets the base exponential backoff delay in milliseconds when a projector batch fails.
    /// Defaults to <c>200</c> milliseconds.
    /// </summary>
    public int RetryBaseDelayMilliseconds { get; set; } = 200;

    /// <summary>
    /// Gets or sets a value indicating whether a topology ring rebalance (e.g., primary peer failure) automatically
    /// enqueues newly inherited primary shards for catch-up projection so in-flight mutations on the dead primary are never missed.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    public bool ProjectInheritedShardsOnTopologyChange { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether `ReadFullDocument()` should be used to compute an exact per-document causal
    /// fencing version instead of using the lock-free shard version vector clock sum.
    /// Keep <see langword="false"/> (default) in <c>PackedMetadata</c> mode to avoid unpacking binary CRDT metadata.
    /// </summary>
    public bool UseExactDocumentMetadataFencingVersion { get; set; } = false;

    /// <inheritdoc />
    public bool Equals(CrdtProjectionOptions? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;

        return string.Equals(ProjectorId, other.ProjectorId, StringComparison.Ordinal) &&
               string.Equals(DocumentTypeAlias, other.DocumentTypeAlias, StringComparison.Ordinal) &&
               string.Equals(TargetReplicaId, other.TargetReplicaId, StringComparison.Ordinal) &&
               DeduplicationMode == other.DeduplicationMode &&
               BatchWindowMilliseconds == other.BatchWindowMilliseconds &&
               MaxBatchSize == other.MaxBatchSize &&
               MaxConcurrentBatches == other.MaxConcurrentBatches &&
               MaxRetryAttempts == other.MaxRetryAttempts &&
               RetryBaseDelayMilliseconds == other.RetryBaseDelayMilliseconds &&
               ProjectInheritedShardsOnTopologyChange == other.ProjectInheritedShardsOnTopologyChange &&
               UseExactDocumentMetadataFencingVersion == other.UseExactDocumentMetadataFencingVersion;
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as CrdtProjectionOptions);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(ProjectorId, StringComparer.Ordinal);
        hash.Add(DocumentTypeAlias, StringComparer.Ordinal);
        hash.Add(TargetReplicaId, StringComparer.Ordinal);
        hash.Add(DeduplicationMode);
        hash.Add(BatchWindowMilliseconds);
        hash.Add(MaxBatchSize);
        hash.Add(MaxConcurrentBatches);
        hash.Add(MaxRetryAttempts);
        hash.Add(RetryBaseDelayMilliseconds);
        hash.Add(ProjectInheritedShardsOnTopologyChange);
        hash.Add(UseExactDocumentMetadataFencingVersion);
        return hash.ToHashCode();
    }
}
```

---

### 4.4. Node & Cluster Rebuild Coordinator Interface

#### `$/Ama.Enterprise.CRDT.Distributed/Services/Projections/ICrdtProjectionManager.cs`
```csharp
namespace Ama.Enterprise.CRDT.Distributed.Services.Projections;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Coordinates status inspection, graceful draining, local catch-up, and cluster-wide read-store rebuilds
/// across all registered CRDT read-store projectors.
/// </summary>
/// <example>
/// <code>
/// // Trigger a zero-downtime cluster-wide rebuild of the "fleet-sql" read store across all primary shard owners:
/// var result = await projectionManager.RebuildClusterAsync("fleet-sql", scopeId: null, cancellationToken);
/// Console.WriteLine($"Rebuilt {result.UpsertedDocuments} documents across {result.NodesParticipated} nodes.");
/// </code>
/// </example>
public interface ICrdtProjectionManager
{
    /// <summary>
    /// Returns point-in-time queue depth, lag, and error diagnostics for all registered projectors on this node.
    /// </summary>
    /// <returns>A read-only list of projector status snapshots.</returns>
    IReadOnlyList<CrdtProjectionStatusDto> GetAllStatuses();

    /// <summary>
    /// Flushes all pending debounced dirty documents and tombstones across every local projector bridge.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel waiting for the drain.</param>
    /// <returns>A task that completes when all currently queued items have been written to the read store.</returns>
    Task DrainAllLocalAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Rebuilds projections for all documents currently owned as primary by this local node.
    /// </summary>
    /// <param name="projectorId">The unique projector identifier.</param>
    /// <param name="scopeId">Optional logical scope/tenant filter, or <see langword="null"/> for all active scopes.</param>
    /// <param name="cancellationToken">A token to cancel the local rebuild.</param>
    /// <returns>Diagnostics summarizing the local rebuild pass.</returns>
    Task<CrdtProjectionRebuildResultDto> RebuildLocalAsync(
        string projectorId,
        string? scopeId = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Triggers a coordinated cluster-wide rebuild for the specified projector across all active primary shard owners,
    /// invoking <c>OnBeforeRebuildAsync</c> before fan-out and <c>OnAfterRebuildAsync</c> once all nodes finish.
    /// </summary>
    /// <param name="projectorId">The unique projector identifier.</param>
    /// <param name="scopeId">Optional logical scope/tenant filter, or <see langword="null"/> for the default replica scope.</param>
    /// <param name="cancellationToken">A token to cancel the cluster-wide rebuild.</param>
    /// <returns>Aggregated diagnostics across local and remote primary shard owners.</returns>
    Task<CrdtProjectionRebuildResultDto> RebuildClusterAsync(
        string projectorId,
        string? scopeId = null,
        CancellationToken cancellationToken = default);
}
```

---

## 5. Core Pipeline Mechanics & Implementation Blueprint

### 5.1. O(1) Non-Blocking Scoped Observer (`CrdtProjectionStateObserver<TState>`)

Modeled directly on `MigrationSourceStateObserver<TSourceState>`, this observer wires into three existing lifecycle seams without touching stripe locks:

1. `IDocumentStateObserver<TState>`: Fires after local intents, remote patches, journal replays, and snapshot merges mutate a `TState` document.
2. `IDocumentStateObserver<CrdtRegistryState>` (via a nested `RegistryStateObserverAdapter` to avoid C# CS0695 generic interface unification): Fires when documents are created or **tombstoned** (`IsDeleted = true`) in `system-document-registry`.
3. `ICrdtOrchestratorObserver`: Fires when shards are promoted, demoted, or deleted locally during consistent-hash ring rebalancing.

```csharp
// Inside CrdtProjectionStateObserver<TState>
public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
{
    if (string.IsNullOrWhiteSpace(documentId) ||
        string.Equals(documentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
    {
        return Task.CompletedTask;
    }

    var bridges = GetMatchingBridges();
    for (var i = 0; i < bridges.Count; i++)
    {
        // O(1) lock-free dirty set insertion; NEVER awaits I/O or cross-stripe commands!
        bridges[i].EnqueueDirtyDocument(scopeContext.ScopeId, scopeContext.ReplicaId, documentId);
    }

    return Task.CompletedTask;
}
```

> **Lazy Bridge Resolution Warning:** Just like `MigrationSourceStateObserver`, `CrdtProjectionStateObserver<TState>` **must** resolve `IEnumerable<ICrdtProjectionBridge>` lazily via `IServiceProvider` on first notification (cached via `Interlocked.CompareExchange`) rather than in its constructor. `DistributedCrdtScopeManager` creates pinned replica scopes in its own constructor, so eager constructor injection of `ICrdtProjectionBridge` (which itself depends on `DistributedCrdtScopeManager`) would cause a circular DI dependency.

---

### 5.2. Primary-Shard-Owner Deduplication & Failover Catch-Up

When `DeduplicationMode == CrdtProjectionDeduplicationMode.PrimaryShardOwnerOnly`, only **one** replica in the cluster should write a given shard's changes to the shared read store:

```csharp
private async ValueTask<bool> IsLocalNodeProjectionOwnerAsync(
    IDistributedCrdtScope scope,
    string shardId,
    CancellationToken cancellationToken)
{
    if (options.DeduplicationMode == CrdtProjectionDeduplicationMode.AllLocalReplicas)
    {
        return true;
    }

    var distributedOptions = scope.ServiceProvider.GetRequiredService<IOptions<DistributedCrdtOptions>>().Value;
    var distributionManager = scope.ServiceProvider.GetRequiredService<IShardDistributionManager>();
    var targetNodes = await distributionManager.GetTargetNodesForShardAsync(shardId, cancellationToken).ConfigureAwait(false);

    if (targetNodes.Count == 0)
    {
        return true;
    }

    if (distributedOptions.EnableSharding)
    {
        // In sharded mode, ConsistentHashShardDistributionManager returns virtual-node ring order:
        // targetNodes[0] is already the authoritative primary owner for this shard!
        return string.Equals(targetNodes[0], scope.ReplicaId, StringComparison.Ordinal);
    }

    // In unsharded mode (e.g. UseReadHeavy()), targetNodes contains all active replicas sorted ordinally.
    // Deterministically pick one active replica per (ProjectorId, ShardId) so projection load spreads evenly across all nodes!
    var hash = ComputeDeterministicHash(options.ProjectorId, shardId);
    var ownerIndex = (int)(hash % (uint)targetNodes.Count);
    return string.Equals(targetNodes[ownerIndex], scope.ReplicaId, StringComparison.Ordinal);
}
```

#### Handling Primary Node Crash Without Missed Projections
Suppose `Node-A` is the primary owner of `shard-7`, applies a write, gossips the CRDT patch to secondary `Node-B`, and crashes **50ms later** before `Node-A`'s 100ms projection batch window flushes to PostgreSQL:
1. `Node-B` already applied the patch, but at the time `OnStateChangedAsync` fired on `Node-B`, `Node-B` was secondary so it skipped projecting `shard-7`.
2. Moments later, `TimeBasedFailureDetector` marks `Node-A` dead -> `ClusterStateTracker` increments `TopologyVersion` -> `ICrdtOrchestratorObserver.OnTopologyChangedAsync` fires on `Node-B`.
3. `CrdtProjectionBridgeService` tracks `HashSet<string> previouslyOwnedPrimaryShards`. When `ProjectInheritedShardsOnTopologyChange == true`, `Node-B` detects that `shard-7` just transitioned from **non-primary -> primary** on `Node-B`.
4. `Node-B` queries `IShardCatalogIndex.GetDocumentKeysForShard("shard-7")` in $O(K)$ time (no full catalog scan!) and enqueues those $K$ documents into the dirty projection queue.
5. Because `ICrdtReadStoreProjector<TState>` upserts are idempotent (guarded by `FencingVersion`), `Node-B` seamlessly flushes any unprojected delta left behind by `Node-A`!

---

### 5.3. Fixed-Window Debounced Batching (Zero Starvation Under Write Bursts)

Using a resetting trailing-edge debounce causes infinite starvation under sustained high-frequency writes. Mirror the fixed-window coalescing pattern proven in `DistributedCrdtDocument.TriggerActiveSyncBroadcastAsync`:

1. Maintain `ConcurrentDictionary<ProjectionDirtyKey, byte> dirtySet` where `ProjectionDirtyKey` is `readonly record struct (string ScopeReplicaId, string DocumentId)`.
   - 5,000 mutations to `fleet-42` inside a 100ms window result in **1** dictionary entry and **1** database upsert.
2. When the **first** dirty key arrives while idle, arm a one-shot timer for `options.BatchWindowMilliseconds` (created via `DetachedTaskRunner.RunWithSuppressedFlow`). Do **not** reset the timer on subsequent mutations.
3. If `dirtySet.Count >= options.MaxBatchSize` before the timer fires, signal the flush worker immediately via a `SemaphoreSlim` / `Channel<bool>` trigger.
4. During batch materialization on the background worker:
   - Atomically snapshot and remove up to `MaxBatchSize` keys from `dirtySet` *before* reading `liveDoc.ReadData()`. Any concurrent mutation arriving while the DB write is in-flight re-inserts the key into `dirtySet` for the next batch, guaranteeing **read-your-last-write eventual convergence with zero lost updates**.

---

### 5.4. Delete / Tombstone Detection Pipeline

When `await orchestrator.DeleteDocumentAsync("fleet-42", "fleet")` is called:
1. `CrdtDocumentOrchestrator` writes `CrdtRegistryEntry("fleet-42", "fleet", IsDeleted: true)` to `Registry.Documents["fleet:fleet-42"]` and disposes the active `IDistributedCrdtDocument`.
2. Because the document is removed from `activeDocuments`, `TryGetLocalDocument<TState>("fleet-42")` returns `null`.
3. How the projection bridge detects and deduplicates tombstones cleanly:
   - Maintain a per-scope `ConcurrentDictionary<string, bool> lastObservedDeletionState` (or track `IsDeleted` transitions when `RegistryStateObserverAdapter` fires, or inspect `Registry.ReadData().Documents[compositeKey]` whenever a dirty key resolves to `null`).
   - Additionally, on `RegistryStateObserverAdapter.OnStateChangedAsync`, scan tombstoned entries for `options.DocumentTypeAlias` (or maintain a lightweight `ConcurrentDictionary<string, byte> projectedTombstones` bounded or keyed by registry state version) so tombstones replicated from remote peers via `CrdtPatch` / `CrdtSnapshot` on `system-document-registry` are immediately detected.
   - Check `IsLocalNodeProjectionOwnerAsync(scope, resolvedShardId)` using `shardIdProvider.GetShardId<TState>(documentId)`.
   - Batch all tombstones for the window into `IReadOnlyList<CrdtProjectionDeleteItemDto>` and invoke `projector.ProjectDeleteBatchAsync(deletedItems, ct)`.
   - If a previously tombstoned document ID is later re-created (`IsDeleted == false`), remove it from `projectedTombstones` so future deletes fire again.

---

### 5.5. Computing the Lock-Free `FencingVersion`

External databases can encounter out-of-order writes if an old primary experiences a long GC pause while a new primary takes over. Providing `FencingVersion` on `CrdtProjectionItemDto<TState>` gives SQL/NoSQL projectors a built-in monotonic version guard:

- **Default Fast Path (`UseExactDocumentMetadataFencingVersion == false`)**:
  Read `IShardVersionVectorManager.GetShardSnapshot(shardId)`. Sum all contiguous clocks `dvv.Versions.Values` plus `dvv.Dots.Values.Sum(d => d.Count)` for that shard. This is lock-free on the document buffer and **never unpacks `CrdtMetadata`**.
- **Exact Document Path (`UseExactDocumentMetadataFencingVersion == true`)**:
  Call `liveDoc.ReadFullDocument()` and sum `doc.Metadata.VersionVector.Values` + `(doc.Metadata.SeenExceptions?.Count ?? 0)`.

In PostgreSQL, the developer writes:
```sql
INSERT INTO fleet_projections (fleet_id, tenant_scope, payload_json, fencing_version, updated_at)
VALUES (@DocumentId, @ScopeId, @PayloadJson, @FencingVersion, NOW())
ON CONFLICT (tenant_scope, fleet_id)
DO UPDATE SET
    payload_json = EXCLUDED.payload_json,
    fencing_version = EXCLUDED.fencing_version,
    updated_at = EXCLUDED.updated_at
WHERE fleet_projections.fencing_version <= EXCLUDED.fencing_version;
```

---

### 5.6. Cluster-Wide Rebuild Trigger (Reusing `ICrdtClusterQuery` as the Control-Plane RPC)

While Map/Reduce is poor for serving live user read queries, **it is already an AOT-safe, retry-enabled, shard-aware RPC fan-out mechanism** built into `Ama.Enterprise.CRDT.Distributed`! We can reuse `ICrdtClusterQuery` for `RebuildClusterAsync` without adding any new wire message types to `CrdtMessageWrapper` or `CrdtRpcPayloadProcessor`:

1. Register an internal cluster query `CrdtProjectionClusterRebuildJob<TState> : ICrdtClusterQuery<TState, CrdtProjectionRebuildRequestDto, CrdtProjectionRebuildResultDto>` under the keyed job alias `"__crdt-proj-rebuild:{projectorId}"` when `AddDistributedCrdtProjector` is called.
2. When an operator or admin endpoint calls `await projectionManager.RebuildClusterAsync("fleet-sql", scopeId, ct)`:
   - Step 1: Invoke `await projector.OnBeforeRebuildAsync(scopeId, ct)` on the coordinator node.
   - Step 2: Execute `orchestrator.QueryClusterAsync<TState, CrdtProjectionRebuildRequestDto, CrdtProjectionRebuildResultDto>` with:
     - `RoutingMode = CrdtMapReduceRoutingMode.PrimaryReplicaOnly` (in sharded clusters, `CrdtMapReduceCoordinator` automatically routes each document **once** to its primary shard owner with automatic secondary failover if a node is unreachable!).
     - Inside `MapDocumentAsync` (or chunked inside the local bridge), each node materializes `context.Data` (which already avoids unpacking `CrdtMetadata`!) and streams batches directly through `ICrdtReadStoreProjector<TState>.ProjectUpsertBatchAsync` with `IsRebuild = true`.
   - Step 3: Reconcile tombstones from `orchestrator.Registry.ReadData().Documents` where `entry.IsDeleted && entry.TypeAlias == options.DocumentTypeAlias` so deleted documents are also purged from the read store if `OnBeforeRebuildAsync` did not truncate the table.
   - Step 4: Invoke `await projector.OnAfterRebuildAsync(aggregatedResult, ct)`.

---

### 5.7. Graceful Shutdown Integration

To guarantee that dirty projections buffered during the last 100ms before a container `SIGTERM` are flushed to the read store before process termination:
- `CrdtProjectionBridgeService<TState>` implements `IHostedService` (or `BackgroundService`).
- Override `StopAsync(CancellationToken cancellationToken)` to:
  1. Stop the periodic timer.
  2. Drain all remaining items in `dirtySet` and `pendingDeletes` in batches of `MaxBatchSize` using `cancellationToken` (bounded by host shutdown timeout).
  3. Complete only after all in-flight `ProjectUpsertBatchAsync` and `ProjectDeleteBatchAsync` tasks finish.

---

## 6. Dependency Injection Registration API

Add the following extension method to `$/Ama.Enterprise.CRDT.Distributed/Extensions/ServiceCollectionExtensions.cs`:

```csharp
/// <summary>
/// Registers an AOT-compatible, debounced, primary-shard-deduplicated read-store projection pipeline
/// observing mutations and tombstones for <typeparamref name="TState"/>.
/// </summary>
/// <typeparam name="TState">The CRDT document state type to project.</typeparam>
/// <typeparam name="TProjector">The <see cref="ICrdtReadStoreProjector{TState}"/> implementation.</typeparam>
/// <param name="services">The service collection.</param>
/// <param name="configure">Configuration delegate for <see cref="CrdtProjectionOptions"/>.</param>
/// <returns>The updated service collection.</returns>
public static IServiceCollection AddDistributedCrdtProjector<
    TState,
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TProjector>(
    this IServiceCollection services,
    Action<CrdtProjectionOptions> configure)
    where TState : class, new()
    where TProjector : class, ICrdtReadStoreProjector<TState>
{
    ArgumentNullException.ThrowIfNull(services);
    ArgumentNullException.ThrowIfNull(configure);

    var projectionOptions = new CrdtProjectionOptions();
    configure(projectionOptions);

    var validator = new CrdtProjectionOptionsValidator();
    var validation = validator.Validate(projectionOptions.ProjectorId, projectionOptions);
    if (validation.Failed)
    {
        throw new OptionsValidationException(
            projectionOptions.ProjectorId,
            typeof(CrdtProjectionOptions),
            validation.Failures);
    }

    var projectorId = projectionOptions.ProjectorId;

    services.TryAddScoped<TProjector>();
    services.TryAddKeyedScoped<ICrdtReadStoreProjector<TState>>(projectorId, (sp, _) => sp.GetRequiredService<TProjector>());
    services.TryAddSingleton<ICrdtProjectionManager, CrdtProjectionManager>();

    // Wire O(1) non-blocking scoped observers for TState, CrdtRegistryState (tombstones), and ring topology changes
    services.TryAddScoped<CrdtProjectionStateObserver<TState>>();
    services.TryAddEnumerable(ServiceDescriptor.Scoped<IDocumentStateObserver<TState>, CrdtProjectionStateObserver<TState>>(
        sp => sp.GetRequiredService<CrdtProjectionStateObserver<TState>>()));
    services.TryAddEnumerable(ServiceDescriptor.Scoped<IDocumentStateObserver<CrdtRegistryState>, CrdtProjectionStateObserver<TState>.RegistryStateObserverAdapter>(
        sp => sp.GetRequiredService<CrdtProjectionStateObserver<TState>>().RegistryObserver));
    services.TryAddEnumerable(ServiceDescriptor.Scoped<ICrdtOrchestratorObserver, CrdtProjectionStateObserver<TState>>(
        sp => sp.GetRequiredService<CrdtProjectionStateObserver<TState>>()));

    // Register the background batching bridge
    services.AddKeyedSingleton(
        projectorId,
        (sp, _) => ActivatorUtilities.CreateInstance<CrdtProjectionBridgeService<TState>>(sp, projectionOptions));
    services.AddSingleton<ICrdtProjectionBridge>(
        sp => sp.GetRequiredKeyedService<CrdtProjectionBridgeService<TState>>(projectorId));
    services.AddSingleton<IHostedService>(
        sp => sp.GetRequiredKeyedService<CrdtProjectionBridgeService<TState>>(projectorId));

    // Register the internal cluster-wide rebuild query handler (remember to addRebuild DTOs to DistributedCrdtP2pJsonContext!)
    services.AddDistributedCrdtQuery<
        TState,
        CrdtProjectionRebuildRequestDto,
        CrdtProjectionRebuildResultDto,
        CrdtProjectionClusterRebuildJob<TState>>($"__crdt-proj-rebuild:{projectorId}");

    return services;
}
```

> **AOT Serialization Reminder:** Register `CrdtProjectionRebuildRequestDto` and `CrdtProjectionRebuildResultDto` on `DistributedCrdtP2pJsonContext` (implementing `IExtensibleDistributedPayload` so `JsonSerializableExtensiblePayloadAnalyzer` passes without warnings) and on `DistributedCrdtSystemAotContext`.

---

## 7. End-to-End Developer Usage Example

### Step 1: Implement `ICrdtReadStoreProjector<TState>`
```csharp
namespace MyCompany.IoT.Services;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Projections;
using MyCompany.IoT.Models;

public sealed class FleetPostgresProjector : ICrdtReadStoreProjector<FleetState>
{
    private readonly IFleetSqlConnectionFactory dbFactory;

    public FleetPostgresProjector(IFleetSqlConnectionFactory dbFactory)
    {
        this.dbFactory = dbFactory ?? throw new ArgumentNullException(nameof(dbFactory));
    }

    public async Task ProjectUpsertBatchAsync(
        IReadOnlyList<CrdtProjectionItemDto<FleetState>> items,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count == 0)
        {
            return;
        }

        await using var connection = await dbFactory.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            var lowBatteryCount = 0;
            foreach (var device in item.Data.Devices.Values)
            {
                if (device.BatteryLevel <= 20)
                {
                    lowBatteryCount++;
                }
            }

            await connection.ExecuteUpsertFleetSummaryAsync(
                scopeId: item.ScopeId,
                fleetId: item.DocumentId,
                totalDevices: item.Data.Devices.Count,
                lowBatteryDevices: lowBatteryCount,
                fencingVersion: item.FencingVersion,
                transaction: transaction,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task ProjectDeleteBatchAsync(
        IReadOnlyList<CrdtProjectionDeleteItemDto> deletedItems,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deletedItems);
        if (deletedItems.Count == 0)
        {
            return;
        }

        await using var connection = await dbFactory.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await connection.ExecuteBulkDeleteFleetsAsync(deletedItems, cancellationToken).ConfigureAwait(false);
    }
}
```

### Step 2: Register in `Program.cs`
```csharp
services.AddDistributedCrdtCore(options =>
{
    options.UseShardedReadHeavy();
});

services.AddDistributedDocumentType<FleetState>("fleet");

services.AddDistributedCrdtProjector<FleetState, FleetPostgresProjector>(options =>
{
    options.ProjectorId = "fleet-postgres-summary";
    options.DocumentTypeAlias = "fleet";
    options.DeduplicationMode = CrdtProjectionDeduplicationMode.PrimaryShardOwnerOnly;
    options.BatchWindowMilliseconds = 100;
    options.MaxBatchSize = 500;
});
```

### Step 3: Serve Queries Directly From the Read Store & Expose Admin Rebuild Endpoint
```csharp
// Fast O(log N) paginated SQL query — zero CRDT RPCs, zero metadata unpacking:
app.MapGet("/api/fleets/low-battery", async (
    int minLowBatteryCount,
    int page,
    int pageSize,
    IFleetReadRepository readRepo,
    CancellationToken ct) =>
{
    return Results.Ok(await readRepo.GetFleetsWithLowBatteryAsync(minLowBatteryCount, page, pageSize, ct));
});

// Operational recovery endpoint — rebuilds the read store across all primary shard owners in the cluster:
app.MapPost("/admin/projections/{projectorId}/rebuild", async (
    string projectorId,
    string? scopeId,
    ICrdtProjectionManager projectionManager,
    CancellationToken ct) =>
{
    var result = await projectionManager.RebuildClusterAsync(projectorId, scopeId, ct);
    return Results.Ok(result);
});
```

---

## 8. Implementation Checklist & Verification Plan

### 8.1. Step-by-Step Build Order
1. **Models & Validators**: Create the DTOs (`CrdtProjectionItemDto<TState>`, `CrdtProjectionDeleteItemDto`, `CrdtProjectionStatusDto`, `CrdtProjectionRebuildRequestDto`, `CrdtProjectionRebuildResultDto`), `CrdtProjectionOptions`, and `CrdtProjectionOptionsValidator`.
2. **AOT Contexts**: Add `[JsonSerializable(typeof(CrdtProjectionRebuildRequestDto))]` and `[JsonSerializable(typeof(CrdtProjectionRebuildResultDto))]` to `DistributedCrdtP2pJsonContext` and `[CrdtAotType(...)]` to `DistributedCrdtSystemAotContext`.
3. **Interfaces**: Create `ICrdtReadStoreProjector<TState>`, `ICrdtProjectionBridge`, and `ICrdtProjectionManager` in their own files with full XML documentation and `<example>` blocks.
4. **Scoped Observer**: Implement `CrdtProjectionStateObserver<TState>` with lazy bridge resolution and nested `RegistryStateObserverAdapter`.
5. **Background Bridge**: Implement `CrdtProjectionBridgeService<TState>` with:
   - `DetachedTaskRunner` timer/worker creation (`ExecutionContext.SuppressFlow()`).
   - Fixed-window batching (`BatchWindowMilliseconds` + `MaxBatchSize`).
   - Sharded and unsharded `PrimaryShardOwnerOnly` deduplication.
   - `IShardCatalogIndex`-backed inherited shard catch-up on ring topology shifts.
   - `PackedMetadata`-safe `liveDoc.ReadData()` extraction + shard DVV `FencingVersion`.
   - Exponential backoff retry and re-queueing on transient DB failures.
   - Graceful `StopAsync` drain.
6. **Cluster Rebuild & Manager**: Implement `CrdtProjectionClusterRebuildJob<TState>` and `CrdtProjectionManager`.
7. **DI Extension**: Add `AddDistributedCrdtProjector<TState, TProjector>` to `ServiceCollectionExtensions`.

### 8.2. Required Integration & Architecture Tests (`Ama.Enterprise.CRDT.Distributed.IntegrationTests`)
1. **Stripe Barrier Compliance Test**: Verify `StripePipelineDagArchitectureTests` and `StripeCommandBarrierAnalyzer` pass with zero warnings and `ThrowOnCrossStripeSynchronousWait = true` enabled.
2. **PackedMetadata Zero-Unpack Test**: Configure `CrdtDocumentResidencyMode.PackedMetadata` with `PackedDocumentLruCacheSize = 0` and assert that projecting 1,000 mutations never populates the LRU cache or unpacks metadata during projection reads.
3. **Primary-Owner Deduplication Test (Sharded & Unsharded)**:
   - Spin up a 3-node cluster (`ReplicationFactor = 3`) sharing a single thread-safe in-memory mock read store.
   - Mutate 50 documents across the 3 nodes.
   - Assert every document is projected into the mock read store **and** total projection writes per document equal `1` (not `3`), proving primary-owner deduplication works in both `EnableSharding = true` and `EnableSharding = false` modes.
4. **Debounced Coalescing Test**: Apply 200 rapid mutations to `doc-1` within a 150ms `BatchWindowMilliseconds` and assert `ProjectUpsertBatchAsync` receives `doc-1` once (or at most twice across window boundary) with the final converged state.
5. **Tombstone Propagation Test**: Delete 10 documents across different nodes via `DeleteDocumentAsync` and assert `ProjectDeleteBatchAsync` removes all 10 entries from the shared read store exactly once per document.
6. **Primary Failover Catch-Up Test**: Delay or fault the primary node's projector before killing the primary node; verify the newly promoted primary automatically catches up the inherited shard via `ProjectInheritedShardsOnTopologyChange`.
7. **Cluster-Wide Rebuild Test**: Wipe the mock read store while the 3-node sharded cluster holds 100 active documents and 10 tombstoned documents; invoke `projectionManager.RebuildClusterAsync(...)` from Node 1 and assert all 100 active documents are restored, `OnBeforeRebuildAsync` / `OnAfterRebuildAsync` fire in order, and `FencingVersion` is monotonically preserved.
```