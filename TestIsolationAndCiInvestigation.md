# Investigation: Integration Test Divergence (Running Together vs. Alone & Local vs. CI)

## Executive Summary

An audit of `Ama.Enterprise.CRDT.Distributed.IntegrationTests`, `Ama.Enterprise.CRDT.Distributed`, `Ama.Enterprise.Project.Tests.Common`, and `.github/workflows/ci.yml` confirmed that test behavior changes significantly depending on:

1. **Whether tests run together vs. in isolation** — driven by `ParallelMode.All` running every test class simultaneously while sharing process-wide mutable state, static caches, process-wide GC/allocation counters, environment variables, OS signal handlers, global `Meter` registries, and hundreds of undisposed `ServiceProvider` instances leaking thousands of background tasks and timers.
2. **Whether tests run locally vs. on CI** — driven by `#if DEBUG` vs. `Release` runtime option defaults, `Environment.ProcessorCount`-dependent stripe counts (`32–64` stripes locally vs. `4–8` stripes on CI), per-process randomized `HashCode.Combine` shard-to-stripe routing, 4-vCPU ThreadPool starvation, multi-process port allocation TOCTOU races, and Windows vs. Linux timer scheduling.

---

## Part 1: Why Tests Behave Differently When Run Together vs. Run Alone

### 1. Assembly-Level `ParallelMode.All` Regression
- **Where:** `Ama.Enterprise.CRDT.Distributed.IntegrationTests/AssemblyInfo.cs` (line 4)
  ```csharp
  [assembly: Parallelization(Mode = ParallelMode.All)]
  ```
- **What happens:** Although earlier changes intended to disable parallelization (`ParallelizationMode.None`), the assembly is currently configured with `ParallelMode.All`. In xUnit v3, `ParallelMode.All` executes all test classes and collections concurrently across the assembly.
- **Secondary impact on `ScopeMemoryOverheadIntegrationTests`:** `ScopeMemoryOverheadIntegrationTests` is decorated with `[Collection("ScopeMemoryOverheadSequential")]`, but there is no `[CollectionDefinition("ScopeMemoryOverheadSequential", DisableParallelization = true)]`. Under `ParallelMode.All`, memory/allocation benchmarks run concurrently alongside heavy multi-node stress tests (`ConcurrencyIntegrationTests` with 20,000 operations, `ClusterMapReduceIntegrationTests` with 400 documents, live TCP clusters, etc.).

---

### 2. Widespread Undisposed `ServiceProvider` and Unstopped `IHostedService` Leaks
- **Where:**
  - `AntiEntropyStateSyncIntegrationTests.cs` (`BuildNode` in ~24 of 25 tests never disposes `IServiceProvider`).
  - `ConcurrencyIntegrationTests.cs` (`BuildNode` in all 11 tests never disposes `IServiceProvider`).
  - `DocumentOrchestratorIntegrationTests.cs` (`BuildNode` in all 15 tests never disposes `IServiceProvider`).
  - `EvictionIntegrationTests.cs` (`BuildNode` in all 13 tests never disposes `IServiceProvider`, and `StartNodeAsync` starts all `IHostedService`s **without ever calling `StopAsync`**).
  - `GracefulShutdownIntegrationTests.cs` (`BuildNode` in all 14 tests never disposes `IServiceProvider`).
  - `JournalingAndSnapshottingIntegrationTests.cs` (`BuildNode` in the first ~13 tests never disposes `IServiceProvider`).
  - `ScopeTopologyProviderIntegrationTests.cs` (`BuildNode`, `CreateMultiScopeNode`, and `CreateDefaultReplicaNode` create 20+ `IServiceProvider`s without disposing them).
  - `MultiReplicaSyncIntegrationTests.cs` and `DvvExchangeAndOscillationIntegrationTests.cs` (`DisposeAsync` stops `HostedServices` but **never disposes `node.Sp`**).
- **What leaks across the test run:**
  1. **`DocumentCommandStripePool` worker tasks & timers** (`Ama.Enterprise.CRDT.Distributed/Services/Commands/DocumentCommandStripePool.cs`, lines 98–126): Every resolved stripe pool spawns `Math.Max(4, Environment.ProcessorCount * 2)` long-lived `Task.Run(() => ProcessStripeChannelAsync(stripeIndex))` tasks plus a `watchdogTimer` (`new Timer(...)` in `DEBUG`). Without `ServiceProvider.Dispose()`, `disposeCts` is never cancelled and hundreds of stripe pools (thousands of active tasks and timers) accumulate in the single test process.
  2. **Unstopped background `IHostedService` loops** (`EvictionIntegrationTests.StartNodeAsync`): `CrdtCheckpointService`, `CrdtMaintenanceService`, `CrdtCompactionService`, and `CrdtJournalFlushService` continue waking on `PeriodicTimer` ticks in the background while later tests execute.
  3. **Permanent Static GC Roots via `Console.CancelKeyPress` and `PosixSignalRegistration`** (`Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtShutdownService.cs`, lines 179 & 224): Whenever `CrdtShutdownService.StartAsync` runs (with default `EnableGracefulShutdown = true`) and is not disposed, `Console.CancelKeyPress += OnConsoleCancelKeyPress` subscribes an instance method to the **static** `System.Console.CancelKeyPress` event and registers native `PosixSignalRegistration` handles. That static event permanently roots `CrdtShutdownService` -> `CrdtShutdownCoordinator` -> `DistributedCrdtScopeManager` -> every scope and CRDT document in memory for the entire lifetime of the test runner process.

---

### 3. Process-Wide GC Heap & Allocation Measurement Cross-Talk
- **Where:** `Ama.Enterprise.CRDT.Distributed.IntegrationTests/ScopeMemoryOverheadIntegrationTests.cs`
  - Line 874 (`MeasureAllocatedBytesAsync`):
    ```csharp
    long before = GC.GetTotalAllocatedBytes(precise: true);
    _ = await action();
    long after = GC.GetTotalAllocatedBytes(precise: true);
    ```
  - Lines 197–206, 355–392, 577–586:
    ```csharp
    GC.Collect();
    GC.WaitForPendingFinalizers();
    GC.Collect();
    long heapBefore = GC.GetTotalMemory(forceFullCollection: true);
    ```
- **What happens:**
  1. **Corrupted memory assertions:** Both `GC.GetTotalAllocatedBytes(precise: true)` and `GC.GetTotalMemory(forceFullCollection: true)` are **process-wide** metrics across all threads, not per-test or per-async-flow metrics. Any concurrent test allocating objects (or freeing objects) between `before` and `after` corrupts assertions such as `initializedScopeBytes.ShouldBeGreaterThan(bareUninitializedBytes)`, `activeBytes.ShouldBeGreaterThan(initBytes)`, and eviction reclamation percentages.
  2. **Stop-The-World GC pauses breaking timing tests:** `ScopeMemoryOverheadIntegrationTests` triggers dozens of forced full blocking Gen2 collections (`GC.Collect()`, `GC.WaitForPendingFinalizers()`, `precise: true`) and `Thread.Sleep(...)` calls. Those Stop-The-World pauses freeze concurrent tests that rely on tight millisecond windows (debounce timers, failure detector `Suspect -> Active` heartbeats, stabilization windows, and 80ms stripe watchdog thresholds).

---

### 4. Process-Wide Environment Variable Mutation (`WEBJOBS_SHUTDOWN_FILE`)
- **Where:**
  - `GracefulShutdownIntegrationTests.cs` (line 453): `Environment.SetEnvironmentVariable("WEBJOBS_SHUTDOWN_FILE", sentinelFilePath);`
  - `CrdtShutdownService.cs` (line 251): `Environment.GetEnvironmentVariable("WEBJOBS_SHUTDOWN_FILE");`
- **What happens:** Environment variables are shared across all threads in the OS process. While `CrdtShutdownService_WhenAzureWebJobsShutdownFileIsCreated_FlushesScopesAndRequestsApplicationStop` sets `WEBJOBS_SHUTDOWN_FILE` and writes `shutdown.sentinel`, any concurrently starting node whose `WatchAzureWebJobsShutdownFile` and `EnableGracefulShutdown` options are `true` (the default!) reads that same environment variable, detects the sentinel file, and invokes `RequestShutdownAsync("AzureWebJobsShutdownFile")`—shutting down unrelated test nodes mid-flight.

---

### 5. Process-Wide Static Caches (`CompositeDocumentKey` & `CrdtStringPool.Shared`)
- **Where:** `Ama.Enterprise.CRDT.Distributed/Models/CompositeDocumentKey.cs` (lines 12–15, 65–69)
  ```csharp
  private static readonly ConcurrentDictionary<CompositeKeyLookup, string> FormattedKeyCache = new();
  private static readonly ConcurrentDictionary<string, CompositeKeyLookup> ParsedKeyCache = new(StringComparer.Ordinal);
  ```
- **What happens:**
  1. `CompositeDocumentKey` caches and `CrdtStringPool.Shared` are process-wide statics shared across every `ServiceProvider` and test.
  2. In `ShardCatalogIndexAndHotPathTests.CompositeDocumentKey_FormatAndSplit_ShouldBeZeroAllocationOnCachedHotPath`, the test warms up one key and asserts `0L` bytes allocated across 10,000 iterations and `ReferenceEquals` against the cached strings. If concurrent tests push `FormattedKeyCache.Count` over `MaxCachedCompositeKeys` (`262,144`), `FormattedKeyCache.Clear()` and `ParsedKeyCache.Clear()` execute globally mid-test, breaking both `ReferenceEquals` and the `0L` allocation assertion.
  3. In `ScopeMemoryOverheadIntegrationTests`, whether strings such as `"HostReplica"` or `"doc-1"` were already interned in `CrdtStringPool.Shared` by earlier tests (or trigger a `ConcurrentDictionary` table resize during measurement) alters the measured byte counts when run alone vs. in a full suite.

---

### 6. Process-Wide `System.Diagnostics.Metrics.Meter` Accumulation
- **Where:**
  - `DistributedCrdtTelemetry.cs` (lines 66–71)
  - `StorageJournalForwarder.cs` (line 62)
  - `CrdtTopologyObserver.cs` (line 59)
- **What happens:** Test `BuildNode` helpers call `services.AddLogging()` without `services.AddMetrics()`, so `IMeterFactory` is `null` and every service falls back to `new Meter(...)`. The .NET runtime stores every `new Meter(...)` in a **process-global static list** (`Meter.s_allMeters`) protected by a global lock until `Meter.Dispose()` is called. Because hundreds of `ServiceProvider`s are never disposed, thousands of `Meter` instances and `ObservableGauge` callbacks (scanning every stripe of every leaked `DocumentCommandStripePool`) accumulate globally across the process.

---

## Part 2: Why Tests Behave Differently Locally vs. on CI

### 1. `#if DEBUG` (Local) vs. `Release` (CI) Behavioral Divergence
- **Where:**
  - `.github/workflows/ci.yml` (lines 75–78): CI builds and tests with `--configuration Release`.
  - `DistributedCrdtOptions.cs` / `DistributedCrdtOptionsPresetsTests.cs` (lines 253–263):
    ```csharp
    #if DEBUG
        defaults.ThrowOnCrossStripeSynchronousWait.ShouldBeTrue();
        defaults.ThrowOnMaxCommandSpawnDepthExceeded.ShouldBeTrue();
        defaults.EnableStripeWatchdog.ShouldBeTrue();
    #else
        defaults.ThrowOnCrossStripeSynchronousWait.ShouldBeFalse();
        defaults.ThrowOnMaxCommandSpawnDepthExceeded.ShouldBeFalse();
        defaults.EnableStripeWatchdog.ShouldBeFalse();
    #endif
    ```
- **What happens:** Developers running `dotnet test` or Visual Studio Test Explorer locally almost always execute **`Debug`** builds, whereas CI executes **`Release`** builds:
  - **Locally (`Debug`):** Cross-stripe synchronous waits and observer synchronous re-entries throw `InvalidOperationException` immediately, max spawn depth throws `InvalidOperationException`, and every `DocumentCommandStripePool` runs a background `watchdogTimer` every 500–1,000ms that logs `LogLevel.Critical` dumps if a stripe is delayed while another command is queued (which can fail tests asserting `CriticalMessages.ShouldBeEmpty()`).
  - **On CI (`Release`):** Cross-stripe waits and max spawn depth violations **do not throw** by default (they only log warnings/criticals and continue awaiting, potentially deadlocking instead of failing fast), and the stripe watchdog timer is disabled.

---

### 2. `Environment.ProcessorCount`-Dependent `StripeCount` & Per-Process Randomized `HashCode.Combine`
- **Where:** `Ama.Enterprise.CRDT.Distributed/Services/Commands/DocumentCommandStripePool.cs` (lines 98 & 845–850)
  ```csharp
  this.StripeCount = Math.Max(4, Environment.ProcessorCount * 2);
  ...
  private int ComputeStripeIndex(string? scopeReplicaId, string? shardId)
  {
      var hash = HashCode.Combine(
          StringComparer.Ordinal.GetHashCode(scopeReplicaId ?? string.Empty),
          StringComparer.Ordinal.GetHashCode(shardId ?? string.Empty));
      return (hash & 0x7FFFFFFF) % StripeCount;
  }
  ```
- **What happens:**
  1. **Core count mismatch:** A 16-core local machine creates **32 stripes** (3.1% chance any two shards share a stripe), whereas a 2–4 vCPU GitHub Actions `ubuntu-latest` runner creates **4–8 stripes** (12.5%–25% chance two shards—or a data shard and `system-document-registry`—share the exact same worker stripe).
  2. **Randomized hash seed per process:** In .NET, both `StringComparer.Ordinal.GetHashCode` and `HashCode.Combine` use a **randomized per-process seed**. Every process run maps `(scopeReplicaId, shardId)` to different stripe indices. When two shards collide on the same stripe, `EnqueueAndWaitAsync` and `EnqueueFireAndForgetAsync` take the **inline synchronous execution branch** (`activeFrame.StripeIndex == stripeIndex`) instead of the **cross-stripe queued branch**, altering execution ordering, concurrency, initialization gate behavior, and guardrail triggers.

---

### 3. Multi-Process & Same-Process Port Allocation TOCTOU Race (`NetworkResourceManager`)
- **Where:** `Ama.Enterprise.Project.Tests.Common/Networking/NetworkResourceManager.cs` (lines 14–66)
- **What happens:**
  1. `dotnet test Ama.Enterprise.slnx` runs multiple test projects (`Ama.Enterprise.P2p.IntegrationTests`, `Ama.Enterprise.P2p.AspNetCore.IntegrationTests`, `Ama.Enterprise.P2p.WebRTC.AspNetCore.IntegrationTests`, `Ama.Enterprise.CRDT.Distributed.IntegrationTests`, etc.) concurrently in **separate OS processes**. Each process has its own `static int currentPort` randomly initialized in `[10000, 40000)`.
  2. `IsPortAvailable(port)` opens a `TcpListener` and `UdpClient` and **immediately closes them** before returning `port`. Between closing the probe socket and the caller actually starting Kestrel / `TcpTransportListener` / `UdpTransportListener`, another parallel test thread or sibling `dotnet test` process (or the OS ephemeral outbound port allocator) can bind that port, causing intermittent `SocketException: Address already in use` or cross-test packet delivery.

---

### 4. ThreadPool Starvation on 2–4 vCPU CI Runners & Hardcoded Wall-Clock `Task.Delay`s
- **Where:**
  - Sync-over-async blocking on ThreadPool threads:
    - `LiveMigrationIntegrationTests.cs` (lines 783–785, 819): `.AsTask().GetAwaiter().GetResult()` inside `WaitUntilAsync` predicates.
    - `MultiReplicaSyncIntegrationTests.cs` (line 708) & `DvvExchangeAndOscillationIntegrationTests.cs` (line 1044): `hs.StartAsync(...).GetAwaiter().GetResult()` inside synchronous `BuildNode`.
    - `ScopeMemoryOverheadIntegrationTests.cs` (lines 839, 855): `Thread.Sleep(...)` on xUnit worker threads.
  - Fixed wall-clock sleeps and tight latency assertions:
    - `MultiReplicaSyncIntegrationTests.cs` (lines 72, 83, 169, 194, 241, 250, 297, 319, 369, 379): fixed `Task.Delay(1000..6000)` without deterministic condition polling.
    - `ClusterTopologyObserverIntegrationTests.cs` (lines 487–494): `await Task.Delay(600)` assuming a `500ms` stabilization timer has ticked at least once but has not exceeded its deferral window.
    - `DeadPeerAndActiveSyncFaultIsolationIntegrationTests.cs` (lines 169, 323, 558): `healthyDeliveryMs.ShouldBeLessThan(550)` and `sw.ElapsedMilliseconds.ShouldBeLessThan(500)`.
    - `StripePipelineGuardrailsIntegrationTests.cs` (lines 763–784): `StripeWatchdogStallThresholdMilliseconds = 80` paired with `await Task.Delay(350)` asserting `stall1CriticalDumps.Count.ShouldBe(1)`.
- **What happens:** On a 4-vCPU CI VM, `.NET ThreadPool` starts with `MinWorkerThreads = 4`. When `ParallelMode.All`, sync-over-async `.GetResult()` calls, and leaked stripe tasks saturate those 4 threads, ThreadPool hill-climbing only injects ~1–2 threads per second. Continuations and timer callbacks experience 300ms–2,000ms queueing latency on CI compared to <5ms on a 16–32 thread developer workstation.
- **OS timer resolution difference:** Windows (`15.6ms` default timer tick) vs. Linux on CI (`~1ms` high-resolution timer) also changes wake-up frequency for `Task.Delay(5)` / `Task.Delay(20)` polling loops.

---

## Part 3: Proposed Solutions & Prioritized Action Plan

### Priority 1: Dispose Every `ServiceProvider` and Stop Every `IHostedService` in Tests
1. **Make every test class implement `IAsyncLifetime` or `IAsyncDisposable`** (or wrap per-test `BuildNode` calls in `await using var sp = BuildNode(...);` by changing `BuildNode` return types from `IServiceProvider` to `ServiceProvider`).
2. **Fix `MultiReplicaSyncIntegrationTests.DisposeAsync` and `DvvExchangeAndOscillationIntegrationTests.DisposeAsync`** so that after stopping `HostedServices`, they also dispose `node.Sp` (`if (node.Sp is IAsyncDisposable ad) await ad.DisposeAsync(); else (node.Sp as IDisposable)?.Dispose();`).
3. **Fix `EvictionIntegrationTests`** to track started `IHostedService`s and `ServiceProvider`s in a `List<...>` and stop/dispose all of them in `DisposeAsync()`.
4. **Default `EnableGracefulShutdown = false` and `WatchAzureWebJobsShutdownFile = false` in test `BuildNode` helpers** (except inside `GracefulShutdownIntegrationTests`) so ordinary unit/integration tests never register process-global `PosixSignalRegistration`s, `Console.CancelKeyPress` static handlers, or `FileSystemWatcher`s.

### Priority 2: Isolate Sequential / Process-Wide Tests from Parallel Suites
1. **Create an explicit non-parallel xUnit collection definition** for tests that mutate or measure process-wide state:
   ```csharp
   [CollectionDefinition("ProcessWideIsolatedTests", DisableParallelization = true)]
   public sealed class ProcessWideIsolatedTestsCollectionDefinition
   {
   }
   ```
2. Place the following test classes into `[Collection("ProcessWideIsolatedTests")]`:
   - `ScopeMemoryOverheadIntegrationTests` (uses `GC.Collect()`, `GC.GetTotalMemory`, `GC.GetTotalAllocatedBytes`).
   - `ShardCatalogIndexAndHotPathTests` (uses `GC.GetAllocatedBytesForCurrentThread()` + static `CompositeDocumentKey` cache).
   - `GracefulShutdownIntegrationTests` (mutates `Environment.SetEnvironmentVariable("WEBJOBS_SHUTDOWN_FILE", ...)` and tests OS shutdown hooks).
3. **Evaluate `AssemblyInfo.cs` parallelization mode:** Either switch `[assembly: Parallelization(Mode = ParallelMode.Collections)]` with a bounded `[assembly: MaxConcurrency(4)]` (matching CI vCPU count so local runs reproduce CI scheduling and avoid massive thread oversubscription), or restore `DisableTestParallelization` for timing-critical integration test assemblies.

### Priority 3: Eliminate `WEBJOBS_SHUTDOWN_FILE` Process Environment Contention
1. Add an internal/configurable property on `DistributedCrdtOptions` (for example, `string? AzureWebJobsShutdownFilePathOverride { get; set; }`) that `CrdtShutdownService.RegisterAzureWebJobsShutdownWatcher()` checks **before** falling back to `Environment.GetEnvironmentVariable("WEBJOBS_SHUTDOWN_FILE")`.
2. Update `GracefulShutdownIntegrationTests.CrdtShutdownService_WhenAzureWebJobsShutdownFileIsCreated...` to configure that per-node option (or run in `DisableParallelization = true`) instead of mutating the global process environment variable.

### Priority 4: Make Local (`Debug`) and CI (`Release`) Execute Identical Option Defaults & Deterministic Stripe Routing
1. **Run CI tests in both `Debug` and `Release` (or explicitly configure guardrail options in `BuildNode`):**
   - In `BuildNode` helpers, explicitly set `ThrowOnCrossStripeSynchronousWait = true`, `ThrowOnMaxCommandSpawnDepthExceeded = true`, and `EnableStripeWatchdog = false` (except in watchdog-specific tests) so local `Debug` and CI `Release` runs have identical exception and timer behavior.
2. **Allow deterministic stripe count & deterministic shard hashing in `DocumentCommandStripePool`:**
   - Add an optional `int? CommandStripeCount { get; set; }` on `DistributedCrdtOptions` (defaulting to `Math.Max(4, Environment.ProcessorCount * 2)` when `null`), allowing tests (and CI reproduction runs) to pin `CommandStripeCount = 8`.
   - Replace per-process randomized `StringComparer.Ordinal.GetHashCode` / `HashCode.Combine` inside `DocumentCommandStripePool.ComputeStripeIndex` with a **deterministic FNV-1a / xxHash32 hash** (just like consistent hash ring hashing). That guarantees `(scopeReplicaId, shardId)` maps to the exact same stripe deterministically on every process launch.

### Priority 5: Harden `NetworkResourceManager` Against Cross-Process Port Collisions
1. **Prefer OS-assigned ephemeral ports (`ListenPort = 0`)** in `TcpTransportListener` / Kestrel / `UdpTransportListener` and expose the bound `LocalPort` property after `StartAsync`, eliminating port pre-allocation races altogether.
2. Where pre-allocated ports are still required in `NetworkResourceManager`:
   - Partition port ranges deterministically per test assembly or process ID (e.g., `basePort = 15000 + ((Environment.ProcessId % 30) * 1000)`) and hold a system-wide named `Mutex` (or file lock in `Path.GetTempPath()`) when reserving ports across parallel `dotnet test` processes so two processes never probe and claim the same port simultaneously.

### Priority 6: Remove Sync-Over-Async & Replace Hardcoded `Task.Delay` Sleeps
1. Convert `WaitUntilAsync(Func<bool> condition, ...)` in `LiveMigrationIntegrationTests` to an overload `WaitUntilAsync(Func<Task<bool>> condition, ...)` and `await` async orchestrator calls instead of calling `.GetAwaiter().GetResult()`.
2. Convert synchronous `BuildNode` helpers in `MultiReplicaSyncIntegrationTests` and `DvvExchangeAndOscillationIntegrationTests` to `BuildNodeAsync` (`await hs.StartAsync(...)`).
3. Replace fixed `await Task.Delay(1000..6000)` waits in `MultiReplicaSyncIntegrationTests`, `AntiEntropyStateSyncIntegrationTests`, and `JournalingAndSnapshottingIntegrationTests` with deterministic `WaitUntilAsync` condition polling, and raise `ThreadPool.SetMinThreads(32, 32)` in a test module initializer (`[ModuleInitializer]`) so 2–4 vCPU CI runners do not stall waiting for ThreadPool hill-climbing.
4. Register `services.AddMetrics()` (providing a scoped/disposable `IMeterFactory` per `ServiceProvider`) or dispose `ServiceProvider`s consistently so `System.Diagnostics.Metrics.Meter` instances do not leak into `Meter.s_allMeters`.

---

## Quick Reference Matrix

| Root Cause | Affects Together vs. Alone? | Affects Local vs. CI? | Primary Files |
| :--- | :---: | :---: | :--- |
| `[assembly: Parallelization(Mode = ParallelMode.All)]` | **Yes (High)** | **Yes (High)** | `Ama.Enterprise.CRDT.Distributed.IntegrationTests/AssemblyInfo.cs` |
| Undisposed `ServiceProvider` & unstopped `IHostedService`s | **Yes (Critical)** | **Yes (High)** | `AntiEntropyStateSync*`, `Concurrency*`, `DocumentOrchestrator*`, `Eviction*`, `GracefulShutdown*`, `Journaling*`, `MultiReplicaSync*`, `DvvExchange*`, `ScopeTopologyProvider*` |
| `Console.CancelKeyPress` & POSIX signal static GC root leak | **Yes (High)** | No | `Ama.Enterprise.CRDT.Distributed/Services/Lifecycle/CrdtShutdownService.cs` |
| Process-wide `GC.GetTotalAllocatedBytes` / `GC.GetTotalMemory` / `GC.Collect` | **Yes (Critical)** | **Yes (Medium)** | `Ama.Enterprise.CRDT.Distributed.IntegrationTests/ScopeMemoryOverheadIntegrationTests.cs` |
| Process-wide `WEBJOBS_SHUTDOWN_FILE` env var mutation | **Yes (High)** | No | `GracefulShutdownIntegrationTests.cs`, `CrdtShutdownService.cs` |
| Static `CompositeDocumentKey` cache & `CrdtStringPool.Shared` | **Yes (Medium)** | No | `CompositeDocumentKey.cs`, `ShardCatalogIndexAndHotPathTests.cs`, `ScopeMemoryOverheadIntegrationTests.cs` |
| Global `Meter.s_allMeters` registry leak (no `IMeterFactory` + no `Dispose`) | **Yes (Medium)** | No | `DistributedCrdtTelemetry.cs`, `StorageJournalForwarder.cs`, `CrdtTopologyObserver.cs` |
| `#if DEBUG` vs `Release` option defaults (guardrails + watchdog timer) | No | **Yes (Critical)** | `DistributedCrdtOptions.cs`, `.github/workflows/ci.yml` |
| `StripeCount = ProcessorCount * 2` + randomized `HashCode.Combine` | **Yes (Low)** | **Yes (Critical)** | `Ama.Enterprise.CRDT.Distributed/Services/Commands/DocumentCommandStripePool.cs` |
| `NetworkResourceManager` TOCTOU port race across test processes | **Yes (Medium)** | **Yes (High)** | `Ama.Enterprise.Project.Tests.Common/Networking/NetworkResourceManager.cs` |
| 4-vCPU ThreadPool starvation + sync-over-async + fixed `Task.Delay` | **Yes (High)** | **Yes (Critical)** | `LiveMigrationIntegrationTests.cs`, `MultiReplicaSyncIntegrationTests.cs`, `DvvExchangeAndOscillationIntegrationTests.cs` |