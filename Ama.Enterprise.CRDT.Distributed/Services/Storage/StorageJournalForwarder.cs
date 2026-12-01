namespace Ama.Enterprise.CRDT.Distributed.Services.Storage;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Journaling;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Forwards journaling operations from the core CRDT pipeline to the unified distributed storage.
/// Ensures the active IJournalManager utilizes the shared registered storage backend implicitly.
/// Intercepts operations to reactively enforce strict size-based trimming bounds seamlessly preventing IO blocks natively.
/// </summary>
internal sealed class StorageJournalForwarder : ICrdtOperationJournal, IDocumentCommandTarget, IDisposable
{
    private readonly IDistributedCrdtStorage storage;
    private readonly IOptions<DistributedCrdtOptions> options;
    private readonly IServiceProvider serviceProvider;
    private readonly ILogger<StorageJournalForwarder> logger;
    private readonly CrdtTrimCoordinator trimCoordinator;
    private readonly string scopeReplicaId;
    
    private readonly Meter meter;
    private readonly Counter<long> appendedOperationsCounter;
    private readonly Counter<long> aggressiveTrimsCounter;
    private readonly Counter<long> trimFailuresCounter;
    private readonly Counter<long> backpressureBlocksCounter;

    private readonly ConcurrentDictionary<string, byte> observedJournalShardIds = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, long>> observedMaxShardClocks = new(StringComparer.Ordinal);
    private long estimatedJournalCount;
    private int isTrimming;
    private int activeHardTrims;
    private CancellationTokenSource? softTrimCts;

    /// <inheritdoc />
    string IDocumentCommandTarget.ScopeReplicaId => this.scopeReplicaId;

    /// <inheritdoc />
    string IDocumentCommandTarget.DocumentId => Constants.SystemRegistryDocumentId;

    /// <inheritdoc />
    string IDocumentCommandTarget.ShardId => Constants.SystemRegistryDocumentId;

    /// <inheritdoc />
    bool IDocumentCommandTarget.IsInitialized => true;

    /// <inheritdoc />
    ValueTask IDocumentCommandTarget.WaitForInitializationGateAsync() => ValueTask.CompletedTask;

    public StorageJournalForwarder(
        IDistributedCrdtStorage storage,
        IOptions<DistributedCrdtOptions> options,
        IServiceProvider serviceProvider,
        ILogger<StorageJournalForwarder> logger,
        IMeterFactory? meterFactory = null,
        CrdtTrimCoordinator? trimCoordinator = null)
    {
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.options = options ?? throw new ArgumentNullException(nameof(options));
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.trimCoordinator = trimCoordinator ?? this.serviceProvider.GetService<CrdtTrimCoordinator>() ?? new CrdtTrimCoordinator();

        var scopeContext = this.serviceProvider.GetService<CrdtScopeContext>();
        var replicaContext = this.serviceProvider.GetService<ReplicaContext>();
        this.scopeReplicaId = !string.IsNullOrWhiteSpace(scopeContext?.ReplicaId)
            ? scopeContext.ReplicaId
            : (replicaContext?.ReplicaId ?? "default-scope");
        
        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.StorageJournalForwarder") ?? new Meter("Ama.Enterprise.CRDT.Distributed.StorageJournalForwarder");
        this.appendedOperationsCounter = this.meter.CreateCounter<long>("crdt.journal.forwarded_operations", "operations", "Total operations effectively forwarded towards explicit backend configurations naturally");
        this.aggressiveTrimsCounter = this.meter.CreateCounter<long>("crdt.journal.aggressive_trims", "trims", "Total reactive aggressive trims executed bypassing standard checkpoint bounds natively");
        this.trimFailuresCounter = this.meter.CreateCounter<long>("crdt.journal.aggressive_trim_failures", "failures", "Total failures encountered during reactive aggressive journal trims natively");
        this.backpressureBlocksCounter = this.meter.CreateCounter<long>("crdt.journal.backpressure_blocks", "blocks", "Total times the hard threshold applied natural backpressure yielding the active threads natively");

        _ = Task.Run(async () =>
        {
            try
            {
                var versionVectorManager = this.serviceProvider.GetRequiredService<IShardVersionVectorManager>();
                long totalCount = 0;
                
                var shardIds = versionVectorManager.GetShardIds();

                foreach (var shardId in shardIds)
                {
                    this.observedJournalShardIds.TryAdd(shardId, 0);
                    totalCount += await this.storage.GetJournalCountAsync(shardId, CancellationToken.None).ConfigureAwait(false);
                }
                
                Interlocked.Add(ref this.estimatedJournalCount, totalCount);
            }
            catch (Exception ex)
            {
                this.logger.LogDebug(ex, "Failed to fetch initial journal count for threshold tracking natively.");
            }
        });
    }

    public void Append(IComparable documentId, IReadOnlyList<CrdtOperation> operations)
    {
        if (documentId is null)
        {
            throw new ArgumentNullException(nameof(documentId));
        }

        if (operations is null)
        {
            throw new ArgumentNullException(nameof(operations));
        }

        string docIdString = documentId.ToString() ?? string.Empty;
        if (string.IsNullOrEmpty(docIdString))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        this.TrackObservedShardIds(operations);
        this.storage.Append(documentId, operations);
        this.appendedOperationsCounter.Add(operations.Count, new KeyValuePair<string, object?>("document_id", docIdString));
        
        this.EvaluateTriggersSync(operations.Count);
    }

    public async Task AppendAsync(IComparable documentId, IReadOnlyList<CrdtOperation> operations, CancellationToken cancellationToken = default)
    {
        if (documentId is null)
        {
            throw new ArgumentNullException(nameof(documentId));
        }

        if (operations is null)
        {
            throw new ArgumentNullException(nameof(operations));
        }

        string docIdString = documentId.ToString() ?? string.Empty;
        if (string.IsNullOrEmpty(docIdString))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        this.TrackObservedShardIds(operations);
        await this.storage.AppendAsync(documentId, operations, cancellationToken).ConfigureAwait(false);
        this.appendedOperationsCounter.Add(operations.Count, new KeyValuePair<string, object?>("document_id", docIdString));
        
        var shouldHardTrim = this.EvaluateTriggers(operations.Count);
        if (shouldHardTrim)
        {
            this.backpressureBlocksCounter.Add(1);
            await this.EnqueueAndWaitHardTrimCommandAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Evaluates whether the hard journal threshold has been reached and enqueues a high-priority hard trim command to apply backpressure.
    /// </summary>
    internal async Task WaitIfHardThresholdExceededAsync(int appendedCount, CancellationToken cancellationToken = default)
    {
        var hardThreshold = this.options.Value.JournalHardTrimThreshold;
        if (hardThreshold <= 0)
        {
            return;
        }

        if (Volatile.Read(ref this.estimatedJournalCount) >= hardThreshold)
        {
            this.backpressureBlocksCounter.Add(1);
            await this.EnqueueAndWaitHardTrimCommandAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public IAsyncEnumerable<JournaledOperation> GetOperationsByRangeAsync(string shardId, string originReplicaId, long minShardClock, long maxShardClock, CancellationToken cancellationToken = default) 
        => this.storage.GetOperationsByRangeAsync(shardId, originReplicaId, minShardClock, maxShardClock, cancellationToken);

    public IAsyncEnumerable<JournaledOperation> GetOperationsByDotsAsync(string shardId, string originReplicaId, IEnumerable<long> shardClocks, CancellationToken cancellationToken = default) 
        => this.storage.GetOperationsByDotsAsync(shardId, originReplicaId, shardClocks, cancellationToken);

    /// <inheritdoc />
    async Task IDocumentCommandTarget.ExecuteCommandInternalAsync(PooledDocumentCommand cmd)
    {
        ArgumentNullException.ThrowIfNull(cmd);

        if (cmd.Type == DocumentCommandType.TrimJournal)
        {
            if (cmd.EffectivePriority == CrdtCommandPriority.High)
            {
                await this.ExecuteHardTrimCommandInternalAsync(cmd.CancellationToken).ConfigureAwait(false);
            }
            else
            {
                await this.ExecuteSoftTrimCommandInternalAsync().ConfigureAwait(false);
            }
        }
    }

    public void Dispose()
    {
        this.meter.Dispose();
        this.CancelSoftTrim();
    }

    private void EvaluateTriggersSync(int count)
    {
        var shouldHardTrim = this.EvaluateTriggers(count);
        if (shouldHardTrim)
        {
            this.backpressureBlocksCounter.Add(1);
            this.EnqueueAndWaitHardTrimCommandAsync(CancellationToken.None).GetAwaiter().GetResult();
        }
    }

    private bool EvaluateTriggers(int count)
    {
        var softThreshold = this.options.Value.JournalSoftTrimThreshold;
        var hardThreshold = this.options.Value.JournalHardTrimThreshold;
        
        if (softThreshold <= 0 && hardThreshold <= 0)
        {
            return false;
        }

        var newCount = Interlocked.Add(ref this.estimatedJournalCount, count);
        
        bool isHard = hardThreshold > 0 && newCount >= hardThreshold;
        bool isSoft = softThreshold > 0 && newCount >= softThreshold;

        if (isHard)
        {
            this.CancelSoftTrim();
            return true;
        }

        if (isSoft)
        {
            // If a hard trim is actively running or queued to run, do not queue a new soft trim
            if (Volatile.Read(ref this.activeHardTrims) > 0)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref this.isTrimming, 1, 0) == 0)
            {
                // Double check active hard trims after taking soft trim assignment lock
                if (Volatile.Read(ref this.activeHardTrims) > 0)
                {
                    Interlocked.Exchange(ref this.isTrimming, 0);
                    return false;
                }
                
                this.StartBackgroundSoftTrim();
            }
        }

        return false;
    }

    private void CancelSoftTrim()
    {
        var currentCts = Interlocked.Exchange(ref this.softTrimCts, null);
        if (currentCts != null)
        {
            try 
            {
                currentCts.Cancel();
                currentCts.Dispose();
            } 
            catch 
            { 
                // Ignore disposal issues during active cancellation bounds natively
            }
        }
    }

    private async Task EnqueueAndWaitHardTrimCommandAsync(CancellationToken cancellationToken)
    {
        this.CancelSoftTrim();

        var stripePool = this.serviceProvider.GetService<IDocumentCommandStripePool>();
        if (stripePool == null || stripePool.IsCurrentThreadProcessingTarget(this))
        {
            await this.ExecuteHardTrimCommandInternalAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        var cmd = stripePool.RentCommand();
        cmd.Target = this;
        cmd.Type = DocumentCommandType.TrimJournal;
        cmd.PriorityOverride = CrdtCommandPriority.High;
        cmd.CancellationToken = cancellationToken;

        try
        {
            await stripePool.EnqueueAndWaitAsync(cmd, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            stripePool.ReturnCommand(cmd);
        }
    }

    private async Task ExecuteHardTrimCommandInternalAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref this.activeHardTrims);
        try
        {
            this.CancelSoftTrim();

            var hardThreshold = this.options.Value.JournalHardTrimThreshold;

            while (!cancellationToken.IsCancellationRequested)
            {
                // Wait on the node-wide lock to ensure only one hard trim happens at a time across all active threads on this node
                await this.trimCoordinator.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    // Double-check if the count is still above threshold since another queued thread might have just trimmed it
                    if (hardThreshold > 0 && Volatile.Read(ref this.estimatedJournalCount) < hardThreshold)
                    {
                        return;
                    }

                    await this.ExecuteAggressiveTrimAsync(cancellationToken).ConfigureAwait(false);

                    if (hardThreshold <= 0 || Volatile.Read(ref this.estimatedJournalCount) < hardThreshold)
                    {
                        return;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Caller cancelled, propagate safely natively
                    throw;
                }
                catch (Exception ex)
                {
                    this.logger.LogError(ex, "Failed to execute high-priority hard journal trim command.");
                    this.TrackTrimFailure();
                    Interlocked.Exchange(ref this.estimatedJournalCount, 0);
                    return;
                }
                finally
                {
                    this.trimCoordinator.Release();
                }
            }
        }
        finally
        {
            Interlocked.Decrement(ref this.activeHardTrims);
            this.ReevaluateThresholdAfterTrimCompletion();
        }
    }

    private void TrackObservedShardIds(IReadOnlyList<CrdtOperation> operations)
    {
        for (int i = 0; i < operations.Count; i++)
        {
            var op = operations[i];
            var shardId = op.ShardId;
            if (!string.IsNullOrWhiteSpace(shardId))
            {
                this.observedJournalShardIds.TryAdd(shardId, 0);

                if (!string.IsNullOrWhiteSpace(op.ReplicaId))
                {
                    var clock = op.ShardClock > 0 ? op.ShardClock : op.Clock;
                    if (clock > 0)
                    {
                        var replicaClocks = this.observedMaxShardClocks.GetOrAdd(
                            shardId,
                            static _ => new ConcurrentDictionary<string, long>(StringComparer.Ordinal));
                        replicaClocks.AddOrUpdate(
                            op.ReplicaId,
                            static (_, newClock) => newClock,
                            static (_, existing, newClock) => Math.Max(existing, newClock),
                            clock);
                    }
                }
            }
        }
    }

    private void StartBackgroundSoftTrim()
    {
        var cts = new CancellationTokenSource();
        this.softTrimCts = cts;

        var stripePool = this.serviceProvider.GetService<IDocumentCommandStripePool>();
        if (stripePool != null)
        {
            var cmd = stripePool.RentCommand();
            cmd.Target = this;
            cmd.Type = DocumentCommandType.TrimJournal;
            cmd.PriorityOverride = CrdtCommandPriority.Normal;
            cmd.IsFireAndForget = true;
            cmd.CancellationToken = CancellationToken.None;

            if (stripePool.TryEnqueueFireAndForget(cmd))
            {
                return;
            }

            _ = Task.Run(async () =>
            {
                try
                {
                    await stripePool.EnqueueFireAndForgetAsync(cmd, CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    stripePool.ReturnCommand(cmd);
                    await this.ExecuteSoftTrimCommandInternalAsync().ConfigureAwait(false);
                }
            }, CancellationToken.None);
            return;
        }

        _ = Task.Run(() => this.ExecuteSoftTrimCommandInternalAsync(), CancellationToken.None);
    }

    private async Task ExecuteSoftTrimCommandInternalAsync()
    {
        var cts = Volatile.Read(ref this.softTrimCts);
        try
        {
            if (cts == null || cts.IsCancellationRequested || Volatile.Read(ref this.activeHardTrims) > 0)
            {
                return;
            }

            // Wait for node-wide lock, but respect cancellation if a hard trim preempts us and needs to jump the queue
            await this.trimCoordinator.WaitAsync(cts.Token).ConfigureAwait(false);
            try
            {
                if (cts.Token.IsCancellationRequested || Volatile.Read(ref this.activeHardTrims) > 0)
                {
                    return;
                }

                var softThreshold = this.options.Value.JournalSoftTrimThreshold;
                if (softThreshold > 0 && Volatile.Read(ref this.estimatedJournalCount) < softThreshold)
                {
                    return;
                }

                await this.ExecuteAggressiveTrimAsync(cts.Token).ConfigureAwait(false);
            }
            finally
            {
                this.trimCoordinator.Release();
            }
        }
        catch (OperationCanceledException)
        {
            // Soft trim was cancelled and preempted by an inline hard trim. Expected behavior.
        }
        catch (ObjectDisposedException)
        {
            // Ignored natively during shutdown
        }
        catch (Exception ex)
        {
            this.logger.LogError(ex, "Failed to execute normal-priority soft journal trim command.");
            this.TrackTrimFailure();
            Interlocked.Exchange(ref this.estimatedJournalCount, 0);
        }
        finally
        {
            Interlocked.Exchange(ref this.isTrimming, 0);
            
            if (cts != null)
            {
                var oldCts = Interlocked.CompareExchange(ref this.softTrimCts, null, cts);
                if (oldCts == cts)
                {
                    cts.Dispose();
                }
            }

            this.ReevaluateThresholdAfterTrimCompletion();
        }
    }

    private void ReevaluateThresholdAfterTrimCompletion()
    {
        var softThreshold = this.options.Value.JournalSoftTrimThreshold;
        var hardThreshold = this.options.Value.JournalHardTrimThreshold;
        var currentCount = Volatile.Read(ref this.estimatedJournalCount);

        // Hard threshold trims are always executed inline by the appending stripe worker to apply backpressure.
        // Only schedule a background soft trim when the journal is above the soft threshold and below the hard threshold.
        if (softThreshold > 0 &&
            currentCount >= softThreshold &&
            (hardThreshold <= 0 || currentCount < hardThreshold) &&
            Volatile.Read(ref this.activeHardTrims) == 0)
        {
            if (Interlocked.CompareExchange(ref this.isTrimming, 1, 0) == 0)
            {
                if (Volatile.Read(ref this.activeHardTrims) > 0)
                {
                    Interlocked.Exchange(ref this.isTrimming, 0);
                }
                else
                {
                    this.StartBackgroundSoftTrim();
                }
            }
        }
    }

    private async Task ExecuteAggressiveTrimAsync(CancellationToken cancellationToken)
    {
        var replicaContext = this.serviceProvider.GetRequiredService<ReplicaContext>();
        var versionVectorManager = this.serviceProvider.GetRequiredService<IShardVersionVectorManager>();
        var orchestrator = this.serviceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
        var clusterTracker = this.serviceProvider.GetService<IClusterStateTracker>();
        var syncService = this.serviceProvider.GetService<IVersionVectorSyncService>();

        var safelyPersistedMap = versionVectorManager.GetFullSnapshot();
        MergeActiveDocumentVersionVectors(orchestrator, safelyPersistedMap, this.observedJournalShardIds.Keys, this.observedMaxShardClocks);

        var isMemoryStorage = this.storage is MemoryCrdtStorage
            || (this.storage is BufferedDistributedCrdtStorageDecorator decorator && decorator.InnerStorage is MemoryCrdtStorage);

        // When backed purely by ephemeral MemoryCrdtStorage, live documents are already resident in RAM inside
        // CrdtDocumentOrchestrator. Serializing all active documents into byte[] arrays inside MemoryCrdtStorage
        // during an inline journal trim only stalls stripe workers and duplicates the heap in memory.
        if (!isMemoryStorage)
        {
            await CrdtCheckpointService.CheckpointActiveDocumentsInBatchesAsync(
                this.storage,
                orchestrator,
                cancellationToken,
                safelyPersistedMap).ConfigureAwait(false);
        }

        if (this.storage is BufferedDistributedCrdtStorageDecorator bufferedDecorator)
        {
            var maxBatchSize = this.options.Value.WalMaxBatchSize > 0 ? this.options.Value.WalMaxBatchSize : 10000;
            while (bufferedDecorator.WriteAheadBuffer.PendingCount > 0 && !cancellationToken.IsCancellationRequested)
            {
                var flushed = await bufferedDecorator.FlushNextBatchAsync(maxBatchSize, TimeSpan.Zero, cancellationToken).ConfigureAwait(false);
                if (flushed == 0)
                {
                    break;
                }
            }
        }

        if (!isMemoryStorage)
        {
            await this.storage.SaveShardVersionVectorMapAsync(replicaContext.ReplicaId, safelyPersistedMap, cancellationToken).ConfigureAwait(false);
        }

        var clusterStates = clusterTracker?.GetClusterStates();
        var countBeforeUpdate = Volatile.Read(ref this.estimatedJournalCount);
        var softThreshold = this.options.Value.JournalSoftTrimThreshold;
        var hardThreshold = this.options.Value.JournalHardTrimThreshold;
        var isThresholdExceeded = (softThreshold > 0 && countBeforeUpdate >= softThreshold) ||
                                  (hardThreshold > 0 && countBeforeUpdate >= hardThreshold);

        var trimmedShards = new HashSet<string>(StringComparer.Ordinal);
        long remainingCount = 0;
        foreach (var shardKvp in safelyPersistedMap)
        {
            trimmedShards.Add(shardKvp.Key);
            IReadOnlyDictionary<string, long> trimVector = shardKvp.Value.Versions.AsReadOnly();

            // Prefer trimming up to the Cluster Global Minimum Version Vector (GMVV) when peers are known
            // so lagging peers can still catch up via journaled patches instead of triggering full snapshot storms.
            if (clusterStates != null && clusterStates.Count > 0 && syncService != null)
            {
                var shardVectors = new List<DottedVersionVector>(clusterStates.Count + 1) { shardKvp.Value };
                for (int i = 0; i < clusterStates.Count; i++)
                {
                    if (clusterStates[i].TryGetValue(shardKvp.Key, out var peerDvv))
                    {
                        shardVectors.Add(peerDvv);
                    }
                }

                if (shardVectors.Count > 1)
                {
                    trimVector = syncService.CalculateGlobalMinimumVersionVector(shardVectors);
                }
            }

            await this.storage.TrimAsync(shardKvp.Key, trimVector, cancellationToken).ConfigureAwait(false);
            var shardJournalCount = await this.storage.GetJournalCountAsync(shardKvp.Key, cancellationToken).ConfigureAwait(false);

            remainingCount += shardJournalCount;
        }

        // Refresh the latest shard DVV snapshot to catch any shards that were registered or advanced while checkpointing/trimming
        var latestMap = versionVectorManager.GetFullSnapshot();
        MergeActiveDocumentVersionVectors(orchestrator, latestMap, this.observedJournalShardIds.Keys, this.observedMaxShardClocks);

        foreach (var latestKvp in latestMap)
        {
            if (trimmedShards.Add(latestKvp.Key))
            {
                remainingCount += await this.storage.GetJournalCountAsync(latestKvp.Key, cancellationToken).ConfigureAwait(false);
            }
        }

        // If the total journal size across all shards still exceeds the configured soft or hard threshold after GMVV trimming
        // (for example, under hot operation bursts where peer DVV gossip lags behind local checkpointing),
        // force a trim up to the local checkpointed version vectors so the journal does not stay permanently above threshold.
        if (isThresholdExceeded &&
            ((softThreshold > 0 && remainingCount >= softThreshold) ||
             (hardThreshold > 0 && remainingCount >= hardThreshold)))
        {
            remainingCount = 0;
            foreach (var shardKvp in latestMap)
            {
                if (shardKvp.Value.Versions.Count > 0)
                {
                    await this.storage.TrimAsync(shardKvp.Key, shardKvp.Value.Versions.AsReadOnly(), cancellationToken).ConfigureAwait(false);
                }

                remainingCount += await this.storage.GetJournalCountAsync(shardKvp.Key, cancellationToken).ConfigureAwait(false);
            }
        }

        // Atomically account for any operations appended concurrently while ExecuteAggressiveTrimAsync was running
        var currentTotal = Volatile.Read(ref this.estimatedJournalCount);
        var concurrentAdditions = Math.Max(0L, currentTotal - countBeforeUpdate);
        var newEstimatedCount = remainingCount + concurrentAdditions;

        if (isThresholdExceeded && newEstimatedCount >= countBeforeUpdate && concurrentAdditions == 0)
        {
            // Guard against re-triggering ReevaluateThresholdAfterTrimCompletion in an infinite loop
            // if a custom storage engine left residual entries that could not be trimmed further in this pass.
            newEstimatedCount = 0;
        }

        Interlocked.Exchange(ref this.estimatedJournalCount, newEstimatedCount);
        
        this.aggressiveTrimsCounter.Add(1, new KeyValuePair<string, object?>("replica_id", replicaContext.ReplicaId));

        var thresholdUsed = (softThreshold > 0 && countBeforeUpdate >= softThreshold && (hardThreshold <= 0 || countBeforeUpdate < hardThreshold))
            ? softThreshold 
            : hardThreshold;

        this.logger.LogWarning("[{ReplicaId}] Journal crossed threshold ({Threshold}). Executed immediate trim offloading sync to snapshots.", replicaContext.ReplicaId, thresholdUsed);
    }

    private static void MergeActiveDocumentVersionVectors(
        ICrdtDocumentOrchestrator orchestrator,
        ShardVersionVectorMap map,
        IEnumerable<string> observedShards,
        ConcurrentDictionary<string, ConcurrentDictionary<string, long>> observedClocks)
    {
        if (orchestrator.Registry != null)
        {
            CrdtCheckpointService.MergeRegistryVersionVector(orchestrator.Registry, map);
        }

        Dictionary<string, long>? maxVersionsAcrossAllDocs = null;

        void RecordMaxVersion(string replicaId, long clock)
        {
            if (clock <= 0 || string.IsNullOrWhiteSpace(replicaId))
            {
                return;
            }

            maxVersionsAcrossAllDocs ??= new Dictionary<string, long>(StringComparer.Ordinal);
            if (!maxVersionsAcrossAllDocs.TryGetValue(replicaId, out var maxVer) || clock > maxVer)
            {
                maxVersionsAcrossAllDocs[replicaId] = clock;
            }
        }

        foreach (var shardKvp in observedClocks)
        {
            if (string.IsNullOrWhiteSpace(shardKvp.Key))
            {
                continue;
            }

            if (!map.TryGetValue(shardKvp.Key, out var shardDvv))
            {
                shardDvv = new DottedVersionVector();
                map[shardKvp.Key] = shardDvv;
            }

            foreach (var verKvp in shardKvp.Value)
            {
                if (verKvp.Value > 0 &&
                    (!shardDvv.Versions.TryGetValue(verKvp.Key, out var current) || verKvp.Value > current))
                {
                    shardDvv.Versions[verKvp.Key] = verKvp.Value;
                }

                RecordMaxVersion(verKvp.Key, verKvp.Value);
            }
        }

        foreach (var shardDvv in map.Values)
        {
            foreach (var verKvp in shardDvv.Versions)
            {
                RecordMaxVersion(verKvp.Key, verKvp.Value);
            }
        }

        foreach (var observedShardId in observedShards)
        {
            if (string.IsNullOrWhiteSpace(observedShardId))
            {
                continue;
            }

            if (!map.TryGetValue(observedShardId, out var shardDvv))
            {
                shardDvv = new DottedVersionVector();
                map[observedShardId] = shardDvv;
            }

            if (shardDvv.Versions.Count == 0 && maxVersionsAcrossAllDocs != null)
            {
                foreach (var maxKvp in maxVersionsAcrossAllDocs)
                {
                    shardDvv.Versions[maxKvp.Key] = maxKvp.Value;
                }
            }
        }
    }

    private void TrackTrimFailure()
    {
        string? replicaId = null;
        try
        {
            replicaId = this.serviceProvider.GetService<ReplicaContext>()?.ReplicaId;
        }
        catch
        {
            // Ignore resolution errors during fallback exception logging natively
        }
        this.trimFailuresCounter.Add(1, new KeyValuePair<string, object?>("replica_id", replicaId ?? "unknown"));
    }
}