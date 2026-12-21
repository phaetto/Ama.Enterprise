namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Microsoft.Extensions.Logging;

/// <summary>
/// Default scoped implementation of <see cref="IDocumentDemotionCoordinator"/> managing own-stripe document demotion draining,
/// causal handoff recording, ring-flap reclamation, and external wait barriers.
/// </summary>
public sealed class DocumentDemotionCoordinator : IDocumentDemotionCoordinator
{
    private readonly IShardDistributionManager distributionManager;
    private readonly IShardVersionVectorManager versionVectorManager;
    private readonly ILogger<DocumentDemotionCoordinator> logger;
    private readonly IDocumentCommandStripePool? stripePool;
    private readonly IDemotedShardHandoffRegistry? handoffRegistry;
    private readonly IShardCatalogIndex? shardCatalogIndex;

    private readonly ConcurrentDictionary<string, PendingDocumentDemotionState> inFlightDemotions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> inFlightDemotionCountsByShard = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new instance of the <see cref="DocumentDemotionCoordinator"/> class.
    /// </summary>
    public DocumentDemotionCoordinator(
        IShardDistributionManager distributionManager,
        IShardVersionVectorManager versionVectorManager,
        ILogger<DocumentDemotionCoordinator> logger,
        IDocumentCommandStripePool? stripePool = null,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        IShardCatalogIndex? shardCatalogIndex = null)
    {
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.versionVectorManager = versionVectorManager ?? throw new ArgumentNullException(nameof(versionVectorManager));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.stripePool = stripePool;
        this.handoffRegistry = handoffRegistry;
        this.shardCatalogIndex = shardCatalogIndex;
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public int ScheduleDemotionsOnDocumentStripes(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        IReadOnlyList<DemotedDocumentEntryDto> demotedDocuments,
        IDictionary<string, ISet<string>>? demotedCatalogKeysByShard,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(demotedDocuments);
        ArgumentNullException.ThrowIfNull(activeDocuments);

        if (demotedDocuments.Count == 0)
        {
            return 0;
        }

        var activeShards = new HashSet<string>(StringComparer.Ordinal)
        {
            registry.ShardId
        };

        foreach (var remainingDoc in activeDocuments.Values)
        {
            activeShards.Add(remainingDoc.ShardId);
        }

        // Pre-record initial handoff metadata before any shard pruning so anti-entropy advisories never observe a causal gap
        // while each demoted document drains its own worker stripe asynchronously.
        if (handoffRegistry != null)
        {
            PreRecordInitialHandoffMetadata(demotedDocuments, demotedCatalogKeysByShard, activeShards);
        }

        var scheduledDemotions = 0;
        for (int i = 0; i < demotedDocuments.Count; i++)
        {
            var demotedEntry = demotedDocuments[i];
            var doc = demotedEntry.Document;
            if (doc is null || string.IsNullOrWhiteSpace(demotedEntry.CompositeKey))
            {
                continue;
            }

            var canonicalKey = string.IsNullOrWhiteSpace(doc.TypeAlias)
                ? doc.DocumentId
                : CrdtRegistryEntry.GetRegistryKey(doc.TypeAlias, doc.DocumentId);

            var pendingState = new PendingDocumentDemotionState(demotedEntry.CompositeKey, canonicalKey, doc);
            IncrementInFlightDemotionCount(pendingState.ShardId);
            inFlightDemotions[demotedEntry.CompositeKey] = pendingState;

            if (doc is IDemotableCrdtDocument demotableDoc)
            {
                var scheduled = demotableDoc.TryScheduleDemotionOnOwnStripe(
                    (_, ct) => FinalizeScheduledDocumentDemotionAsync(
                        registry,
                        pendingState,
                        activeDocuments,
                        ct));

                if (scheduled)
                {
                    scheduledDemotions++;
                    continue;
                }

                // Fallback only if the stripe pool or document was already disposed during node shutdown
                inFlightDemotions.TryRemove(new KeyValuePair<string, PendingDocumentDemotionState>(demotedEntry.CompositeKey, pendingState));
                ReleaseInFlightShardCount(pendingState);
                pendingState.CompletionTcs.TrySetResult();
                DisposeDocumentQuietly(doc);
            }
            else
            {
                scheduledDemotions++;
                RunDetachedFallbackDemotion(registry, pendingState, activeDocuments);
            }
        }

        return scheduledDemotions;
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public bool TryReclaimInFlightDemotedDocument(string compositeKey, out IDistributedCrdtDocument? document)
    {
        document = null;
        if (string.IsNullOrWhiteSpace(compositeKey))
        {
            return false;
        }

        if (!inFlightDemotions.TryGetValue(compositeKey, out var pendingState))
        {
            return false;
        }

        if (Interlocked.CompareExchange(
                ref pendingState.State,
                PendingDocumentDemotionState.StateReclaimed,
                PendingDocumentDemotionState.StateInFlight) != PendingDocumentDemotionState.StateInFlight)
        {
            return false;
        }

        inFlightDemotions.TryRemove(new KeyValuePair<string, PendingDocumentDemotionState>(compositeKey, pendingState));
        ReleaseInFlightShardCount(pendingState);
        pendingState.CompletionTcs.TrySetResult();
        document = pendingState.Document;
        return true;
    }

    /// <inheritdoc />
    public bool TryGetInFlightDemotingDocument(string compositeKey, out IDistributedCrdtDocument? document)
    {
        document = null;
        if (string.IsNullOrWhiteSpace(compositeKey))
        {
            return false;
        }

        if (inFlightDemotions.TryGetValue(compositeKey, out var pendingState) &&
            Volatile.Read(ref pendingState.State) == PendingDocumentDemotionState.StateInFlight)
        {
            document = pendingState.Document;
            return true;
        }

        return false;
    }

    /// <inheritdoc />
    public bool HasInFlightDemotionsForShard(string shardId)
    {
        if (string.IsNullOrWhiteSpace(shardId))
        {
            return false;
        }

        return inFlightDemotionCountsByShard.TryGetValue(shardId, out var count) && count > 0;
    }

    /// <inheritdoc />
    public void AddInFlightDemotingShards(ISet<string> targetShards)
    {
        ArgumentNullException.ThrowIfNull(targetShards);

        foreach (var inFlightShardKvp in inFlightDemotionCountsByShard)
        {
            if (inFlightShardKvp.Value > 0)
            {
                targetShards.Add(inFlightShardKvp.Key);
            }
        }
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async Task WaitForPendingDemotionsAsync(CancellationToken cancellationToken = default)
    {
        if (inFlightDemotions.IsEmpty)
        {
            return;
        }

        if (stripePool is { IsCurrentThreadStripeProcessor: true })
        {
            throw new InvalidOperationException(
                "Cross-stripe synchronous demotion wait forbidden: WaitForPendingDemotionsAsync cannot be awaited from inside an active command stripe worker.");
        }

        while (!inFlightDemotions.IsEmpty)
        {
            List<Task>? pendingTasks = null;
            foreach (var kvp in inFlightDemotions)
            {
                pendingTasks ??= new List<Task>();
                pendingTasks.Add(kvp.Value.CompletionTcs.Task);
            }

            if (pendingTasks is null || pendingTasks.Count == 0)
            {
                break;
            }

            await Task.WhenAll(pendingTasks).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    [ForbidFromStripeContext]
    public async Task WaitForDocumentDemotionIfPendingAsync(
        string documentId,
        string? typeAlias = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId) || inFlightDemotions.IsEmpty)
        {
            return;
        }

        if (stripePool is { IsCurrentThreadStripeProcessor: true })
        {
            return;
        }

        if (!string.IsNullOrWhiteSpace(typeAlias))
        {
            var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
            if (inFlightDemotions.TryGetValue(compositeKey, out var exactPending))
            {
                await exactPending.CompletionTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
        }

        if (inFlightDemotions.TryGetValue(documentId, out var directPending))
        {
            await directPending.CompletionTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        foreach (var kvp in inFlightDemotions)
        {
            if (string.Equals(kvp.Value.Document.DocumentId, documentId, StringComparison.Ordinal) &&
                (string.IsNullOrWhiteSpace(typeAlias) || string.Equals(kvp.Value.Document.TypeAlias, typeAlias, StringComparison.Ordinal)))
            {
                await kvp.Value.CompletionTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private void PreRecordInitialHandoffMetadata(
        IReadOnlyList<DemotedDocumentEntryDto> demotedDocuments,
        IDictionary<string, ISet<string>>? demotedCatalogKeysByShard,
        ISet<string> activeShards)
    {
        Dictionary<string, HashSet<string>>? initialKeysByShard = null;
        Dictionary<string, IDistributedCrdtDocument>? representativeDocByShard = null;

        for (int i = 0; i < demotedDocuments.Count; i++)
        {
            var demotedDoc = demotedDocuments[i].Document;
            if (demotedDoc is null)
            {
                continue;
            }

            var demotedShardId = demotedDoc.ShardId;
            if (activeShards.Contains(demotedShardId))
            {
                continue;
            }

            initialKeysByShard ??= new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
            if (!initialKeysByShard.TryGetValue(demotedShardId, out var keySet))
            {
                keySet = new HashSet<string>(StringComparer.Ordinal);
                if (demotedCatalogKeysByShard != null &&
                    demotedCatalogKeysByShard.TryGetValue(demotedShardId, out var catalogKeySet))
                {
                    keySet.UnionWith(catalogKeySet);
                }

                initialKeysByShard[demotedShardId] = keySet;
                representativeDocByShard ??= new Dictionary<string, IDistributedCrdtDocument>(StringComparer.Ordinal);
                representativeDocByShard[demotedShardId] = demotedDoc;
            }

            var canonicalKey = string.IsNullOrWhiteSpace(demotedDoc.TypeAlias)
                ? demotedDoc.DocumentId
                : CrdtRegistryEntry.GetRegistryKey(demotedDoc.TypeAlias, demotedDoc.DocumentId);
            keySet.Add(canonicalKey);
        }

        if (initialKeysByShard is not { Count: > 0 })
        {
            return;
        }

        foreach (var shardKvp in initialKeysByShard)
        {
            var demotedShardId = shardKvp.Key;
            var docKeys = new List<string>(shardKvp.Value.Count);
            foreach (var key in shardKvp.Value)
            {
                docKeys.Add(key);
            }

            var shardSnapshot = versionVectorManager.GetShardSnapshot(demotedShardId);
            if (!shardSnapshot.TryGetValue(demotedShardId, out var initialDvv))
            {
                if (representativeDocByShard != null &&
                    representativeDocByShard.TryGetValue(demotedShardId, out var repDoc) &&
                    repDoc.GetLocalState().TryGetValue(demotedShardId, out var repDvv))
                {
                    initialDvv = repDvv;
                }
                else
                {
                    initialDvv = new DottedVersionVector();
                }
            }

            handoffRegistry!.RecordDemotedShard(demotedShardId, initialDvv, docKeys);
        }
    }

    [AllowDetachedStripeDispatch]
    private void RunDetachedFallbackDemotion(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        PendingDocumentDemotionState pendingState,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments)
    {
        _ = DetachedTaskRunner.Run(async () =>
        {
            try
            {
                await pendingState.Document.FlushAsync(CancellationToken.None).ConfigureAwait(false);
                await pendingState.Document.CheckpointAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Failed to flush and checkpoint document {DocumentId} ({TypeAlias}) prior to fallback shard demotion.",
                    pendingState.Document.DocumentId,
                    pendingState.Document.TypeAlias);
            }
            finally
            {
                await FinalizeScheduledDocumentDemotionAsync(
                    registry,
                    pendingState,
                    activeDocuments,
                    CancellationToken.None).ConfigureAwait(false);
            }
        }, CancellationToken.None);
    }

    [StripeExecutionContext]
    private async ValueTask FinalizeScheduledDocumentDemotionAsync(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        PendingDocumentDemotionState pendingState,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        CancellationToken cancellationToken)
    {
        var doc = pendingState.Document;
        try
        {
            if (Interlocked.CompareExchange(
                    ref pendingState.State,
                    PendingDocumentDemotionState.StateCheckpointedAndFinalizing,
                    PendingDocumentDemotionState.StateInFlight) != PendingDocumentDemotionState.StateInFlight)
            {
                return;
            }

            var registryMap = registry.ReadData().Documents;
            var isTombstoned =
                (registryMap.TryGetValue(pendingState.CanonicalKey, out var regEntry) && regEntry is { IsDeleted: true }) ||
                (registryMap.TryGetValue(doc.DocumentId, out regEntry) &&
                 regEntry is { IsDeleted: true } &&
                 (string.IsNullOrWhiteSpace(doc.TypeAlias) || string.Equals(regEntry.TypeAlias, doc.TypeAlias, StringComparison.Ordinal)));

            var returnedToLocal = false;
            if (!isTombstoned)
            {
                try
                {
                    returnedToLocal = await distributionManager.IsShardLocalAsync(doc.ShardId, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    returnedToLocal = false;
                }
            }

            if (returnedToLocal && activeDocuments.TryAdd(pendingState.CompositeKey, doc))
            {
                ReleaseInFlightShardCount(pendingState);
                shardCatalogIndex?.IndexDocument(doc.ShardId, pendingState.CompositeKey);
                versionVectorManager.EnsureShardRegistered(doc.ShardId);
                if (handoffRegistry != null && handoffRegistry.TryRemoveHandoffShard(doc.ShardId, out var restoredHandoff))
                {
                    versionVectorManager.MergeShardState(
                        doc.ShardId,
                        new ShardVersionVectorMap { [doc.ShardId] = restoredHandoff.FinalDvv });
                }

                logger.LogDebug(
                    "Restored active CRDT document {DocumentId} ({TypeAlias}) after ring flap returned shard {ShardId} to local ownership.",
                    doc.DocumentId,
                    doc.TypeAlias,
                    doc.ShardId);
                return;
            }

            var demotedShardId = pendingState.ShardId;
            var remainingInFlightForShard = ReleaseInFlightShardCount(pendingState);

            if (isTombstoned)
            {
                shardCatalogIndex?.RemoveDocument(pendingState.CompositeKey);
                shardCatalogIndex?.RemoveDocument(pendingState.CanonicalKey);
                handoffRegistry?.RemoveDocumentKey(demotedShardId, pendingState.CompositeKey);
                handoffRegistry?.RemoveDocumentKey(demotedShardId, pendingState.CanonicalKey);
            }

            if (remainingInFlightForShard == 0)
            {
                var shardStillActive = IsShardReferencedByActiveDocuments(registry, activeDocuments, demotedShardId);
                if (!shardStillActive)
                {
                    if (handoffRegistry != null && !isTombstoned)
                    {
                        var shardSnapshot = versionVectorManager.GetShardSnapshot(demotedShardId);
                        if (!shardSnapshot.TryGetValue(demotedShardId, out var finalDvv))
                        {
                            var docLocalState = doc.GetLocalState();
                            if (!docLocalState.TryGetValue(demotedShardId, out finalDvv))
                            {
                                finalDvv = new DottedVersionVector();
                            }
                        }

                        handoffRegistry.RecordDemotedShard(demotedShardId, finalDvv, [pendingState.CanonicalKey]);
                    }

                    if (!HasInFlightDemotionsForShard(demotedShardId))
                    {
                        versionVectorManager.RemoveShard(demotedShardId);
                    }
                }
            }

            DisposeDocumentQuietly(doc);
        }
        finally
        {
            ReleaseInFlightShardCount(pendingState);
            inFlightDemotions.TryRemove(new KeyValuePair<string, PendingDocumentDemotionState>(pendingState.CompositeKey, pendingState));
            pendingState.CompletionTcs.TrySetResult();
        }
    }

    private static bool IsShardReferencedByActiveDocuments(
        IDistributedCrdtDocument<CrdtRegistryState> registry,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        string shardId)
    {
        if (string.Equals(registry.ShardId, shardId, StringComparison.Ordinal))
        {
            return true;
        }

        foreach (var remainingDoc in activeDocuments.Values)
        {
            if (string.Equals(remainingDoc.ShardId, shardId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private void IncrementInFlightDemotionCount(string shardId)
    {
        inFlightDemotionCountsByShard.AddOrUpdate(
            shardId,
            1,
            static (_, current) => current + 1);
    }

    private int ReleaseInFlightShardCount(PendingDocumentDemotionState pendingState)
    {
        if (!pendingState.TryMarkShardCountReleased())
        {
            return inFlightDemotionCountsByShard.TryGetValue(pendingState.ShardId, out var existing)
                ? Math.Max(0, existing)
                : 0;
        }

        var shardId = pendingState.ShardId;
        while (inFlightDemotionCountsByShard.TryGetValue(shardId, out var current))
        {
            if (current <= 1)
            {
                if (inFlightDemotionCountsByShard.TryRemove(new KeyValuePair<string, int>(shardId, current)))
                {
                    return 0;
                }
            }
            else if (inFlightDemotionCountsByShard.TryUpdate(shardId, current - 1, current))
            {
                return current - 1;
            }
        }

        return 0;
    }

    private static void DisposeDocumentQuietly(IDistributedCrdtDocument doc)
    {
        try
        {
            if (doc is IDisposable disposable)
            {
                disposable.Dispose();
            }
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private sealed class PendingDocumentDemotionState(
        string compositeKey,
        string canonicalKey,
        IDistributedCrdtDocument document)
    {
        public const int StateInFlight = 0;
        public const int StateCheckpointedAndFinalizing = 1;
        public const int StateReclaimed = 2;

        private int shardCountReleased;

        public string CompositeKey { get; } = compositeKey;

        public string CanonicalKey { get; } = canonicalKey;

        public string ShardId { get; } = document.ShardId;

        public IDistributedCrdtDocument Document { get; } = document;

        public TaskCompletionSource CompletionTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int State;

        public bool TryMarkShardCountReleased() => Interlocked.Exchange(ref shardCountReleased, 1) == 0;
    }
}