namespace Ama.Enterprise.CRDT.Distributed.Services.Orchestration;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default scoped implementation of <see cref="IDocumentPromoter"/> unifying active document promotion,
/// in-flight demotion reclamation, handoff version vector restoration, and snapshot pull promotion notifications.
/// </summary>
public sealed class DocumentPromoter : IDocumentPromoter
{
    private readonly IServiceProvider serviceProvider;
    private readonly IActiveDocumentCatalog? catalog;
    private readonly IShardCatalogIndex? shardCatalogIndex;
    private readonly IShardDistributionManager distributionManager;
    private readonly IShardVersionVectorManager versionVectorManager;
    private readonly IDocumentCommandPipeline? commandPipeline;
    private readonly IDistributedCrdtTelemetry telemetry;
    private readonly ICrdtStringPool stringPool;
    private readonly DistributedCrdtOptions options;
    private readonly ILogger logger;
    private readonly IDocumentDemotionCoordinator? demotionCoordinator;
    private readonly IDemotedShardHandoffRegistry? handoffRegistry;

    private ICrdtSnapshotPullCoordinator? snapshotPullCoordinator;
    private int snapshotPullCoordinatorResolved;

    /// <summary>
    /// Initializes a new instance of the <see cref="DocumentPromoter"/> class.
    /// </summary>
    public DocumentPromoter(
        IServiceProvider serviceProvider,
        IActiveDocumentCatalog catalog,
        IShardDistributionManager distributionManager,
        IShardVersionVectorManager versionVectorManager,
        IDocumentCommandPipeline commandPipeline,
        IDistributedCrdtTelemetry telemetry,
        ICrdtStringPool stringPool,
        IOptions<DistributedCrdtOptions> options,
        ILogger<DocumentPromoter> logger,
        IDocumentDemotionCoordinator? demotionCoordinator = null,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        ICrdtSnapshotPullCoordinator? snapshotPullCoordinator = null)
        : this(
            serviceProvider,
            catalog ?? throw new ArgumentNullException(nameof(catalog)),
            catalog.ShardCatalogIndex,
            distributionManager,
            versionVectorManager,
            commandPipeline ?? throw new ArgumentNullException(nameof(commandPipeline)),
            telemetry,
            stringPool,
            options,
            logger,
            demotionCoordinator,
            handoffRegistry,
            snapshotPullCoordinator)
    {
    }

    internal DocumentPromoter(
        IServiceProvider serviceProvider,
        IActiveDocumentCatalog? catalog,
        IShardCatalogIndex? shardCatalogIndex,
        IShardDistributionManager distributionManager,
        IShardVersionVectorManager versionVectorManager,
        IDocumentCommandPipeline? commandPipeline,
        IDistributedCrdtTelemetry telemetry,
        ICrdtStringPool stringPool,
        IOptions<DistributedCrdtOptions> options,
        ILogger logger,
        IDocumentDemotionCoordinator? demotionCoordinator = null,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        ICrdtSnapshotPullCoordinator? snapshotPullCoordinator = null)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        ArgumentNullException.ThrowIfNull(options);

        this.serviceProvider = SystemRegistryServiceProvider.ResolveOrWrap(serviceProvider);
        this.catalog = catalog;
        this.shardCatalogIndex = shardCatalogIndex ?? catalog?.ShardCatalogIndex;
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.versionVectorManager = versionVectorManager ?? throw new ArgumentNullException(nameof(versionVectorManager));
        this.commandPipeline = commandPipeline;
        this.telemetry = telemetry ?? throw new ArgumentNullException(nameof(telemetry));
        this.stringPool = stringPool ?? throw new ArgumentNullException(nameof(stringPool));
        this.options = options.Value;
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.demotionCoordinator = demotionCoordinator ?? this.serviceProvider.GetService<IDocumentDemotionCoordinator>();
        this.handoffRegistry = handoffRegistry ?? this.serviceProvider.GetService<IDemotedShardHandoffRegistry>();

        if (snapshotPullCoordinator is not null)
        {
            this.snapshotPullCoordinator = snapshotPullCoordinator;
            this.snapshotPullCoordinatorResolved = 1;
        }
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public async Task<DocumentPromotionResultDto> PromoteKnownLocalEntryAsync(
        CrdtRegistryEntry entry,
        string compositeKey,
        IDocumentFactory factory,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ICrdtDocumentOrchestrator? orchestrator = null,
        bool notifySnapshotPull = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        if (string.IsNullOrWhiteSpace(compositeKey))
        {
            throw new ArgumentException("Composite key cannot be null or empty.", nameof(compositeKey));
        }

        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(activeDocuments);

        if (TryReclaimDemotedDocument(compositeKey, entry.DocumentId, entry.TypeAlias, activeDocuments, orchestrator, notifySnapshotPull, out var reclaimOutcome))
        {
            return reclaimOutcome;
        }

        var doc = factory.CreateDocument(serviceProvider, entry.DocumentId);
        await doc.InitializeAsync(cancellationToken).ConfigureAwait(false);

        if (activeDocuments.TryAdd(compositeKey, doc))
        {
            CompleteActivatedDocument(
                doc,
                compositeKey,
                entry.DocumentId,
                entry.TypeAlias,
                restoreHandoffAndPull: true,
                notifySnapshotPull,
                orchestrator,
                logSuffix: string.Empty);

            return new DocumentPromotionResultDto(doc, WasNewlyPromoted: true, doc.ShardId);
        }

        DisposeDocumentQuietly(doc);
        activeDocuments.TryGetValue(compositeKey, out var concurrentDoc);
        return new DocumentPromotionResultDto(concurrentDoc, WasNewlyPromoted: false, concurrentDoc?.ShardId);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public async Task<DocumentPromotionResultDto> PromoteLocalDocumentOnStripeAsync(
        string documentId,
        string typeAlias,
        ICrdtDocumentOrchestrator orchestrator,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            throw new ArgumentException("Type alias cannot be null or empty.", nameof(typeAlias));
        }

        ArgumentNullException.ThrowIfNull(orchestrator);
        var activeCatalog = RequireCatalog();

        documentId = stringPool.GetOrAdd(documentId);
        typeAlias = stringPool.GetOrAdd(typeAlias);

        var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (activeCatalog.ActiveDocuments.TryGetValue(compositeKey, out var alreadyActive))
        {
            activeCatalog.ShardCatalogIndex.IndexDocument(alreadyActive.ShardId, compositeKey);
            return new DocumentPromotionResultDto(alreadyActive, WasNewlyPromoted: false, alreadyActive.ShardId);
        }

        var registry = activeCatalog.Registry ?? throw new InvalidOperationException("Orchestrator registry is not initialized. Ensure InitializeAsync is called.");
        var registryMap = registry.ReadData().Documents;
        var hasRegistryEntry = false;
        if ((registryMap.TryGetValue(compositeKey, out var existingEntry) || registryMap.TryGetValue(documentId, out existingEntry)) &&
            existingEntry != null)
        {
            if (existingEntry.IsDeleted)
            {
                return default;
            }

            hasRegistryEntry = true;
        }

        var factory = activeCatalog.ResolveDocumentFactory(typeAlias);
        if (factory == null)
        {
            logger.LogWarning("Cannot find document factory for type alias: {TypeAlias}", typeAlias);
            return default;
        }

        var shardId = activeCatalog.GetOrAddCachedShardId(compositeKey, documentId, factory);
        if (hasRegistryEntry)
        {
            activeCatalog.ShardCatalogIndex.IndexDocument(shardId, compositeKey);
        }

        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
        {
            return new DocumentPromotionResultDto(null, WasNewlyPromoted: false, shardId);
        }

        return await PromoteKnownLocalEntryAsync(
            new CrdtRegistryEntry(documentId, typeAlias, false),
            compositeKey,
            factory,
            activeCatalog.ActiveDocuments,
            orchestrator,
            notifySnapshotPull: true,
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<DocumentPromotionResultDto> EnsureLocalDocumentForFireAndForgetAsync(
        string documentId,
        string typeAlias,
        bool isBrandNewCreation,
        bool scheduleInitOnTargetStripe,
        ICrdtDocumentOrchestrator orchestrator,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            throw new ArgumentException("Type alias cannot be null or empty.", nameof(typeAlias));
        }

        ArgumentNullException.ThrowIfNull(orchestrator);
        var activeCatalog = RequireCatalog();

        documentId = stringPool.GetOrAdd(documentId);
        typeAlias = stringPool.GetOrAdd(typeAlias);

        var compositeKey = CrdtRegistryEntry.GetRegistryKey(typeAlias, documentId);
        if (activeCatalog.ActiveDocuments.TryGetValue(compositeKey, out var existingDoc))
        {
            activeCatalog.ShardCatalogIndex.IndexDocument(existingDoc.ShardId, compositeKey);
            return new DocumentPromotionResultDto(existingDoc, WasNewlyPromoted: false, existingDoc.ShardId);
        }

        var hadExistingRegistryEntry = false;
        var registry = activeCatalog.Registry;
        if (registry != null)
        {
            var registryMap = registry.ReadData().Documents;
            if ((registryMap.TryGetValue(compositeKey, out var existingEntry) || registryMap.TryGetValue(documentId, out existingEntry)) &&
                existingEntry != null)
            {
                if (existingEntry.IsDeleted)
                {
                    return default;
                }

                hadExistingRegistryEntry = true;
            }
        }

        var factory = activeCatalog.ResolveDocumentFactory(typeAlias);
        if (factory == null)
        {
            return default;
        }

        var shardId = activeCatalog.GetOrAddCachedShardId(compositeKey, documentId, factory);
        if (isBrandNewCreation || hadExistingRegistryEntry)
        {
            activeCatalog.ShardCatalogIndex.IndexDocument(shardId, compositeKey);
        }

        if (!await distributionManager.IsShardLocalAsync(shardId, cancellationToken).ConfigureAwait(false))
        {
            return new DocumentPromotionResultDto(null, WasNewlyPromoted: false, shardId);
        }

        if (activeCatalog.ActiveDocuments.TryGetValue(compositeKey, out existingDoc))
        {
            activeCatalog.ShardCatalogIndex.IndexDocument(existingDoc.ShardId, compositeKey);
            return new DocumentPromotionResultDto(existingDoc, WasNewlyPromoted: false, existingDoc.ShardId);
        }

        if (TryReclaimDemotedDocument(
                compositeKey,
                documentId,
                typeAlias,
                activeCatalog.ActiveDocuments,
                orchestrator,
                notifySnapshotPull: true,
                out var reclaimOutcome))
        {
            return reclaimOutcome;
        }

        var skipStorageLoad = isBrandNewCreation && !hadExistingRegistryEntry;
        var doc = await CreateAndInitializeForFireAndForgetAsync(
            factory,
            documentId,
            skipStorageLoad,
            scheduleInitOnTargetStripe,
            cancellationToken).ConfigureAwait(false);

        if (!activeCatalog.ActiveDocuments.TryAdd(compositeKey, doc))
        {
            DisposeDocumentQuietly(doc);
            activeCatalog.ActiveDocuments.TryGetValue(compositeKey, out existingDoc);
            return new DocumentPromotionResultDto(existingDoc, WasNewlyPromoted: false, existingDoc?.ShardId);
        }

        CompleteActivatedDocument(
            doc,
            compositeKey,
            documentId,
            typeAlias,
            restoreHandoffAndPull: !skipStorageLoad,
            notifySnapshotPull: !skipStorageLoad,
            orchestrator,
            logSuffix: " (fire-and-forget)");

        return new DocumentPromotionResultDto(doc, WasNewlyPromoted: true, doc.ShardId);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public void NotifyShardsPromoted(
        ICrdtDocumentOrchestrator? orchestrator,
        IEnumerable<string> shardIds,
        bool respectShardingOption = false)
    {
        ArgumentNullException.ThrowIfNull(shardIds);

        if (orchestrator is null || (respectShardingOption && !options.EnableSharding))
        {
            return;
        }

        ResolveSnapshotPullCoordinator()?.NotifyLocalShardsPromoted(orchestrator, shardIds);
    }

    private IActiveDocumentCatalog RequireCatalog() =>
        catalog ?? throw new InvalidOperationException("An IActiveDocumentCatalog instance is required for orchestrator document promotion.");

    [StripeExecutionContext]
    private bool TryReclaimDemotedDocument(
        string compositeKey,
        string documentId,
        string typeAlias,
        ConcurrentDictionary<string, IDistributedCrdtDocument> activeDocuments,
        ICrdtDocumentOrchestrator? orchestrator,
        bool notifySnapshotPull,
        out DocumentPromotionResultDto outcome)
    {
        if (demotionCoordinator is null ||
            !demotionCoordinator.TryReclaimInFlightDemotedDocument(compositeKey, out var reclaimedDoc) ||
            reclaimedDoc is null)
        {
            outcome = default;
            return false;
        }

        if (activeDocuments.TryAdd(compositeKey, reclaimedDoc))
        {
            shardCatalogIndex?.IndexDocument(reclaimedDoc.ShardId, compositeKey);
            versionVectorManager.EnsureShardRegistered(reclaimedDoc.ShardId);
            RestoreHandoffDvvIfPresent(reclaimedDoc.ShardId);

            if (notifySnapshotPull && orchestrator is not null)
            {
                NotifyShardsPromoted(orchestrator, [reclaimedDoc.ShardId]);
            }

            logger.LogDebug("Reclaimed in-flight demoting CRDT document into active ownership: {DocumentId} ({TypeAlias})", documentId, typeAlias);
            outcome = new DocumentPromotionResultDto(reclaimedDoc, WasNewlyPromoted: true, reclaimedDoc.ShardId);
            return true;
        }

        DisposeDocumentQuietly(reclaimedDoc);
        activeDocuments.TryGetValue(compositeKey, out var existingDoc);
        outcome = new DocumentPromotionResultDto(existingDoc, WasNewlyPromoted: false, existingDoc?.ShardId);
        return true;
    }

    [StripeExecutionContext]
    private void CompleteActivatedDocument(
        IDistributedCrdtDocument doc,
        string compositeKey,
        string documentId,
        string typeAlias,
        bool restoreHandoffAndPull,
        bool notifySnapshotPull,
        ICrdtDocumentOrchestrator? orchestrator,
        string logSuffix)
    {
        shardCatalogIndex?.IndexDocument(doc.ShardId, compositeKey);
        telemetry.RecordOrchestratorDocumentCreated(documentId);
        logger.LogDebug("Mapped new active CRDT document{Suffix}: {DocumentId} ({TypeAlias})", logSuffix, documentId, typeAlias);

        versionVectorManager.EnsureShardRegistered(doc.ShardId);

        if (restoreHandoffAndPull)
        {
            RestoreHandoffDvvIfPresent(doc.ShardId);

            if (notifySnapshotPull && orchestrator is not null)
            {
                NotifyShardsPromoted(orchestrator, [doc.ShardId]);
            }
        }
    }

    private void RestoreHandoffDvvIfPresent(string shardId)
    {
        if (handoffRegistry != null && handoffRegistry.TryRemoveHandoffShard(shardId, out var restoredHandoff))
        {
            versionVectorManager.MergeShardState(
                shardId,
                new ShardVersionVectorMap { [shardId] = restoredHandoff.FinalDvv });
        }
    }

    private async ValueTask<IDistributedCrdtDocument> CreateAndInitializeForFireAndForgetAsync(
        IDocumentFactory factory,
        string documentId,
        bool skipStorageLoad,
        bool scheduleInitOnTargetStripe,
        CancellationToken cancellationToken)
    {
        if (skipStorageLoad)
        {
            return factory.CreateNewlyCreatedLocalDocument(serviceProvider, documentId);
        }

        var createdDoc = factory.CreateDocument(serviceProvider, documentId);
        if (scheduleInitOnTargetStripe &&
            commandPipeline is not null &&
            createdDoc is IDocumentCommandTarget docTarget)
        {
            var initCmd = commandPipeline.RentCommand();
            initCmd.Target = docTarget;
            initCmd.Type = DocumentCommandType.Initialize;
            initCmd.IsFireAndForget = true;
            initCmd.CancellationToken = CancellationToken.None;

            bool enqueuedInit;
            try
            {
                enqueuedInit = commandPipeline.TryEnqueueFireAndForget(initCmd);
            }
            catch
            {
                commandPipeline.ReturnCommand(initCmd);
                DisposeDocumentQuietly(createdDoc);
                throw;
            }

            if (enqueuedInit)
            {
                return createdDoc;
            }

            commandPipeline.ReturnCommand(initCmd);
        }

        await createdDoc.InitializeAsync(cancellationToken).ConfigureAwait(false);
        return createdDoc;
    }

    private ICrdtSnapshotPullCoordinator? ResolveSnapshotPullCoordinator()
    {
        if (Volatile.Read(ref snapshotPullCoordinatorResolved) != 0)
        {
            return Volatile.Read(ref snapshotPullCoordinator);
        }

        var resolved = serviceProvider.GetService<ICrdtSnapshotPullCoordinator>();
        Volatile.Write(ref snapshotPullCoordinator, resolved);
        Volatile.Write(ref snapshotPullCoordinatorResolved, 1);
        return resolved;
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
}