namespace Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="ICrdtShutdownCoordinator"/> that orchestrates an idempotent, ordered flush of all active CRDT scopes.
/// </summary>
public sealed class CrdtShutdownCoordinator : ICrdtShutdownCoordinator, IDisposable
{
    private readonly DistributedCrdtScopeManager scopeManager;
    private readonly IOptions<DistributedCrdtOptions> options;
    private readonly ILogger<CrdtShutdownCoordinator> logger;
    private readonly IHostApplicationLifetime? hostApplicationLifetime;
    private readonly CancellationTokenSource shutdownCts = new();
    private readonly Lock syncRoot = new();

    private Task? flushTask;
    private int isShuttingDown;
    private int isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtShutdownCoordinator"/> class.
    /// </summary>
    /// <param name="scopeManager">The replica scope manager.</param>
    /// <param name="options">The distributed CRDT options.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="hostApplicationLifetime">The optional host application lifetime to trigger application exit.</param>
    public CrdtShutdownCoordinator(
        DistributedCrdtScopeManager scopeManager,
        IOptions<DistributedCrdtOptions> options,
        ILogger<CrdtShutdownCoordinator> logger,
        IHostApplicationLifetime? hostApplicationLifetime = null)
    {
        this.scopeManager = scopeManager ?? throw new ArgumentNullException(nameof(scopeManager));
        this.options = options ?? throw new ArgumentNullException(nameof(options));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.hostApplicationLifetime = hostApplicationLifetime;
    }

    /// <inheritdoc />
    public bool IsShuttingDown => Volatile.Read(ref isShuttingDown) == 1;

    /// <inheritdoc />
    public CancellationToken ShutdownToken => shutdownCts.Token;

    /// <inheritdoc />
    public Task FlushAllScopesAsync(string reason, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(reason))
        {
            throw new ArgumentException("Shutdown reason cannot be null or empty.", nameof(reason));
        }

        if (Interlocked.Exchange(ref isShuttingDown, 1) == 0)
        {
            try
            {
                shutdownCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        Task activeFlushTask;
        lock (syncRoot)
        {
            flushTask ??= ExecuteFlushPipelineAsync(reason);
            activeFlushTask = flushTask;
        }

        return cancellationToken.CanBeCanceled
            ? activeFlushTask.WaitAsync(cancellationToken)
            : activeFlushTask;
    }

    /// <inheritdoc />
    public async Task RequestShutdownAsync(string reason, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(reason))
        {
            throw new ArgumentException("Shutdown reason cannot be null or empty.", nameof(reason));
        }

        await FlushAllScopesAsync(reason, cancellationToken).ConfigureAwait(false);
        hostApplicationLifetime?.StopApplication();
    }

    private async Task ExecuteFlushPipelineAsync(string reason)
    {
        var opts = options.Value;
        var timeoutMs = Math.Max(1, opts.ShutdownTimeoutMilliseconds);

        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(timeoutMs));
        var token = timeoutCts.Token;

        var scopes = scopeManager.GetActiveScopes();
        logger.LogInformation(
            "Initiating distributed CRDT shutdown flush across {ScopeCount} replica scope(s). Reason: {Reason}, Mode: {FlushMode}, TimeoutMs: {TimeoutMs}.",
            scopes.Count,
            reason,
            opts.FlushModeOnShutdown,
            timeoutMs);

        foreach (var scope in scopes)
        {
            try
            {
                await FlushSingleScopeAsync(scope, opts, token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                logger.LogWarning("Shutdown flush timed out or was cancelled while flushing replica '{ReplicaId}'.", scope.ReplicaId);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "An error occurred while flushing replica '{ReplicaId}' during shutdown.", scope.ReplicaId);
            }
        }

        logger.LogInformation("Completed distributed CRDT shutdown flush across all replica scopes.");
    }

    private async Task FlushSingleScopeAsync(
        IDistributedCrdtScope scope,
        DistributedCrdtOptions opts,
        CancellationToken cancellationToken)
    {
        var orchestrator = scope.Orchestrator;

        // 1. Drain queued orchestrator and document commands on the shared command pipeline
        await orchestrator.FlushAsync(cancellationToken).ConfigureAwait(false);

        // 2. Fallback drain for custom orchestrator implementations that do not flush the shared document command pipeline
        if (orchestrator is not CrdtDocumentOrchestrator)
        {
            var documentPipeline = scope.ServiceProvider.GetService<IDocumentCommandPipeline>();
            if (documentPipeline != null)
            {
                await documentPipeline.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        // 3. Flush debounced active-sync patches from all active documents
        IEnumerable<IDistributedCrdtDocument> documents = [];
        if (orchestrator.InitializationStage == OrchestratorInitializationStage.Initialized)
        {
            try
            {
                documents = orchestrator.EnumerateActiveDocuments();
            }
            catch (InvalidOperationException)
            {
                documents = [];
            }
        }

        foreach (var document in documents)
        {
            await document.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        // 4. Drain outbound patch broadcaster channels so patches are pushed to P2P before transports close
        var patchObservers = scope.ServiceProvider.GetServices<IDocumentPatchObserver>();
        foreach (var observer in patchObservers)
        {
            await observer.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        // 5. Optional final departing DVV advisory broadcast (and bounded pull grace / ephemeral single-copy fallback)
        if (opts.FlushModeOnShutdown == CrdtShutdownFlushMode.FullSyncAndCheckpoint &&
            orchestrator.InitializationStage == OrchestratorInitializationStage.Initialized)
        {
            var antiEntropyCoordinator = scope.ServiceProvider.GetService<ICrdtAntiEntropyCoordinator>();
            if (antiEntropyCoordinator != null)
            {
                var graceMs = Math.Clamp(opts.ShutdownTimeoutMilliseconds / 4, 25, 2_000);
                await antiEntropyCoordinator.DispatchDepartingNodeHandoffAsync(
                    orchestrator,
                    TimeSpan.FromMilliseconds(graceMs),
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await orchestrator.DispatchAntiEntropyStateAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        // 6. Drain Write-Ahead Buffer (InMemoryBuffer or DiskWal) to underlying storage
        if (scope.Storage is BufferedDistributedCrdtStorageDecorator bufferedDecorator)
        {
            var maxBatchSize = opts.WalMaxBatchSize > 0 ? opts.WalMaxBatchSize : 500;
            await bufferedDecorator.DrainAsync(maxBatchSize, cancellationToken).ConfigureAwait(false);
        }

        // 7. Persist checkpoints, shard version vectors, and cluster states if configured
        if (opts.FlushModeOnShutdown is CrdtShutdownFlushMode.JournalAndCheckpoints or CrdtShutdownFlushMode.FullSyncAndCheckpoint &&
            orchestrator.InitializationStage == OrchestratorInitializationStage.Initialized)
        {
            var versionVectorManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
            var safelyPersistedMap = versionVectorManager.GetFullSnapshot();

            await CrdtCheckpointService.CheckpointActiveDocumentsInBatchesAsync(
                scope.Storage,
                orchestrator,
                cancellationToken,
                safelyPersistedMap).ConfigureAwait(false);

            await scope.Storage.SaveShardVersionVectorMapAsync(scope.ReplicaId, safelyPersistedMap, cancellationToken).ConfigureAwait(false);

            var exportedClusterState = scope.ClusterTracker.ExportState();
            await scope.Storage.SaveClusterStateAsync(scope.ReplicaId, exportedClusterState, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref isDisposed, 1) == 1)
        {
            return;
        }

        shutdownCts.Dispose();
    }
}