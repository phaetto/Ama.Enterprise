namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Microsoft.Extensions.Logging;

/// <summary>
/// Manages fixed-window operation batching, maximum batch-size threshold flushing, and detached timer dispatch
/// for active-sync CRDT patch broadcasts on a single document.
/// </summary>
internal sealed class ActiveSyncBatchDebouncer : IDisposable
{
    private readonly string documentId;
    private readonly bool activeSyncEnabled;
    private readonly int activeSyncDebounceMs;
    private readonly int activeSyncMaxBatchSize;
    private readonly Func<CrdtPatch, CancellationToken, Task> broadcastCallbackAsync;
    private readonly ILogger logger;
    private readonly Lock syncRoot = new();

    private List<CrdtOperation>? debounceBuffer;
    private Timer? debounceTimer;
    private Task? inFlightDebounceBroadcast;
    private volatile bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="ActiveSyncBatchDebouncer"/> class.
    /// </summary>
    /// <param name="documentId">The owning document identifier used for diagnostic logging.</param>
    /// <param name="activeSyncEnabled">Indicates whether active sync patch broadcasting is enabled.</param>
    /// <param name="activeSyncDebounceMs">The fixed-window debounce interval in milliseconds, or 0 for immediate dispatch.</param>
    /// <param name="activeSyncMaxBatchSize">The maximum buffered operation count before forcing an immediate batch flush, or 0 for unlimited.</param>
    /// <param name="broadcastCallbackAsync">The callback invoked to notify patch observers when a batch flushes.</param>
    /// <param name="logger">The logger instance.</param>
    public ActiveSyncBatchDebouncer(
        string documentId,
        bool activeSyncEnabled,
        int activeSyncDebounceMs,
        int activeSyncMaxBatchSize,
        Func<CrdtPatch, CancellationToken, Task> broadcastCallbackAsync,
        ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(documentId);
        this.documentId = documentId;
        this.activeSyncEnabled = activeSyncEnabled;
        this.activeSyncDebounceMs = activeSyncDebounceMs;
        this.activeSyncMaxBatchSize = activeSyncMaxBatchSize;
        this.broadcastCallbackAsync = broadcastCallbackAsync ?? throw new ArgumentNullException(nameof(broadcastCallbackAsync));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>
    /// Gets the current internal capacity of the buffered operation list, or <c>-1</c> when no debounce buffer is allocated.
    /// </summary>
    /// <returns>The list capacity, or <c>-1</c> if inactive.</returns>
    public int GetBufferCapacity()
    {
        lock (syncRoot)
        {
            return debounceBuffer?.Capacity ?? -1;
        }
    }

    /// <summary>
    /// Buffers the generated patch operations within the current fixed debounce window, or broadcasts immediately
    /// when active sync debouncing is disabled or <c>ActiveSyncMaxBatchSize</c> is reached.
    /// </summary>
    /// <param name="patch">The locally generated CRDT patch.</param>
    /// <param name="cancellationToken">A token to cancel an immediate broadcast.</param>
    [StripeExecutionContext]
    public async Task RecordOrBroadcastAsync(CrdtPatch patch, CancellationToken cancellationToken = default)
    {
        if (!activeSyncEnabled || isDisposed || patch.Operations is null || patch.Operations.Count == 0)
        {
            return;
        }

        if (activeSyncDebounceMs <= 0)
        {
            await broadcastCallbackAsync(patch, cancellationToken).ConfigureAwait(false);
            return;
        }

        List<CrdtOperation>? opsToBroadcast = null;

        lock (syncRoot)
        {
            if (isDisposed)
            {
                return;
            }

            if (inFlightDebounceBroadcast is not null && inFlightDebounceBroadcast.IsCompleted)
            {
                inFlightDebounceBroadcast = null;
            }

            if (debounceBuffer is null)
            {
                if (activeSyncMaxBatchSize > 0 && patch.Operations.Count >= activeSyncMaxBatchSize)
                {
                    // Single patch already meets the batch threshold; broadcast directly outside the lock.
                }
                else
                {
                    debounceBuffer = new List<CrdtOperation>(patch.Operations.Count);
                    debounceBuffer.AddRange(patch.Operations);
                    ArmDebounceTimerLocked(debounceBuffer);
                    return;
                }
            }
            else
            {
                debounceBuffer.AddRange(patch.Operations);

                if (activeSyncMaxBatchSize > 0 && debounceBuffer.Count >= activeSyncMaxBatchSize)
                {
                    opsToBroadcast = debounceBuffer;
                    debounceBuffer = null;

                    if (debounceTimer is not null)
                    {
                        debounceTimer.Dispose();
                        debounceTimer = null;
                    }
                }
                else
                {
                    // Fixed-window throttle: keep the existing timer deadline so sustained writes
                    // flush at least once every activeSyncDebounceMs without starvation.
                    return;
                }
            }
        }

        var patchToBroadcast = opsToBroadcast is not null
            ? new CrdtPatch(opsToBroadcast)
            : patch;

        await broadcastCallbackAsync(patchToBroadcast, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Awaits any in-flight timer-triggered broadcast and flushes all remaining buffered operations immediately.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel awaiting the flush.</param>
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        List<CrdtOperation>? opsToBroadcast = null;
        Task? pendingBroadcast;

        lock (syncRoot)
        {
            if (debounceTimer is not null)
            {
                debounceTimer.Dispose();
                debounceTimer = null;
            }

            if (debounceBuffer is not null && debounceBuffer.Count > 0)
            {
                opsToBroadcast = debounceBuffer;
                debounceBuffer = null;
            }

            pendingBroadcast = inFlightDebounceBroadcast;
            if (pendingBroadcast is not null && pendingBroadcast.IsCompleted)
            {
                inFlightDebounceBroadcast = null;
                pendingBroadcast = null;
            }
        }

        if (pendingBroadcast is not null)
        {
            await pendingBroadcast.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        if (opsToBroadcast is not null && opsToBroadcast.Count > 0)
        {
            var batchedPatch = new CrdtPatch(opsToBroadcast);
            await broadcastCallbackAsync(batchedPatch, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        isDisposed = true;

        lock (syncRoot)
        {
            debounceTimer?.Dispose();
            debounceTimer = null;
            debounceBuffer = null;
            inFlightDebounceBroadcast = null;
        }
    }

    private void ArmDebounceTimerLocked(List<CrdtOperation> windowBuffer)
    {
        debounceTimer = DetachedTaskRunner.RunWithSuppressedFlow(
            () => new Timer(OnDebounceTimerFired, windowBuffer, activeSyncDebounceMs, Timeout.Infinite));
    }

    private void OnDebounceTimerFired(object? state)
    {
        lock (syncRoot)
        {
            if (isDisposed || !ReferenceEquals(state, debounceBuffer))
            {
                return;
            }

            if (debounceTimer is not null)
            {
                debounceTimer.Dispose();
                debounceTimer = null;
            }

            if (debounceBuffer is null || debounceBuffer.Count == 0)
            {
                debounceBuffer = null;
                return;
            }

            var batchedPatch = new CrdtPatch(debounceBuffer);
            debounceBuffer = null;

            var previousBroadcast = inFlightDebounceBroadcast;
            var currentBroadcast = DetachedTaskRunner.Run(() => BroadcastDebouncedPatchAsync(batchedPatch));
            inFlightDebounceBroadcast = previousBroadcast is null || previousBroadcast.IsCompleted
                ? currentBroadcast
                : Task.WhenAll(previousBroadcast, currentBroadcast);
        }
    }

    private async Task BroadcastDebouncedPatchAsync(CrdtPatch batchedPatch)
    {
        if (isDisposed)
        {
            return;
        }

        try
        {
            await broadcastCallbackAsync(batchedPatch, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Unhandled exception while broadcasting debounced patch for document {DocumentId}.", documentId);
        }
    }
}