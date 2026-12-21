namespace Ama.Enterprise.CRDT.Distributed.Services.P2p;

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Decoupled observer handling the P2P broadcast propagation of locally generated document patches via an asynchronous background channel.
/// </summary>
public sealed class CrdtPatchBroadcaster : IDocumentPatchObserver, IDisposable
{
    private readonly IServiceProvider serviceProvider;
    private readonly IP2pAlgorithm? p2pAlgorithm;
    private readonly ReplicaContext replicaContext;
    private readonly ICrdtSerializer serializer;
    private readonly IScopeMeshResolver scopeMeshResolver;
    private readonly IIsolatedPeerDispatcher? peerDispatcher;
    private readonly IPeerRegistry? peerRegistry;
    private readonly IDirectMessageSender? directSender;
    private readonly ILogger<CrdtPatchBroadcaster> logger;
    private readonly int perPeerSendTimeoutMs;

    private readonly Channel<OutboundPatchItem> broadcastChannel;
    private readonly CancellationTokenSource disposeCts = new();
    private readonly Task processingTask;
    private readonly Dictionary<CoalescePatchKey, List<CrdtOperation>> coalesceBuffer = new();
    private readonly List<TaskCompletionSource> pendingFlushBarriers = new();

    private readonly Meter meter;
    private readonly Counter<long> broadcastBytesCounter;
    private readonly Counter<long> patchesBroadcastedCounter;
    private readonly Counter<long> broadcastFailuresCounter;

    private ICrdtDocumentOrchestrator? cachedOrchestrator;
    private int orchestratorResolved;
    private IP2pAlgorithm[]? cachedMeshAlgorithms;
    private int disposed;

    public CrdtPatchBroadcaster(
        IServiceProvider serviceProvider,
        ReplicaContext replicaContext,
        ICrdtSerializer serializer,
        ILogger<CrdtPatchBroadcaster> logger,
        IP2pAlgorithm? p2pAlgorithm = null,
        IMeterFactory? meterFactory = null,
        IOptions<DistributedCrdtOptions>? options = null,
        IScopeMeshResolver? scopeMeshResolver = null,
        IIsolatedPeerDispatcher? peerDispatcher = null,
        IPeerRegistry? peerRegistry = null,
        IDirectMessageSender? directSender = null)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.p2pAlgorithm = p2pAlgorithm;
        this.scopeMeshResolver = scopeMeshResolver
            ?? this.serviceProvider.GetService<IScopeMeshResolver>()
            ?? new ScopeMeshResolver(this.serviceProvider, this.replicaContext);
        this.peerDispatcher = peerDispatcher ?? this.serviceProvider.GetService<IIsolatedPeerDispatcher>();
        this.peerRegistry = peerRegistry ?? this.serviceProvider.GetService<IPeerRegistry>();
        this.directSender = directSender ?? this.serviceProvider.GetService<IDirectMessageSender>();
        this.perPeerSendTimeoutMs = options?.Value.RpcTimeoutMilliseconds is > 0 ? options.Value.RpcTimeoutMilliseconds : 5_000;

        this.broadcastChannel = Channel.CreateUnbounded<OutboundPatchItem>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false
        });

        this.meter = meterFactory?.Create("Ama.Enterprise.CRDT.Distributed.CrdtPatchBroadcaster") ?? new Meter("Ama.Enterprise.CRDT.Distributed.CrdtPatchBroadcaster");
        this.broadcastBytesCounter = this.meter.CreateCounter<long>("crdt.broadcaster.broadcast_bytes", "bytes", "Total bytes broadcasted for patches");
        this.patchesBroadcastedCounter = this.meter.CreateCounter<long>("crdt.broadcaster.patches_broadcasted", "patches", "Total patch payloads broadcasted");
        this.broadcastFailuresCounter = this.meter.CreateCounter<long>("crdt.broadcaster.broadcast_failures", "errors", "Total errors during patch broadcasting");

        this.processingTask = DetachedTaskRunner.Run(ProcessBroadcastChannelAsync);
    }

    /// <inheritdoc />
    public Task OnPatchGeneratedAsync(string documentId, string? documentTypeAlias, CrdtPatch patch, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId)) throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));

        var item = new OutboundPatchItem(documentId, documentTypeAlias, patch);
        if (broadcastChannel.Writer.TryWrite(item))
        {
            return Task.CompletedTask;
        }

        return broadcastChannel.Writer.WriteAsync(item, cancellationToken).AsTask();
    }

    /// <inheritdoc />
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        if (disposeCts.IsCancellationRequested)
        {
            return;
        }

        var barrierTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var barrierItem = new OutboundPatchItem(string.Empty, null, default, barrierTcs);

        try
        {
            if (!broadcastChannel.Writer.TryWrite(barrierItem))
            {
                await broadcastChannel.Writer.WriteAsync(barrierItem, cancellationToken).ConfigureAwait(false);
            }

            await barrierTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException)
        {
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
        {
            return;
        }

        try
        {
            disposeCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        broadcastChannel.Writer.TryComplete();
        disposeCts.Dispose();
        meter.Dispose();
    }

    private async Task ProcessBroadcastChannelAsync()
    {
        var reader = broadcastChannel.Reader;
        try
        {
            while (await reader.WaitToReadAsync(disposeCts.Token).ConfigureAwait(false))
            {
                coalesceBuffer.Clear();
                pendingFlushBarriers.Clear();

                int drainedCount = 0;
                while (drainedCount < 4096 && reader.TryRead(out var item))
                {
                    if (item.FlushBarrier is not null)
                    {
                        pendingFlushBarriers.Add(item.FlushBarrier);
                        break;
                    }

                    drainedCount++;
                    var ops = item.Patch.Operations;
                    if (ops == null || ops.Count == 0)
                    {
                        continue;
                    }

                    var key = new CoalescePatchKey(item.DocumentId, item.DocumentTypeAlias);
                    if (!coalesceBuffer.TryGetValue(key, out var list))
                    {
                        list = new List<CrdtOperation>(ops.Count);
                        coalesceBuffer[key] = list;
                    }

                    list.AddRange(ops);
                }

                if (coalesceBuffer.Count > 0)
                {
                    foreach (var kvp in coalesceBuffer)
                    {
                        var docId = kvp.Key.DocumentId;
                        var docTypeAlias = kvp.Key.DocumentTypeAlias;
                        var coalescedOps = kvp.Value;

                        await BroadcastSinglePatchAsync(docId, docTypeAlias, new CrdtPatch(coalescedOps)).ConfigureAwait(false);
                    }
                }

                for (int i = 0; i < pendingFlushBarriers.Count; i++)
                {
                    pendingFlushBarriers[i].TrySetResult();
                }

                if (coalesceBuffer.Count > 256)
                {
                    coalesceBuffer.Clear();
                    coalesceBuffer.TrimExcess();
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (ObjectDisposedException) { }
        catch (Exception ex)
        {
            logger.LogCritical(ex, "Broadcast background channel failed.");
        }
    }

    private async Task BroadcastSinglePatchAsync(string documentId, string? documentTypeAlias, CrdtPatch patch)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(documentTypeAlias))
            {
                var orchestrator = ResolveOrchestrator();
                if (orchestrator?.Registry != null && !string.Equals(documentId, orchestrator.Registry.DocumentId, StringComparison.Ordinal))
                {
                    var registryData = orchestrator.Registry.ReadData();
                    foreach (var entry in registryData.Documents.Values)
                    {
                        if (string.Equals(entry.DocumentId, documentId, StringComparison.Ordinal) && !entry.IsDeleted)
                        {
                            documentTypeAlias = entry.TypeAlias;
                            break;
                        }
                    }
                }
            }

            var patchMsg = new CrdtPatchMessage(replicaContext.ReplicaId, patch);
            var payload = serializer.SerializeToBytes(patchMsg);
            var logicalScopeId = scopeMeshResolver.GetLogicalScopeId(replicaContext.ReplicaId);
            var wireScopeId = scopeMeshResolver.GetWireScopeId();

            var wrapper = new CrdtMessageWrapper(
                documentId,
                "CrdtPatch",
                payload,
                replicaContext.ReplicaId,
                documentTypeAlias,
                wireScopeId);
            var finalBytes = serializer.SerializeToBytes(wrapper);

            broadcastBytesCounter.Add(finalBytes.Length, new KeyValuePair<string, object?>("document_id", documentId));

            var sentViaDirect = await TryDispatchToScopeAuthorizedPeersAsync(logicalScopeId, finalBytes, disposeCts.Token).ConfigureAwait(false);
            if (!sentViaDirect)
            {
                await BroadcastViaMeshAlgorithmsAsync(finalBytes, disposeCts.Token).ConfigureAwait(false);
            }

            patchesBroadcastedCounter.Add(1, new KeyValuePair<string, object?>("document_id", documentId));
            logger.LogTrace("Broadcasted patch for document {DocumentId} in scope {ScopeId}.", documentId, logicalScopeId);
        }
        catch (OperationCanceledException) when (disposeCts.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            broadcastFailuresCounter.Add(1, new KeyValuePair<string, object?>("document_id", documentId));
            logger.LogError(ex, "Failed to broadcast patch for document {DocumentId}.", documentId);
        }
    }

    private async ValueTask<bool> TryDispatchToScopeAuthorizedPeersAsync(
        string logicalScopeId,
        byte[] finalBytes,
        CancellationToken cancellationToken)
    {
        if (peerRegistry == null || directSender == null)
        {
            return false;
        }

        var boundMeshes = scopeMeshResolver.GetBoundMeshIds(replicaContext.ReplicaId);
        if (boundMeshes.Count == 0)
        {
            return false;
        }

        var seenPeers = new HashSet<Guid>();
        var hasAnyPeersInRegistry = false;
        List<AuthorizedPeerTarget>? targets = null;

        foreach (var meshId in boundMeshes)
        {
            var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
            foreach (var peer in activePeers)
            {
                hasAnyPeersInRegistry = true;
                if (!seenPeers.Add(peer.Id.Value))
                {
                    continue;
                }

                var isAllowed = await scopeMeshResolver.CanReplicateScopeToPeerAsync(
                    logicalScopeId,
                    peer.Id.Value.ToString(),
                    meshId,
                    "CrdtPatch",
                    cancellationToken).ConfigureAwait(false);

                if (isAllowed)
                {
                    targets ??= new List<AuthorizedPeerTarget>();
                    targets.Add(new AuthorizedPeerTarget(meshId, peer));
                }
            }
        }

        if (targets is { Count: > 0 })
        {
            var useExplicitMeshOverload = boundMeshes.Count > 1;

            if (targets.Count == 1)
            {
                await DispatchToSinglePeerIsolatedAsync(
                    directSender,
                    peerRegistry,
                    targets[0],
                    useExplicitMeshOverload,
                    finalBytes,
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                var sendTasks = new Task[targets.Count];
                for (int i = 0; i < targets.Count; i++)
                {
                    sendTasks[i] = DispatchToSinglePeerIsolatedAsync(
                        directSender,
                        peerRegistry,
                        targets[i],
                        useExplicitMeshOverload,
                        finalBytes,
                        cancellationToken);
                }

                await Task.WhenAll(sendTasks).ConfigureAwait(false);
            }
        }

        return hasAnyPeersInRegistry;
    }

    private async Task DispatchToSinglePeerIsolatedAsync(
        IDirectMessageSender sender,
        IPeerRegistry registry,
        AuthorizedPeerTarget target,
        bool useExplicitMeshOverload,
        byte[] finalBytes,
        CancellationToken cancellationToken)
    {
        var sent = peerDispatcher is not null
            ? await peerDispatcher.SendToPeerIsolatedAsync(
                sender,
                registry,
                target.MeshId,
                target.Peer,
                finalBytes,
                perPeerSendTimeoutMs,
                useExplicitMeshOverload,
                operationDescription: "dispatch active sync patch",
                cancellationToken).ConfigureAwait(false)
            : await IsolatedPeerDispatcher.SendToPeerIsolatedCoreAsync(
                serviceProvider,
                logger,
                sender,
                registry,
                target.MeshId,
                target.Peer,
                finalBytes,
                perPeerSendTimeoutMs,
                useExplicitMeshOverload,
                operationDescription: "dispatch active sync patch",
                cancellationToken).ConfigureAwait(false);

        if (!sent)
        {
            broadcastFailuresCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", target.MeshId));
        }
    }

    private async Task BroadcastViaMeshAlgorithmsAsync(byte[] finalBytes, CancellationToken cancellationToken)
    {
        var meshAlgorithms = GetBoundMeshAlgorithms();
        if (meshAlgorithms.Length > 0)
        {
            for (int i = 0; i < meshAlgorithms.Length; i++)
            {
                await meshAlgorithms[i].BroadcastAsync(finalBytes, cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        if (p2pAlgorithm is not null)
        {
            await p2pAlgorithm.BroadcastAsync(finalBytes, cancellationToken).ConfigureAwait(false);
        }
    }

    private ICrdtDocumentOrchestrator? ResolveOrchestrator()
    {
        if (Volatile.Read(ref orchestratorResolved) != 0)
        {
            return Volatile.Read(ref cachedOrchestrator);
        }

        var resolved = serviceProvider.GetService<ICrdtDocumentOrchestrator>();
        Volatile.Write(ref cachedOrchestrator, resolved);
        Volatile.Write(ref orchestratorResolved, 1);
        return resolved;
    }

    private IP2pAlgorithm[] GetBoundMeshAlgorithms()
    {
        var cached = Volatile.Read(ref cachedMeshAlgorithms);
        if (cached is not null)
        {
            return cached;
        }

        var boundMeshes = scopeMeshResolver.GetBoundMeshIds(replicaContext.ReplicaId);
        List<IP2pAlgorithm>? resolved = null;
        foreach (var meshId in boundMeshes)
        {
            var meshAlgorithm = serviceProvider.GetKeyedService<IP2pAlgorithm>(meshId);
            if (meshAlgorithm is not null)
            {
                resolved ??= new List<IP2pAlgorithm>(boundMeshes.Count);
                resolved.Add(meshAlgorithm);
            }
        }

        var result = resolved is not null ? resolved.ToArray() : Array.Empty<IP2pAlgorithm>();
        return Interlocked.CompareExchange(ref cachedMeshAlgorithms, result, null) ?? result;
    }

    private readonly record struct OutboundPatchItem(string DocumentId, string? DocumentTypeAlias, CrdtPatch Patch, TaskCompletionSource? FlushBarrier = null);

    private readonly record struct AuthorizedPeerTarget(string MeshId, PeerNode Peer);

    private readonly record struct CoalescePatchKey(string DocumentId, string? DocumentTypeAlias) : IEquatable<CoalescePatchKey>
    {
        public bool Equals(CoalescePatchKey other)
        {
            return string.Equals(DocumentId, other.DocumentId, StringComparison.Ordinal) &&
                   string.Equals(DocumentTypeAlias, other.DocumentTypeAlias, StringComparison.Ordinal);
        }

        public override int GetHashCode()
        {
            return HashCode.Combine(
                StringComparer.Ordinal.GetHashCode(DocumentId ?? string.Empty),
                DocumentTypeAlias is null ? 0 : StringComparer.Ordinal.GetHashCode(DocumentTypeAlias));
        }
    }
}