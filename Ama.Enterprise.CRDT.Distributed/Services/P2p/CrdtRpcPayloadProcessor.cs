namespace Ama.Enterprise.CRDT.Distributed.Services.P2p;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.MapReduce;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Default implementation of <see cref="ICrdtRpcPayloadProcessor"/> handling inbound P2P RPC envelopes,
/// including sender-side admission control and bounded pagination for shard snapshot pulls.
/// </summary>
public sealed class CrdtRpcPayloadProcessor : ICrdtRpcPayloadProcessor
{
    private readonly ICrdtSerializer serializer;
    private readonly IDistributedCrdtTelemetry? telemetry;
    private readonly ILogger<CrdtRpcPayloadProcessor> logger;
    private int activeServingSnapshotPulls;

    public CrdtRpcPayloadProcessor(
        ICrdtSerializer serializer,
        ILogger<CrdtRpcPayloadProcessor> logger,
        IDistributedCrdtTelemetry? telemetry = null)
    {
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.telemetry = telemetry;
    }

    /// <inheritdoc />
    public async Task ProcessRpcPayloadAsync(
        IDistributedCrdtScope scope,
        string meshId,
        CrdtMessageWrapper wrapper,
        PeerId senderId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(wrapper);

        var wireScopeId = ScopeMeshResolver.GetWireScopeId(scope, wrapper.ScopeId);
        var senderReplicaId = scope.ServiceProvider.GetService<ReplicaContext>()?.ReplicaId ?? scope.ReplicaId;

        try
        {
            if (wrapper.MessageType == "CrdtReadReq")
            {
                var req = serializer.DeserializeFromBytes<CrdtReadRequestDto>(wrapper.Payload!);
                var typeAlias = !string.IsNullOrWhiteSpace(req.DocumentTypeAlias) ? req.DocumentTypeAlias : wrapper.DocumentTypeAlias;
                IDistributedCrdtDocument? targetDoc = null;

                if (!string.IsNullOrWhiteSpace(req.DocumentId) &&
                    scope.Orchestrator.InitializationStage == OrchestratorInitializationStage.Initialized)
                {
                    if (scope.Orchestrator is CrdtDocumentOrchestrator concreteReadOrchestrator)
                    {
                        targetDoc = concreteReadOrchestrator.TryGetActiveOrDemotingDocument(req.DocumentId, typeAlias);
                    }
                    else
                    {
                        foreach (var doc in scope.Orchestrator.EnumerateActiveDocuments())
                        {
                            if (string.Equals(doc.DocumentId, req.DocumentId, StringComparison.Ordinal) &&
                                (string.IsNullOrWhiteSpace(typeAlias) || string.Equals(doc.TypeAlias, typeAlias, StringComparison.Ordinal)))
                            {
                                targetDoc = doc;
                                break;
                            }
                        }
                    }
                }

                byte[] statePayload = [];
                if (targetDoc != null)
                {
                    var snapshot = await targetDoc.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
                    statePayload = snapshot.SnapshotData;
                }
                else if (!string.IsNullOrWhiteSpace(req.DocumentId))
                {
                    statePayload = await scope.Orchestrator.TryLoadStoredDocumentSnapshotBytesAsync(req.DocumentId, typeAlias, cancellationToken).ConfigureAwait(false);
                    if (statePayload.Length > 0)
                    {
                        targetDoc = await scope.Orchestrator.ResolveOrPromoteLocalDocumentAsync(req.DocumentId, typeAlias, cancellationToken).ConfigureAwait(false);
                        if (targetDoc != null)
                        {
                            var snapshot = await targetDoc.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
                            statePayload = snapshot.SnapshotData;
                        }
                    }
                }

                var res = new CrdtReadResponseDto { CorrelationId = req.CorrelationId, StatePayload = statePayload };
                var resPayload = serializer.SerializeToBytes(res);
                var resWrapper = new CrdtMessageWrapper(req.DocumentId, "CrdtReadRes", resPayload, senderReplicaId, typeAlias, wireScopeId);
                var directSender = scope.ServiceProvider.GetRequiredService<IDirectMessageSender>();
                await directSender.SendDirectAsync(senderId, serializer.SerializeToBytes(resWrapper), cancellationToken).ConfigureAwait(false);
            }
            else if (wrapper.MessageType == "CrdtReadRes")
            {
                var res = serializer.DeserializeFromBytes<CrdtReadResponseDto>(wrapper.Payload!);
                var rpcCorrelator = scope.ServiceProvider.GetRequiredService<IP2pRpcCorrelator>();
                rpcCorrelator.ResolveRequest(res.CorrelationId, wrapper.Payload!);
            }
            else if (wrapper.MessageType == "CrdtIntentReq")
            {
                var req = serializer.DeserializeFromBytes<CrdtIntentForwardRequestDto>(wrapper.Payload!);
                var typeAlias = !string.IsNullOrWhiteSpace(req.DocumentTypeAlias) ? req.DocumentTypeAlias : wrapper.DocumentTypeAlias;
                var targetDoc = string.IsNullOrWhiteSpace(req.DocumentId)
                    ? null
                    : await scope.Orchestrator.ResolveOrPromoteLocalDocumentAsync(req.DocumentId, typeAlias, cancellationToken).ConfigureAwait(false);
                var isFireAndForget = req.CorrelationId == Guid.Empty;
                var deliveryMode = isFireAndForget ? IntentDeliveryMode.FireAndForget : IntentDeliveryMode.Acknowledged;

                var isSuccess = false;
                var errorMessage = string.Empty;
                if (targetDoc != null)
                {
                    try
                    {
                        var intent = serializer.DeserializeFromBytes<IOperationIntent>(req.SerializedIntent);
                        var patcher = scope.ServiceProvider.GetRequiredService<IAsyncCrdtPatcher>();

                        isSuccess = await targetDoc.ApplyRemoteIntentAsync(intent, req.TargetProperty, patcher, deliveryMode, cancellationToken).ConfigureAwait(false);
                        if (isSuccess && !isFireAndForget)
                        {
                            await targetDoc.FlushAsync(cancellationToken).ConfigureAwait(false);
                            foreach (var patchObserver in scope.ServiceProvider.GetServices<IDocumentPatchObserver>())
                            {
                                await patchObserver.FlushAsync(cancellationToken).ConfigureAwait(false);
                            }
                        }
                    }
                    catch (Exception ex)
                    {
                        errorMessage = ex.Message;
                        logger.LogError(ex, "Failed to apply forwarded intent on target document {DocumentId}.", req.DocumentId);
                    }
                }
                else
                {
                    errorMessage = $"Target document '{req.DocumentId}' is not active on this node.";
                }

                if (!isFireAndForget)
                {
                    var res = new CrdtIntentForwardResponseDto { CorrelationId = req.CorrelationId, IsSuccess = isSuccess, ErrorMessage = errorMessage };
                    var resPayload = serializer.SerializeToBytes(res);
                    var resWrapper = new CrdtMessageWrapper(req.DocumentId, "CrdtIntentRes", resPayload, senderReplicaId, ScopeId: wireScopeId);
                    var directSender = scope.ServiceProvider.GetRequiredService<IDirectMessageSender>();
                    await directSender.SendDirectAsync(senderId, serializer.SerializeToBytes(resWrapper), cancellationToken).ConfigureAwait(false);
                }
            }
            else if (wrapper.MessageType == "CrdtIntentRes")
            {
                var res = serializer.DeserializeFromBytes<CrdtIntentForwardResponseDto>(wrapper.Payload!);
                var rpcCorrelator = scope.ServiceProvider.GetRequiredService<IP2pRpcCorrelator>();
                rpcCorrelator.ResolveRequest(res.CorrelationId, wrapper.Payload!);
            }
            else if (wrapper.MessageType == "CrdtMapReduceReq")
            {
                var req = serializer.DeserializeFromBytes<CrdtMapReduceRequestDto>(wrapper.Payload!);
                var typeAlias = !string.IsNullOrWhiteSpace(req.DocumentTypeAlias) ? req.DocumentTypeAlias : wrapper.DocumentTypeAlias;
                CrdtMapReduceResponseDto responseDto;

                var executor = scope.ServiceProvider.GetKeyedService<ICrdtMapReduceExecutor>(req.JobAlias);
                if (executor is null)
                {
                    responseDto = new CrdtMapReduceResponseDto
                    {
                        CorrelationId = req.CorrelationId,
                        IsSuccess = false,
                        HasAccumulator = false,
                        EvaluatedDocumentCount = 0,
                        SerializedAccumulator = Array.Empty<byte>(),
                        ErrorMessage = $"Map/Reduce job alias '{req.JobAlias}' is not registered on replica '{scope.ReplicaId}'."
                    };
                }
                else
                {
                    try
                    {
                        var docList = req.DocumentIds as IReadOnlyList<string> ?? req.DocumentIds.ToList();
                        var outcome = await executor.ExecuteSerializedLocalBatchAsync(
                            scope.ServiceProvider,
                            docList,
                            req.SerializedInput,
                            cancellationToken).ConfigureAwait(false);

                        responseDto = new CrdtMapReduceResponseDto
                        {
                            CorrelationId = req.CorrelationId,
                            IsSuccess = outcome.IsSuccess,
                            HasAccumulator = outcome.HasAccumulator,
                            EvaluatedDocumentCount = outcome.EvaluatedDocumentCount,
                            SerializedAccumulator = outcome.SerializedAccumulator,
                            MissingDocumentIds = outcome.MissingDocumentIds,
                            ErrorMessage = outcome.ErrorMessage
                        };
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Failed to execute local Map/Reduce batch for job {JobAlias}.", req.JobAlias);
                        responseDto = new CrdtMapReduceResponseDto
                        {
                            CorrelationId = req.CorrelationId,
                            IsSuccess = false,
                            HasAccumulator = false,
                            EvaluatedDocumentCount = 0,
                            SerializedAccumulator = Array.Empty<byte>(),
                            ErrorMessage = ex.Message
                        };
                    }
                }

                var resPayload = serializer.SerializeToBytes(responseDto);
                var resWrapper = new CrdtMessageWrapper(wrapper.DocumentId, "CrdtMapReduceRes", resPayload, senderReplicaId, typeAlias, wireScopeId);
                var directSender = scope.ServiceProvider.GetRequiredService<IDirectMessageSender>();
                await directSender.SendDirectAsync(senderId, serializer.SerializeToBytes(resWrapper), cancellationToken).ConfigureAwait(false);
            }
            else if (wrapper.MessageType == "CrdtMapReduceRes")
            {
                var res = serializer.DeserializeFromBytes<CrdtMapReduceResponseDto>(wrapper.Payload!);
                var rpcCorrelator = scope.ServiceProvider.GetRequiredService<IP2pRpcCorrelator>();
                rpcCorrelator.ResolveRequest(res.CorrelationId, wrapper.Payload!);
            }
            else if (wrapper.MessageType == "CrdtSnapshotPullReq")
            {
                await ProcessSnapshotPullRequestAsync(scope, meshId, wrapper, senderId, senderReplicaId, wireScopeId, cancellationToken).ConfigureAwait(false);
            }
            else if (wrapper.MessageType == "CrdtSnapshotPullRes")
            {
                var res = serializer.DeserializeFromBytes<CrdtSnapshotPullResponseDto>(wrapper.Payload!);
                var rpcCorrelator = scope.ServiceProvider.GetRequiredService<IP2pRpcCorrelator>();
                rpcCorrelator.ResolveRequest(res.CorrelationId, wrapper.Payload!);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to process asynchronous RPC payload.");
        }
    }

    private async Task ProcessSnapshotPullRequestAsync(
        IDistributedCrdtScope scope,
        string meshId,
        CrdtMessageWrapper wrapper,
        PeerId senderId,
        string responderReplicaId,
        string? wireScopeId,
        CancellationToken cancellationToken)
    {
        var req = serializer.DeserializeFromBytes<CrdtSnapshotPullRequestDto>(wrapper.Payload!);
        if (req == null || senderId.Value == Guid.Empty)
        {
            return;
        }

        var directSender = scope.ServiceProvider.GetService<IDirectMessageSender>();
        if (directSender == null)
        {
            return;
        }

        var effectiveTelemetry = telemetry ?? scope.ServiceProvider.GetService<IDistributedCrdtTelemetry>();
        var logicalScopeId = ScopeMeshResolver.GetLogicalScopeId(scope);

        if (string.IsNullOrWhiteSpace(req.ShardId) ||
            (!string.IsNullOrWhiteSpace(req.RequesterReplicaId) && scope.ClusterTracker.IsReplicaTombstoned(req.RequesterReplicaId)))
        {
            await SendSnapshotPullResponseAsync(
                directSender,
                senderId,
                responderReplicaId,
                wireScopeId,
                new CrdtSnapshotPullResponseDto
                {
                    CorrelationId = req.CorrelationId,
                    ResponderReplicaId = responderReplicaId,
                    ShardId = req.ShardId ?? string.Empty,
                    Status = CrdtSnapshotPullStatus.ShardNotAvailable
                },
                cancellationToken).ConfigureAwait(false);
            return;
        }

        var canReplicate = await ScopeMeshResolver.CanReplicateScopeToPeerAsync(
            scope.ServiceProvider,
            logicalScopeId,
            senderId.Value.ToString(),
            meshId,
            "CrdtSnapshot",
            cancellationToken).ConfigureAwait(false);

        if (!canReplicate)
        {
            logger.LogWarning(
                "[{ReplicaId}] Rejected CrdtSnapshotPullReq for shard '{ShardId}' in scope '{ScopeId}' from unauthorized peer '{PeerId}'.",
                responderReplicaId,
                req.ShardId,
                logicalScopeId,
                senderId.Value);

            await SendSnapshotPullResponseAsync(
                directSender,
                senderId,
                responderReplicaId,
                wireScopeId,
                new CrdtSnapshotPullResponseDto
                {
                    CorrelationId = req.CorrelationId,
                    ResponderReplicaId = responderReplicaId,
                    ShardId = req.ShardId,
                    Status = CrdtSnapshotPullStatus.ShardNotAvailable
                },
                cancellationToken).ConfigureAwait(false);
            return;
        }

        var options = scope.ServiceProvider.GetService<IOptions<DistributedCrdtOptions>>()?.Value;
        var maxServing = Math.Max(1, options?.MaxServingConcurrentSnapshotPulls ?? 8);

        if (!TryAcquireServingSlot(maxServing))
        {
            effectiveTelemetry?.RecordSnapshotPullBusyRejection(req.ShardId);
            await SendSnapshotPullResponseAsync(
                directSender,
                senderId,
                responderReplicaId,
                wireScopeId,
                new CrdtSnapshotPullResponseDto
                {
                    CorrelationId = req.CorrelationId,
                    ResponderReplicaId = responderReplicaId,
                    ShardId = req.ShardId,
                    Status = CrdtSnapshotPullStatus.Busy
                },
                cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            var response = await BuildSnapshotPullPageResponseAsync(
                scope,
                req,
                responderReplicaId,
                options,
                effectiveTelemetry,
                cancellationToken).ConfigureAwait(false);

            if (response.Status == CrdtSnapshotPullStatus.Ok &&
                response.NextPageCursor == null &&
                !string.IsNullOrWhiteSpace(req.RequesterReplicaId) &&
                !scope.ClusterTracker.IsReplicaTombstoned(req.RequesterReplicaId) &&
                response.ConsistentShardState is { Count: > 0 })
            {
                scope.ClusterTracker.UpdatePeerState(
                    req.RequesterReplicaId,
                    senderId.Value.ToString(),
                    response.ConsistentShardState);
            }

            await SendSnapshotPullResponseAsync(
                directSender,
                senderId,
                responderReplicaId,
                wireScopeId,
                response,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            ReleaseServingSlot();
        }
    }

    private async Task<CrdtSnapshotPullResponseDto> BuildSnapshotPullPageResponseAsync(
        IDistributedCrdtScope scope,
        CrdtSnapshotPullRequestDto req,
        string responderReplicaId,
        DistributedCrdtOptions? options,
        IDistributedCrdtTelemetry? effectiveTelemetry,
        CancellationToken cancellationToken)
    {
        var registryDoc = scope.Orchestrator.Registry;
        if (registryDoc != null &&
            (string.Equals(req.ShardId, registryDoc.ShardId, StringComparison.Ordinal) ||
             string.Equals(req.ShardId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal)))
        {
            var regSnap = await registryDoc.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
            IList<string> regDocIds = [registryDoc.DocumentId];
            IList<CrdtPulledDocumentSnapshotDto> regDocs = req.PageCursor <= 0
                ? [new CrdtPulledDocumentSnapshotDto(registryDoc.DocumentId, null, regSnap.SnapshotData)]
                : Array.Empty<CrdtPulledDocumentSnapshotDto>();

            if (regDocs.Count > 0)
            {
                effectiveTelemetry?.RecordOrchestratorSnapshotDispatched(registryDoc.DocumentId, regSnap.SnapshotData.Length);
            }

            return new CrdtSnapshotPullResponseDto
            {
                CorrelationId = req.CorrelationId,
                ResponderReplicaId = responderReplicaId,
                ShardId = req.ShardId,
                Status = CrdtSnapshotPullStatus.Ok,
                ConsistentShardState = regSnap.GlobalState,
                ShardDocumentIds = regDocIds,
                Documents = regDocs,
                NextPageCursor = null
            };
        }

        var distributionManager = scope.ServiceProvider.GetRequiredService<IShardDistributionManager>();
        var versionVectorManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var handoffRegistry = scope.ServiceProvider.GetService<IDemotedShardHandoffRegistry>();
        var isShardLocal = await distributionManager.IsShardLocalAsync(req.ShardId, cancellationToken).ConfigureAwait(false);

        if (!isShardLocal && !req.IncludeStoredDemotedDocuments)
        {
            return new CrdtSnapshotPullResponseDto
            {
                CorrelationId = req.CorrelationId,
                ResponderReplicaId = responderReplicaId,
                ShardId = req.ShardId,
                Status = CrdtSnapshotPullStatus.ShardNotAvailable
            };
        }

        // Capture consistent causal DVV BEFORE serializing document buffers so no returned document is older than the advertised shard DVV.
        var consistentShardState = versionVectorManager.GetShardSnapshot(req.ShardId);
        DemotedShardHandoffEntryDto retainedHandoffEntry = default;
        var hasRetainedHandoff = handoffRegistry != null && handoffRegistry.TryGetHandoffShard(req.ShardId, out retainedHandoffEntry);

        if (hasRetainedHandoff && !consistentShardState.ContainsKey(req.ShardId))
        {
            consistentShardState[req.ShardId] = retainedHandoffEntry.FinalDvv;
        }

        var concreteOrchestrator = scope.Orchestrator as CrdtDocumentOrchestrator;
        var registryEntries = registryDoc?.ReadData()?.Documents;
        var startIndex = Math.Max(0, req.PageCursor);
        var maxDocs = req.MaxDocuments > 0 ? req.MaxDocuments : Math.Max(1, options?.SnapshotPullPageSize ?? 25);
        var maxBytes = req.MaxPayloadBytes > 0 ? req.MaxPayloadBytes : Math.Max(1024, options?.SnapshotPullMaxResponseBytes ?? (4 * 1024 * 1024));

        List<ShardDocumentCandidateDto> candidates;
        if (req.DocumentIds is { Count: > 0 })
        {
            candidates = CollectPinnedShardCandidates(concreteOrchestrator, req.DocumentIds, registryEntries);
        }
        else
        {
            var shardCatalogIndex = concreteOrchestrator?.ShardCatalogIndex
                ?? scope.ServiceProvider.GetService<IShardCatalogIndex>();

            if (shardCatalogIndex != null)
            {
                await shardCatalogIndex.EnsureSynchronizedAsync(scope.Orchestrator, cancellationToken).ConfigureAwait(false);
                candidates = CollectIndexedShardCandidates(
                    concreteOrchestrator,
                    req,
                    isShardLocal,
                    shardCatalogIndex.GetDocumentKeysForShard(req.ShardId),
                    registryEntries,
                    hasRetainedHandoff ? retainedHandoffEntry.DocumentKeys : null,
                    out var foundActiveInShard);

                if (!isShardLocal && !foundActiveInShard && candidates.Count == 0 && !consistentShardState.ContainsKey(req.ShardId))
                {
                    return new CrdtSnapshotPullResponseDto
                    {
                        CorrelationId = req.CorrelationId,
                        ResponderReplicaId = responderReplicaId,
                        ShardId = req.ShardId,
                        Status = CrdtSnapshotPullStatus.ShardNotAvailable
                    };
                }
            }
            else
            {
                var activeByCompositeKey = new Dictionary<string, IDistributedCrdtDocument>(StringComparer.Ordinal);
                foreach (var doc in scope.Orchestrator.EnumerateActiveDocuments(includeRegistry: false))
                {
                    if (string.Equals(doc.ShardId, req.ShardId, StringComparison.Ordinal) &&
                        !string.Equals(doc.DocumentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
                    {
                        var cKey = CrdtRegistryEntry.GetRegistryKey(doc.TypeAlias, doc.DocumentId);
                        activeByCompositeKey[cKey] = doc;
                    }
                }

                candidates = await CollectOrderedShardCandidatesAsync(
                    scope,
                    req,
                    isShardLocal,
                    activeByCompositeKey,
                    registryEntries,
                    hasRetainedHandoff ? retainedHandoffEntry.DocumentKeys : null,
                    cancellationToken).ConfigureAwait(false);

                if (!isShardLocal && activeByCompositeKey.Count == 0 && candidates.Count == 0 && !consistentShardState.ContainsKey(req.ShardId))
                {
                    return new CrdtSnapshotPullResponseDto
                    {
                        CorrelationId = req.CorrelationId,
                        ResponderReplicaId = responderReplicaId,
                        ShardId = req.ShardId,
                        Status = CrdtSnapshotPullStatus.ShardNotAvailable
                    };
                }
            }
        }

        if (!isShardLocal && candidates.Count == 0 && !consistentShardState.ContainsKey(req.ShardId))
        {
            return new CrdtSnapshotPullResponseDto
            {
                CorrelationId = req.CorrelationId,
                ResponderReplicaId = responderReplicaId,
                ShardId = req.ShardId,
                Status = CrdtSnapshotPullStatus.ShardNotAvailable
            };
        }

        var shardDocIds = new List<string>(candidates.Count);
        for (int i = 0; i < candidates.Count; i++)
        {
            shardDocIds.Add(candidates[i].CompositeKey);
        }

        var pageDocs = new List<CrdtPulledDocumentSnapshotDto>(Math.Min(maxDocs, Math.Max(0, candidates.Count - startIndex)));
        long accumulatedBytes = 0;
        var idx = startIndex;

        while (idx < candidates.Count && pageDocs.Count < maxDocs)
        {
            var candidate = candidates[idx];
            byte[] snapshotBytes;

            var liveOrDemotingDoc = candidate.ActiveDoc
                ?? concreteOrchestrator?.TryGetActiveOrDemotingDocument(candidate.DocumentId, candidate.TypeAlias);

            if (liveOrDemotingDoc != null)
            {
                var snap = await liveOrDemotingDoc.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
                snapshotBytes = snap.SnapshotData;
                if (!consistentShardState.ContainsKey(req.ShardId) &&
                    snap.GlobalState.TryGetValue(req.ShardId, out var docShardDvv))
                {
                    consistentShardState[req.ShardId] = docShardDvv;
                }
            }
            else
            {
                var directShardBytes = await scope.Storage.LoadSerializedDocumentAsync(
                    req.ShardId,
                    candidate.CompositeKey,
                    cancellationToken).ConfigureAwait(false);

                if (directShardBytes is { Length: > 0 })
                {
                    snapshotBytes = directShardBytes;
                }
                else
                {
                    snapshotBytes = await scope.Orchestrator.TryLoadStoredDocumentSnapshotBytesAsync(
                        candidate.DocumentId,
                        candidate.TypeAlias,
                        cancellationToken).ConfigureAwait(false);
                }

                if (snapshotBytes.Length == 0 && isShardLocal)
                {
                    var promotedDoc = await scope.Orchestrator.ResolveOrPromoteLocalDocumentAsync(
                        candidate.DocumentId,
                        candidate.TypeAlias,
                        cancellationToken).ConfigureAwait(false);

                    if (promotedDoc != null)
                    {
                        var snap = await promotedDoc.GetSnapshotDataAsync(cancellationToken).ConfigureAwait(false);
                        snapshotBytes = snap.SnapshotData;
                    }
                }

                if (snapshotBytes.Length == 0 && !isShardLocal)
                {
                    return new CrdtSnapshotPullResponseDto
                    {
                        CorrelationId = req.CorrelationId,
                        ResponderReplicaId = responderReplicaId,
                        ShardId = req.ShardId,
                        Status = CrdtSnapshotPullStatus.ShardNotAvailable
                    };
                }
            }

            if (snapshotBytes.Length > 0)
            {
                if (pageDocs.Count > 0 && (accumulatedBytes + snapshotBytes.Length) > maxBytes)
                {
                    break;
                }

                pageDocs.Add(new CrdtPulledDocumentSnapshotDto(candidate.DocumentId, candidate.TypeAlias, snapshotBytes));
                accumulatedBytes += snapshotBytes.Length;
                effectiveTelemetry?.RecordOrchestratorSnapshotDispatched(candidate.DocumentId, snapshotBytes.Length);
            }
            else
            {
                shardDocIds.Remove(candidate.CompositeKey);
            }

            idx++;
        }

        int? nextCursor = idx < candidates.Count ? idx : null;

        return new CrdtSnapshotPullResponseDto
        {
            CorrelationId = req.CorrelationId,
            ResponderReplicaId = responderReplicaId,
            ShardId = req.ShardId,
            Status = CrdtSnapshotPullStatus.Ok,
            ConsistentShardState = consistentShardState,
            ShardDocumentIds = shardDocIds,
            Documents = pageDocs,
            NextPageCursor = nextCursor
        };
    }

    private static List<ShardDocumentCandidateDto> CollectPinnedShardCandidates(
        CrdtDocumentOrchestrator? concreteOrchestrator,
        IList<string> pinnedDocumentIds,
        IDictionary<string, CrdtRegistryEntry>? registryEntries)
    {
        var result = new List<ShardDocumentCandidateDto>(pinnedDocumentIds.Count);
        var seenCompositeKeys = new HashSet<string>(pinnedDocumentIds.Count, StringComparer.Ordinal);

        for (int i = 0; i < pinnedDocumentIds.Count; i++)
        {
            var rawKey = pinnedDocumentIds[i];
            if (string.IsNullOrWhiteSpace(rawKey))
            {
                continue;
            }

            CompositeDocumentKey.Split(rawKey, out var parsedAlias, out var parsedDocId);
            if (registryEntries != null &&
                (registryEntries.TryGetValue(rawKey, out var regEntry) || registryEntries.TryGetValue(parsedDocId, out regEntry)) &&
                regEntry != null)
            {
                if (regEntry.IsDeleted)
                {
                    continue;
                }

                var cKey = CrdtRegistryEntry.GetRegistryKey(regEntry.TypeAlias, regEntry.DocumentId);
                if (seenCompositeKeys.Add(cKey))
                {
                    result.Add(new ShardDocumentCandidateDto(cKey, regEntry.DocumentId, regEntry.TypeAlias, null));
                }
            }
            else if (seenCompositeKeys.Add(rawKey))
            {
                var liveDoc = concreteOrchestrator?.TryGetActiveOrDemotingDocument(parsedDocId, parsedAlias);
                result.Add(new ShardDocumentCandidateDto(
                    rawKey,
                    liveDoc?.DocumentId ?? parsedDocId,
                    liveDoc?.TypeAlias ?? parsedAlias,
                    liveDoc));
            }
        }

        return result;
    }

    private static List<ShardDocumentCandidateDto> CollectIndexedShardCandidates(
        CrdtDocumentOrchestrator? concreteOrchestrator,
        CrdtSnapshotPullRequestDto req,
        bool isShardLocal,
        IReadOnlyCollection<string> indexedShardKeys,
        IDictionary<string, CrdtRegistryEntry>? registryEntries,
        IReadOnlyList<string>? retainedHandoffKeys,
        out bool foundActiveInShard)
    {
        foundActiveInShard = false;
        var initialCapacity = indexedShardKeys.Count + (retainedHandoffKeys?.Count ?? 0);
        var result = new List<ShardDocumentCandidateDto>(initialCapacity);
        var seenCompositeKeys = new HashSet<string>(initialCapacity, StringComparer.Ordinal);
        var includeCatalogAndStored = isShardLocal || req.IncludeStoredDemotedDocuments;

        foreach (var indexedKey in indexedShardKeys)
        {
            if (string.IsNullOrWhiteSpace(indexedKey))
            {
                continue;
            }

            CompositeDocumentKey.Split(indexedKey, out var parsedAlias, out var parsedDocId);
            CrdtRegistryEntry? regEntry = null;
            if (registryEntries != null &&
                (registryEntries.TryGetValue(indexedKey, out regEntry) || registryEntries.TryGetValue(parsedDocId, out regEntry)) &&
                regEntry is { IsDeleted: true })
            {
                continue;
            }

            var liveDoc = concreteOrchestrator?.TryGetActiveOrDemotingDocument(
                regEntry?.DocumentId ?? parsedDocId,
                regEntry?.TypeAlias ?? parsedAlias);

            if (liveDoc != null && string.Equals(liveDoc.ShardId, req.ShardId, StringComparison.Ordinal))
            {
                foundActiveInShard = true;
            }
            else if (!includeCatalogAndStored)
            {
                continue;
            }

            var cKey = regEntry != null
                ? CrdtRegistryEntry.GetRegistryKey(regEntry.TypeAlias, regEntry.DocumentId)
                : indexedKey;

            if (seenCompositeKeys.Add(cKey))
            {
                result.Add(new ShardDocumentCandidateDto(
                    cKey,
                    regEntry?.DocumentId ?? liveDoc?.DocumentId ?? parsedDocId,
                    regEntry?.TypeAlias ?? liveDoc?.TypeAlias ?? parsedAlias,
                    liveDoc));
            }
        }

        if (retainedHandoffKeys is { Count: > 0 } && includeCatalogAndStored)
        {
            for (int i = 0; i < retainedHandoffKeys.Count; i++)
            {
                var handoffKey = retainedHandoffKeys[i];
                if (string.IsNullOrWhiteSpace(handoffKey) || seenCompositeKeys.Contains(handoffKey))
                {
                    continue;
                }

                CompositeDocumentKey.Split(handoffKey, out var parsedAlias, out var parsedDocId);
                if (registryEntries != null &&
                    (registryEntries.TryGetValue(handoffKey, out var regEntry) || registryEntries.TryGetValue(parsedDocId, out regEntry)) &&
                    regEntry is { IsDeleted: true })
                {
                    continue;
                }

                if (seenCompositeKeys.Add(handoffKey))
                {
                    result.Add(new ShardDocumentCandidateDto(handoffKey, parsedDocId, parsedAlias, null));
                }
            }
        }

        result.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.CompositeKey, right.CompositeKey));
        return result;
    }

    private static async ValueTask<List<ShardDocumentCandidateDto>> CollectOrderedShardCandidatesAsync(
        IDistributedCrdtScope scope,
        CrdtSnapshotPullRequestDto req,
        bool isShardLocal,
        Dictionary<string, IDistributedCrdtDocument> activeByCompositeKey,
        IDictionary<string, CrdtRegistryEntry>? registryEntries,
        IReadOnlyList<string>? retainedHandoffKeys,
        CancellationToken cancellationToken)
    {
        var result = new List<ShardDocumentCandidateDto>();
        var seenCompositeKeys = new HashSet<string>(StringComparer.Ordinal);

        if (req.DocumentIds is { Count: > 0 })
        {
            for (int i = 0; i < req.DocumentIds.Count; i++)
            {
                var rawKey = req.DocumentIds[i];
                if (string.IsNullOrWhiteSpace(rawKey))
                {
                    continue;
                }

                if (activeByCompositeKey.TryGetValue(rawKey, out var activeDoc))
                {
                    if (seenCompositeKeys.Add(rawKey))
                    {
                        result.Add(new ShardDocumentCandidateDto(rawKey, activeDoc.DocumentId, activeDoc.TypeAlias, activeDoc));
                    }
                    continue;
                }

                CompositeDocumentKey.Split(rawKey, out var parsedAlias, out var parsedDocId);
                if (registryEntries != null &&
                    (registryEntries.TryGetValue(rawKey, out var regEntry) || registryEntries.TryGetValue(parsedDocId, out regEntry)) &&
                    regEntry != null)
                {
                    if (regEntry.IsDeleted)
                    {
                        continue;
                    }

                    var cKey = CrdtRegistryEntry.GetRegistryKey(regEntry.TypeAlias, regEntry.DocumentId);
                    if (seenCompositeKeys.Add(cKey))
                    {
                        activeByCompositeKey.TryGetValue(cKey, out var matchedActive);
                        result.Add(new ShardDocumentCandidateDto(cKey, regEntry.DocumentId, regEntry.TypeAlias, matchedActive));
                    }
                }
                else if (seenCompositeKeys.Add(rawKey))
                {
                    result.Add(new ShardDocumentCandidateDto(rawKey, parsedDocId, parsedAlias, null));
                }
            }

            return result;
        }

        foreach (var kvp in activeByCompositeKey)
        {
            if (seenCompositeKeys.Add(kvp.Key))
            {
                result.Add(new ShardDocumentCandidateDto(kvp.Key, kvp.Value.DocumentId, kvp.Value.TypeAlias, kvp.Value));
            }
        }

        if (retainedHandoffKeys is { Count: > 0 } && (isShardLocal || req.IncludeStoredDemotedDocuments))
        {
            for (int i = 0; i < retainedHandoffKeys.Count; i++)
            {
                var handoffKey = retainedHandoffKeys[i];
                if (string.IsNullOrWhiteSpace(handoffKey) || seenCompositeKeys.Contains(handoffKey))
                {
                    continue;
                }

                CompositeDocumentKey.Split(handoffKey, out var parsedAlias, out var parsedDocId);
                if (registryEntries != null &&
                    (registryEntries.TryGetValue(handoffKey, out var regEntry) || registryEntries.TryGetValue(parsedDocId, out regEntry)) &&
                    regEntry is { IsDeleted: true })
                {
                    continue;
                }

                if (seenCompositeKeys.Add(handoffKey))
                {
                    result.Add(new ShardDocumentCandidateDto(handoffKey, parsedDocId, parsedAlias, null));
                }
            }
        }

        if (registryEntries != null && (isShardLocal || req.IncludeStoredDemotedDocuments))
        {
            foreach (var entry in registryEntries.Values)
            {
                if (entry == null || entry.IsDeleted)
                {
                    continue;
                }

                var cKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                if (seenCompositeKeys.Contains(cKey))
                {
                    continue;
                }

                var entryShardId = await scope.Orchestrator.TryGetShardIdAsync(entry.DocumentId, entry.TypeAlias, cancellationToken).ConfigureAwait(false);
                if (string.Equals(entryShardId, req.ShardId, StringComparison.Ordinal) && seenCompositeKeys.Add(cKey))
                {
                    result.Add(new ShardDocumentCandidateDto(cKey, entry.DocumentId, entry.TypeAlias, null));
                }
            }
        }

        result.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.CompositeKey, right.CompositeKey));
        return result;
    }

    private async Task SendSnapshotPullResponseAsync(
        IDirectMessageSender directSender,
        PeerId targetPeerId,
        string responderReplicaId,
        string? wireScopeId,
        CrdtSnapshotPullResponseDto response,
        CancellationToken cancellationToken)
    {
        var resPayload = serializer.SerializeToBytes(response);
        var resWrapper = new CrdtMessageWrapper(
            string.IsNullOrWhiteSpace(response.ShardId) ? "Cluster" : response.ShardId,
            "CrdtSnapshotPullRes",
            resPayload,
            responderReplicaId,
            ScopeId: wireScopeId);
        await directSender.SendDirectAsync(targetPeerId, serializer.SerializeToBytes(resWrapper), cancellationToken).ConfigureAwait(false);
    }

    private bool TryAcquireServingSlot(int maxServing)
    {
        while (true)
        {
            var current = Volatile.Read(ref activeServingSnapshotPulls);
            if (current >= maxServing)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref activeServingSnapshotPulls, current + 1, current) == current)
            {
                return true;
            }
        }
    }

    private void ReleaseServingSlot()
    {
        Interlocked.Decrement(ref activeServingSnapshotPulls);
    }

    private readonly record struct ShardDocumentCandidateDto(
        string CompositeKey,
        string DocumentId,
        string? TypeAlias,
        IDistributedCrdtDocument? ActiveDoc);
}