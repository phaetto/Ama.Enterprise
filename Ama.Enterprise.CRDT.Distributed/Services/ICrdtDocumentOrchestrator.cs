namespace Ama.Enterprise.CRDT.Distributed.Services;

using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.P2p.Models.Core;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Centralized stateless gateway orchestrating multi-document runtime allocations and managing P2P CRDT topology routing while eliminating proxy memory allocations.
/// </summary>
/// <example>
/// <code>
/// await orchestrator.InitializeAsync(cancellationToken);
/// await orchestrator.CreateDocumentAsync("doc-1", nameof(MyState), cancellationToken);
/// var docState = await orchestrator.GetDocumentStateAsync&lt;MyState&gt;("doc-1", cancellationToken);
/// </code>
/// </example>
public interface ICrdtDocumentOrchestrator
{
    /// <summary>
    /// Gets the current initialization lifecycle stage of the orchestrator.
    /// </summary>
    /// <example>
    /// <code>
    /// if (orchestrator.InitializationStage == OrchestratorInitializationStage.Initialized)
    /// {
    ///     // Warmed up
    /// }
    /// </code>
    /// </example>
    OrchestratorInitializationStage InitializationStage { get; }

    /// <summary>
    /// Exposes the global decentralized map managing P2P CRDT topology logic across the cluster.
    /// </summary>
    IDistributedCrdtDocument<CrdtRegistryState> Registry { get; }

    /// <summary>
    /// Bootstraps overarching mapping bounds.
    /// </summary>
    Task InitializeAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets the total number of active local documents managed by the orchestrator, including the system registry document.
    /// </summary>
    /// <example>
    /// <code>
    /// int count = orchestrator.ActiveDocumentCount;
    /// </code>
    /// </example>
    int ActiveDocumentCount => GetActiveDocuments().Count;

    /// <summary>
    /// Iterates across the active owned local document matrix.
    /// </summary>
    IReadOnlyList<IDistributedCrdtDocument> GetActiveDocuments();

    /// <summary>
    /// Enumerates active owned local documents without allocating an intermediate list copy.
    /// </summary>
    /// <param name="includeRegistry">When <see langword="true"/>, yields <see cref="Registry"/> first followed by all active data documents; otherwise, yields only active data documents.</param>
    /// <returns>An enumerable sequence of active local documents.</returns>
    /// <example>
    /// <code>
    /// foreach (var doc in orchestrator.EnumerateActiveDocuments())
    /// {
    ///     await doc.FlushAsync(cancellationToken);
    /// }
    /// </code>
    /// </example>
    IEnumerable<IDistributedCrdtDocument> EnumerateActiveDocuments(bool includeRegistry = true)
    {
        var docs = GetActiveDocuments();
        return includeRegistry ? docs : FilterDataDocuments(docs, Registry);

        static IEnumerable<IDistributedCrdtDocument> FilterDataDocuments(
            IReadOnlyList<IDistributedCrdtDocument> allDocs,
            IDistributedCrdtDocument<CrdtRegistryState>? registry)
        {
            for (int i = 0; i < allDocs.Count; i++)
            {
                var doc = allDocs[i];
                if ((registry != null && ReferenceEquals(doc, registry)) ||
                    string.Equals(doc.DocumentId, Constants.SystemRegistryDocumentId, System.StringComparison.Ordinal))
                {
                    continue;
                }

                yield return doc;
            }
        }
    }

    /// <summary>
    /// Retrieves a typed managed generic instance yielding active states if locally mapped.
    /// </summary>
    IDistributedCrdtDocument<TState>? TryGetLocalDocument<TState>(string documentId) where TState : class, new();

    /// <summary>
    /// Checks whether a document with the specified identifier exists in the cluster, even if it is assigned to a remote shard and not loaded locally.
    /// </summary>
    /// <example>
    /// <code>
    /// bool exists = await orchestrator.DocumentExistsAsync("doc-1", cancellationToken);
    /// </code>
    /// </example>
    ValueTask<bool> DocumentExistsAsync(string documentId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks whether a document with the specified identifier and type alias exists in the cluster, even if it is assigned to a remote shard and not loaded locally.
    /// </summary>
    /// <example>
    /// <code>
    /// bool exists = await orchestrator.DocumentExistsAsync("doc-1", nameof(MyState), cancellationToken);
    /// </code>
    /// </example>
    ValueTask<bool> DocumentExistsAsync(string documentId, string? typeAlias, CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks whether a document of the specified state type and identifier exists in the cluster, even if it is assigned to a remote shard and not loaded locally.
    /// </summary>
    /// <example>
    /// <code>
    /// bool exists = await orchestrator.DocumentExistsAsync&lt;MyState&gt;("doc-1", cancellationToken);
    /// </code>
    /// </example>
    ValueTask<bool> DocumentExistsAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Resolves the shard identifier for a document ID using the registry and cached mappings.
    /// </summary>
    ValueTask<string?> TryGetShardIdAsync(string documentId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Resolves the shard identifier for a specific document ID and type alias using the registry and cached mappings.
    /// </summary>
    ValueTask<string?> TryGetShardIdAsync(string documentId, string? typeAlias, CancellationToken cancellationToken = default);

    /// <summary>
    /// Resolves a local active document or lazily instantiates and promotes it if the local node is an authoritative shard owner and the document is not tombstoned.
    /// </summary>
    [ForbidFromStripeContext]
    ValueTask<IDistributedCrdtDocument?> ResolveOrPromoteLocalDocumentAsync(string documentId, string? typeAlias = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to load a serialized document snapshot directly from local or shared storage without promoting the document into active memory.
    /// Used as a fallback when serving remote read or snapshot requests for recently demoted shards.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The serialized document state bytes, or an empty byte array if not found in storage.</returns>
    ValueTask<byte[]> TryLoadStoredDocumentSnapshotBytesAsync(string documentId, string? typeAlias = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Retrieves the materialized domain data (<typeparamref name="TState"/>) routing across local memory channels or out-of-bound RPC network fetches.
    /// In <see cref="CrdtDocumentResidencyMode.PackedMetadata"/> mode, local reads return the materialized state without unpacking CRDT metadata.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <param name="documentId">The unique document identifier.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The materialized domain data for the document.</returns>
    /// <example>
    /// <code>
    /// var data = await orchestrator.GetDocumentDataAsync&lt;MyState&gt;("doc-1", cancellationToken);
    /// </code>
    /// </example>
    [ForbidFromStripeContext]
    ValueTask<TState> GetDocumentDataAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Retrieves the materialized document state routing across local memory channels or out-of-bound RPC network fetches.
    /// </summary>
    [ForbidFromStripeContext]
    ValueTask<CrdtDocument<TState>> GetDocumentStateAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Forwards an intent directly bounding execution on the remote authoritative shard mapped across the decentralized mesh topology.
    /// </summary>
    [ForbidFromStripeContext]
    Task<bool> ApplyIntentAsync<TState>(string documentId, IOperationIntent intent, string targetProperty, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Forwards an intent directly bounding execution on the remote authoritative shard with the specified delivery mode.
    /// </summary>
    Task<bool> ApplyIntentAsync<TState>(string documentId, IOperationIntent intent, string targetProperty, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Applies a locally generated patch intention resolving structural mutations traversing the local memory channel or remote proxy.
    /// </summary>
    [ForbidFromStripeContext]
    Task ApplyPatchAsync<TState>(string documentId, CrdtPatch patch, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Applies a locally generated patch intention with the specified delivery mode.
    /// </summary>
    Task ApplyPatchAsync<TState>(string documentId, CrdtPatch patch, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default) where TState : class, new();

    /// <summary>
    /// Manually creates mapped distributed state models across the P2P network.
    /// </summary>
    [ForbidFromStripeContext]
    Task CreateDocumentAsync(string documentId, string typeAlias, CancellationToken cancellationToken = default);

    /// <summary>
    /// Manually creates mapped distributed state models across the P2P network with the specified delivery mode.
    /// </summary>
    Task CreateDocumentAsync(string documentId, string typeAlias, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

    /// <summary>
    /// Issues a permanent cluster tombstone.
    /// </summary>
    [ForbidFromStripeContext]
    Task DeleteDocumentAsync(string documentId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Issues a permanent cluster tombstone with the specified delivery mode.
    /// </summary>
    Task DeleteDocumentAsync(string documentId, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

    /// <summary>
    /// Issues a permanent cluster tombstone for a specific document type alias and identifier.
    /// </summary>
    [ForbidFromStripeContext]
    Task DeleteDocumentAsync(string documentId, string typeAlias, CancellationToken cancellationToken = default);

    /// <summary>
    /// Issues a permanent cluster tombstone for a specific document type alias and identifier with the specified delivery mode.
    /// </summary>
    Task DeleteDocumentAsync(string documentId, string typeAlias, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

    /// <summary>
    /// Manually triggers a re-evaluation of the document topology, promoting or demoting dynamically based on the current cluster map.
    /// </summary>
    [ForbidFromStripeContext]
    Task ReevaluateTopologyAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Manually triggers a re-evaluation of the document topology with the specified delivery mode.
    /// </summary>
    Task ReevaluateTopologyAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

    /// <summary>
    /// Ensures the consistent-hash shard ring ownership has been rebalanced for the current peer and cluster topology epoch.
    /// If the ring epoch is already reconciled, completes as an O(1) no-op without scanning the document catalog.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous ring epoch verification or rebalance operation.</returns>
    /// <example>
    /// <code>
    /// await orchestrator.EnsureRingEpochRebalancedAsync(cancellationToken);
    /// </code>
    /// </example>
    [ForbidFromStripeContext]
    Task EnsureRingEpochRebalancedAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Ensures the consistent-hash shard ring ownership has been rebalanced for the current peer and cluster topology epoch using the specified delivery mode.
    /// When <paramref name="deliveryMode"/> is <see cref="IntentDeliveryMode.FireAndForget"/> in sharded mode with a positive stabilization delay,
    /// coalesces rapid topology transitions across the stabilization window before demoting shards.
    /// </summary>
    /// <param name="deliveryMode">The execution delivery mode (<see cref="IntentDeliveryMode.Acknowledged"/> or <see cref="IntentDeliveryMode.FireAndForget"/>).</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous ring epoch verification or rebalance operation.</returns>
    /// <example>
    /// <code>
    /// await orchestrator.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, cancellationToken);
    /// </code>
    /// </example>
    Task EnsureRingEpochRebalancedAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

    /// <summary>
    /// Serializes the current local state and dispatches it directly as a targeted snapshot following an unrecoverable journal truncation gap.
    /// </summary>
    Task ProvideSnapshotAsync(string documentId, string targetReplicaId, PeerId targetPeerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Serializes the current local state for a specific document type and dispatches it directly as a targeted snapshot following an unrecoverable journal truncation gap.
    /// </summary>
    Task ProvideSnapshotAsync(string documentId, string? typeAlias, string targetReplicaId, PeerId targetPeerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Serializes the current local state for a specific document type and dispatches it directly as a targeted snapshot with explicit shard batch metadata.
    /// </summary>
    /// <param name="documentId">The document identifier.</param>
    /// <param name="typeAlias">The optional document type alias.</param>
    /// <param name="targetReplicaId">The target replica identifier.</param>
    /// <param name="targetPeerId">The target network peer identifier.</param>
    /// <param name="shardDocumentIds">The optional list of document keys included in the sender's shard snapshot batch.</param>
    /// <param name="consistentGlobalState">An optional consistent shard version vector map captured for the entire shard batch.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous snapshot dispatch operation.</returns>
    Task ProvideSnapshotAsync(
        string documentId,
        string? typeAlias,
        string targetReplicaId,
        PeerId targetPeerId,
        IReadOnlyList<string>? shardDocumentIds,
        ShardVersionVectorMap? consistentGlobalState = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Dispatches a targeted point-to-point synchronization request mapping peer topologies extracting random active peers internally.
    /// </summary>
    Task DispatchAntiEntropyStateAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Dispatches a targeted point-to-point synchronization request directly to a specific peer.
    /// </summary>
    Task DispatchAntiEntropyStateAsync(PeerId targetPeerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Dispatches a lightweight topology and system registry state announcement to a newly connected peer
    /// so both peers can register each other's replica identity on the consistent hash ring before evaluating data shard snapshots.
    /// </summary>
    /// <param name="targetPeerId">The target network peer identifier.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous dispatch operation.</returns>
    /// <example>
    /// <code>
    /// await orchestrator.DispatchTopologyAnnouncementAsync(peerNode.Id, cancellationToken);
    /// </code>
    /// </example>
    Task DispatchTopologyAnnouncementAsync(PeerId targetPeerId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Evaluates the current synchronization workload (channel queue depths and estimated version vector delta)
    /// and dispatches a targeted anti-entropy state sync only if the local node is not already busy or overwhelmed.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A workload summary containing the current queue depth and estimated pending sync items.</returns>
    /// <example>
    /// <code>
    /// var workload = await orchestrator.EvaluateAndDispatchAntiEntropyStateAsync(cancellationToken);
    /// </code>
    /// </example>
    Task<CrdtAntiEntropyWorkLoadDto> EvaluateAndDispatchAntiEntropyStateAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Completes the orchestrator command channel and waits for all queued orchestrator commands to finish processing.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous flush operation.</returns>
    [ForbidFromStripeContext]
    Task FlushAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes a compiled Map/Reduce job across all active shards hosting documents of type <typeparamref name="TState"/>
    /// and returns the final reduced result.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <typeparam name="TInput">The serializable input DTO type.</typeparam>
    /// <typeparam name="TAccumulate">The serializable intermediate accumulator DTO type.</typeparam>
    /// <typeparam name="TResult">The final reduced result type.</typeparam>
    /// <param name="input">The input parameters for the Map/Reduce job.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The final reduced result.</returns>
    [ForbidFromStripeContext]
    Task<TResult> ExecuteMapReduceAsync<TState, TInput, TAccumulate, TResult>(
        TInput input,
        CancellationToken cancellationToken = default)
        where TState : class, new();

    /// <summary>
    /// Executes a compiled Map/Reduce job across shards matching the specified <paramref name="scope"/>
    /// and returns the final reduced result with execution diagnostics.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <typeparam name="TInput">The serializable input DTO type.</typeparam>
    /// <typeparam name="TAccumulate">The serializable intermediate accumulator DTO type.</typeparam>
    /// <typeparam name="TResult">The final reduced result type.</typeparam>
    /// <param name="input">The input parameters for the Map/Reduce job.</param>
    /// <param name="scope">The targeting filters and routing mode for the execution.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The final reduced result along with execution diagnostics.</returns>
    [ForbidFromStripeContext]
    Task<CrdtMapReduceResultDto<TResult>> ExecuteMapReduceAsync<TState, TInput, TAccumulate, TResult>(
        TInput input,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken = default)
        where TState : class, new();

    /// <summary>
    /// Executes a compiled cluster query (where <typeparamref name="TResult"/> is both the accumulator and final result)
    /// across all active shards hosting documents of type <typeparamref name="TState"/>.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <typeparam name="TQuery">The serializable query request DTO type.</typeparam>
    /// <typeparam name="TResult">The serializable query result DTO type.</typeparam>
    /// <param name="query">The query parameters.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The combined query result.</returns>
    [ForbidFromStripeContext]
    Task<TResult> QueryClusterAsync<TState, TQuery, TResult>(
        TQuery query,
        CancellationToken cancellationToken = default)
        where TState : class, new();

    /// <summary>
    /// Executes a compiled cluster query across shards matching the specified <paramref name="scope"/>
    /// and returns the reduced result with execution diagnostics.
    /// </summary>
    /// <typeparam name="TState">The CRDT document state type.</typeparam>
    /// <typeparam name="TQuery">The serializable query request DTO type.</typeparam>
    /// <typeparam name="TResult">The serializable query result DTO type.</typeparam>
    /// <param name="query">The query parameters.</param>
    /// <param name="scope">The targeting filters and routing mode for the execution.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The combined query result along with execution diagnostics.</returns>
    [ForbidFromStripeContext]
    Task<CrdtMapReduceResultDto<TResult>> QueryClusterAsync<TState, TQuery, TResult>(
        TQuery query,
        CrdtMapReduceScopeDto scope,
        CancellationToken cancellationToken = default)
        where TState : class, new();
}