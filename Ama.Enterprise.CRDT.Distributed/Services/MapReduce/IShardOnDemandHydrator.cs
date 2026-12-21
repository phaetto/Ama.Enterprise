namespace Ama.Enterprise.CRDT.Distributed.Services.MapReduce;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Detects locally owned CRDT shards whose version vector is still empty behind connected peers
/// and hydrates them on demand before Map/Reduce evaluation.
/// </summary>
/// <example>
/// <code>
/// var cache = new Dictionary&lt;string, bool&gt;(StringComparer.Ordinal);
/// IReadOnlyList&lt;TrackedClusterPeerStateDto&gt;? peers = null;
/// var outcome = await hydrator.EnsureLocalShardHydratedAsync(orchestrator, "shard-1", cache, peers, cancellationToken);
/// if (outcome.IsHydrated)
/// {
///     // Safe to read or promote documents on "shard-1".
/// }
/// </code>
/// </example>
public interface IShardOnDemandHydrator
{
    /// <summary>
    /// Ensures the specified local shard has been hydrated if its local version vector is empty while at least one
    /// connected cluster peer advertises causal state for that shard.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="targetShardId">The target shard identifier to check and hydrate.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns><see langword="true"/> if the shard is hydrated locally or requires no remote pull; otherwise, <see langword="false"/>.</returns>
    ValueTask<bool> EnsureLocalShardHydratedAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string targetShardId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Ensures the specified local shard has been hydrated, reusing a per-execution shard cache and tracked peer snapshot
    /// to avoid repeated cluster state scans across multi-document batches.
    /// </summary>
    /// <param name="orchestrator">The local document orchestrator.</param>
    /// <param name="targetShardId">The target shard identifier to check and hydrate.</param>
    /// <param name="shardHydrationCache">A per-execution cache mapping already-checked shard identifiers to their hydration status.</param>
    /// <param name="trackedPeersSnapshot">An optional pre-captured snapshot of tracked cluster peer states for the current batch.</param>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>A <see cref="ShardHydrationResultDto"/> containing the hydration status and latest peer snapshot.</returns>
    ValueTask<ShardHydrationResultDto> EnsureLocalShardHydratedAsync(
        ICrdtDocumentOrchestrator orchestrator,
        string targetShardId,
        IDictionary<string, bool> shardHydrationCache,
        IReadOnlyList<TrackedClusterPeerStateDto>? trackedPeersSnapshot,
        CancellationToken cancellationToken = default);
}