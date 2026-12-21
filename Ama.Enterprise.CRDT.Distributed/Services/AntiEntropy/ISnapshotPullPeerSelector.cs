namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Selects and scores eligible remote source peers for paged CRDT shard snapshot pulls,
/// preferring departing replicas, balancing active pull lease counts, and verifying scope authorization.
/// </summary>
/// <example>
/// <code>
/// var excluded = new HashSet&lt;string&gt;(StringComparer.Ordinal);
/// var candidate = await peerSelector.SelectBestSourcePeerAsync("shard-0", excluded, cancellationToken);
/// if (candidate.HasValue)
/// {
///     peerSelector.AcquirePeerLease(candidate.Value.ReplicaId);
///     try
///     {
///         // Execute paged shard pull against candidate.Value.PeerId
///     }
///     finally
///     {
///         peerSelector.ReleasePeerLease(candidate.Value.ReplicaId);
///     }
/// }
/// </code>
/// </example>
public interface ISnapshotPullPeerSelector
{
    /// <summary>
    /// Marks a remote CRDT replica as gracefully departing so shard pulls prioritize draining it first.
    /// </summary>
    /// <param name="peerReplicaId">The remote replica identifier.</param>
    void MarkPeerDeparting(string peerReplicaId);

    /// <summary>
    /// Determines whether the specified remote replica has been marked as gracefully departing.
    /// </summary>
    /// <param name="peerReplicaId">The remote replica identifier.</param>
    /// <returns><see langword="true"/> if the replica is marked as departing; otherwise, <see langword="false"/>.</returns>
    bool IsPeerDeparting(string peerReplicaId);

    /// <summary>
    /// Increments the active snapshot pull lease counter for the specified remote replica.
    /// </summary>
    /// <param name="peerReplicaId">The remote replica identifier.</param>
    void AcquirePeerLease(string peerReplicaId);

    /// <summary>
    /// Decrements the active snapshot pull lease counter for the specified remote replica.
    /// </summary>
    /// <param name="peerReplicaId">The remote replica identifier.</param>
    void ReleasePeerLease(string peerReplicaId);

    /// <summary>
    /// Gets the current number of active snapshot pull leases assigned to the specified remote replica.
    /// </summary>
    /// <param name="peerReplicaId">The remote replica identifier.</param>
    /// <returns>The active lease count.</returns>
    int GetActiveLeaseCount(string peerReplicaId);

    /// <summary>
    /// Checks whether any connected tracked peer reports causal state for the specified shard.
    /// </summary>
    /// <param name="shardId">The target shard identifier.</param>
    /// <param name="preloadedTrackedPeers">An optional preloaded snapshot of tracked peer states.</param>
    /// <returns><see langword="true"/> if at least one connected peer reports the shard; otherwise, <see langword="false"/>.</returns>
    bool AnyTrackedPeerReportsShard(
        string shardId,
        IReadOnlyList<TrackedClusterPeerStateDto>? preloadedTrackedPeers = null);

    /// <summary>
    /// Checks whether the local replica's causal state for the specified shard is behind any connected tracked peer.
    /// </summary>
    /// <param name="shardId">The target shard identifier.</param>
    /// <param name="preloadedLocalDvv">An optional preloaded local dotted version vector for the shard.</param>
    /// <param name="preloadedTrackedPeers">An optional preloaded snapshot of tracked peer states.</param>
    /// <returns><see langword="true"/> if the local shard is behind at least one connected peer; otherwise, <see langword="false"/>.</returns>
    bool IsShardBehindAnyTrackedPeer(
        string shardId,
        DottedVersionVector? preloadedLocalDvv = null,
        IReadOnlyList<TrackedClusterPeerStateDto>? preloadedTrackedPeers = null);

    /// <summary>
    /// Selects the highest-priority authorized remote peer whose causal state for <paramref name="shardId"/>
    /// is ahead of the local replica.
    /// </summary>
    /// <param name="shardId">The target shard identifier.</param>
    /// <param name="excludedReplicaIds">Replica identifiers already attempted during the current failover sequence.</param>
    /// <param name="cancellationToken">A token used to cancel the asynchronous operation.</param>
    /// <returns>The selected peer candidate, or <see langword="null"/> if no eligible peer is ahead.</returns>
    ValueTask<SnapshotPullPeerCandidateDto?> SelectBestSourcePeerAsync(
        string shardId,
        IReadOnlySet<string> excludedReplicaIds,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Clears tracked departing peer markers and active peer lease counts.
    /// </summary>
    void Clear();
}