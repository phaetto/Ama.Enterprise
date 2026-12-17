namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Maintains a bounded in-memory registry of recently demoted CRDT shards and their final causal version vectors
/// so new shard owners can pull checkpointed documents from local storage on demand.
/// </summary>
/// <example>
/// <code>
/// var handoffRegistry = scope.ServiceProvider.GetRequiredService&lt;IDemotedShardHandoffRegistry&gt;();
/// handoffRegistry.RecordDemotedShard("shard-1", finalDvv, new[] { "fleet:doc-1" });
/// var advertisedHandoffs = handoffRegistry.GetAvailableHandoffStateSnapshot();
/// </code>
/// </example>
public interface IDemotedShardHandoffRegistry
{
    /// <summary>
    /// Records or merges the final causal version vector and composite document keys for a demoted shard.
    /// </summary>
    /// <param name="shardId">The demoted shard identifier.</param>
    /// <param name="finalDvv">The consistent shard version vector captured after draining and checkpointing demoted documents.</param>
    /// <param name="documentKeys">The composite document keys belonging to the demoted shard.</param>
    /// <example>
    /// <code>
    /// handoffRegistry.RecordDemotedShard("shard-7", shardDvv, new[] { "task:doc-1", "task:doc-2" });
    /// </code>
    /// </example>
    void RecordDemotedShard(string shardId, DottedVersionVector finalDvv, IReadOnlyList<string> documentKeys);

    /// <summary>
    /// Attempts to retrieve the retained handoff metadata for a demoted shard.
    /// </summary>
    /// <param name="shardId">The shard identifier to look up.</param>
    /// <param name="entry">When this method returns, contains a cloned snapshot of the retained handoff entry if found.</param>
    /// <returns><see langword="true"/> if the shard is retained in the handoff registry; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (handoffRegistry.TryGetHandoffShard("shard-7", out var entry))
    /// {
    ///     var keys = entry.DocumentKeys;
    /// }
    /// </code>
    /// </example>
    bool TryGetHandoffShard(string shardId, out DemotedShardHandoffEntryDto entry);

    /// <summary>
    /// Atomically removes and returns the retained handoff metadata for a shard when it returns to local active ownership.
    /// </summary>
    /// <param name="shardId">The shard identifier to remove.</param>
    /// <param name="entry">When this method returns, contains the removed handoff entry if present.</param>
    /// <returns><see langword="true"/> if an entry was removed; otherwise, <see langword="false"/>.</returns>
    /// <example>
    /// <code>
    /// if (handoffRegistry.TryRemoveHandoffShard("shard-7", out var restored))
    /// {
    ///     versionVectorManager.MergeShardState("shard-7", new ShardVersionVectorMap { ["shard-7"] = restored.FinalDvv });
    /// }
    /// </code>
    /// </example>
    bool TryRemoveHandoffShard(string shardId, out DemotedShardHandoffEntryDto entry);

    /// <summary>
    /// Removes a deleted or tombstoned composite document key from a retained handoff shard entry.
    /// </summary>
    /// <param name="shardId">The shard identifier.</param>
    /// <param name="compositeDocumentKey">The composite document key to remove.</param>
    /// <example>
    /// <code>
    /// handoffRegistry.RemoveDocumentKey("shard-7", "task:doc-1");
    /// </code>
    /// </example>
    void RemoveDocumentKey(string shardId, string compositeDocumentKey);

    /// <summary>
    /// Creates a deep-copied <see cref="ShardVersionVectorMap"/> of all retained demoted shards for wire advisories.
    /// </summary>
    /// <returns>A map of demoted shard identifiers to their retained version vectors.</returns>
    /// <example>
    /// <code>
    /// var handoffMap = handoffRegistry.GetAvailableHandoffStateSnapshot();
    /// </code>
    /// </example>
    ShardVersionVectorMap GetAvailableHandoffStateSnapshot();

    /// <summary>
    /// Returns a snapshot list of all currently retained demoted shard entries.
    /// </summary>
    /// <returns>A read-only list of retained handoff entries.</returns>
    /// <example>
    /// <code>
    /// var entries = handoffRegistry.GetAllEntries();
    /// </code>
    /// </example>
    IReadOnlyList<DemotedShardHandoffEntryDto> GetAllEntries();

    /// <summary>
    /// Purges evicted replica identifiers from all retained handoff version vectors.
    /// </summary>
    /// <param name="replicaIds">The evicted replica identifiers to remove.</param>
    /// <example>
    /// <code>
    /// handoffRegistry.EvictReplicas(new[] { "dead-replica-1" });
    /// </code>
    /// </example>
    void EvictReplicas(IReadOnlyList<string> replicaIds);

    /// <summary>
    /// Clears all retained demoted shard entries.
    /// </summary>
    /// <example>
    /// <code>
    /// handoffRegistry.Clear();
    /// </code>
    /// </example>
    void Clear();
}