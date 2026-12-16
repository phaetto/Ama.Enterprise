namespace Ama.Enterprise.CRDT.Distributed.Services.Sharding;

/// <summary>
/// Indicates whether a shard distribution manager can use peer registry and cluster state tracker topology epochs
/// to skip redundant ring rebalance evaluations when topology versions have not changed.
/// </summary>
/// <example>
/// <code>
/// public sealed class CustomDistributionDecorator : IShardDistributionManager, IRingEpochGuardedShardDistributionManager
/// {
///     private readonly IShardDistributionManager inner;
///
///     public CustomDistributionDecorator(IShardDistributionManager inner)
///     {
///         this.inner = inner ?? throw new ArgumentNullException(nameof(inner));
///     }
///
///     public bool CanUseRingTopologyEpochGuard =>
///         this.inner is IRingEpochGuardedShardDistributionManager guarded &amp;&amp; guarded.CanUseRingTopologyEpochGuard;
///
///     public ValueTask&lt;bool&gt; IsShardLocalAsync(string shardId, CancellationToken cancellationToken = default) =>
///         this.inner.IsShardLocalAsync(shardId, cancellationToken);
///
///     public ValueTask&lt;IReadOnlyList&lt;string&gt;&gt; GetTargetNodesForShardAsync(string shardId, CancellationToken cancellationToken = default) =>
///         this.inner.GetTargetNodesForShardAsync(shardId, cancellationToken);
/// }
/// </code>
/// </example>
public interface IRingEpochGuardedShardDistributionManager
{
    /// <summary>
    /// Gets a value indicating whether shard ownership changes only when the peer registry or cluster state tracker topology version changes.
    /// </summary>
    bool CanUseRingTopologyEpochGuard { get; }
}