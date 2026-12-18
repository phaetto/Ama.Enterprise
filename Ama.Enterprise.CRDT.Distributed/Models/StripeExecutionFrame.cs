namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Captures the immutable execution lineage frame for a command actively running on a worker stripe
/// inside <see cref="Services.Commands.IDocumentCommandStripePool"/>.
/// </summary>
/// <param name="StripeIndex">The zero-based worker stripe index owning the active execution context, or <c>-1</c> if detached.</param>
/// <param name="SpawnDepth">The zero-based command cascade depth (<c>0</c> for externally enqueued commands, incremented for each nested follow-up command).</param>
/// <param name="CommandType">The command type currently executing on the stripe.</param>
/// <param name="TargetDocumentId">The target document identifier being processed.</param>
/// <param name="TargetShardId">The target shard identifier being processed.</param>
/// <param name="IsInsideObserverCallback">Indicates whether execution is currently inside a synchronous or awaited observer notification callback.</param>
/// <param name="ScopeReplicaId">The composite replica scope identifier owning the target.</param>
/// <param name="ParentLineage">The formatted ancestor command lineage chain when <paramref name="SpawnDepth"/> is greater than zero.</param>
public readonly record struct StripeExecutionFrame(
    int StripeIndex,
    int SpawnDepth,
    DocumentCommandType CommandType,
    string TargetDocumentId,
    string TargetShardId,
    bool IsInsideObserverCallback = false,
    string ScopeReplicaId = "",
    string? ParentLineage = null) : IEquatable<StripeExecutionFrame>
{
    /// <summary>
    /// Formats a concise diagnostic summary of this execution frame including any ancestor lineage.
    /// </summary>
    /// <returns>A human-readable string describing the frame and its spawn chain.</returns>
    public string FormatLineageChain()
    {
        var current = FormatSingleFrame();
        return string.IsNullOrEmpty(ParentLineage)
            ? current
            : $"{ParentLineage} -> {current}";
    }

    /// <summary>
    /// Formats a concise single-node representation of this execution frame without ancestor history.
    /// </summary>
    /// <returns>A human-readable representation of this single execution frame.</returns>
    public string FormatSingleFrame()
    {
        return $"[Stripe={StripeIndex}, Depth={SpawnDepth}, Cmd={CommandType}, Doc='{TargetDocumentId}', Shard='{TargetShardId}', Scope='{ScopeReplicaId}', Observer={IsInsideObserverCallback}]";
    }
}