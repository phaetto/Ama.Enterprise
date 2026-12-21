namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Captures optional parent stripe execution metadata and multi-hop lineage for nested commands spawned from an active stripe worker or observer callback.
/// </summary>
public readonly record struct SpawnLineageInfo(
    int ParentStripeIndex,
    DocumentCommandType ParentCommandType,
    string? ParentDocumentId,
    string? ParentShardId,
    string? ParentScopeReplicaId,
    bool ParentWasInsideObserverCallback,
    string? CommandLineage = null) : IEquatable<SpawnLineageInfo>
{
    /// <summary>
    /// Creates a <see cref="SpawnLineageInfo"/> snapshot from the active parent execution frame, deferring multi-hop string formatting until depth 2 or deeper.
    /// </summary>
    /// <param name="parentFrame">The active parent stripe execution frame.</param>
    /// <param name="nextSpawnDepth">The computed spawn depth of the child command.</param>
    /// <returns>The captured spawn lineage metadata.</returns>
    public static SpawnLineageInfo FromParentFrame(in StripeExecutionFrame parentFrame, int nextSpawnDepth)
    {
        return new SpawnLineageInfo(
            ParentStripeIndex: parentFrame.StripeIndex,
            ParentCommandType: parentFrame.CommandType,
            ParentDocumentId: parentFrame.TargetDocumentId,
            ParentShardId: parentFrame.TargetShardId,
            ParentScopeReplicaId: parentFrame.ScopeReplicaId,
            ParentWasInsideObserverCallback: parentFrame.IsInsideObserverCallback,
            CommandLineage: nextSpawnDepth >= 2 ? parentFrame.FormatLineageChain() : null);
    }

    /// <summary>
    /// Formats the ancestor lineage string represented by this structure.
    /// </summary>
    /// <returns>The formatted parent lineage string.</returns>
    public string FormatParentLineage()
    {
        if (CommandLineage is not null)
        {
            return CommandLineage;
        }

        var singleParent = new StripeExecutionFrame(
            StripeIndex: ParentStripeIndex,
            SpawnDepth: 0,
            CommandType: ParentCommandType,
            TargetDocumentId: ParentDocumentId ?? string.Empty,
            TargetShardId: ParentShardId ?? string.Empty,
            IsInsideObserverCallback: ParentWasInsideObserverCallback,
            ScopeReplicaId: ParentScopeReplicaId ?? string.Empty);

        return singleParent.FormatSingleFrame();
    }

    /// <inheritdoc />
    public bool Equals(SpawnLineageInfo other)
    {
        return ParentStripeIndex == other.ParentStripeIndex &&
               ParentCommandType == other.ParentCommandType &&
               string.Equals(ParentDocumentId, other.ParentDocumentId, StringComparison.Ordinal) &&
               string.Equals(ParentShardId, other.ParentShardId, StringComparison.Ordinal) &&
               string.Equals(ParentScopeReplicaId, other.ParentScopeReplicaId, StringComparison.Ordinal) &&
               ParentWasInsideObserverCallback == other.ParentWasInsideObserverCallback &&
               string.Equals(CommandLineage, other.CommandLineage, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(ParentStripeIndex);
        hash.Add(ParentCommandType);
        hash.Add(ParentDocumentId, StringComparer.Ordinal);
        hash.Add(ParentShardId, StringComparer.Ordinal);
        hash.Add(ParentScopeReplicaId, StringComparer.Ordinal);
        hash.Add(ParentWasInsideObserverCallback);
        hash.Add(CommandLineage, StringComparer.Ordinal);
        return hash.ToHashCode();
    }
}