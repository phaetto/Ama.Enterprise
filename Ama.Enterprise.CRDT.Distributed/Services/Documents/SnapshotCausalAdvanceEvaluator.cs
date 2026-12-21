namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

/// <summary>
/// Stateless helper evaluating whether an incoming CRDT document snapshot advances causal history
/// beyond local document metadata and shard dotted version vectors.
/// </summary>
internal static class SnapshotCausalAdvanceEvaluator
{
    /// <summary>
    /// Determines whether an incoming snapshot contains new causal versions or dots compared to local metadata and shard state.
    /// </summary>
    /// <param name="localMetadata">The local document's CRDT metadata.</param>
    /// <param name="incomingMetadata">The incoming snapshot's CRDT metadata.</param>
    /// <param name="incomingGlobalState">The incoming shard version vector map accompanying the snapshot, if any.</param>
    /// <param name="shardId">The document's shard identifier.</param>
    /// <param name="localScopeReplicaId">The local scope replica identifier used to avoid self-echo false positives on shard DVVs.</param>
    /// <param name="versionVectorManager">Optional shard version vector manager used to lazily read local shard state when needed.</param>
    /// <param name="localShardStateOverride">Optional pre-captured local shard state snapshot.</param>
    /// <returns><see langword="true"/> if the incoming snapshot advances causal state; otherwise, <see langword="false"/>.</returns>
    public static bool HasIncomingSnapshotAdvance(
        CrdtMetadata? localMetadata,
        CrdtMetadata? incomingMetadata,
        ShardVersionVectorMap? incomingGlobalState,
        string shardId,
        string? localScopeReplicaId,
        IShardVersionVectorManager? versionVectorManager = null,
        ShardVersionVectorMap? localShardStateOverride = null)
    {
        if (incomingMetadata is null)
        {
            return false;
        }

        if (localMetadata is null)
        {
            return true;
        }

        var localVector = CreateDottedVersionVectorFromMetadata(localMetadata);
        var incomingVector = CreateDottedVersionVectorFromMetadata(incomingMetadata);

        if (!incomingVector.IsEmpty() &&
            DoesVectorAdvanceOver(localVector, incomingVector, localScopeReplicaId, sanitizeLiveLocalReplica: false))
        {
            return true;
        }

        if (incomingGlobalState is not null)
        {
            if (!string.IsNullOrEmpty(shardId) &&
                incomingGlobalState.TryGetValue(shardId, out var incomingShardDvv) &&
                !incomingShardDvv.IsEmpty())
            {
                var localShardState = localShardStateOverride ?? versionVectorManager?.GetShardSnapshot(shardId);
                var effectiveLocalVector = localShardState is not null && localShardState.TryGetValue(shardId, out var localShardDvv)
                    ? CombineVersionVectors(localShardDvv, localVector)
                    : localVector;

                if (DoesVectorAdvanceOver(effectiveLocalVector, incomingShardDvv, localScopeReplicaId, sanitizeLiveLocalReplica: true))
                {
                    return true;
                }
            }
            else if (incomingVector.IsEmpty() && localVector.IsEmpty())
            {
                foreach (var dvv in incomingGlobalState.Values)
                {
                    if (!dvv.IsEmpty())
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    /// <summary>
    /// Determines whether <paramref name="candidateVector"/> contains any contiguous version or isolated dot strictly ahead of <paramref name="baselineVector"/>.
    /// </summary>
    /// <param name="baselineVector">The local baseline dotted version vector.</param>
    /// <param name="candidateVector">The incoming candidate dotted version vector.</param>
    /// <param name="localScopeReplicaId">The local scope replica identifier.</param>
    /// <param name="sanitizeLiveLocalReplica">When <see langword="true"/>, ignores entries for <paramref name="localScopeReplicaId"/> if already active locally.</param>
    /// <returns><see langword="true"/> if the candidate advances over the baseline; otherwise, <see langword="false"/>.</returns>
    public static bool DoesVectorAdvanceOver(
        DottedVersionVector baselineVector,
        DottedVersionVector candidateVector,
        string? localScopeReplicaId,
        bool sanitizeLiveLocalReplica)
    {
        ArgumentNullException.ThrowIfNull(baselineVector);
        ArgumentNullException.ThrowIfNull(candidateVector);

        foreach (var kvp in candidateVector.Versions)
        {
            if (kvp.Value <= 0)
            {
                continue;
            }

            var localVer = baselineVector.Versions.TryGetValue(kvp.Key, out var lv) ? lv : 0L;
            if (sanitizeLiveLocalReplica &&
                localVer > 0 &&
                !string.IsNullOrEmpty(localScopeReplicaId) &&
                string.Equals(kvp.Key, localScopeReplicaId, StringComparison.Ordinal))
            {
                continue;
            }

            if (kvp.Value > localVer)
            {
                return true;
            }
        }

        foreach (var kvp in candidateVector.Dots)
        {
            var localVer = baselineVector.Versions.TryGetValue(kvp.Key, out var lv) ? lv : 0L;
            if (sanitizeLiveLocalReplica &&
                localVer > 0 &&
                !string.IsNullOrEmpty(localScopeReplicaId) &&
                string.Equals(kvp.Key, localScopeReplicaId, StringComparison.Ordinal))
            {
                continue;
            }

            baselineVector.Dots.TryGetValue(kvp.Key, out var localDots);

            foreach (var dot in kvp.Value)
            {
                if (dot > localVer && (localDots is null || !localDots.Contains(dot)))
                {
                    return true;
                }
            }
        }

        return false;
    }

    /// <summary>
    /// Combines two dotted version vectors into their upper-bound union, pruning dots superseded by contiguous version maxima.
    /// </summary>
    /// <param name="primary">The first dotted version vector.</param>
    /// <param name="secondary">The second dotted version vector.</param>
    /// <returns>A new merged <see cref="DottedVersionVector"/>.</returns>
    public static DottedVersionVector CombineVersionVectors(DottedVersionVector primary, DottedVersionVector secondary)
    {
        ArgumentNullException.ThrowIfNull(primary);
        ArgumentNullException.ThrowIfNull(secondary);

        var versions = new Dictionary<string, long>(StringComparer.Ordinal);
        if (primary.Versions is not null)
        {
            foreach (var kvp in primary.Versions)
            {
                if (kvp.Value > 0)
                {
                    versions[kvp.Key] = kvp.Value;
                }
            }
        }

        if (secondary.Versions is not null)
        {
            foreach (var kvp in secondary.Versions)
            {
                if (kvp.Value > 0 && (!versions.TryGetValue(kvp.Key, out var cur) || kvp.Value > cur))
                {
                    versions[kvp.Key] = kvp.Value;
                }
            }
        }

        var dots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
        MergeDotsAboveVersion(primary.Dots, versions, dots);
        MergeDotsAboveVersion(secondary.Dots, versions, dots);

        return new DottedVersionVector(versions, dots);
    }

    /// <summary>
    /// Materializes a <see cref="DottedVersionVector"/> from document-level <see cref="CrdtMetadata"/> contiguous versions and seen exceptions.
    /// </summary>
    /// <param name="metadata">The CRDT metadata to convert.</param>
    /// <returns>A <see cref="DottedVersionVector"/> representing the document's causal state.</returns>
    public static DottedVersionVector CreateDottedVersionVectorFromMetadata(CrdtMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);

        var versions = metadata.VersionVector is not null && metadata.VersionVector.Count > 0
            ? new Dictionary<string, long>(metadata.VersionVector, StringComparer.Ordinal)
            : new Dictionary<string, long>(StringComparer.Ordinal);

        var dots = new Dictionary<string, ISet<long>>(StringComparer.Ordinal);
        if (metadata.SeenExceptions is not null && metadata.SeenExceptions.Count > 0)
        {
            foreach (var op in metadata.SeenExceptions)
            {
                if (!string.IsNullOrEmpty(op.ReplicaId) && op.Clock > 0)
                {
                    if (!dots.TryGetValue(op.ReplicaId, out var dotSet))
                    {
                        dotSet = new HashSet<long>();
                        dots[op.ReplicaId] = dotSet;
                    }

                    dotSet.Add(op.Clock);
                }
            }
        }

        return new DottedVersionVector(versions, dots);
    }

    private static void MergeDotsAboveVersion(
        IDictionary<string, ISet<long>>? sourceDots,
        Dictionary<string, long> maxVersions,
        Dictionary<string, ISet<long>> targetDots)
    {
        if (sourceDots is null)
        {
            return;
        }

        foreach (var kvp in sourceDots)
        {
            if (kvp.Value is null || kvp.Value.Count == 0)
            {
                continue;
            }

            var maxVer = maxVersions.TryGetValue(kvp.Key, out var v) ? v : 0L;
            foreach (var dot in kvp.Value)
            {
                if (dot > maxVer)
                {
                    if (!targetDots.TryGetValue(kvp.Key, out var set))
                    {
                        set = new HashSet<long>();
                        targetDots[kvp.Key] = set;
                    }

                    set.Add(dot);
                }
            }
        }
    }
}