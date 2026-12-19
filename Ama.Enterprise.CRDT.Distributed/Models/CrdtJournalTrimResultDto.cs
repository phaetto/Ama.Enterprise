namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Summarizes the outcome of a coordinated journal trimming pass across a replica scope's tracked shards.
/// </summary>
/// <param name="TrimmedShardCount">The total number of shards trimmed during the pass (including both safe GMVV trims and aggressive threshold trims).</param>
/// <param name="AggressiveTrimShardCount">The number of shards aggressively trimmed up to local bounds because configured journal thresholds were exceeded.</param>
public readonly record struct CrdtJournalTrimResultDto(
    int TrimmedShardCount,
    int AggressiveTrimShardCount) : IEquatable<CrdtJournalTrimResultDto>;