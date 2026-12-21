namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;

/// <summary>
/// Represents the outcome of resolving, reclaiming, or promoting a local CRDT document into active memory.
/// </summary>
/// <param name="Document">The active or newly promoted local document instance, or <see langword="null"/> if the document is tombstoned, unmapped, or owned by a remote shard.</param>
/// <param name="WasNewlyPromoted"><see langword="true"/> if this operation newly added or reclaimed the document into active ownership; otherwise, <see langword="false"/>.</param>
/// <param name="ShardId">The resolved shard identifier for the document when a factory is registered; otherwise, <see langword="null"/>.</param>
public readonly record struct DocumentPromotionResultDto(
    IDistributedCrdtDocument? Document,
    bool WasNewlyPromoted,
    string? ShardId) : IEquatable<DocumentPromotionResultDto>;