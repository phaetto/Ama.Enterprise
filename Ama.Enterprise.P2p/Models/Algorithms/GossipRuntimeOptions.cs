namespace Ama.Enterprise.P2p.Models.Algorithms;

using System;

/// <summary>
/// Represents the normalized runtime gossip parameters evaluated per mesh during rumor-mongering ticks and caching.
/// </summary>
/// <param name="GossipInterval">The interval between periodic outbound gossip rounds.</param>
/// <param name="Fanout">The number of peers selected for each gossip round.</param>
/// <param name="DefaultTimeToLive">The initial hop count assigned to newly broadcast messages.</param>
/// <param name="CacheRetention">The duration for which message entries remain valid in the bounded TTL cache.</param>
/// <param name="MaxCachedItems">The maximum number of entries retained in the per-mesh bounded TTL cache.</param>
/// <param name="MaxOutboundQueueSize">The maximum number of outbound messages buffered between gossip rounds.</param>
public readonly record struct GossipRuntimeOptions(
    TimeSpan GossipInterval,
    int Fanout,
    int DefaultTimeToLive,
    TimeSpan CacheRetention,
    int MaxCachedItems,
    int MaxOutboundQueueSize);