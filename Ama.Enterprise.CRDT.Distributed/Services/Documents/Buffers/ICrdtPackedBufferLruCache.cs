namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

/// <summary>
/// Thread-safe O(1) Least Recently Used (LRU) cache that keeps recently accessed <see cref="ICrdtPackedBufferCacheable"/>
/// document buffers in their unpacked in-memory form and automatically packs cold buffers back into pooled byte arrays upon eviction.
/// </summary>
/// <example>
/// <code>
/// var lruCache = serviceProvider.GetRequiredService&lt;ICrdtPackedBufferLruCache&gt;();
/// lruCache.Touch(packedBuffer);
/// </code>
/// </example>
public interface ICrdtPackedBufferLruCache
{
    /// <summary>
    /// Gets the maximum number of packed/serialized document buffers that can remain unpacked simultaneously.
    /// When 0, caching is disabled and buffers pack immediately on every operation.
    /// </summary>
    int Capacity { get; }

    /// <summary>
    /// Gets the current number of unpacked document buffers tracked in the LRU cache.
    /// </summary>
    int Count { get; }

    /// <summary>
    /// Records an access to the specified buffer, promoting it to the most-recently-used position
    /// and evicting the least-recently-used buffer if <see cref="Capacity"/> is exceeded.
    /// </summary>
    /// <param name="buffer">The cacheable document buffer.</param>
    void Touch(ICrdtPackedBufferCacheable buffer);

    /// <summary>
    /// Removes the specified buffer from the LRU cache without triggering an eviction callback.
    /// </summary>
    /// <param name="buffer">The cacheable document buffer to remove.</param>
    void Remove(ICrdtPackedBufferCacheable buffer);

    /// <summary>
    /// Evicts and packs all currently cached buffers, clearing the LRU cache.
    /// </summary>
    void Clear();
}