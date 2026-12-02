namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

/// <summary>
/// Represents a packed or serialized document buffer whose unpacked representation is managed by an <see cref="ICrdtPackedBufferLruCache"/>.
/// When evicted from the LRU cache, the buffer packs its hot unpacked representation back into its pooled byte array.
/// </summary>
/// <example>
/// <code>
/// public void OnEvict(ICrdtPackedBufferCacheable buffer, long evictedVersion)
/// {
///     buffer.TryEvictFromLruCache(evictedVersion);
/// }
/// </code>
/// </example>
public interface ICrdtPackedBufferCacheable
{
    /// <summary>
    /// Records the monotonic cache generation assigned to this buffer when inserted or promoted in the LRU cache.
    /// </summary>
    /// <param name="version">The monotonic generation version assigned by the cache, or 0 when explicitly removed.</param>
    void OnLruVersionAssigned(long version);

    /// <summary>
    /// Attempts to pack and clear any cached unpacked state when the buffer is still associated with the specified
    /// <paramref name="expectedVersion"/>. If the buffer is currently locked or pinned by an active mutation,
    /// eviction is safely deferred until the active mutation completes.
    /// </summary>
    /// <param name="expectedVersion">The cache generation version that was evicted from the LRU cache.</param>
    void TryEvictFromLruCache(long expectedVersion);

    /// <summary>
    /// Flushes and clears any cached unpacked state (such as <c>CrdtMetadata</c> or the full <c>CrdtDocument</c>)
    /// back into the underlying pooled byte buffer when evicted from the LRU cache.
    /// </summary>
    void EvictUnpackedFromLruCache();
}