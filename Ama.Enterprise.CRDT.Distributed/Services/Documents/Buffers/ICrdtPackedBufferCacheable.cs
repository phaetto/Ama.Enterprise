namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

/// <summary>
/// Represents a packed or serialized document buffer whose unpacked representation is managed by an <see cref="ICrdtPackedBufferLruCache"/>.
/// When evicted from the LRU cache, the buffer packs its hot unpacked representation back into its pooled byte array.
/// </summary>
/// <example>
/// <code>
/// public void OnEvict(ICrdtPackedBufferCacheable buffer)
/// {
///     buffer.EvictUnpackedFromLruCache();
/// }
/// </code>
/// </example>
public interface ICrdtPackedBufferCacheable
{
    /// <summary>
    /// Flushes and clears any cached unpacked state (such as <c>CrdtMetadata</c> or the full <c>CrdtDocument</c>)
    /// back into the underlying pooled byte buffer when evicted from the LRU cache.
    /// </summary>
    void EvictUnpackedFromLruCache();
}