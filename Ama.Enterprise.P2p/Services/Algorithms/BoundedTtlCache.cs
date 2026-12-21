namespace Ama.Enterprise.P2p.Services.Algorithms;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;

/// <summary>
/// Thread-safe bounded cache with monotonic time-to-live (TTL) expiration and FIFO capacity eviction.
/// Keeps hot-path lookups lock-free while serializing queue eviction and expiration sweeps.
/// </summary>
/// <typeparam name="TKey">The non-nullable cache key type.</typeparam>
/// <typeparam name="TValue">The cached value type.</typeparam>
public sealed class BoundedTtlCache<TKey, TValue>
    where TKey : notnull
{
    private static readonly TimeSpan DefaultRetention = TimeSpan.FromSeconds(30);

    private readonly ConcurrentDictionary<TKey, CacheEntry> entries;
    private readonly ConcurrentQueue<TKey> insertionOrder = new();
    private readonly TimeProvider timeProvider;
    private readonly Lock evictionLock = new();

    /// <summary>
    /// Initializes a new instance of the <see cref="BoundedTtlCache{TKey, TValue}"/> class.
    /// </summary>
    /// <param name="comparer">An optional key equality comparer.</param>
    /// <param name="timeProvider">An optional monotonic time provider; defaults to <see cref="TimeProvider.System"/>.</param>
    public BoundedTtlCache(IEqualityComparer<TKey>? comparer = null, TimeProvider? timeProvider = null)
    {
        this.entries = new ConcurrentDictionary<TKey, CacheEntry>(comparer ?? EqualityComparer<TKey>.Default);
        this.timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Gets the current number of entries stored in the cache.
    /// </summary>
    public int Count => entries.Count;

    /// <summary>
    /// Determines whether the cache currently contains the specified key.
    /// </summary>
    /// <param name="key">The key to locate.</param>
    /// <returns><see langword="true"/> if the key exists in the cache; otherwise, <see langword="false"/>.</returns>
    public bool ContainsKey(TKey key)
    {
        ArgumentNullException.ThrowIfNull(key);
        return entries.ContainsKey(key);
    }

    /// <summary>
    /// Attempts to retrieve the value associated with the specified key.
    /// </summary>
    /// <param name="key">The key to locate.</param>
    /// <param name="value">When this method returns, contains the cached value if found; otherwise, the default value.</param>
    /// <returns><see langword="true"/> if the key was found; otherwise, <see langword="false"/>.</returns>
    public bool TryGetValue(TKey key, [MaybeNullWhen(false)] out TValue value)
    {
        ArgumentNullException.ThrowIfNull(key);

        if (entries.TryGetValue(key, out var entry))
        {
            value = entry.Value;
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>
    /// Attempts to insert a key/value pair into the cache, evicting the oldest entries first if <paramref name="maxCapacity"/> is reached.
    /// </summary>
    /// <param name="key">The key to insert.</param>
    /// <param name="value">The value to associate with the key.</param>
    /// <param name="maxCapacity">The maximum allowed entries before oldest entries are evicted. Values less than or equal to zero disable capacity eviction.</param>
    /// <returns><see langword="true"/> if the key was newly added; <see langword="false"/> if the key already existed.</returns>
    public bool TryAdd(TKey key, TValue value, int maxCapacity)
    {
        ArgumentNullException.ThrowIfNull(key);

        if (entries.ContainsKey(key))
        {
            return false;
        }

        if (maxCapacity > 0 && entries.Count >= maxCapacity)
        {
            EvictToCapacity(maxCapacity);
        }

        var entry = new CacheEntry(value, timeProvider.GetTimestamp());
        if (!entries.TryAdd(key, entry))
        {
            return false;
        }

        insertionOrder.Enqueue(key);

        if (maxCapacity > 0 && entries.Count > maxCapacity)
        {
            EvictToCapacity(maxCapacity + 1);
        }

        return true;
    }

    /// <summary>
    /// Evicts entries whose monotonic age has reached or exceeded the specified <paramref name="retention"/> window.
    /// </summary>
    /// <param name="retention">The retention window; falls back to 30 seconds when less than or equal to <see cref="TimeSpan.Zero"/>.</param>
    /// <returns>The number of expired entries removed during the sweep.</returns>
    public int PruneExpired(TimeSpan retention)
    {
        if (entries.IsEmpty && insertionOrder.IsEmpty)
        {
            return 0;
        }

        var effectiveRetention = retention > TimeSpan.Zero ? retention : DefaultRetention;
        var nowTimestamp = timeProvider.GetTimestamp();
        var removedCount = 0;

        lock (evictionLock)
        {
            while (insertionOrder.TryPeek(out var oldestKey))
            {
                if (!entries.TryGetValue(oldestKey, out var entry))
                {
                    insertionOrder.TryDequeue(out _);
                    continue;
                }

                if (timeProvider.GetElapsedTime(entry.TimestampTicks, nowTimestamp) >= effectiveRetention)
                {
                    insertionOrder.TryDequeue(out _);
                    if (entries.TryRemove(oldestKey, out _))
                    {
                        removedCount++;
                    }
                }
                else
                {
                    break;
                }
            }
        }

        return removedCount;
    }

    /// <summary>
    /// Returns up to <paramref name="maxCount"/> keys from the cache without snapshotting the entire dictionary.
    /// </summary>
    /// <param name="maxCount">The maximum number of keys to collect.</param>
    /// <returns>An array containing at most <paramref name="maxCount"/> cached keys.</returns>
    public TKey[] TakeKeys(int maxCount)
    {
        if (maxCount <= 0 || entries.IsEmpty)
        {
            return [];
        }

        var capacity = Math.Min(maxCount, Math.Max(1, entries.Count));
        var buffer = new List<TKey>(capacity);

        foreach (var kvp in entries)
        {
            buffer.Add(kvp.Key);
            if (buffer.Count >= maxCount)
            {
                break;
            }
        }

        return buffer.Count == 0 ? [] : buffer.ToArray();
    }

    /// <summary>
    /// Removes all entries from the cache.
    /// </summary>
    public void Clear()
    {
        lock (evictionLock)
        {
            while (insertionOrder.TryDequeue(out _))
            {
            }

            entries.Clear();
        }
    }

    private void EvictToCapacity(int targetCeiling)
    {
        lock (evictionLock)
        {
            while (entries.Count >= targetCeiling && insertionOrder.TryDequeue(out var oldestKey))
            {
                entries.TryRemove(oldestKey, out _);
            }
        }
    }

    private readonly record struct CacheEntry(TValue Value, long TimestampTicks);
}