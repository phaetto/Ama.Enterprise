namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Collections.Generic;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.Options;

/// <summary>
/// Default O(1) thread-safe implementation of <see cref="ICrdtPackedBufferLruCache"/> backed by a hash table and doubly-linked list.
/// </summary>
public sealed class CrdtPackedBufferLruCache : ICrdtPackedBufferLruCache
{
    private readonly object syncRoot = new();
    private readonly int capacity;
    private readonly Dictionary<ICrdtPackedBufferCacheable, LinkedListNode<ICrdtPackedBufferCacheable>> nodeMap;
    private readonly LinkedList<ICrdtPackedBufferCacheable> lruList;

    /// <inheritdoc />
    public int Capacity => capacity;

    /// <inheritdoc />
    public int Count
    {
        get
        {
            if (capacity <= 0)
            {
                return 0;
            }

            lock (syncRoot)
            {
                return nodeMap.Count;
            }
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtPackedBufferLruCache"/> class using <see cref="DistributedCrdtOptions"/>.
    /// </summary>
    /// <param name="options">The distributed CRDT options.</param>
    public CrdtPackedBufferLruCache(IOptions<DistributedCrdtOptions> options)
        : this((options ?? throw new ArgumentNullException(nameof(options))).Value.PackedDocumentLruCacheSize)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CrdtPackedBufferLruCache"/> class with an explicit capacity.
    /// </summary>
    /// <param name="capacity">The maximum number of unpacked buffers to retain in the LRU cache.</param>
    public CrdtPackedBufferLruCache(int capacity)
    {
        if (capacity < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "Capacity cannot be negative.");
        }

        this.capacity = capacity;
        this.nodeMap = new Dictionary<ICrdtPackedBufferCacheable, LinkedListNode<ICrdtPackedBufferCacheable>>(
            capacity > 0 ? Math.Min(capacity, 256) : 0,
            ReferenceEqualityComparer.Instance);
        this.lruList = new LinkedList<ICrdtPackedBufferCacheable>();
    }

    /// <inheritdoc />
    public void Touch(ICrdtPackedBufferCacheable buffer)
    {
        ArgumentNullException.ThrowIfNull(buffer);

        if (capacity <= 0)
        {
            return;
        }

        ICrdtPackedBufferCacheable? evictedBuffer = null;

        lock (syncRoot)
        {
            if (nodeMap.TryGetValue(buffer, out var existingNode))
            {
                if (lruList.First != existingNode)
                {
                    lruList.Remove(existingNode);
                    lruList.AddFirst(existingNode);
                }

                return;
            }

            if (nodeMap.Count >= capacity && lruList.Last is { } oldestNode)
            {
                evictedBuffer = oldestNode.Value;
                lruList.RemoveLast();
                nodeMap.Remove(evictedBuffer);

                oldestNode.Value = buffer;
                lruList.AddFirst(oldestNode);
                nodeMap.Add(buffer, oldestNode);
            }
            else
            {
                var newNode = new LinkedListNode<ICrdtPackedBufferCacheable>(buffer);
                lruList.AddFirst(newNode);
                nodeMap.Add(buffer, newNode);
            }
        }

        evictedBuffer?.EvictUnpackedFromLruCache();
    }

    /// <inheritdoc />
    public void Remove(ICrdtPackedBufferCacheable buffer)
    {
        ArgumentNullException.ThrowIfNull(buffer);

        if (capacity <= 0)
        {
            return;
        }

        lock (syncRoot)
        {
            if (nodeMap.Remove(buffer, out var existingNode))
            {
                lruList.Remove(existingNode);
            }
        }
    }

    /// <inheritdoc />
    public void Clear()
    {
        if (capacity <= 0)
        {
            return;
        }

        ICrdtPackedBufferCacheable[] buffersToEvict;

        lock (syncRoot)
        {
            if (nodeMap.Count == 0)
            {
                return;
            }

            buffersToEvict = new ICrdtPackedBufferCacheable[lruList.Count];
            var idx = 0;
            for (var node = lruList.First; node != null; node = node.Next)
            {
                buffersToEvict[idx++] = node.Value;
            }

            lruList.Clear();
            nodeMap.Clear();
        }

        for (var i = 0; i < buffersToEvict.Length; i++)
        {
            buffersToEvict[i].EvictUnpackedFromLruCache();
        }
    }
}