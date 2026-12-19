namespace Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;

using System;
using System.Collections.Generic;
using System.Threading;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.Options;

/// <summary>
/// Default O(1) thread-safe implementation of <see cref="ICrdtPackedBufferLruCache"/> backed by a hash table and intrusive doubly-linked list,
/// using monotonic version tokens to prevent stale or concurrent eviction races under heavy multi-stripe load.
/// </summary>
public sealed class CrdtPackedBufferLruCache : ICrdtPackedBufferLruCache
{
    private readonly Lock syncRoot = new();
    private readonly int capacity;
    private readonly Dictionary<ICrdtPackedBufferCacheable, CacheNode> nodeMap;
    private CacheNode? head;
    private CacheNode? tail;
    private long nextVersion;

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
        this.nodeMap = new Dictionary<ICrdtPackedBufferCacheable, CacheNode>(
            capacity > 0 ? Math.Min(capacity, 256) : 0,
            ReferenceEqualityComparer.Instance);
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
        long evictedVersion = 0;

        lock (syncRoot)
        {
            var assignedVersion = ++nextVersion;

            if (nodeMap.TryGetValue(buffer, out var existingNode))
            {
                existingNode.Version = assignedVersion;
                buffer.OnLruVersionAssigned(assignedVersion);

                if (!ReferenceEquals(head, existingNode))
                {
                    DetachNode(existingNode);
                    AttachFirst(existingNode);
                }

                return;
            }

            if (nodeMap.Count >= capacity && tail is { } oldestNode)
            {
                evictedBuffer = oldestNode.Buffer;
                evictedVersion = oldestNode.Version;

                DetachNode(oldestNode);
                nodeMap.Remove(evictedBuffer);

                oldestNode.Buffer = buffer;
                oldestNode.Version = assignedVersion;
                buffer.OnLruVersionAssigned(assignedVersion);

                AttachFirst(oldestNode);
                nodeMap.Add(buffer, oldestNode);
            }
            else
            {
                var newNode = new CacheNode(buffer, assignedVersion);
                buffer.OnLruVersionAssigned(assignedVersion);

                AttachFirst(newNode);
                nodeMap.Add(buffer, newNode);
            }
        }

        evictedBuffer?.TryEvictFromLruCache(evictedVersion);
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
                DetachNode(existingNode);
                buffer.OnLruVersionAssigned(0);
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

        EvictionEntry[] entriesToEvict;

        lock (syncRoot)
        {
            if (nodeMap.Count == 0)
            {
                return;
            }

            entriesToEvict = new EvictionEntry[nodeMap.Count];
            var idx = 0;
            for (var node = head; node != null; node = node.Next)
            {
                entriesToEvict[idx++] = new EvictionEntry(node.Buffer, node.Version);
                node.Previous = null;
            }

            head = null;
            tail = null;
            nodeMap.Clear();
        }

        for (var i = 0; i < entriesToEvict.Length; i++)
        {
            var entry = entriesToEvict[i];
            entry.Buffer.TryEvictFromLruCache(entry.Version);
        }
    }

    private void AttachFirst(CacheNode node)
    {
        node.Previous = null;
        node.Next = head;

        if (head != null)
        {
            head.Previous = node;
        }
        else
        {
            tail = node;
        }

        head = node;
    }

    private void DetachNode(CacheNode node)
    {
        var prev = node.Previous;
        var next = node.Next;

        if (prev != null)
        {
            prev.Next = next;
        }
        else
        {
            head = next;
        }

        if (next != null)
        {
            next.Previous = prev;
        }
        else
        {
            tail = prev;
        }

        node.Previous = null;
        node.Next = null;
    }

    private readonly record struct EvictionEntry(ICrdtPackedBufferCacheable Buffer, long Version);

    private sealed class CacheNode
    {
        public ICrdtPackedBufferCacheable Buffer;
        public long Version;
        public CacheNode? Previous;
        public CacheNode? Next;

        public CacheNode(ICrdtPackedBufferCacheable buffer, long version)
        {
            Buffer = buffer;
            Version = version;
        }
    }
}