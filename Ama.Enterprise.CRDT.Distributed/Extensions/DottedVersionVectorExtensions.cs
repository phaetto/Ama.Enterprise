namespace Ama.Enterprise.CRDT.Distributed.Extensions;

using System;
using System.Collections.Generic;
using Ama.CRDT.Models;
using Ama.CRDT.Services.Pooling;

/// <summary>
/// Extension methods for inspecting, cloning, and comparing <see cref="DottedVersionVector"/> and <see cref="ShardVersionVectorMap"/> instances.
/// </summary>
public static class DottedVersionVectorExtensions
{
    /// <summary>
    /// Determines whether the specified <see cref="DottedVersionVector"/> has no positive version entries and no recorded dots.
    /// </summary>
    /// <param name="dvv">The version vector to inspect.</param>
    /// <returns><see langword="true"/> if the version vector is null or empty; otherwise, <see langword="false"/>.</returns>
    public static bool IsEmpty(this DottedVersionVector? dvv)
    {
        if (dvv is null)
        {
            return true;
        }

        if (dvv.Versions is not null)
        {
            foreach (var v in dvv.Versions.Values)
            {
                if (v > 0)
                {
                    return false;
                }
            }
        }

        if (dvv.Dots is not null)
        {
            foreach (var dots in dvv.Dots.Values)
            {
                if (dots is { Count: > 0 })
                {
                    return false;
                }
            }
        }

        return true;
    }

    /// <summary>
    /// Creates a deep copy of the specified <see cref="DottedVersionVector"/>, pooling all replica identifier keys.
    /// </summary>
    /// <param name="dvv">The version vector to clone.</param>
    /// <param name="stringPool">Optional string pool used to intern replica identifier keys.</param>
    /// <param name="lockSource">When <see langword="true"/>, acquires a lock on <paramref name="dvv"/> while copying its collections.</param>
    /// <returns>A deep copy of <paramref name="dvv"/>, or an empty vector when <paramref name="dvv"/> is null.</returns>
    public static DottedVersionVector Clone(
        this DottedVersionVector? dvv,
        ICrdtStringPool? stringPool = null,
        bool lockSource = false)
    {
        if (dvv is null)
        {
            return new DottedVersionVector();
        }

        var pool = stringPool ?? CrdtStringPool.Shared;
        if (lockSource)
        {
            lock (dvv)
            {
                return CloneCore(dvv, pool);
            }
        }

        return CloneCore(dvv, pool);
    }

    /// <summary>
    /// Creates a deep copy of the specified <see cref="ShardVersionVectorMap"/>, pooling all shard and replica identifier keys.
    /// </summary>
    /// <param name="source">The shard version vector map to clone.</param>
    /// <param name="stringPool">Optional string pool used to intern shard and replica identifier keys.</param>
    /// <param name="lockVectors">When <see langword="true"/>, acquires a lock on each source <see cref="DottedVersionVector"/> while copying.</param>
    /// <returns>A deep copy of <paramref name="source"/>.</returns>
    public static ShardVersionVectorMap Clone(
        this ShardVersionVectorMap? source,
        ICrdtStringPool? stringPool = null,
        bool lockVectors = false)
    {
        var copy = new ShardVersionVectorMap();
        if (source is null || source.Count == 0)
        {
            return copy;
        }

        var pool = stringPool ?? CrdtStringPool.Shared;
        foreach (var kvp in source)
        {
            copy[pool.GetOrAdd(kvp.Key)] = kvp.Value.Clone(pool, lockVectors);
        }

        return copy;
    }

    /// <summary>
    /// Determines whether two <see cref="ShardVersionVectorMap"/> instances contain identical shard keys and equal version vectors.
    /// </summary>
    /// <param name="left">The first shard version vector map.</param>
    /// <param name="right">The second shard version vector map.</param>
    /// <returns><see langword="true"/> if both maps are equal; otherwise, <see langword="false"/>.</returns>
    public static bool AreEqual(ShardVersionVectorMap? left, ShardVersionVectorMap? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        if (left.Equals(right))
        {
            return true;
        }

        foreach (var kvp in left)
        {
            if (!right.TryGetValue(kvp.Key, out var rightValue) || !Equals(kvp.Value, rightValue))
            {
                return false;
            }
        }

        return true;
    }

    private static DottedVersionVector CloneCore(DottedVersionVector dvv, ICrdtStringPool pool)
    {
        var versionsCount = dvv.Versions?.Count ?? 0;
        var copiedVersions = new Dictionary<string, long>(versionsCount, StringComparer.Ordinal);
        if (versionsCount > 0)
        {
            foreach (var kvp in dvv.Versions!)
            {
                if (kvp.Value > 0)
                {
                    copiedVersions[pool.GetOrAdd(kvp.Key)] = kvp.Value;
                }
            }
        }

        var dotsCount = dvv.Dots?.Count ?? 0;
        var copiedDots = new Dictionary<string, ISet<long>>(dotsCount, StringComparer.Ordinal);
        if (dotsCount > 0)
        {
            foreach (var kvp in dvv.Dots!)
            {
                if (kvp.Value is { Count: > 0 })
                {
                    copiedDots[pool.GetOrAdd(kvp.Key)] = new HashSet<long>(kvp.Value);
                }
            }
        }

        return new DottedVersionVector(copiedVersions, copiedDots);
    }
}