namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;

/// <summary>
/// Represents the aggregated result of dispatching remote Map/Reduce batches across cluster peers.
/// </summary>
/// <typeparam name="TAccumulate">The intermediate accumulator type produced by remote peers.</typeparam>
/// <param name="Accumulators">The intermediate accumulators returned by remote peers.</param>
/// <param name="RemoteDocumentsEvaluated">The total number of documents evaluated across remote peers.</param>
/// <param name="RemotePeersContacted">The number of distinct remote replicas contacted across all attempts.</param>
/// <param name="WasShortCircuited">Indicates whether a remote accumulator triggered early short-circuit termination.</param>
public readonly record struct MapReduceRemoteDispatchOutcomeDto<TAccumulate>(
    IReadOnlyList<TAccumulate> Accumulators,
    int RemoteDocumentsEvaluated,
    int RemotePeersContacted,
    bool WasShortCircuited) : IEquatable<MapReduceRemoteDispatchOutcomeDto<TAccumulate>>
{
    /// <inheritdoc />
    public bool Equals(MapReduceRemoteDispatchOutcomeDto<TAccumulate> other)
    {
        if (RemoteDocumentsEvaluated != other.RemoteDocumentsEvaluated ||
            RemotePeersContacted != other.RemotePeersContacted ||
            WasShortCircuited != other.WasShortCircuited)
        {
            return false;
        }

        if (ReferenceEquals(Accumulators, other.Accumulators))
        {
            return true;
        }

        if (Accumulators is null || other.Accumulators is null || Accumulators.Count != other.Accumulators.Count)
        {
            return false;
        }

        var comparer = EqualityComparer<TAccumulate>.Default;
        for (var i = 0; i < Accumulators.Count; i++)
        {
            if (!comparer.Equals(Accumulators[i], other.Accumulators[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(RemoteDocumentsEvaluated);
        hash.Add(RemotePeersContacted);
        hash.Add(WasShortCircuited);

        if (Accumulators is not null)
        {
            var comparer = EqualityComparer<TAccumulate>.Default;
            for (var i = 0; i < Accumulators.Count; i++)
            {
                var item = Accumulators[i];
                if (item is not null)
                {
                    hash.Add(comparer.GetHashCode(item));
                }
            }
        }

        return hash.ToHashCode();
    }
}