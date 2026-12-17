namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ama.CRDT.Models;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Message containing the causal state (DottedVersionVector) of a replica across active and retained handoff shards,
/// used for Anti-Entropy exchanges, topology identity announcements, and pull-coordination advisories.
/// </summary>
public sealed record CrdtStateSyncMessage(
    string ReplicaId,
    ShardVersionVectorMap State,
    bool IsTopologyAnnouncementOnly = false,
    bool IsPartialShardSelection = false,
    bool RequestIdentityReply = false,
    bool IsAdvisoryReply = false,
    ShardVersionVectorMap? AvailableHandoffState = null,
    bool IsDepartingNode = false) : IEquatable<CrdtStateSyncMessage>, IExtensibleDistributedPayload
{
    /// <inheritdoc />
    [JsonExtensionData]
    public IDictionary<string, JsonElement>? JsonExtensionData { get; set; }

    /// <inheritdoc />
    [JsonIgnore]
    public IList<ReadOnlyMemory<byte>>? BinaryExtensionData { get; set; }

    /// <inheritdoc />
    public bool Equals(CrdtStateSyncMessage? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;

        return string.Equals(ReplicaId, other.ReplicaId, StringComparison.Ordinal) &&
               AreShardMapsEqual(State, other.State) &&
               IsTopologyAnnouncementOnly == other.IsTopologyAnnouncementOnly &&
               IsPartialShardSelection == other.IsPartialShardSelection &&
               RequestIdentityReply == other.RequestIdentityReply &&
               IsAdvisoryReply == other.IsAdvisoryReply &&
               AreShardMapsEqual(AvailableHandoffState, other.AvailableHandoffState) &&
               IsDepartingNode == other.IsDepartingNode;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(
            ReplicaId,
            State?.Count ?? 0,
            IsTopologyAnnouncementOnly,
            IsPartialShardSelection,
            RequestIdentityReply,
            IsAdvisoryReply,
            AvailableHandoffState?.Count ?? 0,
            IsDepartingNode);
    }

    private static bool AreShardMapsEqual(ShardVersionVectorMap? left, ShardVersionVectorMap? right)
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
}