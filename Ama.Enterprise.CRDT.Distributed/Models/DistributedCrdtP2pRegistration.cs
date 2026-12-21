namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Maps a P2P mesh identifier to a local CRDT replica identifier.
/// </summary>
/// <param name="MeshId">The P2P mesh identifier.</param>
/// <param name="ReplicaId">The local CRDT replica identifier bound to the mesh.</param>
public sealed record DistributedCrdtP2pRegistration(string MeshId, string ReplicaId);