namespace Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Registers a local CRDT replica identifier to be initialized at startup.
/// </summary>
/// <param name="ReplicaId">The local CRDT replica identifier.</param>
public sealed record DistributedCrdtReplicaRegistration(string ReplicaId);