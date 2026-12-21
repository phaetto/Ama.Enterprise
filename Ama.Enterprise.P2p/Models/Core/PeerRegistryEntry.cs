namespace Ama.Enterprise.P2p.Models.Core;

using System;

/// <summary>
/// Represents a registered peer node together with its tracked health status inside a mesh registry.
/// </summary>
/// <param name="Node">The peer identity and data-plane network endpoint.</param>
/// <param name="Status">The current liveness status of the peer.</param>
public readonly record struct PeerRegistryEntry(PeerNode Node, PeerStatus Status) : IEquatable<PeerRegistryEntry>;