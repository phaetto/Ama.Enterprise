namespace Ama.Enterprise.P2p.Models.Algorithms;

/// <summary>
/// Defines the behavior and explicit target payload mapping of a generic gossip message, enabling advanced push-pull and lifecycle capabilities.
/// </summary>
public enum GossipMessageType : byte
{
    /// <summary>
    /// Standard rumor-mongering application payload broadcast over the active mesh network.
    /// </summary>
    Broadcast = 0,

    /// <summary>
    /// Outbound push digest containing localized active message identifiers to initiate anti-entropy state synchronization.
    /// </summary>
    Digest = 1,

    /// <summary>
    /// Direct targeted pull request requesting missing payloads previously identified via an explicit push digest.
    /// </summary>
    PullRequest = 2,

    /// <summary>
    /// Lightweight point-to-point keepalive heartbeat frame refreshing peer liveness without dispatching application payloads.
    /// </summary>
    Heartbeat = 3,

    /// <summary>
    /// Best-effort graceful disconnect notification instructing remote peers to immediately evict the departing sender from active routing.
    /// </summary>
    Goodbye = 4
}