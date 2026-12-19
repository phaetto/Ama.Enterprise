namespace Ama.Enterprise.CRDT.Distributed.Services.P2p;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;

/// <summary>
/// Dispatches direct P2P payloads to individual remote peers with per-peer timeout isolation
/// and failure-detector reporting so a slow or unreachable peer cannot stall healthy peers.
/// </summary>
/// <example>
/// <code>
/// var sent = await peerDispatcher.SendToPeerIsolatedAsync(
///     directSender,
///     peerRegistry,
///     meshId,
///     targetPeer,
///     payloadBytes,
///     timeoutMilliseconds: 5000,
///     useExplicitMeshOverload: true,
///     operationDescription: "relay CrdtPatch",
///     cancellationToken);
/// </code>
/// </example>
public interface IIsolatedPeerDispatcher
{
    /// <summary>
    /// Sends a serialized payload to a single remote peer with an isolated per-peer timeout,
    /// recording send successes or escalating send failures through the mesh's <see cref="IFailureDetector"/>.
    /// </summary>
    /// <param name="directSender">The direct message sender service.</param>
    /// <param name="peerRegistry">The peer registry for status updates or dead-peer eviction.</param>
    /// <param name="meshId">The identifier of the mesh to which the peer belongs.</param>
    /// <param name="targetPeer">The destination peer node.</param>
    /// <param name="payload">The serialized wire payload bytes.</param>
    /// <param name="timeoutMilliseconds">The isolated send timeout in milliseconds.</param>
    /// <param name="useExplicitMeshOverload">When <see langword="true"/>, invokes the explicit mesh-ID overload on <see cref="IDirectMessageSender"/>.</param>
    /// <param name="operationDescription">A short label describing the outbound operation for warning logs.</param>
    /// <param name="cancellationToken">A cancellation token for the caller.</param>
    /// <returns><see langword="true"/> if the payload was dispatched successfully; <see langword="false"/> if the send timed out or faulted and was isolated.</returns>
    Task<bool> SendToPeerIsolatedAsync(
        IDirectMessageSender directSender,
        IPeerRegistry peerRegistry,
        string meshId,
        PeerNode targetPeer,
        byte[] payload,
        int timeoutMilliseconds,
        bool useExplicitMeshOverload,
        string operationDescription,
        CancellationToken cancellationToken = default);
}