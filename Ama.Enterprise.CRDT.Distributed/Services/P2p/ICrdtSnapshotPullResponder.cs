namespace Ama.Enterprise.CRDT.Distributed.Services.P2p;

using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Handles inbound <c>CrdtSnapshotPullReq</c> RPC requests with sender-side concurrency admission control
/// and bounded document/byte pagination.
/// </summary>
/// <example>
/// <code>
/// public async Task HandlePullRequestAsync(
///     ICrdtSnapshotPullResponder responder,
///     IDistributedCrdtScope scope,
///     CrdtMessageWrapper wrapper,
///     PeerId senderId,
///     CancellationToken cancellationToken)
/// {
///     await responder.ProcessSnapshotPullRequestAsync(
///         scope,
///         "cluster-mesh",
///         wrapper,
///         senderId,
///         scope.ReplicaId,
///         wireScopeId: null,
///         cancellationToken);
/// }
/// </code>
/// </example>
public interface ICrdtSnapshotPullResponder
{
    /// <summary>
    /// Gets the number of snapshot pull requests currently being served by this node.
    /// </summary>
    int ActiveServingPullCount { get; }

    /// <summary>
    /// Validates scope authorization, applies admission control, assembles a single page of serialized
    /// shard document snapshots, and dispatches a <c>CrdtSnapshotPullRes</c> response to the requester.
    /// </summary>
    /// <param name="scope">The resolved local CRDT scope handling the request.</param>
    /// <param name="meshId">The identifier of the P2P mesh on which the request arrived.</param>
    /// <param name="wrapper">The inbound CRDT message wrapper containing the pull request payload.</param>
    /// <param name="senderId">The network identifier of the requesting peer.</param>
    /// <param name="responderReplicaId">The replica identifier of the local responder scope.</param>
    /// <param name="wireScopeId">The optional logical scope identifier to stamp on the wire response.</param>
    /// <param name="cancellationToken">A token used to cancel the asynchronous operation.</param>
    /// <returns>A task that completes once the response has been dispatched.</returns>
    Task ProcessSnapshotPullRequestAsync(
        IDistributedCrdtScope scope,
        string meshId,
        CrdtMessageWrapper wrapper,
        PeerId senderId,
        string responderReplicaId,
        string? wireScopeId,
        CancellationToken cancellationToken = default);
}