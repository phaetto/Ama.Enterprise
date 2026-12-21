namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Serialization;

/// <summary>
/// Singleton implementation managing pending generic RPC requests and evaluating timeouts decoupled from protocol constraints.
/// </summary>
public sealed class P2pRpcCorrelator : IP2pRpcCorrelator
{
    private readonly ICrdtSerializer serializer;
    private readonly ConcurrentDictionary<Guid, IRpcPendingRequest> pendingRequests = new();

    /// <summary>
    /// Initializes a new instance of the <see cref="P2pRpcCorrelator"/> class.
    /// </summary>
    /// <param name="serializer">The serializer handling AOT network payload bindings.</param>
    public P2pRpcCorrelator(ICrdtSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        this.serializer = serializer;
    }

    /// <inheritdoc />
    public async Task<TResponse> RegisterRequestAsync<TResponse>(Guid correlationId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (correlationId == Guid.Empty)
        {
            throw new ArgumentException("Correlation ID cannot be empty.", nameof(correlationId));
        }

        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        cancellationToken.ThrowIfCancellationRequested();

        var tcs = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var request = new RpcPendingRequest(tcs);

        if (!this.pendingRequests.TryAdd(correlationId, request))
        {
            throw new InvalidOperationException($"A network request with correlation ID {correlationId} is already actively registered.");
        }

        try
        {
            var payload = await tcs.Task.WaitAsync(timeout, cancellationToken).ConfigureAwait(false);

            var response = this.serializer.DeserializeFromBytes<TResponse>(payload.Span);
            return response ?? throw new InvalidOperationException($"Failed to deserialize the RPC response payload into {typeof(TResponse).Name}.");
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException($"The P2P RPC request '{correlationId}' timed out after {timeout.TotalMilliseconds:0.##} ms.", ex);
        }
        finally
        {
            this.pendingRequests.TryRemove(correlationId, out _);
        }
    }

    /// <inheritdoc />
    public void ResolveRequest(Guid correlationId, ReadOnlyMemory<byte> payload)
    {
        if (correlationId == Guid.Empty)
        {
            throw new ArgumentException("Correlation ID cannot be empty.", nameof(correlationId));
        }

        if (payload.IsEmpty)
        {
            throw new ArgumentException("Response payload cannot be empty.", nameof(payload));
        }

        if (this.pendingRequests.TryRemove(correlationId, out var request))
        {
            request.SetResult(payload);
        }
    }

    /// <summary>
    /// Internal interface bridging the generic task completion source without strictly typing the collection.
    /// </summary>
    private interface IRpcPendingRequest
    {
        void SetResult(ReadOnlyMemory<byte> payload);
    }

    /// <summary>
    /// Internal structure encapsulating the task boundary.
    /// </summary>
    private sealed class RpcPendingRequest(TaskCompletionSource<ReadOnlyMemory<byte>> tcs) : IRpcPendingRequest
    {
        public void SetResult(ReadOnlyMemory<byte> payload)
        {
            tcs.TrySetResult(payload);
        }
    }
}