namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Service responsible for mapping outbound point-to-point P2P requests to inbound asynchronous responses, providing a generic RPC-like experience.
/// </summary>
public interface IP2pRpcCorrelator
{
    /// <summary>
    /// Registers a pending RPC request and awaits the network response asynchronously.
    /// </summary>
    /// <typeparam name="TResponse">The expected response type to deserialize.</typeparam>
    /// <param name="correlationId">The unique identifier mapping the outbound request.</param>
    /// <param name="timeout">The maximum duration to wait before aborting the request with a <see cref="TimeoutException"/>.</param>
    /// <param name="cancellationToken">A token to observe for early caller cancellation requests.</param>
    /// <returns>A task that represents the asynchronous operation, containing the deserialized response.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="correlationId"/> is <see cref="Guid.Empty"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="timeout"/> is less than or equal to <see cref="TimeSpan.Zero"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when <paramref name="correlationId"/> is already registered or deserialization fails.</exception>
    /// <exception cref="TimeoutException">Thrown when <paramref name="timeout"/> elapses before a response arrives.</exception>
    /// <exception cref="OperationCanceledException">Thrown when <paramref name="cancellationToken"/> is canceled.</exception>
    /// <example>
    /// <code>
    /// var response = await correlator.RegisterRequestAsync&lt;CrdtReadResponseDto&gt;(guid, TimeSpan.FromSeconds(5), token);
    /// </code>
    /// </example>
    Task<TResponse> RegisterRequestAsync<TResponse>(Guid correlationId, TimeSpan timeout, CancellationToken cancellationToken);

    /// <summary>
    /// Resolves a pending RPC request, fulfilling the awaiting task with the inbound payload.
    /// </summary>
    /// <param name="correlationId">The unique identifier extracted from the network envelope.</param>
    /// <param name="payload">The raw unboxed byte payload to be deserialized by the requester.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="correlationId"/> is <see cref="Guid.Empty"/> or <paramref name="payload"/> is empty.</exception>
    void ResolveRequest(Guid correlationId, ReadOnlyMemory<byte> payload);
}