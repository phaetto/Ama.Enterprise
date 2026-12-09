namespace Ama.Enterprise.P2p.AspNetCore.Services;

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Routes inbound HTTP P2P payloads from an HTTP host into the matching registered mesh listener.
/// </summary>
/// <remarks>
/// Implementations decode incoming request streams with the mesh's wire encoder, verify protocol version compatibility and mesh ownership,
/// and forward valid messages to the delegate registered for that mesh.
/// </remarks>
/// <example>
/// <code>
/// // Register a listener when a mesh starts up:
/// dispatcher.RegisterListener("orders-mesh", async message =>
/// {
///     await ProcessMeshMessageAsync(message);
/// });
///
/// // Process an incoming HTTP request body for that mesh:
/// var result = await dispatcher.ProcessPayloadAsync(
///     targetMeshId: "orders-mesh",
///     protocolVersionHeader: httpContext.Request.Headers["X-P2P-Protocol-Version"].ToString(),
///     bodyStream: httpContext.Request.Body,
///     cancellationToken: httpContext.RequestAborted);
/// </code>
/// </example>
public interface IHttpInboundDispatcher
{
    /// <summary>
    /// Registers or replaces the inbound message handler for the specified mesh.
    /// </summary>
    /// <param name="meshId">The unique identifier of the target mesh.</param>
    /// <param name="onMessageReceived">The callback invoked whenever a valid message is received for the mesh.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="meshId"/> is null, empty, or whitespace.</exception>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="onMessageReceived"/> is <see langword="null"/>.</exception>
    void RegisterListener(string meshId, Func<IMeshMessage, Task> onMessageReceived);

    /// <summary>
    /// Removes the registered inbound message handler for the specified mesh, if one exists.
    /// </summary>
    /// <param name="meshId">The unique identifier of the mesh to unregister.</param>
    void UnregisterListener(string meshId);

    /// <summary>
    /// Validates, decodes, and forwards an incoming HTTP payload stream to the listener registered for <paramref name="targetMeshId"/>.
    /// </summary>
    /// <param name="targetMeshId">The identifier of the mesh targeted by the HTTP request.</param>
    /// <param name="protocolVersionHeader">The protocol version supplied in the HTTP request headers, if present.</param>
    /// <param name="bodyStream">The stream containing the raw encoded HTTP request body.</param>
    /// <param name="cancellationToken">A token that cancels reading or processing the payload.</param>
    /// <returns>An <see cref="HttpPayloadProcessResult"/> value describing the outcome of processing the payload.</returns>
    Task<HttpPayloadProcessResult> ProcessPayloadAsync(string targetMeshId, string? protocolVersionHeader, Stream bodyStream, CancellationToken cancellationToken);
}