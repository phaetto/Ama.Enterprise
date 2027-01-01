namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Listens for inbound network traffic and forwards decoded <see cref="IMeshMessage"/> envelopes to the mesh pipeline.
/// </summary>
/// <example>
/// <code>
/// public async Task RunListenerAsync(ITransportListener listener, CancellationToken cancellationToken)
/// {
///     await listener.StartListeningAsync(message =&gt;
///     {
///         Console.WriteLine($"Received message {message.MessageId} on mesh {message.MeshId}.");
///         return Task.CompletedTask;
///     }, cancellationToken);
///
///     Console.WriteLine($"Listener bound on local port {listener.LocalPort}.");
/// }
/// </code>
/// </example>
public interface ITransportListener
{
    /// <summary>
    /// Gets the actual local network port bound by the listener after <see cref="StartListeningAsync"/> completes,
    /// or <c>0</c> when the listener is stopped or does not bind a local network port.
    /// </summary>
    int LocalPort => 0;

    /// <summary>
    /// Starts accepting inbound messages and invokes the callback for each valid message received.
    /// </summary>
    /// <param name="onMessageReceived">The callback invoked when a valid mesh message arrives.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that completes once the listener is bound and running.</returns>
    Task StartListeningAsync(Func<IMeshMessage, Task> onMessageReceived, CancellationToken cancellationToken);

    /// <summary>
    /// Stops accepting inbound messages and releases network listener resources.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task that represents the asynchronous stop operation.</returns>
    Task StopListeningAsync(CancellationToken cancellationToken);
}