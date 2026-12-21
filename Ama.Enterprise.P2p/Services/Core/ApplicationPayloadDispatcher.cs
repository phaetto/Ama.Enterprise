namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;

/// <summary>
/// Implements the generic application payload dispatcher, routing raw unwrapped payloads to all registered domain handlers.
/// </summary>
public sealed class ApplicationPayloadDispatcher : IApplicationPayloadDispatcher
{
    private readonly IEnumerable<IApplicationPayloadHandler> handlers;
    private readonly ILogger<ApplicationPayloadDispatcher> logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="ApplicationPayloadDispatcher"/> class.
    /// </summary>
    /// <param name="handlers">The registered domain payload handlers.</param>
    /// <param name="logger">The logger instance.</param>
    public ApplicationPayloadDispatcher(
        IEnumerable<IApplicationPayloadHandler> handlers,
        ILogger<ApplicationPayloadDispatcher> logger)
    {
        ArgumentNullException.ThrowIfNull(handlers);
        ArgumentNullException.ThrowIfNull(logger);

        this.handlers = handlers;
        this.logger = logger;
    }

    /// <inheritdoc />
    public async Task DispatchAsync(string meshId, PeerId senderId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        foreach (var handler in handlers)
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                await handler.HandlePayloadAsync(meshId, senderId, payload, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                logger.LogInformation("[{MeshId}] Application payload dispatching was canceled.", meshId);
                throw;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "[{MeshId}] Error occurred in payload handler {HandlerType} while processing.", meshId, handler.GetType().Name);
            }
        }
    }
}