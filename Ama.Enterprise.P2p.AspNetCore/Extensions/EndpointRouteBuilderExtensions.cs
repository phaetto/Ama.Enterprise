namespace Ama.Enterprise.P2p.AspNetCore.Extensions;

using System;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Ama.Enterprise.P2p.AspNetCore.Services;
using Ama.Enterprise.P2p.AspNetCore.Services.Discovery;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Extension methods for mapping inbound ASP.NET Core endpoints used by P2P meshes.
/// </summary>
public static class EndpointRouteBuilderExtensions
{
    /// <summary>
    /// Maps the HTTP POST endpoint that receives P2P mesh transport messages.
    /// </summary>
    /// <param name="endpoints">The route builder to add the endpoint to.</param>
    /// <param name="routePrefix">The base URL path prefix for the endpoint. Defaults to <c>"/ama-enterprise/p2p-mesh"</c>.</param>
    /// <returns>An <see cref="IEndpointConventionBuilder"/> for further endpoint configuration.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="endpoints"/> is <see langword="null"/>.</exception>
    public static IEndpointConventionBuilder MapP2pMeshEndpoints(this IEndpointRouteBuilder endpoints, string routePrefix = "/ama-enterprise/p2p-mesh")
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        var pattern = $"{routePrefix.TrimEnd('/')}/{{meshId}}";

        return endpoints.MapPost(pattern, new RequestDelegate(async context =>
        {
            var meshId = context.GetRouteValue("meshId")?.ToString();
            if (string.IsNullOrEmpty(meshId))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            var dispatcher = context.RequestServices.GetRequiredService<IHttpInboundDispatcher>();
            var incomingVersion = context.Request.Headers["X-P2P-Protocol-Version"].ToString();
            
            var result = await dispatcher.ProcessPayloadAsync(meshId, incomingVersion, context.Request.Body, context.RequestAborted).ConfigureAwait(false);

            context.Response.StatusCode = result switch
            {
                HttpPayloadProcessResult.Success => StatusCodes.Status202Accepted,
                HttpPayloadProcessResult.BadRequest => StatusCodes.Status400BadRequest,
                HttpPayloadProcessResult.Forbidden => StatusCodes.Status403Forbidden,
                HttpPayloadProcessResult.UnsupportedVersion => StatusCodes.Status505HttpVersionNotsupported,
                HttpPayloadProcessResult.ServiceUnavailable => StatusCodes.Status503ServiceUnavailable,
                HttpPayloadProcessResult.InternalServerError => StatusCodes.Status500InternalServerError,
                _ => StatusCodes.Status500InternalServerError
            };
        }));
    }

    /// <summary>
    /// Maps the HTTP POST endpoint that handles inbound peer handshake requests.
    /// </summary>
    /// <param name="endpoints">The route builder to add the endpoint to.</param>
    /// <param name="routePrefix">The base URL path prefix for the endpoint. Defaults to <c>"/ama-enterprise/p2p-handshake"</c>.</param>
    /// <returns>An <see cref="IEndpointConventionBuilder"/> for further endpoint configuration.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="endpoints"/> is <see langword="null"/>.</exception>
    public static IEndpointConventionBuilder MapP2pMeshHandshakes(this IEndpointRouteBuilder endpoints, string routePrefix = "/ama-enterprise/p2p-handshake")
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        var pattern = $"{routePrefix.TrimEnd('/')}/{{meshId}}";

        return endpoints.MapPost(pattern, new RequestDelegate(async context =>
        {
            var meshId = context.GetRouteValue("meshId")?.ToString();
            if (string.IsNullOrEmpty(meshId))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            var handshaker = context.RequestServices.GetKeyedService<IPeerHandshaker>(meshId) as AspNetCorePeerHandshaker;
            if (handshaker is not null)
            {
                await handshaker.HandleHandshakeRequestAsync(context).ConfigureAwait(false);
            }
            else
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
            }
        }));
    }

    /// <summary>
    /// Maps the HTTP POST endpoint that handles inbound peer discovery requests.
    /// </summary>
    /// <param name="endpoints">The route builder to add the endpoint to.</param>
    /// <param name="routePrefix">The base URL path prefix for the endpoint. Defaults to <c>"/ama-enterprise/p2p-discovery"</c>.</param>
    /// <returns>An <see cref="IEndpointConventionBuilder"/> for further endpoint configuration.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="endpoints"/> is <see langword="null"/>.</exception>
    public static IEndpointConventionBuilder MapP2pMeshDiscovery(this IEndpointRouteBuilder endpoints, string routePrefix = "/ama-enterprise/p2p-discovery")
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        var pattern = $"{routePrefix.TrimEnd('/')}/{{meshId}}";

        return endpoints.MapPost(pattern, new RequestDelegate(async context =>
        {
            var meshId = context.GetRouteValue("meshId")?.ToString();
            if (string.IsNullOrEmpty(meshId))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            var discovery = context.RequestServices.GetKeyedService<IPeerDiscovery>(meshId) as AspNetCorePeerDiscovery;
            if (discovery is not null)
            {
                await discovery.HandleDiscoveryRequestAsync(context).ConfigureAwait(false);
            }
            else
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
            }
        }));
    }
}