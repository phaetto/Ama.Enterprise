namespace Ama.Enterprise.P2p.Extensions;

using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Provides a fluent builder for configuring services and transports on a specific P2P mesh identified by <see cref="MeshId"/>.
/// </summary>
/// <example>
/// <code>
/// services.AddP2pMesh("cluster-mesh", mesh =&gt;
/// {
///     mesh.AddGossipNetwork();
///     mesh.AddTcpTransport(options =&gt; options.ListenPort = 9000);
/// });
/// </code>
/// </example>
public interface IP2pMeshBuilder
{
    /// <summary>
    /// Gets the underlying service collection where mesh services are registered.
    /// </summary>
    IServiceCollection Services { get; }

    /// <summary>
    /// Gets the unique identifier for this P2P mesh network.
    /// </summary>
    string MeshId { get; }
}