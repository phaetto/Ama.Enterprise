namespace Ama.Enterprise.P2p.AspNetCore.Models;

/// <summary>
/// Specifies how ASP.NET Core P2P components host their inbound HTTP endpoints.
/// </summary>
public enum AspNetCoreHostingMode
{
    /// <summary>
    /// Uses the host application's existing ASP.NET Core HTTP pipeline via endpoint mapping extensions such as <c>MapP2pMeshEndpoints()</c>.
    /// </summary>
    Integrated,

    /// <summary>
    /// Starts an internal standalone Kestrel web server dedicated to handling P2P HTTP traffic.
    /// </summary>
    Standalone
}