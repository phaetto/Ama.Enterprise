namespace Ama.Enterprise.P2p.Services.Discovery;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Discovery;

/// <summary>
/// Resolves DNS SRV records into target hostnames and ports for headless service discovery.
/// </summary>
/// <example>
/// <code>
/// public sealed class StaticSrvResolver : IDnsSrvResolver
/// {
///     public Task&lt;IEnumerable&lt;SrvRecordTarget&gt;&gt; ResolveSrvAsync(string hostname, CancellationToken cancellationToken)
///     {
///         IEnumerable&lt;SrvRecordTarget&gt; targets =
///         [
///             new SrvRecordTarget("node-1.mesh.local", 9001),
///             new SrvRecordTarget("node-2.mesh.local", 9001)
///         ];
///         return Task.FromResult(targets);
///     }
/// }
/// </code>
/// </example>
public interface IDnsSrvResolver
{
    /// <summary>
    /// Queries DNS SRV records for the specified service hostname.
    /// </summary>
    /// <param name="hostname">The DNS SRV hostname to resolve (for example, <c>_p2p._tcp.cluster.local</c>).</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A task containing the resolved SRV target hosts and ports.</returns>
    Task<IEnumerable<SrvRecordTarget>> ResolveSrvAsync(string hostname, CancellationToken cancellationToken);
}