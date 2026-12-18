namespace Ama.Enterprise.CRDT.Distributed.Services.Observers;

using Ama.Enterprise.CRDT.Distributed.Models;

/// <summary>
/// Observer contract for tracking topological state modifications directly within the CRDT Cluster State Tracker.
/// </summary>
/// <example>
/// <code>
/// public sealed class CustomClusterObserver : IClusterStateObserver
/// {
///     public void OnClusterTopologyChanged()
///     {
///         // Schedule non-blocking background reaction
///     }
/// }
/// </code>
/// </example>
public interface IClusterStateObserver
{
    /// <summary>
    /// Invoked synchronously when the cluster state tracker detects a change in the active replica topology.
    /// Implementations must remain non-blocking and must never perform synchronous cross-stripe waits.
    /// </summary>
    [StripeExecutionContext]
    void OnClusterTopologyChanged();
}