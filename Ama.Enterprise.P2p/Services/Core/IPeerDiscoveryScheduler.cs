namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// Schedules adaptive exponential-backoff peer discovery polling for a P2P mesh and wakes immediately when active peers depart.
/// </summary>
/// <example>
/// <code>
/// var scheduler = serviceProvider.GetRequiredKeyedService&lt;IPeerDiscoveryScheduler&gt;("cluster-mesh");
/// await scheduler.StartAsync(cancellationToken);
///
/// // Trigger an immediate discovery pass without waiting for the current backoff delay:
/// scheduler.SignalWakeUp();
///
/// await scheduler.StopAsync(cancellationToken);
/// </code>
/// </example>
public interface IPeerDiscoveryScheduler : IPeerTopologyObserver, IDisposable
{
    /// <summary>
    /// Starts the passive discovery listener and launches the background adaptive discovery polling loop if discovery is configured.
    /// </summary>
    /// <param name="cancellationToken">A token used to cancel startup or terminate the discovery loop.</param>
    /// <returns>A task that completes once the discovery listener and polling loop have started.</returns>
    Task StartAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Stops the background discovery polling loop and waits for any in-flight discovery probe to complete.
    /// </summary>
    /// <param name="cancellationToken">A token used to observe shutdown cancellation.</param>
    /// <returns>A task that completes once background polling has stopped.</returns>
    Task StopPollingAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Stops both the background discovery polling loop and the passive discovery listener.
    /// </summary>
    /// <param name="cancellationToken">A token used to observe shutdown cancellation.</param>
    /// <returns>A task that completes once polling and passive discovery listening have stopped.</returns>
    Task StopAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Interrupts any active backoff delay so the discovery loop runs a fresh probe immediately at its base interval.
    /// </summary>
    void SignalWakeUp();
}