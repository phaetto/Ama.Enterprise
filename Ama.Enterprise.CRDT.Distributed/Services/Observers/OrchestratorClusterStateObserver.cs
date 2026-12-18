namespace Ama.Enterprise.CRDT.Distributed.Services.Observers;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// Observes cluster state topologies explicitly triggering epoch-guarded and stabilized orchestrator shard ring rebalancing.
/// </summary>
public sealed class OrchestratorClusterStateObserver : IClusterStateObserver
{
    private readonly IServiceProvider serviceProvider;
    private readonly ILogger<OrchestratorClusterStateObserver> logger;

    public OrchestratorClusterStateObserver(
        IServiceProvider serviceProvider,
        ILogger<OrchestratorClusterStateObserver> logger)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public void OnClusterTopologyChanged()
    {
        logger.LogDebug("Cluster state topology change detected. Scheduling epoch-guarded orchestrator shard ring rebalance.");

        try
        {
            // Resolve dynamically to prevent circular dependencies at startup
            // Orchestrator -> ShardDistributionManager -> ClusterStateTracker -> OrchestratorClusterStateObserver -> Orchestrator
            var orchestrator = serviceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            var rebalanceTask = orchestrator.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.FireAndForget, CancellationToken.None);
            if (!rebalanceTask.IsCompletedSuccessfully)
            {
                _ = ObserveRebalanceFailureAsync(rebalanceTask, logger);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to schedule orchestrator shard ring rebalance.");
        }
    }

    private static async Task ObserveRebalanceFailureAsync(Task rebalanceTask, ILogger logger)
    {
        try
        {
            await rebalanceTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to schedule orchestrator shard ring rebalance.");
        }
    }
}