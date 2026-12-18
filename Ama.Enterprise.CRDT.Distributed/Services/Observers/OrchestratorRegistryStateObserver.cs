namespace Ama.Enterprise.CRDT.Distributed.Services.Observers;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// Observes full-state hydration, snapshot merges, or non-delta state changes on the system registry document
/// and triggers catalog-only reconciliation without running ring demotions.
/// </summary>
public sealed class OrchestratorRegistryStateObserver : IDocumentStateObserver<CrdtRegistryState>
{
    private readonly IServiceProvider serviceProvider;
    private readonly ILogger<OrchestratorRegistryStateObserver> logger;

    public OrchestratorRegistryStateObserver(
        IServiceProvider serviceProvider,
        ILogger<OrchestratorRegistryStateObserver> logger)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <inheritdoc />
    public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return Task.CompletedTask;
        }

        try
        {
            var orchestrator = serviceProvider.GetRequiredService<ICrdtDocumentOrchestrator>();
            if (orchestrator.InitializationStage == OrchestratorInitializationStage.Initializing)
            {
                return Task.CompletedTask;
            }

            if (orchestrator is CrdtDocumentOrchestrator concreteOrchestrator)
            {
                return concreteOrchestrator.ReconcileRegistryCatalogAsync(IntentDeliveryMode.FireAndForget, CancellationToken.None);
            }

            return orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.FireAndForget, CancellationToken.None);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to trigger orchestrator registry catalog reconciliation after registry state change on {DocumentId}.", documentId);
            return Task.CompletedTask;
        }
    }
}