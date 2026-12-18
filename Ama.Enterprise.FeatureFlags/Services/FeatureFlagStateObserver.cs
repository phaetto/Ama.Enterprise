namespace Ama.Enterprise.FeatureFlags.Services;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.FeatureFlags.Models;
using Microsoft.Extensions.Logging;

/// <summary>
/// Observer tracking feature flag distributed state modifications decoupled from the core manager.
/// </summary>
public sealed class FeatureFlagStateObserver : IDocumentStateObserver<FeatureFlagState>
{
    private readonly IFeatureFlagStateObserver[] domainObservers;
    private readonly ILogger<FeatureFlagStateObserver> logger;

    public FeatureFlagStateObserver(
        IEnumerable<IFeatureFlagStateObserver> domainObservers,
        ILogger<FeatureFlagStateObserver> logger)
    {
        ArgumentNullException.ThrowIfNull(domainObservers);
        this.domainObservers = domainObservers as IFeatureFlagStateObserver[] ?? domainObservers.ToArray();
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <inheritdoc />
    public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(documentId) || domainObservers.Length == 0)
        {
            return Task.CompletedTask;
        }

        if (documentId.StartsWith(Constants.FeatureFlagDocumentType + ":", StringComparison.Ordinal))
        {
            ScheduleDetachedDomainNotifications(cancellationToken);
        }

        return Task.CompletedTask;
    }

    private void ScheduleDetachedDomainNotifications(CancellationToken cancellationToken)
    {
        var restoreFlow = false;
        try
        {
            if (!ExecutionContext.IsFlowSuppressed())
            {
                ExecutionContext.SuppressFlow();
                restoreFlow = true;
            }

            _ = Task.Run(async () =>
            {
                for (int i = 0; i < domainObservers.Length; i++)
                {
                    try
                    {
                        await domainObservers[i].OnFeatureFlagsUpdatedAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Error notifying domain feature flag observer decoupled from structural synchronization pipeline.");
                    }
                }
            }, CancellationToken.None);
        }
        finally
        {
            if (restoreFlow)
            {
                ExecutionContext.RestoreFlow();
            }
        }
    }
}