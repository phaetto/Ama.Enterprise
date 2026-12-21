namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Generic;
using System.Threading;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Intents;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Specialized <see cref="IDocumentPostMutationHook{TState}"/> for <see cref="CrdtRegistryState"/> that extracts
/// modified document composite keys and routes O(k) delta reconciliation to <see cref="CrdtDocumentOrchestrator"/>.
/// </summary>
internal sealed class RegistryPostMutationHook : IDocumentPostMutationHook<CrdtRegistryState>
{
    private readonly IServiceProvider serviceProvider;
    private CrdtDocumentOrchestrator? cachedConcreteOrchestrator;
    private int concreteOrchestratorResolved;

    /// <summary>
    /// Initializes a new instance of the <see cref="RegistryPostMutationHook"/> class.
    /// </summary>
    /// <param name="serviceProvider">The scoped service provider used to lazily resolve and cache the concrete orchestrator once per scope.</param>
    public RegistryPostMutationHook(IServiceProvider serviceProvider)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
    }

    /// <inheritdoc />
    public DocumentDeltaExtractionResultDto ExtractIntentDelta(
        IOperationIntent? intent,
        string? targetProperty,
        CrdtPatch generatedPatch)
    {
        if (string.Equals(targetProperty, nameof(CrdtRegistryState.Documents), StringComparison.Ordinal) &&
            intent is MapSetIntent { Key: string registryKey } mapSet &&
            !string.IsNullOrWhiteSpace(registryKey))
        {
            var deltaKeys = new List<string>(2) { registryKey };
            if (mapSet.Value is CrdtRegistryEntry entry)
            {
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(entry.TypeAlias, entry.DocumentId);
                if (!string.Equals(compositeKey, registryKey, StringComparison.Ordinal))
                {
                    deltaKeys.Add(compositeKey);
                }
            }

            return new DocumentDeltaExtractionResultDto(true, deltaKeys);
        }

        return ExtractPatchDelta(generatedPatch);
    }

    /// <inheritdoc />
    public DocumentDeltaExtractionResultDto ExtractPatchDelta(CrdtPatch patch)
    {
        var ops = patch.Operations;
        if (ops is null || ops.Count == 0)
        {
            return new DocumentDeltaExtractionResultDto(false, null);
        }

        List<string>? deltaKeys = null;
        for (int i = 0; i < ops.Count; i++)
        {
            var val = ops[i].Value;
            if (val is KeyValuePair<object, object?> kvpObj && kvpObj.Value is CrdtRegistryEntry entryFromObj)
            {
                deltaKeys ??= new List<string>(ops.Count);
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(entryFromObj.TypeAlias, entryFromObj.DocumentId);
                if (kvpObj.Key is string keyStr && !string.IsNullOrWhiteSpace(keyStr))
                {
                    deltaKeys.Add(keyStr);
                    if (!string.Equals(compositeKey, keyStr, StringComparison.Ordinal))
                    {
                        deltaKeys.Add(compositeKey);
                    }
                }
                else
                {
                    deltaKeys.Add(compositeKey);
                }
            }
            else if (val is KeyValuePair<string, CrdtRegistryEntry> kvpTyped && kvpTyped.Value is not null)
            {
                deltaKeys ??= new List<string>(ops.Count);
                var compositeKey = CrdtRegistryEntry.GetRegistryKey(kvpTyped.Value.TypeAlias, kvpTyped.Value.DocumentId);
                if (!string.IsNullOrWhiteSpace(kvpTyped.Key))
                {
                    deltaKeys.Add(kvpTyped.Key);
                    if (!string.Equals(compositeKey, kvpTyped.Key, StringComparison.Ordinal))
                    {
                        deltaKeys.Add(compositeKey);
                    }
                }
                else
                {
                    deltaKeys.Add(compositeKey);
                }
            }
            else if (val is CrdtRegistryEntry directEntry)
            {
                deltaKeys ??= new List<string>(ops.Count);
                deltaKeys.Add(CrdtRegistryEntry.GetRegistryKey(directEntry.TypeAlias, directEntry.DocumentId));
            }
            else
            {
                return new DocumentDeltaExtractionResultDto(false, null);
            }
        }

        return deltaKeys is { Count: > 0 }
            ? new DocumentDeltaExtractionResultDto(true, deltaKeys)
            : new DocumentDeltaExtractionResultDto(false, null);
    }

    /// <inheritdoc />
    [StripeExecutionContext]
    public bool OnPostMutation(
        IReadOnlyList<string>? deltaKeys,
        DocumentPostMutationMode mode,
        bool isFireAndForget)
    {
        var concreteOrchestrator = ResolveConcreteOrchestrator();

        switch (mode)
        {
            case DocumentPostMutationMode.SuppressInternalNotifications:
                if (isFireAndForget && deltaKeys is { Count: > 0 } && concreteOrchestrator is not null)
                {
                    concreteOrchestrator.TryMarkCatalogSynchronized();
                }

                return true;

            case DocumentPostMutationMode.QueueDeltaOnly:
                if (deltaKeys is { Count: > 0 } && concreteOrchestrator is not null)
                {
                    concreteOrchestrator.QueueRegistryDeltaKeys(deltaKeys);
                }

                return true;

            default:
                if (deltaKeys is { Count: > 0 } && concreteOrchestrator is not null)
                {
                    concreteOrchestrator.EnqueueRegistryEntriesEvaluationFromStripe(deltaKeys);
                    return true;
                }

                return false;
        }
    }

    /// <inheritdoc />
    public bool ShouldSkipStateObserver(IDocumentStateObserver<CrdtRegistryState> observer)
    {
        ArgumentNullException.ThrowIfNull(observer);
        return observer is OrchestratorRegistryStateObserver;
    }

    private CrdtDocumentOrchestrator? ResolveConcreteOrchestrator()
    {
        if (Volatile.Read(ref concreteOrchestratorResolved) != 0)
        {
            return Volatile.Read(ref cachedConcreteOrchestrator);
        }

        var resolved = serviceProvider.GetService<ICrdtDocumentOrchestrator>() as CrdtDocumentOrchestrator;
        Volatile.Write(ref cachedConcreteOrchestrator, resolved);
        Volatile.Write(ref concreteOrchestratorResolved, 1);
        return resolved;
    }
}