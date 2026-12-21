namespace Ama.Enterprise.CRDT.Distributed.Services.Documents;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Services;
using Ama.CRDT.Services.GarbageCollection;
using Ama.CRDT.Services.Journaling;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Providers;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// AOT-friendly generic implementation of <see cref="IDocumentFactory"/>.
/// </summary>
/// <typeparam name="TState">The CRDT document state type.</typeparam>
internal sealed class DocumentFactory<TState> : IDocumentFactory where TState : class, new()
{
    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<IServiceProvider, ScopedDocumentDependencies> ScopedCache = new();

    private readonly CrdtDocumentResidencyMode? residencyModeOverride;

    public string TypeAlias { get; }

    public Type StateType => typeof(TState);

    public DocumentFactory(string typeAlias, CrdtDocumentResidencyMode? residencyModeOverride = null)
    {
        if (string.IsNullOrWhiteSpace(typeAlias))
        {
            throw new ArgumentException("Type alias cannot be null or empty.", nameof(typeAlias));
        }

        TypeAlias = CrdtStringPool.Shared.GetOrAdd(typeAlias);
        this.residencyModeOverride = residencyModeOverride;
    }

    public string GetShardId(IServiceProvider serviceProvider, string documentId)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        if (typeof(TState) == typeof(CrdtRegistryState) ||
            string.Equals(documentId, Constants.SystemRegistryDocumentId, StringComparison.Ordinal))
        {
            return Constants.SystemRegistryDocumentId;
        }

        var deps = GetOrCreateDependencies(serviceProvider);
        return deps.ShardIdProvider.GetShardId<TState>(documentId) ?? documentId;
    }

    public IDistributedCrdtDocument CreateDocument(IServiceProvider serviceProvider, string documentId)
    {
        return CreateTypedDocument(serviceProvider, documentId);
    }

    public IDistributedCrdtDocument CreateNewlyCreatedLocalDocument(IServiceProvider serviceProvider, string documentId)
    {
        var doc = CreateTypedDocument(serviceProvider, documentId);
        doc.MarkAsNewlyCreatedLocalDocument();
        return doc;
    }

    public ValueTask<byte[]> TryLoadSerializedDocumentFromStorageAsync(
        IServiceProvider serviceProvider,
        string shardId,
        string documentId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        if (string.IsNullOrWhiteSpace(documentId))
        {
            return new ValueTask<byte[]>(Array.Empty<byte>());
        }

        var deps = GetOrCreateDependencies(serviceProvider);
        var effectiveAlias = typeof(TState) == typeof(CrdtRegistryState) ? null : TypeAlias;
        return DocumentStorageHydrator<TState>.TryLoadSerializedBytesAsync(
            deps.Storage,
            deps.Serializer,
            shardId,
            documentId,
            effectiveAlias,
            cancellationToken);
    }

    internal static DistributedCrdtDocument<TState> CreateDocumentInstance(
        IServiceProvider serviceProvider,
        TState initialState,
        string typeAlias,
        ICrdtStringPool? stringPool = null,
        CrdtDocumentResidencyMode? residencyMode = null)
    {
        var deps = GetOrCreateDependencies(serviceProvider);
        return new DistributedCrdtDocument<TState>(
            initialState,
            deps.DecoratedServiceProvider,
            deps.VersionVectorManager,
            deps.Applicator,
            deps.SyncApplicator,
            deps.Merger,
            deps.MetadataManager,
            deps.Options,
            deps.Serializer,
            deps.Storage,
            deps.Logger,
            deps.DocumentIdProvider,
            deps.ShardIdProvider,
            deps.DistributionManager,
            deps.CommandPipeline,
            deps.Telemetry,
            deps.MemoryEstimator,
            stringPool ?? deps.StringPool,
            deps.StateObservers,
            deps.PatchObservers,
            typeAlias,
            residencyMode,
            deps.PackedBufferLruCache,
            deps.Patcher,
            deps.OperationJournal,
            deps.ReplicaContext,
            deps.ScopeContext,
            deps.CompactionPolicyFactories,
            deps.AotContexts,
            deps.PostMutationHook,
            postMutationHookResolved: true);
    }

    private DistributedCrdtDocument<TState> CreateTypedDocument(IServiceProvider serviceProvider, string documentId)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        if (string.IsNullOrWhiteSpace(documentId))
        {
            throw new ArgumentException("Document ID cannot be null or empty.", nameof(documentId));
        }

        var deps = GetOrCreateDependencies(serviceProvider);
        documentId = deps.StringPool.GetOrAdd(documentId);
        var state = deps.DocumentIdProvider.CreateDocumentWithId<TState>(documentId);

        return new DistributedCrdtDocument<TState>(
            state,
            deps.DecoratedServiceProvider,
            deps.VersionVectorManager,
            deps.Applicator,
            deps.SyncApplicator,
            deps.Merger,
            deps.MetadataManager,
            deps.Options,
            deps.Serializer,
            deps.Storage,
            deps.Logger,
            deps.DocumentIdProvider,
            deps.ShardIdProvider,
            deps.DistributionManager,
            deps.CommandPipeline,
            deps.Telemetry,
            deps.MemoryEstimator,
            deps.StringPool,
            deps.StateObservers,
            deps.PatchObservers,
            TypeAlias,
            residencyModeOverride,
            deps.PackedBufferLruCache,
            deps.Patcher,
            deps.OperationJournal,
            deps.ReplicaContext,
            deps.ScopeContext,
            deps.CompactionPolicyFactories,
            deps.AotContexts,
            deps.PostMutationHook,
            postMutationHookResolved: true);
    }

    private static ScopedDocumentDependencies GetOrCreateDependencies(IServiceProvider serviceProvider)
    {
        var decoratedSp = SystemRegistryServiceProvider.ResolveOrWrap(serviceProvider);
        return ScopedCache.GetValue(decoratedSp, static sp => new ScopedDocumentDependencies(sp));
    }

    private sealed class ScopedDocumentDependencies
    {
        public IServiceProvider DecoratedServiceProvider { get; }
        public IShardVersionVectorManager VersionVectorManager { get; }
        public IAsyncCrdtApplicator Applicator { get; }
        public ICrdtApplicator SyncApplicator { get; }
        public IAsyncCrdtMerger Merger { get; }
        public ICrdtMetadataManager MetadataManager { get; }
        public IAsyncCrdtPatcher? Patcher { get; }
        public IOptions<DistributedCrdtOptions> Options { get; }
        public ICrdtSerializer Serializer { get; }
        public IDistributedCrdtStorage Storage { get; }
        public ICrdtOperationJournal? OperationJournal { get; }
        public ReplicaContext? ReplicaContext { get; }
        public CrdtScopeContext? ScopeContext { get; }
        public ILogger<DistributedCrdtDocument<TState>> Logger { get; }
        public IDocumentIdProvider DocumentIdProvider { get; }
        public IShardIdProvider ShardIdProvider { get; }
        public IShardDistributionManager DistributionManager { get; }
        public IDocumentCommandPipeline CommandPipeline { get; }
        public IDistributedCrdtTelemetry Telemetry { get; }
        public ICrdtMemoryEstimator MemoryEstimator { get; }
        public IDocumentStateObserver<TState>[] StateObservers { get; }
        public IDocumentPatchObserver[] PatchObservers { get; }
        public ICrdtStringPool StringPool { get; }
        public ICrdtPackedBufferLruCache? PackedBufferLruCache { get; }
        public ICompactionPolicyFactory[] CompactionPolicyFactories { get; }
        public CrdtAotContext[] AotContexts { get; }
        public IDocumentPostMutationHook<TState>? PostMutationHook { get; }

        public ScopedDocumentDependencies(IServiceProvider sp)
        {
            DecoratedServiceProvider = SystemRegistryServiceProvider.ResolveOrWrap(sp);
            VersionVectorManager = DecoratedServiceProvider.GetRequiredService<IShardVersionVectorManager>();
            Applicator = DecoratedServiceProvider.GetRequiredService<IAsyncCrdtApplicator>();
            SyncApplicator = DecoratedServiceProvider.GetRequiredService<ICrdtApplicator>();
            Merger = DecoratedServiceProvider.GetRequiredService<IAsyncCrdtMerger>();
            MetadataManager = DecoratedServiceProvider.GetRequiredService<ICrdtMetadataManager>();
            Patcher = DecoratedServiceProvider.GetService<IAsyncCrdtPatcher>();
            Options = DecoratedServiceProvider.GetRequiredService<IOptions<DistributedCrdtOptions>>();
            Serializer = DecoratedServiceProvider.GetRequiredService<ICrdtSerializer>();
            Storage = DecoratedServiceProvider.GetRequiredService<IDistributedCrdtStorage>();
            OperationJournal = DecoratedServiceProvider.GetService<ICrdtOperationJournal>();
            ReplicaContext = DecoratedServiceProvider.GetService<ReplicaContext>();
            ScopeContext = DecoratedServiceProvider.GetService<CrdtScopeContext>();
            Logger = DecoratedServiceProvider.GetRequiredService<ILogger<DistributedCrdtDocument<TState>>>();
            DocumentIdProvider = DecoratedServiceProvider.GetRequiredService<IDocumentIdProvider>();
            ShardIdProvider = DecoratedServiceProvider.GetRequiredService<IShardIdProvider>();

            DistributionManager = DecoratedServiceProvider.GetRequiredService<IShardDistributionManager>();
            CommandPipeline = DecoratedServiceProvider.GetRequiredService<IDocumentCommandPipeline>();
            Telemetry = DecoratedServiceProvider.GetRequiredService<IDistributedCrdtTelemetry>();
            MemoryEstimator = DecoratedServiceProvider.GetRequiredService<ICrdtMemoryEstimator>();

            var stateObs = DecoratedServiceProvider.GetServices<IDocumentStateObserver<TState>>();
            StateObservers = stateObs as IDocumentStateObserver<TState>[] ?? new List<IDocumentStateObserver<TState>>(stateObs).ToArray();

            var patchObs = DecoratedServiceProvider.GetServices<IDocumentPatchObserver>();
            PatchObservers = patchObs as IDocumentPatchObserver[] ?? new List<IDocumentPatchObserver>(patchObs).ToArray();

            StringPool = DecoratedServiceProvider.GetService<ICrdtStringPool>() ?? CrdtStringPool.Shared;
            PackedBufferLruCache = DecoratedServiceProvider.GetService<ICrdtPackedBufferLruCache>();

            var policyFactories = DecoratedServiceProvider.GetServices<ICompactionPolicyFactory>();
            CompactionPolicyFactories = policyFactories as ICompactionPolicyFactory[] ?? new List<ICompactionPolicyFactory>(policyFactories).ToArray();

            var resolvedAotContexts = DecoratedServiceProvider.GetServices<CrdtAotContext>();
            AotContexts = resolvedAotContexts as CrdtAotContext[] ?? new List<CrdtAotContext>(resolvedAotContexts).ToArray();
            PostMutationHook = DecoratedServiceProvider.GetService<IDocumentPostMutationHook<TState>>();
        }
    }
}