namespace Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Versioning;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Ama.Enterprise.CRDT.Distributed.Services.Scopes;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Options;

/// <summary>
/// Default scoped implementation of <see cref="IEphemeralDepartingHandoffCoordinator"/> handling
/// single-copy shard verification and last-resort single-target snapshot handoff for departing
/// replicas running on pure <see cref="MemoryCrdtStorage"/>.
/// </summary>
public sealed class EphemeralDepartingHandoffCoordinator : IEphemeralDepartingHandoffCoordinator
{
    private readonly ReplicaContext replicaContext;
    private readonly IShardDistributionManager distributionManager;
    private readonly IScopeMeshResolver scopeMeshResolver;
    private readonly DistributedCrdtOptions options;
    private readonly IDistributedCrdtStorage storage;
    private readonly IClusterStateTracker clusterStateTracker;
    private readonly IVersionVectorSyncService syncService;
    private readonly IDemotedShardHandoffRegistry? handoffRegistry;
    private readonly IShardCatalogIndex? shardCatalogIndex;

    /// <summary>
    /// Initializes a new instance of the <see cref="EphemeralDepartingHandoffCoordinator"/> class.
    /// </summary>
    /// <param name="replicaContext">The local CRDT replica context.</param>
    /// <param name="distributionManager">The shard distribution manager.</param>
    /// <param name="scopeMeshResolver">The scope mesh and topology authorization resolver.</param>
    /// <param name="options">The distributed CRDT configuration options.</param>
    /// <param name="storage">The local CRDT storage implementation.</param>
    /// <param name="clusterStateTracker">The cluster state tracker holding remote peer version vectors.</param>
    /// <param name="syncService">The causal version vector comparison service.</param>
    /// <param name="handoffRegistry">The optional demoted shard handoff registry.</param>
    /// <param name="shardCatalogIndex">The optional secondary shard catalog index.</param>
    public EphemeralDepartingHandoffCoordinator(
        ReplicaContext replicaContext,
        IShardDistributionManager distributionManager,
        IScopeMeshResolver scopeMeshResolver,
        IOptions<DistributedCrdtOptions> options,
        IDistributedCrdtStorage storage,
        IClusterStateTracker clusterStateTracker,
        IVersionVectorSyncService syncService,
        IDemotedShardHandoffRegistry? handoffRegistry = null,
        IShardCatalogIndex? shardCatalogIndex = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        this.replicaContext = replicaContext ?? throw new ArgumentNullException(nameof(replicaContext));
        this.distributionManager = distributionManager ?? throw new ArgumentNullException(nameof(distributionManager));
        this.scopeMeshResolver = scopeMeshResolver ?? throw new ArgumentNullException(nameof(scopeMeshResolver));
        this.options = options.Value;
        this.storage = storage ?? throw new ArgumentNullException(nameof(storage));
        this.clusterStateTracker = clusterStateTracker ?? throw new ArgumentNullException(nameof(clusterStateTracker));
        this.syncService = syncService ?? throw new ArgumentNullException(nameof(syncService));
        this.handoffRegistry = handoffRegistry;
        this.shardCatalogIndex = shardCatalogIndex;
    }

    /// <inheritdoc />
    public async Task CoordinateEphemeralHandoffAsync(
        ICrdtDocumentOrchestrator orchestrator,
        ICrdtAntiEntropyCoordinator snapshotDispatcher,
        ShardVersionVectorMap departingActiveState,
        ShardVersionVectorMap? availableHandoffState,
        IReadOnlySet<Guid> activeAuthorizedPeerIds,
        TimeSpan pullGraceWindow,