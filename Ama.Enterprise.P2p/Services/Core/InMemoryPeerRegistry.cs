namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// Implements a mesh-partitioned, lock-free-read in-memory registry tracking peer topology and reverse endpoint lookups across multiplexed networks.
/// </summary>
public sealed class InMemoryPeerRegistry : IPeerRegistry
{
    private readonly IServiceProvider? serviceProvider;
    private readonly ILogger<InMemoryPeerRegistry> logger;
    private readonly ICrdtStringPool stringPool;
    private IPeerTopologyObserver[]? topologyObservers;

    private readonly ConcurrentDictionary<string, MeshPeerPartition> meshes = new(StringComparer.Ordinal);
    private long topologyVersion = 1;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryPeerRegistry"/> class with an explicit collection of topology observers.
    /// </summary>
    /// <param name="topologyObservers">The topology observers to notify on peer membership and status changes.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="stringPool">Optional string pool for mesh identifier deduplication.</param>
    public InMemoryPeerRegistry(
        IList<IPeerTopologyObserver> topologyObservers,
        ILogger<InMemoryPeerRegistry> logger,
        ICrdtStringPool? stringPool = null)
    {
        ArgumentNullException.ThrowIfNull(topologyObservers);
        this.topologyObservers = topologyObservers.Count == 0
            ? Array.Empty<IPeerTopologyObserver>()
            : topologyObservers.ToArray();
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryPeerRegistry"/> class for dependency injection,
    /// resolving <see cref="IPeerTopologyObserver"/> instances lazily to prevent circular construction dependencies.
    /// </summary>
    /// <param name="serviceProvider">The root service provider used to resolve topology observers on demand.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="stringPool">Optional string pool for mesh identifier deduplication.</param>
    [ActivatorUtilitiesConstructor]
    public InMemoryPeerRegistry(
        IServiceProvider serviceProvider,
        ILogger<InMemoryPeerRegistry> logger,
        ICrdtStringPool? stringPool = null)
    {
        this.serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.stringPool = stringPool ?? CrdtStringPool.Shared;
    }

    /// <inheritdoc />
    public long TopologyVersion => Volatile.Read(ref topologyVersion);

    /// <inheritdoc />
    public async Task AddOrUpdatePeerAsync(string meshId, PeerNode node, PeerStatus status, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        if (node.Id.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(node));
        }

        cancellationToken.ThrowIfCancellationRequested();

        meshId = stringPool.GetOrAdd(meshId);
        var partition = meshes.GetOrAdd(meshId, static _ => new MeshPeerPartition());
        var entry = new PeerRegistryEntry(node, status);

        bool isNew;
        bool statusChanged;
        bool endpointChanged;
        PeerStatus oldStatus = default;

        lock (partition.WriteLock)
        {
            if (partition.PeersById.TryGetValue(node.Id, out var existing))
            {
                isNew = false;
                oldStatus = existing.Status;
                statusChanged = oldStatus != status;
                endpointChanged = !Equals(existing.Node.Endpoint, node.Endpoint);

                if (endpointChanged && existing.Node.Endpoint is not null)
                {
                    partition.PeerIdsByEndpoint.TryRemove(KeyValuePair.Create(existing.Node.Endpoint, node.Id));
                }
            }
            else
            {
                isNew = true;
                statusChanged = false;
                endpointChanged = false;
            }

            partition.PeersById[node.Id] = entry;
            if (node.Endpoint is not null)
            {
                partition.PeerIdsByEndpoint[node.Endpoint] = node.Id;
            }

            if (isNew || statusChanged || endpointChanged)
            {
                Interlocked.Increment(ref topologyVersion);
            }
        }

        if (isNew || endpointChanged)
        {
            if (isNew)
            {
                logger.LogInformation("[{MeshId}] New peer joined the registry: {PeerId}", meshId, node.Id.Value);
            }
            else
            {
                logger.LogInformation("[{MeshId}] Peer {PeerId} updated its endpoint in the registry.", meshId, node.Id.Value);
            }

            await NotifyObserversAsync(observer => observer.OnPeerJoinedAsync(meshId, node, cancellationToken)).ConfigureAwait(false);
        }

        if (!isNew && statusChanged)
        {
            logger.LogInformation("[{MeshId}] Peer {PeerId} status changed from {OldStatus} to {NewStatus}", meshId, node.Id.Value, oldStatus, status);
            await NotifyObserversAsync(observer => observer.OnPeerStatusChangedAsync(meshId, node.Id, status, cancellationToken)).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task RemovePeerAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (!meshes.TryGetValue(meshId, out var partition))
        {
            return;
        }

        meshId = stringPool.GetOrAdd(meshId);
        var removed = false;

        lock (partition.WriteLock)
        {
            if (partition.PeersById.TryRemove(peerId, out var existing))
            {
                removed = true;
                if (existing.Node.Endpoint is not null)
                {
                    partition.PeerIdsByEndpoint.TryRemove(KeyValuePair.Create(existing.Node.Endpoint, peerId));
                }

                Interlocked.Increment(ref topologyVersion);
            }
        }

        if (removed)
        {
            logger.LogInformation("[{MeshId}] Peer {PeerId} was removed from the registry.", meshId, peerId.Value);
            await NotifyObserversAsync(observer => observer.OnPeerDepartedAsync(meshId, peerId, cancellationToken)).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public Task<IEnumerable<PeerNode>> GetAllPeersAsync(string meshId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (!meshes.TryGetValue(meshId, out var partition) || partition.PeersById.IsEmpty)
        {
            return Task.FromResult<IEnumerable<PeerNode>>(Array.Empty<PeerNode>());
        }

        var result = new List<PeerNode>(partition.PeersById.Count);
        foreach (var kvp in partition.PeersById)
        {
            result.Add(kvp.Value.Node);
        }

        return Task.FromResult<IEnumerable<PeerNode>>(result);
    }

    /// <inheritdoc />
    public Task<IEnumerable<PeerNode>> GetPeersByStatusAsync(string meshId, PeerStatus status, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (!meshes.TryGetValue(meshId, out var partition) || partition.PeersById.IsEmpty)
        {
            return Task.FromResult<IEnumerable<PeerNode>>(Array.Empty<PeerNode>());
        }

        var result = new List<PeerNode>();
        foreach (var kvp in partition.PeersById)
        {
            if (kvp.Value.Status == status)
            {
                result.Add(kvp.Value.Node);
            }
        }

        return Task.FromResult<IEnumerable<PeerNode>>(result);
    }

    /// <inheritdoc />
    public ValueTask<PeerRegistryEntry?> TryGetPeerAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (meshes.TryGetValue(meshId, out var partition) &&
            partition.PeersById.TryGetValue(peerId, out var entry))
        {
            return ValueTask.FromResult<PeerRegistryEntry?>(entry);
        }

        return ValueTask.FromResult<PeerRegistryEntry?>(null);
    }

    /// <inheritdoc />
    public ValueTask<PeerRegistryEntry?> TryGetPeerByEndpointAsync(string meshId, PeerEndpoint endpoint, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(endpoint);
        cancellationToken.ThrowIfCancellationRequested();

        if (meshes.TryGetValue(meshId, out var partition) &&
            partition.PeerIdsByEndpoint.TryGetValue(endpoint, out var peerId) &&
            partition.PeersById.TryGetValue(peerId, out var entry) &&
            Equals(entry.Node.Endpoint, endpoint))
        {
            return ValueTask.FromResult<PeerRegistryEntry?>(entry);
        }

        return ValueTask.FromResult<PeerRegistryEntry?>(null);
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryUpdatePeerStatusAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or empty.", nameof(meshId));
        }

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer ID cannot be empty.", nameof(peerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (!meshes.TryGetValue(meshId, out var partition))
        {
            return false;
        }

        meshId = stringPool.GetOrAdd(meshId);
        PeerStatus oldStatus;

        lock (partition.WriteLock)
        {
            if (!partition.PeersById.TryGetValue(peerId, out var existing) ||
                existing.Status == newStatus ||
                existing.Status == PeerStatus.Dead)
            {
                return false;
            }

            oldStatus = existing.Status;
            partition.PeersById[peerId] = new PeerRegistryEntry(existing.Node, newStatus);
            Interlocked.Increment(ref topologyVersion);
        }

        logger.LogInformation("[{MeshId}] Peer {PeerId} status changed from {OldStatus} to {NewStatus}", meshId, peerId.Value, oldStatus, newStatus);
        await NotifyObserversAsync(observer => observer.OnPeerStatusChangedAsync(meshId, peerId, newStatus, cancellationToken)).ConfigureAwait(false);
        return true;
    }

    private async Task NotifyObserversAsync(Func<IPeerTopologyObserver, Task> action)
    {
        var observers = ResolveObservers();
        for (var i = 0; i < observers.Length; i++)
        {
            var observer = observers[i];
            try
            {
                await action(observer).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "An error occurred while notifying topology observer {ObserverType}.", observer.GetType().Name);
            }
        }
    }

    private IPeerTopologyObserver[] ResolveObservers()
    {
        var cached = Volatile.Read(ref topologyObservers);
        if (cached is not null)
        {
            return cached;
        }

        var resolved = serviceProvider is not null
            ? serviceProvider.GetServices<IPeerTopologyObserver>().ToArray()
            : Array.Empty<IPeerTopologyObserver>();

        return Interlocked.CompareExchange(ref topologyObservers, resolved, null) ?? resolved;
    }

    private sealed class MeshPeerPartition
    {
        public Lock WriteLock { get; } = new();

        public ConcurrentDictionary<PeerId, PeerRegistryEntry> PeersById { get; } = new();

        public ConcurrentDictionary<PeerEndpoint, PeerId> PeerIdsByEndpoint { get; } = new();
    }
}