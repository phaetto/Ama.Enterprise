namespace Ama.Enterprise.CRDT.Distributed.Services.Scopes;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Default scoped implementation of <see cref="IScopeMeshResolver"/> and static helper suite for resolving
/// bound P2P meshes, scope identifiers, and scope topology access rules consistently across CRDT services.
/// </summary>
public sealed class ScopeMeshResolver : IScopeMeshResolver
{
    private readonly ReplicaContext? replicaContext;
    private readonly CrdtScopeContext? scopeContext;
    private readonly IScopeTopologyProvider? topologyProvider;
    private readonly DistributedCrdtP2pRegistration[] p2pRegistrations;
    private readonly P2pMeshMetadata[] fallbackMeshes;
    private readonly Lock cacheLock = new();

    private CachedBoundMeshSet cachedWithFallback;
    private CachedBoundMeshSet cachedWithoutFallback;

    /// <summary>
    /// Initializes a new instance of the <see cref="ScopeMeshResolver"/> class.
    /// </summary>
    /// <param name="serviceProvider">The scoped service provider.</param>
    /// <param name="replicaContext">Optional replica context for the current scope.</param>
    /// <param name="scopeContext">Optional CRDT scope context for the current scope.</param>
    /// <param name="topologyProvider">Optional scope topology access policy provider.</param>
    /// <param name="p2pRegistrations">Optional registered P2P mesh-to-replica bindings.</param>
    /// <param name="fallbackMeshes">Optional registered P2P mesh metadata entries.</param>
    public ScopeMeshResolver(
        IServiceProvider serviceProvider,
        ReplicaContext? replicaContext = null,
        CrdtScopeContext? scopeContext = null,
        IScopeTopologyProvider? topologyProvider = null,
        IEnumerable<DistributedCrdtP2pRegistration>? p2pRegistrations = null,
        IEnumerable<P2pMeshMetadata>? fallbackMeshes = null)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        this.replicaContext = replicaContext ?? serviceProvider.GetService<ReplicaContext>();
        this.scopeContext = scopeContext ?? serviceProvider.GetService<CrdtScopeContext>();
        this.topologyProvider = topologyProvider ?? serviceProvider.GetService<IScopeTopologyProvider>();

        var resolvedRegistrations = p2pRegistrations ?? serviceProvider.GetServices<DistributedCrdtP2pRegistration>();
        this.p2pRegistrations = resolvedRegistrations as DistributedCrdtP2pRegistration[]
            ?? new List<DistributedCrdtP2pRegistration>(resolvedRegistrations).ToArray();

        var resolvedFallbackMeshes = fallbackMeshes ?? serviceProvider.GetServices<P2pMeshMetadata>();
        this.fallbackMeshes = resolvedFallbackMeshes as P2pMeshMetadata[]
            ?? new List<P2pMeshMetadata>(resolvedFallbackMeshes).ToArray();
    }

    /// <inheritdoc />
    public IReadOnlySet<string> GetBoundMeshIds(string? localReplicaId = null, bool fallbackToAllMeshes = true)
    {
        var effectiveReplicaId = !string.IsNullOrWhiteSpace(localReplicaId)
            ? localReplicaId
            : replicaContext?.ReplicaId;
        var effectiveHostReplicaId = scopeContext?.HostReplicaId;

        lock (cacheLock)
        {
            var existing = fallbackToAllMeshes ? cachedWithFallback : cachedWithoutFallback;
            if (existing.IsInitialized &&
                string.Equals(existing.ReplicaId, effectiveReplicaId, StringComparison.Ordinal) &&
                string.Equals(existing.HostReplicaId, effectiveHostReplicaId, StringComparison.Ordinal))
            {
                return existing.MeshIds;
            }

            var computed = GetBoundMeshIds(
                p2pRegistrations,
                fallbackToAllMeshes ? fallbackMeshes : null,
                effectiveReplicaId,
                effectiveHostReplicaId);

            var snapshot = new CachedBoundMeshSet(true, effectiveReplicaId, effectiveHostReplicaId, computed);
            if (fallbackToAllMeshes)
            {
                cachedWithFallback = snapshot;
            }
            else
            {
                cachedWithoutFallback = snapshot;
            }

            return computed;
        }
    }

    /// <inheritdoc />
    public string GetLogicalScopeId(string? fallbackReplicaId = null)
    {
        if (!string.IsNullOrWhiteSpace(scopeContext?.ScopeId))
        {
            return scopeContext.ScopeId;
        }

        if (!string.IsNullOrWhiteSpace(fallbackReplicaId))
        {
            return fallbackReplicaId;
        }

        return replicaContext?.ReplicaId ?? string.Empty;
    }

    /// <inheritdoc />
    public string? GetWireScopeId()
    {
        if (scopeContext is not null &&
            !string.IsNullOrWhiteSpace(scopeContext.ScopeId) &&
            !string.Equals(scopeContext.ScopeId, scopeContext.HostReplicaId, StringComparison.Ordinal))
        {
            return scopeContext.ScopeId;
        }

        return null;
    }

    /// <inheritdoc />
    public ValueTask<bool> CanReplicateScopeToPeerAsync(
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default)
    {
        if (topologyProvider is null)
        {
            return new ValueTask<bool>(true);
        }

        return topologyProvider.CanReplicateScopeToPeerAsync(
            new ScopeAccessContext(scopeId, peerNetworkId, meshId, messageType),
            cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<bool> CanAcceptScopeFromPeerAsync(
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default)
    {
        if (topologyProvider is null)
        {
            return new ValueTask<bool>(true);
        }

        return topologyProvider.CanAcceptScopeFromPeerAsync(
            new ScopeAccessContext(scopeId, peerNetworkId, meshId, messageType),
            cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<bool> CanCommunicateScopeWithPeerAsync(
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default)
    {
        if (topologyProvider is null)
        {
            return true;
        }

        var ctx = new ScopeAccessContext(scopeId, peerNetworkId, meshId, messageType);
        if (await topologyProvider.CanReplicateScopeToPeerAsync(ctx, cancellationToken).ConfigureAwait(false))
        {
            return true;
        }

        return await topologyProvider.CanAcceptScopeFromPeerAsync(ctx, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves the set of P2P mesh identifiers bound to a replica scope using the provided service provider.
    /// </summary>
    public static HashSet<string> GetBoundMeshIds(
        IServiceProvider serviceProvider,
        string? localReplicaId,
        string? hostReplicaId = null,
        bool fallbackToAllMeshes = true)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var resolver = serviceProvider.GetService<IScopeMeshResolver>();
        if (resolver is not null && string.IsNullOrWhiteSpace(hostReplicaId))
        {
            var bound = resolver.GetBoundMeshIds(localReplicaId, fallbackToAllMeshes);
            return bound is HashSet<string> hashSet
                ? new HashSet<string>(hashSet, StringComparer.Ordinal)
                : new HashSet<string>(bound, StringComparer.Ordinal);
        }

        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        var effectiveHostReplicaId = !string.IsNullOrWhiteSpace(hostReplicaId)
            ? hostReplicaId
            : scopeContext?.HostReplicaId;

        return GetBoundMeshIds(
            serviceProvider.GetServices<DistributedCrdtP2pRegistration>(),
            fallbackToAllMeshes ? serviceProvider.GetServices<P2pMeshMetadata>() : null,
            localReplicaId,
            effectiveHostReplicaId);
    }

    /// <summary>
    /// Resolves the set of P2P mesh identifiers bound to a replica scope from explicit registration sequences.
    /// </summary>
    public static HashSet<string> GetBoundMeshIds(
        IEnumerable<DistributedCrdtP2pRegistration> p2pRegistrations,
        IEnumerable<P2pMeshMetadata>? fallbackMeshes,
        string? localReplicaId,
        string? hostReplicaId = null)
    {
        ArgumentNullException.ThrowIfNull(p2pRegistrations);

        var meshIds = new HashSet<string>(StringComparer.Ordinal);
        if (!string.IsNullOrWhiteSpace(localReplicaId) || !string.IsNullOrWhiteSpace(hostReplicaId))
        {
            foreach (var registration in p2pRegistrations)
            {
                if (!string.IsNullOrWhiteSpace(registration.MeshId) &&
                    (string.Equals(registration.ReplicaId, localReplicaId, StringComparison.Ordinal) ||
                     (!string.IsNullOrWhiteSpace(hostReplicaId) && string.Equals(registration.ReplicaId, hostReplicaId, StringComparison.Ordinal))))
                {
                    meshIds.Add(registration.MeshId);
                }
            }
        }

        if (meshIds.Count == 0 && fallbackMeshes is not null)
        {
            foreach (var mesh in fallbackMeshes)
            {
                if (!string.IsNullOrWhiteSpace(mesh.MeshId))
                {
                    meshIds.Add(mesh.MeshId);
                }
            }
        }

        return meshIds;
    }

    /// <summary>
    /// Resolves the logical scope identifier from the scoped <see cref="CrdtScopeContext"/>, falling back to <paramref name="fallbackReplicaId"/>.
    /// </summary>
    public static string GetLogicalScopeId(IServiceProvider serviceProvider, string? fallbackReplicaId)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var resolver = serviceProvider.GetService<IScopeMeshResolver>();
        if (resolver is not null)
        {
            return resolver.GetLogicalScopeId(fallbackReplicaId);
        }

        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        return !string.IsNullOrWhiteSpace(scopeContext?.ScopeId)
            ? scopeContext.ScopeId
            : (fallbackReplicaId ?? string.Empty);
    }

    /// <summary>
    /// Resolves the logical scope identifier from an <see cref="IDistributedCrdtScope"/>.
    /// </summary>
    public static string GetLogicalScopeId(IDistributedCrdtScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        return !string.IsNullOrWhiteSpace(scope.ScopeId) ? scope.ScopeId : scope.ReplicaId;
    }

    /// <summary>
    /// Resolves the wire scope identifier to stamp onto outbound envelopes from the scoped <see cref="CrdtScopeContext"/>.
    /// </summary>
    public static string? GetWireScopeId(IServiceProvider serviceProvider)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var resolver = serviceProvider.GetService<IScopeMeshResolver>();
        if (resolver is not null)
        {
            return resolver.GetWireScopeId();
        }

        var scopeContext = serviceProvider.GetService<CrdtScopeContext>();
        if (scopeContext is not null &&
            !string.IsNullOrWhiteSpace(scopeContext.ScopeId) &&
            !string.Equals(scopeContext.ScopeId, scopeContext.HostReplicaId, StringComparison.Ordinal))
        {
            return scopeContext.ScopeId;
        }

        return null;
    }

    /// <summary>
    /// Resolves the wire scope identifier from an <see cref="IDistributedCrdtScope"/>, optionally preferring an explicit inbound wrapper scope ID.
    /// </summary>
    public static string? GetWireScopeId(IDistributedCrdtScope scope, string? preferredWrapperScopeId = null)
    {
        ArgumentNullException.ThrowIfNull(scope);

        if (!string.IsNullOrWhiteSpace(preferredWrapperScopeId))
        {
            return preferredWrapperScopeId;
        }

        if (!string.IsNullOrWhiteSpace(scope.ScopeId) &&
            !string.Equals(scope.ScopeId, scope.HostReplicaId, StringComparison.Ordinal))
        {
            return scope.ScopeId;
        }

        return null;
    }

    /// <summary>
    /// Evaluates whether outbound replication for a scope is permitted to a remote peer.
    /// </summary>
    public static async ValueTask<bool> CanReplicateScopeToPeerAsync(
        IServiceProvider serviceProvider,
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var resolver = serviceProvider.GetService<IScopeMeshResolver>();
        if (resolver is not null)
        {
            return await resolver.CanReplicateScopeToPeerAsync(scopeId, peerNetworkId, meshId, messageType, cancellationToken).ConfigureAwait(false);
        }

        var topologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        if (topologyProvider is null)
        {
            return true;
        }

        return await topologyProvider.CanReplicateScopeToPeerAsync(
            new ScopeAccessContext(scopeId, peerNetworkId, meshId, messageType),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Evaluates whether inbound data or requests for a scope can be accepted from a remote peer.
    /// </summary>
    public static async ValueTask<bool> CanAcceptScopeFromPeerAsync(
        IServiceProvider serviceProvider,
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var resolver = serviceProvider.GetService<IScopeMeshResolver>();
        if (resolver is not null)
        {
            return await resolver.CanAcceptScopeFromPeerAsync(scopeId, peerNetworkId, meshId, messageType, cancellationToken).ConfigureAwait(false);
        }

        var topologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        if (topologyProvider is null)
        {
            return true;
        }

        return await topologyProvider.CanAcceptScopeFromPeerAsync(
            new ScopeAccessContext(scopeId, peerNetworkId, meshId, messageType),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Evaluates whether either outbound replication or inbound acceptance is permitted between the local scope and a remote peer.
    /// </summary>
    public static async ValueTask<bool> CanCommunicateScopeWithPeerAsync(
        IServiceProvider serviceProvider,
        string scopeId,
        string peerNetworkId,
        string? meshId,
        string messageType,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var resolver = serviceProvider.GetService<IScopeMeshResolver>();
        if (resolver is not null)
        {
            return await resolver.CanCommunicateScopeWithPeerAsync(scopeId, peerNetworkId, meshId, messageType, cancellationToken).ConfigureAwait(false);
        }

        var topologyProvider = serviceProvider.GetService<IScopeTopologyProvider>();
        if (topologyProvider is null)
        {
            return true;
        }

        var ctx = new ScopeAccessContext(scopeId, peerNetworkId, meshId, messageType);
        if (await topologyProvider.CanReplicateScopeToPeerAsync(ctx, cancellationToken).ConfigureAwait(false))
        {
            return true;
        }

        return await topologyProvider.CanAcceptScopeFromPeerAsync(ctx, cancellationToken).ConfigureAwait(false);
    }

    private readonly record struct CachedBoundMeshSet(
        bool IsInitialized,
        string? ReplicaId,
        string? HostReplicaId,
        IReadOnlySet<string> MeshIds);
}