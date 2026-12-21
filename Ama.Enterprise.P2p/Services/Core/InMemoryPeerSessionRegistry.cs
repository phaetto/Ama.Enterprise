namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Options;

/// <summary>
/// Thread-safe in-memory registry that tracks authenticated peer sessions across P2P meshes,
/// evicts departed peers immediately, and periodically sweeps expired or inactive sessions.
/// </summary>
public sealed class InMemoryPeerSessionRegistry : IPeerSessionRegistry, IPeerTopologyObserver, IDisposable
{
    private static readonly TimeSpan DefaultSessionEvictionTimeout = TimeSpan.FromHours(1);
    private static readonly TimeSpan MinSweepInterval = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan MaxSweepInterval = TimeSpan.FromMinutes(1);

    private readonly ConcurrentDictionary<string, ConcurrentDictionary<PeerId, TrackedSession>> meshSessions = new(StringComparer.Ordinal);
    private readonly IOptionsMonitor<SessionAuthenticatorOptions>? optionsMonitor;
    private readonly TimeProvider timeProvider;
    private readonly IDisposable? optionsChangeRegistration;
    private readonly Lock timerLock = new();

    private ITimer? sweepTimer;
    private TimeSpan currentSweepPeriod = Timeout.InfiniteTimeSpan;
    private int sweepInProgress;
    private bool isDisposed;

    /// <summary>
    /// Gets the total number of session entries currently stored in memory across all meshes.
    /// </summary>
    public int TrackedSessionCount
    {
        get
        {
            var count = 0;
            foreach (var kvp in meshSessions)
            {
                count += kvp.Value.Count;
            }

            return count;
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryPeerSessionRegistry"/> class.
    /// </summary>
    /// <param name="optionsMonitor">Optional monitor providing per-mesh <see cref="SessionAuthenticatorOptions"/>.</param>
    /// <param name="timeProvider">Optional time provider used for expiration checks and periodic sweeping.</param>
    public InMemoryPeerSessionRegistry(
        IOptionsMonitor<SessionAuthenticatorOptions>? optionsMonitor = null,
        TimeProvider? timeProvider = null)
    {
        this.optionsMonitor = optionsMonitor;
        this.timeProvider = timeProvider ?? TimeProvider.System;

        if (this.optionsMonitor is not null)
        {
            optionsChangeRegistration = this.optionsMonitor.OnChange((options, _) => OnOptionsChanged(options));
        }
    }

    /// <inheritdoc />
    public Task AddOrUpdateSessionAsync(string meshId, PeerId peerId, SessionContext session, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer identifier cannot be empty.", nameof(peerId));
        }

        if (string.IsNullOrWhiteSpace(session.SessionId))
        {
            throw new ArgumentException("Session identifier cannot be null or empty.", nameof(session));
        }

        ArgumentNullException.ThrowIfNull(session.Claims);
        cancellationToken.ThrowIfCancellationRequested();

        meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        var nowTimestamp = timeProvider.GetTimestamp();
        var utcNow = timeProvider.GetUtcNow();
        var tracked = new TrackedSession(session, nowTimestamp);

        var registry = meshSessions.GetOrAdd(meshId, static _ => new ConcurrentDictionary<PeerId, TrackedSession>());
        registry.AddOrUpdate(peerId, tracked, (_, _) => tracked);

        var evictionTimeout = GetEvictionTimeout(meshId);
        var remainingTokenLifetime = session.ExpiresAt - utcNow;
        var effectiveWindow = remainingTokenLifetime <= TimeSpan.Zero
            ? TimeSpan.Zero
            : (remainingTokenLifetime < evictionTimeout ? remainingTokenLifetime : evictionTimeout);

        EnsureSweepTimerArmed(ClampSweepInterval(TimeSpan.FromTicks(effectiveWindow.Ticks / 2)));

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<SessionContext?> GetSessionAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer identifier cannot be empty.", nameof(peerId));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (meshSessions.TryGetValue(meshId, out var registry) && registry.TryGetValue(peerId, out var tracked))
        {
            var utcNow = timeProvider.GetUtcNow();
            var nowTimestamp = timeProvider.GetTimestamp();
            var evictionTimeout = GetEvictionTimeout(meshId);

            if (!IsExpired(tracked, utcNow, nowTimestamp, evictionTimeout))
            {
                tracked.Touch(nowTimestamp);
                return Task.FromResult<SessionContext?>(tracked.Session);
            }

            registry.TryRemove(new KeyValuePair<PeerId, TrackedSession>(peerId, tracked));
        }

        return Task.FromResult<SessionContext?>(null);
    }

    /// <inheritdoc />
    public Task RemoveSessionAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer identifier cannot be empty.", nameof(peerId));
        }

        cancellationToken.ThrowIfCancellationRequested();
        EvictPeerSession(meshId, peerId);

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerJoinedAsync(string meshId, PeerNode node, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (node.Id.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer identifier cannot be empty.", nameof(node));
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerDepartedAsync(string meshId, PeerId peerId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer identifier cannot be empty.", nameof(peerId));
        }

        EvictPeerSession(meshId, peerId);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task OnPeerStatusChangedAsync(string meshId, PeerId peerId, PeerStatus newStatus, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        if (peerId.Value == Guid.Empty)
        {
            throw new ArgumentException("Peer identifier cannot be empty.", nameof(peerId));
        }

        if (newStatus == PeerStatus.Dead)
        {
            EvictPeerSession(meshId, peerId);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Scans all tracked meshes and removes sessions whose token expiration or inactivity timeout has elapsed.
    /// </summary>
    /// <returns>The number of expired or inactive sessions removed during the sweep.</returns>
    public int SweepExpiredSessions()
    {
        var utcNow = timeProvider.GetUtcNow();
        var nowTimestamp = timeProvider.GetTimestamp();
        var removedCount = 0;

        foreach (var meshEntry in meshSessions)
        {
            var meshId = meshEntry.Key;
            var registry = meshEntry.Value;
            if (registry.IsEmpty)
            {
                continue;
            }

            var evictionTimeout = GetEvictionTimeout(meshId);

            foreach (var peerEntry in registry)
            {
                if (IsExpired(peerEntry.Value, utcNow, nowTimestamp, evictionTimeout) &&
                    registry.TryRemove(peerEntry))
                {
                    removedCount++;
                }
            }
        }

        return removedCount;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        ITimer? timerToDispose;
        lock (timerLock)
        {
            if (isDisposed)
            {
                return;
            }

            isDisposed = true;
            timerToDispose = sweepTimer;
            sweepTimer = null;
            currentSweepPeriod = Timeout.InfiniteTimeSpan;
        }

        optionsChangeRegistration?.Dispose();
        timerToDispose?.Dispose();
    }

    private void EvictPeerSession(string meshId, PeerId peerId)
    {
        if (meshSessions.TryGetValue(meshId, out var registry))
        {
            registry.TryRemove(peerId, out _);
        }
    }

    private bool IsExpired(TrackedSession tracked, DateTimeOffset utcNow, long nowTimestamp, TimeSpan evictionTimeout)
    {
        if (tracked.Session.ExpiresAt <= utcNow)
        {
            return true;
        }

        var idleDuration = timeProvider.GetElapsedTime(tracked.LastActivityTimestamp, nowTimestamp);
        return idleDuration >= evictionTimeout;
    }

    private TimeSpan GetEvictionTimeout(string meshId)
    {
        var options = optionsMonitor?.Get(meshId);
        if (options is null || options.SessionEvictionTimeout <= TimeSpan.Zero)
        {
            return DefaultSessionEvictionTimeout;
        }

        return options.SessionEvictionTimeout;
    }

    private void OnOptionsChanged(SessionAuthenticatorOptions? options)
    {
        if (options is null || options.SessionEvictionTimeout <= TimeSpan.Zero || !HasAnySessions())
        {
            return;
        }

        var desiredPeriod = ClampSweepInterval(TimeSpan.FromTicks(options.SessionEvictionTimeout.Ticks / 2));
        EnsureSweepTimerArmed(desiredPeriod);
    }

    private void EnsureSweepTimerArmed(TimeSpan desiredPeriod)
    {
        lock (timerLock)
        {
            if (isDisposed)
            {
                return;
            }

            if (sweepTimer is null)
            {
                currentSweepPeriod = desiredPeriod;
                sweepTimer = CreateTimerSuppressed(desiredPeriod);
                return;
            }

            if (currentSweepPeriod == Timeout.InfiniteTimeSpan || desiredPeriod < currentSweepPeriod)
            {
                currentSweepPeriod = desiredPeriod;
                sweepTimer.Change(desiredPeriod, desiredPeriod);
            }
        }
    }

    private ITimer CreateTimerSuppressed(TimeSpan period)
    {
        var restoreFlow = false;
        AsyncFlowControl flowControl = default;

        if (!ExecutionContext.IsFlowSuppressed())
        {
            flowControl = ExecutionContext.SuppressFlow();
            restoreFlow = true;
        }

        try
        {
            return timeProvider.CreateTimer(static state => ((InMemoryPeerSessionRegistry)state!).OnSweepTimerTick(), this, period, period);
        }
        finally
        {
            if (restoreFlow)
            {
                flowControl.Undo();
            }
        }
    }

    private void OnSweepTimerTick()
    {
        if (Interlocked.CompareExchange(ref sweepInProgress, 1, 0) != 0)
        {
            return;
        }

        try
        {
            SweepExpiredSessions();

            if (!HasAnySessions())
            {
                lock (timerLock)
                {
                    if (!isDisposed && !HasAnySessions() && sweepTimer is not null)
                    {
                        currentSweepPeriod = Timeout.InfiniteTimeSpan;
                        sweepTimer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                    }
                }
            }
        }
        finally
        {
            Volatile.Write(ref sweepInProgress, 0);
        }
    }

    private bool HasAnySessions()
    {
        foreach (var kvp in meshSessions)
        {
            if (!kvp.Value.IsEmpty)
            {
                return true;
            }
        }

        return false;
    }

    private static TimeSpan ClampSweepInterval(TimeSpan candidate)
    {
        if (candidate < MinSweepInterval)
        {
            return MinSweepInterval;
        }

        if (candidate > MaxSweepInterval)
        {
            return MaxSweepInterval;
        }

        return candidate;
    }

    private sealed class TrackedSession(SessionContext session, long lastActivityTimestamp)
    {
        private long lastActivityTimestamp = lastActivityTimestamp;

        public SessionContext Session { get; } = session;

        public long LastActivityTimestamp => Volatile.Read(ref lastActivityTimestamp);

        public void Touch(long timestamp) => Volatile.Write(ref lastActivityTimestamp, timestamp);
    }
}