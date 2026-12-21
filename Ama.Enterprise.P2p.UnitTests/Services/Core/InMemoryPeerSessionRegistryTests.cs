namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Extensions;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class InMemoryPeerSessionRegistryTests
{
    private const string MeshA = "EnterpriseMeshA";
    private const string MeshB = "EnterpriseMeshB";

    [Fact]
    public async Task GetSessionAsync_RefreshesSlidingActivityWindow_AndEvictsOnceSessionEvictionTimeoutElapses()
    {
        var timeProvider = new FakeTimeProvider();
        var optionsMonitorMock = CreateOptionsMonitor((MeshA, TimeSpan.FromMinutes(10)));
        using var registry = new InMemoryPeerSessionRegistry(optionsMonitorMock.Object, timeProvider);

        var peerId = new PeerId(Guid.NewGuid());
        var session = CreateSession("sess-sliding", timeProvider.GetUtcNow().AddHours(2));

        await registry.AddOrUpdateSessionAsync(MeshA, peerId, session, CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(1);

        // Advance 6 minutes (< 10 minute eviction timeout): reading touches activity timestamp.
        timeProvider.Advance(TimeSpan.FromMinutes(6), invokeTimers: false);
        var activeFirstRead = await registry.GetSessionAsync(MeshA, peerId, CancellationToken.None);
        activeFirstRead.ShouldNotBeNull();
        activeFirstRead.Value.ShouldBe(session);

        // Advance another 6 minutes (12 minutes total since creation, but only 6 minutes since last read).
        timeProvider.Advance(TimeSpan.FromMinutes(6), invokeTimers: false);
        var activeSecondRead = await registry.GetSessionAsync(MeshA, peerId, CancellationToken.None);
        activeSecondRead.ShouldNotBeNull();
        activeSecondRead.Value.ShouldBe(session);

        // Advance 10 full minutes without activity: session must now be evicted on read.
        timeProvider.Advance(TimeSpan.FromMinutes(10), invokeTimers: false);
        var expiredRead = await registry.GetSessionAsync(MeshA, peerId, CancellationToken.None);
        expiredRead.ShouldBeNull();
        registry.TrackedSessionCount.ShouldBe(0);
    }

    [Fact]
    public async Task PeriodicSweep_ProactivelyEvictsInactiveSessions_WithoutRequiringGetSessionCalls_AndDisarmsWhenEmpty()
    {
        var timeProvider = new FakeTimeProvider();
        var optionsMonitorMock = CreateOptionsMonitor((MeshA, TimeSpan.FromSeconds(10)));
        using var registry = new InMemoryPeerSessionRegistry(optionsMonitorMock.Object, timeProvider);

        timeProvider.ActiveTimerCount.ShouldBe(0);

        var inactivePeerId = new PeerId(Guid.NewGuid());
        var activePeerId = new PeerId(Guid.NewGuid());
        var tokenExpiry = timeProvider.GetUtcNow().AddHours(1);

        await registry.AddOrUpdateSessionAsync(MeshA, inactivePeerId, CreateSession("sess-inactive", tokenExpiry), CancellationToken.None);
        await registry.AddOrUpdateSessionAsync(MeshA, activePeerId, CreateSession("sess-active", tokenExpiry), CancellationToken.None);

        registry.TrackedSessionCount.ShouldBe(2);
        timeProvider.ActiveTimerCount.ShouldBe(1);

        // Advance 6 seconds: timer ticks at 5s (both still < 10s), then activePeer touches its session.
        timeProvider.Advance(TimeSpan.FromSeconds(6));
        registry.TrackedSessionCount.ShouldBe(2);

        var touched = await registry.GetSessionAsync(MeshA, activePeerId, CancellationToken.None);
        touched.ShouldNotBeNull();

        // Advance 5 more seconds (t = 11s): inactivePeer idle for 11s >= 10s, activePeer idle for 5s < 10s.
        timeProvider.Advance(TimeSpan.FromSeconds(5));
        registry.TrackedSessionCount.ShouldBe(1);
        timeProvider.ActiveTimerCount.ShouldBe(1);

        // Advance 5 more seconds (t = 16s): activePeer now idle for 10s >= 10s; timer sweeps last entry and disarms.
        timeProvider.Advance(TimeSpan.FromSeconds(5));
        registry.TrackedSessionCount.ShouldBe(0);
        timeProvider.ActiveTimerCount.ShouldBe(0);

        // Adding a new session re-arms the sweep timer automatically.
        var newPeerId = new PeerId(Guid.NewGuid());
        await registry.AddOrUpdateSessionAsync(MeshA, newPeerId, CreateSession("sess-rearmed", tokenExpiry), CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(1);
        timeProvider.ActiveTimerCount.ShouldBe(1);
    }

    [Fact]
    public async Task PeriodicSweep_ProactivelyEvictsTokenExpiredSessions_EvenWhenSessionEvictionTimeoutIsLong()
    {
        var timeProvider = new FakeTimeProvider();
        var optionsMonitorMock = CreateOptionsMonitor((MeshA, TimeSpan.FromHours(1)));
        using var registry = new InMemoryPeerSessionRegistry(optionsMonitorMock.Object, timeProvider);

        var peerId = new PeerId(Guid.NewGuid());
        var shortLivedSession = CreateSession("sess-short-token", timeProvider.GetUtcNow().AddSeconds(4));

        await registry.AddOrUpdateSessionAsync(MeshA, peerId, shortLivedSession, CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(1);

        timeProvider.Advance(TimeSpan.FromSeconds(5));

        registry.TrackedSessionCount.ShouldBe(0);
        (await registry.GetSessionAsync(MeshA, peerId, CancellationToken.None)).ShouldBeNull();
    }

    [Fact]
    public async Task PerMeshSessionEvictionTimeout_IsolatesMeshExpirationBoundaries()
    {
        var timeProvider = new FakeTimeProvider();
        var optionsMonitorMock = CreateOptionsMonitor(
            (MeshA, TimeSpan.FromSeconds(6)),
            (MeshB, TimeSpan.FromMinutes(5)));
        using var registry = new InMemoryPeerSessionRegistry(optionsMonitorMock.Object, timeProvider);

        var sharedPeerId = new PeerId(Guid.NewGuid());
        var tokenExpiry = timeProvider.GetUtcNow().AddHours(1);

        await registry.AddOrUpdateSessionAsync(MeshA, sharedPeerId, CreateSession("sess-mesh-a", tokenExpiry), CancellationToken.None);
        await registry.AddOrUpdateSessionAsync(MeshB, sharedPeerId, CreateSession("sess-mesh-b", tokenExpiry), CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(2);

        timeProvider.Advance(TimeSpan.FromSeconds(8));

        registry.TrackedSessionCount.ShouldBe(1);
        (await registry.GetSessionAsync(MeshA, sharedPeerId, CancellationToken.None)).ShouldBeNull();
        (await registry.GetSessionAsync(MeshB, sharedPeerId, CancellationToken.None)).ShouldNotBeNull();
    }

    [Fact]
    public async Task OnPeerDepartedAsync_AndDeadStatusChange_EvictTargetMeshPeerSessionImmediately()
    {
        var timeProvider = new FakeTimeProvider();
        using var registry = new InMemoryPeerSessionRegistry(timeProvider: timeProvider);

        var peer1 = new PeerId(Guid.NewGuid());
        var peer2 = new PeerId(Guid.NewGuid());
        var expiry = timeProvider.GetUtcNow().AddHours(1);

        await registry.AddOrUpdateSessionAsync(MeshA, peer1, CreateSession("mA-p1", expiry), CancellationToken.None);
        await registry.AddOrUpdateSessionAsync(MeshA, peer2, CreateSession("mA-p2", expiry), CancellationToken.None);
        await registry.AddOrUpdateSessionAsync(MeshB, peer1, CreateSession("mB-p1", expiry), CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(3);

        // Departing peer1 from MeshA removes only (MeshA, peer1).
        await registry.OnPeerDepartedAsync(MeshA, peer1, CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(2);
        (await registry.GetSessionAsync(MeshA, peer1, CancellationToken.None)).ShouldBeNull();
        (await registry.GetSessionAsync(MeshA, peer2, CancellationToken.None)).ShouldNotBeNull();
        (await registry.GetSessionAsync(MeshB, peer1, CancellationToken.None)).ShouldNotBeNull();

        // Suspect status keeps session alive; Dead status evicts session immediately.
        await registry.OnPeerStatusChangedAsync(MeshA, peer2, PeerStatus.Suspect, CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(2);

        await registry.OnPeerStatusChangedAsync(MeshA, peer2, PeerStatus.Dead, CancellationToken.None);
        registry.TrackedSessionCount.ShouldBe(1);
        (await registry.GetSessionAsync(MeshA, peer2, CancellationToken.None)).ShouldBeNull();
    }

    [Fact]
    public async Task ServiceCollectionRegistration_BindsSingleSessionRegistryInstanceAsTopologyObserver_AndEvictsOnPeerRemoval()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddP2pMesh(MeshA)
            .AddSessionAuthentication<StubSessionTokenValidator>(opts => opts.SessionEvictionTimeout = TimeSpan.FromMinutes(15))
            .EnableZeroTrustRouting();

        services.AddP2pMesh(MeshB)
            .AddSessionAuthentication<StubSessionTokenValidator>(opts => opts.SessionEvictionTimeout = TimeSpan.FromMinutes(30))
            .EnableZeroTrustRouting();

        await using var provider = services.BuildServiceProvider();

        var sessionRegistry = provider.GetRequiredService<IPeerSessionRegistry>();
        var concreteSessionRegistry = sessionRegistry.ShouldBeOfType<InMemoryPeerSessionRegistry>();

        var matchingObservers = provider.GetServices<IPeerTopologyObserver>()
            .OfType<InMemoryPeerSessionRegistry>()
            .ToList();

        matchingObservers.Count.ShouldBe(1);
        matchingObservers[0].ShouldBeSameAs(concreteSessionRegistry);

        var peerRegistry = provider.GetRequiredService<IPeerRegistry>();
        var peerId = new PeerId(Guid.NewGuid());
        var peerNode = new PeerNode(peerId, new TcpPeerEndpoint("127.0.0.1", 9100));

        await peerRegistry.AddOrUpdatePeerAsync(MeshA, peerNode, PeerStatus.Active, CancellationToken.None);
        await sessionRegistry.AddOrUpdateSessionAsync(MeshA, peerId, CreateSession("di-sess", DateTimeOffset.UtcNow.AddHours(1)), CancellationToken.None);
        concreteSessionRegistry.TrackedSessionCount.ShouldBe(1);

        // Removing the peer from IPeerRegistry triggers IPeerTopologyObserver.OnPeerDepartedAsync automatically.
        await peerRegistry.RemovePeerAsync(MeshA, peerId, CancellationToken.None);

        concreteSessionRegistry.TrackedSessionCount.ShouldBe(0);
        (await sessionRegistry.GetSessionAsync(MeshA, peerId, CancellationToken.None)).ShouldBeNull();
    }

    [Fact]
    public async Task TopologyObserverAndMutationMethods_ValidateNullAndEmptyParameters_AndDisposeStopsTimers()
    {
        var timeProvider = new FakeTimeProvider();
        var registry = new InMemoryPeerSessionRegistry(timeProvider: timeProvider);
        var validPeerId = new PeerId(Guid.NewGuid());
        var emptyPeerId = new PeerId(Guid.Empty);
        var validNode = new PeerNode(validPeerId, new TcpPeerEndpoint("127.0.0.1", 9200));
        var emptyNode = new PeerNode(emptyPeerId, new TcpPeerEndpoint("127.0.0.1", 9200));

        await Should.ThrowAsync<ArgumentException>(() =>
            registry.AddOrUpdateSessionAsync(MeshA, validPeerId, default, CancellationToken.None));

        await Should.ThrowAsync<ArgumentException>(() =>
            registry.OnPeerJoinedAsync(" ", validNode, CancellationToken.None));
        await Should.ThrowAsync<ArgumentException>(() =>
            registry.OnPeerJoinedAsync(MeshA, emptyNode, CancellationToken.None));

        await Should.ThrowAsync<ArgumentException>(() =>
            registry.OnPeerDepartedAsync("", validPeerId, CancellationToken.None));
        await Should.ThrowAsync<ArgumentException>(() =>
            registry.OnPeerDepartedAsync(MeshA, emptyPeerId, CancellationToken.None));

        await Should.ThrowAsync<ArgumentException>(() =>
            registry.OnPeerStatusChangedAsync("   ", validPeerId, PeerStatus.Dead, CancellationToken.None));
        await Should.ThrowAsync<ArgumentException>(() =>
            registry.OnPeerStatusChangedAsync(MeshA, emptyPeerId, PeerStatus.Dead, CancellationToken.None));

        await registry.AddOrUpdateSessionAsync(MeshA, validPeerId, CreateSession("dispose-test", timeProvider.GetUtcNow().AddHours(1)), CancellationToken.None);
        timeProvider.ActiveTimerCount.ShouldBe(1);

        registry.Dispose();
        timeProvider.ActiveTimerCount.ShouldBe(0);
    }

    private static SessionContext CreateSession(string sessionId, DateTimeOffset expiresAt)
    {
        return new SessionContext(
            sessionId,
            new Dictionary<string, string>(StringComparer.Ordinal) { ["role"] = "node" },
            expiresAt);
    }

    private static Mock<IOptionsMonitor<SessionAuthenticatorOptions>> CreateOptionsMonitor(
        params (string MeshId, TimeSpan Timeout)[] configurations)
    {
        var monitorMock = new Mock<IOptionsMonitor<SessionAuthenticatorOptions>>();
        var defaultOptions = new SessionAuthenticatorOptions();

        monitorMock
            .Setup(m => m.Get(It.IsAny<string?>()))
            .Returns(defaultOptions);

        foreach (var configuration in configurations)
        {
            var opts = new SessionAuthenticatorOptions
            {
                RequireSession = true,
                SessionEvictionTimeout = configuration.Timeout
            };

            monitorMock
                .Setup(m => m.Get(configuration.MeshId))
                .Returns(opts);
        }

        return monitorMock;
    }

    private sealed class StubSessionTokenValidator : ISessionTokenValidator
    {
        public Task<ReadOnlyMemory<byte>> GetLocalTokenBytesAsync(string meshId, CancellationToken cancellationToken)
        {
            return Task.FromResult<ReadOnlyMemory<byte>>(new byte[] { 1, 2, 3 });
        }

        public Task<SessionContext?> ValidateTokenAsync(string meshId, ReadOnlyMemory<byte> tokenBytes, CancellationToken cancellationToken)
        {
            var session = CreateSession("stub-session", DateTimeOffset.UtcNow.AddHours(1));
            return Task.FromResult<SessionContext?>(session);
        }
    }

    private sealed class FakeTimeProvider : TimeProvider
    {
        private readonly Lock syncLock = new();
        private readonly List<FakeTimer> timers = new();
        private DateTimeOffset utcNow = new(2026, 4, 1, 12, 0, 0, TimeSpan.Zero);
        private long timestampTicks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public int ActiveTimerCount
        {
            get
            {
                lock (syncLock)
                {
                    return timers.Count(t => t.IsScheduled);
                }
            }
        }

        public override DateTimeOffset GetUtcNow()
        {
            lock (syncLock)
            {
                return utcNow;
            }
        }

        public override long GetTimestamp()
        {
            lock (syncLock)
            {
                return timestampTicks;
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            ArgumentNullException.ThrowIfNull(callback);

            FakeTimer timer;
            lock (syncLock)
            {
                timer = new FakeTimer(this, callback, state, timestampTicks, dueTime, period);
                timers.Add(timer);
            }

            return timer;
        }

        public void Advance(TimeSpan delta, bool invokeTimers = true)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(delta, TimeSpan.Zero);

            List<FakeTimer>? dueTimers = null;
            lock (syncLock)
            {
                utcNow = utcNow.Add(delta);
                timestampTicks += delta.Ticks;

                if (invokeTimers)
                {
                    foreach (var timer in timers)
                    {
                        if (timer.TryPrepareFireLocked(timestampTicks))
                        {
                            dueTimers ??= new List<FakeTimer>();
                            dueTimers.Add(timer);
                        }
                    }
                }
            }

            if (dueTimers is not null)
            {
                foreach (var timer in dueTimers)
                {
                    timer.InvokeCallback();
                }
            }
        }

        internal void UpdateTimerSchedule(FakeTimer timer, TimeSpan dueTime, TimeSpan period)
        {
            lock (syncLock)
            {
                timer.UpdateScheduleLocked(timestampTicks, dueTime, period);
            }
        }

        internal void RemoveTimer(FakeTimer timer)
        {
            lock (syncLock)
            {
                timers.Remove(timer);
            }
        }
    }

    private sealed class FakeTimer : ITimer
    {
        private readonly FakeTimeProvider owner;
        private readonly TimerCallback callback;
        private readonly object? state;
        private long? nextDueTicks;
        private long? periodTicks;
        private bool disposed;

        public bool IsScheduled => !disposed && nextDueTicks.HasValue;

        public FakeTimer(
            FakeTimeProvider owner,
            TimerCallback callback,
            object? state,
            long currentTicks,
            TimeSpan dueTime,
            TimeSpan period)
        {
            this.owner = owner;
            this.callback = callback;
            this.state = state;
            UpdateScheduleLocked(currentTicks, dueTime, period);
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            if (disposed)
            {
                return false;
            }

            owner.UpdateTimerSchedule(this, dueTime, period);
            return true;
        }

        public void Dispose()
        {
            disposed = true;
            nextDueTicks = null;
            periodTicks = null;
            owner.RemoveTimer(this);
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }

        internal void UpdateScheduleLocked(long currentTicks, TimeSpan dueTime, TimeSpan period)
        {
            if (disposed || dueTime == Timeout.InfiniteTimeSpan)
            {
                nextDueTicks = null;
            }
            else
            {
                nextDueTicks = currentTicks + Math.Max(0L, dueTime.Ticks);
            }

            periodTicks = period == Timeout.InfiniteTimeSpan || period <= TimeSpan.Zero
                ? null
                : period.Ticks;
        }

        internal bool TryPrepareFireLocked(long targetTicks)
        {
            if (disposed || !nextDueTicks.HasValue || targetTicks < nextDueTicks.Value)
            {
                return false;
            }

            if (periodTicks.HasValue)
            {
                while (nextDueTicks.Value <= targetTicks)
                {
                    nextDueTicks += periodTicks.Value;
                }
            }
            else
            {
                nextDueTicks = null;
            }

            return true;
        }

        internal void InvokeCallback()
        {
            if (!disposed)
            {
                callback(state);
            }
        }
    }
}