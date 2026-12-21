namespace Ama.Enterprise.P2p.UnitTests.Services.Algorithms;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Algorithms;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class BoundedTtlCacheAndGossipAlgorithmTests
{
    [Fact]
    public void BoundedTtlCache_TryAdd_ShouldDeduplicateAndRetrieveValues()
    {
        var cache = new BoundedTtlCache<Guid, string>();
        var key = Guid.NewGuid();

        cache.TryAdd(key, "first", maxCapacity: 10).ShouldBeTrue();
        cache.TryAdd(key, "second", maxCapacity: 10).ShouldBeFalse();

        cache.Count.ShouldBe(1);
        cache.ContainsKey(key).ShouldBeTrue();
        cache.TryGetValue(key, out var stored).ShouldBeTrue();
        stored.ShouldBe("first");
    }

    [Fact]
    public void BoundedTtlCache_TryAdd_ShouldEvictOldestEntriesInFifoOrderWhenCapacityExceeded()
    {
        var cache = new BoundedTtlCache<int, string>();

        cache.TryAdd(1, "one", maxCapacity: 3).ShouldBeTrue();
        cache.TryAdd(2, "two", maxCapacity: 3).ShouldBeTrue();
        cache.TryAdd(3, "three", maxCapacity: 3).ShouldBeTrue();
        cache.TryAdd(4, "four", maxCapacity: 3).ShouldBeTrue();

        cache.Count.ShouldBe(3);
        cache.ContainsKey(1).ShouldBeFalse();
        cache.ContainsKey(2).ShouldBeTrue();
        cache.ContainsKey(3).ShouldBeTrue();
        cache.ContainsKey(4).ShouldBeTrue();
    }

    [Fact]
    public void BoundedTtlCache_PruneExpired_ShouldUseMonotonicTimeAndPreserveUnexpiredItems()
    {
        var timeProvider = new FakeMonotonicTimeProvider();
        var cache = new BoundedTtlCache<int, string>(timeProvider: timeProvider);

        cache.TryAdd(1, "early-1", maxCapacity: 10).ShouldBeTrue();
        cache.TryAdd(2, "early-2", maxCapacity: 10).ShouldBeTrue();

        timeProvider.Advance(TimeSpan.FromSeconds(10));
        cache.TryAdd(3, "recent", maxCapacity: 10).ShouldBeTrue();

        timeProvider.Advance(TimeSpan.FromSeconds(15));
        var pruned = cache.PruneExpired(TimeSpan.FromSeconds(20));

        pruned.ShouldBe(2);
        cache.Count.ShouldBe(1);
        cache.ContainsKey(1).ShouldBeFalse();
        cache.ContainsKey(2).ShouldBeFalse();
        cache.ContainsKey(3).ShouldBeTrue();
    }

    [Fact]
    public void BoundedTtlCache_TakeKeys_ShouldRespectUpperBoundAndHandleNonPositiveCounts()
    {
        var cache = new BoundedTtlCache<int, int>();
        for (var i = 0; i < 8; i++)
        {
            cache.TryAdd(i, i * 10, maxCapacity: 16).ShouldBeTrue();
        }

        cache.TakeKeys(0).ShouldBeEmpty();
        cache.TakeKeys(-5).ShouldBeEmpty();

        var subset = cache.TakeKeys(3);
        subset.Length.ShouldBe(3);
    }

    [Fact]
    public void BoundedTtlCache_NullKey_ShouldThrowArgumentNullException()
    {
        var cache = new BoundedTtlCache<string, int>();

        Should.Throw<ArgumentNullException>(() => cache.ContainsKey(null!));
        Should.Throw<ArgumentNullException>(() => cache.TryGetValue(null!, out _));
        Should.Throw<ArgumentNullException>(() => cache.TryAdd(null!, 1, maxCapacity: 5));
    }

    [Fact]
    public async Task GossipAlgorithm_BroadcastAndInboundForwarding_ShouldDeduplicateDecrementTtlAndReportPeerHealth()
    {
        const string meshId = "gossip-unit-mesh";
        var localPeerId = Guid.NewGuid();
        var remotePeer = new PeerNode(
            new PeerId(Guid.NewGuid()),
            new TcpPeerEndpoint("127.0.0.1", 19001));

        var sentMessages = new ConcurrentQueue<GossipMessage>();
        var dispatchedPayloads = new ConcurrentQueue<byte[]>();
        var firstForwardTcs = new TaskCompletionSource<GossipMessage>(TaskCreationOptions.RunContinuationsAsynchronously);

        var routerMock = new Mock<ITransportRouter>();
        routerMock
            .Setup(r => r.SendAsync(It.IsAny<PeerEndpoint>(), It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Callback<PeerEndpoint, IMeshMessage, CancellationToken>((_, msg, _) =>
            {
                if (msg is GossipMessage gm)
                {
                    sentMessages.Enqueue(gm);
                    firstForwardTcs.TrySetResult(gm);
                }
            })
            .Returns(Task.CompletedTask);

        var selectorMock = new Mock<IPeerSelector>();
        selectorMock
            .Setup(s => s.GetPeersAsync(It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync([remotePeer]);

        var dispatcherMock = new Mock<IApplicationPayloadDispatcher>();
        dispatcherMock
            .Setup(d => d.DispatchAsync(meshId, It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Callback<string, PeerId, ReadOnlyMemory<byte>, CancellationToken>((_, _, payload, _) => dispatchedPayloads.Enqueue(payload.ToArray()))
            .Returns(Task.CompletedTask);

        var healthReporterMock = new Mock<IPeerHealthReporter>();
        healthReporterMock
            .Setup(h => h.ReportSendSuccessAsync(remotePeer.Id, It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddKeyedSingleton(meshId, routerMock.Object);
        services.AddKeyedSingleton(meshId, selectorMock.Object);
        services.AddKeyedSingleton(meshId, dispatcherMock.Object);
        services.AddKeyedSingleton(meshId, healthReporterMock.Object);
        services.Configure<P2pNodeOptions>(meshId, o => o.LocalPeerId = localPeerId);
        services.Configure<GossipOptions>(meshId, o =>
        {
            o.GossipInterval = TimeSpan.FromMilliseconds(20);
            o.Fanout = 1;
            o.DefaultTimeToLive = 4;
        });

        await using var sp = services.BuildServiceProvider();
        using var algorithm = new GossipAlgorithm(
            meshId,
            sp,
            sp.GetRequiredService<IOptionsMonitor<GossipOptions>>(),
            sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
            NullLogger<GossipAlgorithm>.Instance);

        await algorithm.StartAsync(CancellationToken.None);

        var inboundId = Guid.NewGuid();
        var inboundMessage = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            inboundId,
            remotePeer.Id,
            timeToLive: 3,
            new byte[] { 1, 2, 3 });

        await algorithm.ProcessMessageAsync(inboundMessage, CancellationToken.None);
        await algorithm.ProcessMessageAsync(inboundMessage, CancellationToken.None);

        var forwarded = await firstForwardTcs.Task.WaitAsync(TimeSpan.FromSeconds(3));
        await algorithm.StopAsync(CancellationToken.None);

        dispatchedPayloads.Count.ShouldBe(1);
        forwarded.MessageId.ShouldBe(inboundId);
        forwarded.TimeToLive.ShouldBe(2);
        healthReporterMock.Verify(h => h.ReportSendSuccessAsync(remotePeer.Id, It.IsAny<CancellationToken>()), Times.AtLeastOnce);
    }

    [Fact]
    public async Task PushPullGossipAlgorithm_DigestAndPullRequest_ShouldRequestMissingIdsAndFulfillCachedPayloads()
    {
        const string meshId = "pushpull-unit-mesh";
        var localPeerId = Guid.NewGuid();
        var remotePeer = new PeerNode(
            new PeerId(Guid.NewGuid()),
            new TcpPeerEndpoint("127.0.0.1", 19002));

        var outboundMessages = new List<GossipMessage>();

        var routerMock = new Mock<ITransportRouter>();
        routerMock
            .Setup(r => r.SendAsync(remotePeer.Endpoint!, It.IsAny<IMeshMessage>(), It.IsAny<CancellationToken>()))
            .Callback<PeerEndpoint, IMeshMessage, CancellationToken>((_, msg, _) =>
            {
                if (msg is GossipMessage gm)
                {
                    lock (outboundMessages)
                    {
                        outboundMessages.Add(gm);
                    }
                }
            })
            .Returns(Task.CompletedTask);

        var selectorMock = new Mock<IPeerSelector>();
        selectorMock
            .Setup(s => s.GetPeersAsync(It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Array.Empty<PeerNode>());

        var dispatcherMock = new Mock<IApplicationPayloadDispatcher>();
        dispatcherMock
            .Setup(d => d.DispatchAsync(meshId, It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var registryMock = new Mock<IPeerRegistry>();
        registryMock
            .Setup(r => r.TryGetPeerAsync(meshId, remotePeer.Id, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new PeerRegistryEntry(remotePeer, PeerStatus.Active));
        registryMock
            .Setup(r => r.GetAllPeersAsync(meshId, It.IsAny<CancellationToken>()))
            .ReturnsAsync([remotePeer]);

        var services = new ServiceCollection();
        services.AddSingleton(registryMock.Object);
        services.AddKeyedSingleton(meshId, routerMock.Object);
        services.AddKeyedSingleton(meshId, selectorMock.Object);
        services.AddKeyedSingleton(meshId, dispatcherMock.Object);
        services.Configure<P2pNodeOptions>(meshId, o => o.LocalPeerId = localPeerId);
        services.Configure<PushPullGossipOptions>(meshId, o =>
        {
            o.GossipInterval = TimeSpan.FromSeconds(10);
            o.EnablePushPull = false;
            o.PushPullDisabledDelay = TimeSpan.FromSeconds(10);
        });

        await using var sp = services.BuildServiceProvider();
        using var algorithm = new PushPullGossipAlgorithm(
            meshId,
            sp,
            sp.GetRequiredService<IOptionsMonitor<PushPullGossipOptions>>(),
            sp.GetRequiredService<IOptionsMonitor<P2pNodeOptions>>(),
            NullLogger<PushPullGossipAlgorithm>.Instance);

        await algorithm.StartAsync(CancellationToken.None);

        var cachedId = Guid.NewGuid();
        var cachedBroadcast = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            cachedId,
            remotePeer.Id,
            timeToLive: 1,
            new byte[] { 9, 8, 7 });
        await algorithm.ProcessMessageAsync(cachedBroadcast, CancellationToken.None);

        var missingId = Guid.NewGuid();
        var digestFromRemote = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            remotePeer.Id,
            timeToLive: 1,
            GossipMessageType.Digest,
            [cachedId, missingId],
            ReadOnlyMemory<byte>.Empty);
        await algorithm.ProcessMessageAsync(digestFromRemote, CancellationToken.None);

        var pullReqFromRemote = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            remotePeer.Id,
            timeToLive: 1,
            GossipMessageType.PullRequest,
            [cachedId],
            ReadOnlyMemory<byte>.Empty);
        await algorithm.ProcessMessageAsync(pullReqFromRemote, CancellationToken.None);

        await algorithm.StopAsync(CancellationToken.None);

        outboundMessages.Count.ShouldBe(2);
        outboundMessages[0].MessageType.ShouldBe(GossipMessageType.PullRequest);
        outboundMessages[0].DigestIds.ShouldBe([missingId]);

        outboundMessages[1].MessageType.ShouldBe(GossipMessageType.Broadcast);
        outboundMessages[1].MessageId.ShouldBe(cachedId);
        outboundMessages[1].TimeToLive.ShouldBe(1);
        outboundMessages[1].Payload.ToArray().ShouldBe(new byte[] { 9, 8, 7 });
    }

    private sealed class FakeMonotonicTimeProvider : TimeProvider
    {
        private long currentTicks = Stopwatch.Frequency;

        public override long TimestampFrequency => Stopwatch.Frequency;

        public override long GetTimestamp() => Interlocked.Read(ref currentTicks);

        public void Advance(TimeSpan delta)
        {
            var ticksToAdd = (long)(delta.TotalSeconds * Stopwatch.Frequency);
            Interlocked.Add(ref currentTicks, ticksToAdd);
        }
    }
}