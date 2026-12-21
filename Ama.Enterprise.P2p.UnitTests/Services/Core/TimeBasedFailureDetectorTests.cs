namespace Ama.Enterprise.P2p.UnitTests.Services.Core;

using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Shouldly;
using Xunit;

public sealed class TimeBasedFailureDetectorTests : IDisposable
{
    private const string TestMeshId = "TestMesh";
    private readonly FakeMonotonicTimeProvider timeProvider;
    private readonly Mock<IOptionsMonitor<FailureDetectorOptions>> optionsMock;
    private readonly Mock<ILogger<TimeBasedFailureDetector>> loggerMock;
    private readonly TimeBasedFailureDetector detector;
    private readonly FailureDetectorOptions detectorOptions;

    public TimeBasedFailureDetectorTests()
    {
        timeProvider = new FakeMonotonicTimeProvider();
        detectorOptions = new FailureDetectorOptions
        {
            HeartbeatInterval = TimeSpan.FromMilliseconds(50)
        };

        optionsMock = new Mock<IOptionsMonitor<FailureDetectorOptions>>();
        optionsMock.Setup(o => o.Get(TestMeshId)).Returns(detectorOptions);

        loggerMock = new Mock<ILogger<TimeBasedFailureDetector>>();

        detector = new TimeBasedFailureDetector(
            TestMeshId,
            optionsMock.Object,
            loggerMock.Object,
            timeProvider: timeProvider);
    }

    public void Dispose()
    {
        detector.Dispose();
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_NoHeartbeatRecorded_ShouldReturnDead()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());

        // Act
        var status = await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None);

        // Assert
        status.ShouldBe(PeerStatus.Dead);
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_RecentHeartbeat_ShouldReturnActive()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(20));

        // Act
        var status = await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None);

        // Assert
        status.ShouldBe(PeerStatus.Active);
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_MissedThreeIntervals_ShouldReturnSuspect()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);

        // Advance monotonically to reach 3 intervals (50ms * 3 = 150ms)
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(150));

        // Act
        var status = await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None);

        // Assert
        status.ShouldBe(PeerStatus.Suspect);
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_MissedSixIntervals_ShouldReturnDead()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);

        // Advance monotonically to reach 6 intervals (50ms * 6 = 300ms)
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(300));

        // Act
        var status = await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None);

        // Assert
        status.ShouldBe(PeerStatus.Dead);
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_WhenWallClockSkewsForwardOrBackward_ShouldDependOnlyOnMonotonicTime()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);

        // Simulate a large forward NTP/VM wall-clock jump while monotonic elapsed time is only 10ms
        timeProvider.ShiftWallClock(TimeSpan.FromHours(12));
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));

        // Act & Assert - Must not falsely mark peer Dead due to forward wall-clock jump
        (await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Active);

        // Simulate a large backward NTP/VM wall-clock jump while monotonic elapsed time crosses Suspect (150ms total)
        timeProvider.ShiftWallClock(TimeSpan.FromHours(-24));
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(140));

        (await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Suspect);

        // Advance monotonic time to Dead threshold (300ms total) while wall clock remains in the past
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(150));

        (await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Dead);
    }

    [Fact]
    public async Task RecordSendFailureAsync_WhenWallClockSkews_ShouldUseMonotonicElapsedTimeForThresholds()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        detectorOptions.ConsecutiveSendFailuresForSuspect = 5;
        detectorOptions.ConsecutiveSendFailuresForDead = 10;
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);

        // Forward wall-clock jump alone must not cause a single transient failure to escalate to Dead
        timeProvider.ShiftWallClock(TimeSpan.FromHours(6));
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        (await detector.RecordSendFailureAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Active);

        // Backward wall-clock jump must not hide monotonic Suspect/Dead elapsed thresholds
        timeProvider.ShiftWallClock(TimeSpan.FromHours(-12));
        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(140));
        (await detector.RecordSendFailureAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Suspect);

        timeProvider.AdvanceMonotonic(TimeSpan.FromMilliseconds(150));
        (await detector.RecordSendFailureAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Dead);
    }

    [Fact]
    public async Task DefaultSystemTimeProvider_WhenHeartbeatRecorded_ShouldEvaluateActive()
    {
        // Arrange
        using var systemDetector = new TimeBasedFailureDetector(TestMeshId, optionsMock.Object, loggerMock.Object);
        var peerId = new PeerId(Guid.NewGuid());

        // Act
        await systemDetector.RecordHeartbeatAsync(peerId, CancellationToken.None);
        var status = await systemDetector.EvaluatePeerHealthAsync(peerId, CancellationToken.None);

        // Assert
        status.ShouldBe(PeerStatus.Active);
    }

    [Fact]
    public async Task RecordHeartbeatAsync_EmptyGuid_ShouldThrowArgumentException()
    {
        // Act & Assert
        await Should.ThrowAsync<ArgumentException>(async () =>
            await detector.RecordHeartbeatAsync(new PeerId(Guid.Empty), CancellationToken.None));
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_EmptyGuid_ShouldThrowArgumentException()
    {
        // Act & Assert
        await Should.ThrowAsync<ArgumentException>(async () =>
            await detector.EvaluatePeerHealthAsync(new PeerId(Guid.Empty), CancellationToken.None));
    }

    [Fact]
    public async Task RecordSendFailureAsync_SingleTransientFailure_ShouldKeepPeerActive_AndResetOnSendSuccess()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        detectorOptions.HeartbeatInterval = TimeSpan.FromSeconds(10);
        detectorOptions.ConsecutiveSendFailuresForSuspect = 2;
        detectorOptions.ConsecutiveSendFailuresForDead = 4;
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);

        // Act - First failure is absorbed as transient
        var statusAfterFirst = await detector.RecordSendFailureAsync(peerId, CancellationToken.None);
        statusAfterFirst.ShouldBe(PeerStatus.Active);

        // A subsequent successful outbound send resets the transient counter
        await detector.RecordSendSuccessAsync(peerId, CancellationToken.None);

        // Another single isolated failure should still remain Active
        var statusAfterResetAndSingleFailure = await detector.RecordSendFailureAsync(peerId, CancellationToken.None);
        statusAfterResetAndSingleFailure.ShouldBe(PeerStatus.Active);
    }

    [Fact]
    public async Task RecordSendFailureAsync_ConsecutiveFailures_ShouldTransitionActiveToSuspectToDead()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        detectorOptions.HeartbeatInterval = TimeSpan.FromSeconds(10);
        detectorOptions.ConsecutiveSendFailuresForSuspect = 2;
        detectorOptions.ConsecutiveSendFailuresForDead = 4;
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);

        // Act & Assert
        (await detector.RecordSendFailureAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Active);
        (await detector.RecordSendFailureAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Suspect);
        (await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Suspect);

        // Once Suspect, outbound send success alone must not clear suspicion until an inbound heartbeat arrives
        await detector.RecordSendSuccessAsync(peerId, CancellationToken.None);
        (await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Suspect);

        (await detector.RecordSendFailureAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Suspect);
        (await detector.RecordSendFailureAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Dead);
        (await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Dead);

        // An inbound heartbeat clears all send failure state and restores Active
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);
        (await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None)).ShouldBe(PeerStatus.Active);
    }

    [Fact]
    public async Task RecordSendFailureAsync_EmptyGuid_ShouldThrowArgumentException()
    {
        await Should.ThrowAsync<ArgumentException>(async () =>
            await detector.RecordSendFailureAsync(new PeerId(Guid.Empty), CancellationToken.None));
    }

    [Fact]
    public async Task RecordSendSuccessAsync_EmptyGuid_ShouldThrowArgumentException()
    {
        await Should.ThrowAsync<ArgumentException>(async () =>
            await detector.RecordSendSuccessAsync(new PeerId(Guid.Empty), CancellationToken.None));
    }

    private sealed class FakeMonotonicTimeProvider : TimeProvider
    {
        private long monotonicTimestamp = TimeSpan.FromHours(1).Ticks;
        private DateTimeOffset utcNow = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref monotonicTimestamp);

        public override DateTimeOffset GetUtcNow() => utcNow;

        public void AdvanceMonotonic(TimeSpan elapsed)
        {
            Interlocked.Add(ref monotonicTimestamp, elapsed.Ticks);
        }

        public void ShiftWallClock(TimeSpan delta)
        {
            utcNow = utcNow.Add(delta);
        }
    }
}