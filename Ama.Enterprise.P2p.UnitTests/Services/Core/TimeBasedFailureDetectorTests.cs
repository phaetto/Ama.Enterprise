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

public sealed class TimeBasedFailureDetectorTests
{
    private const string TestMeshId = "TestMesh";
    private readonly TimeBasedFailureDetector detector;
    private readonly FailureDetectorOptions detectorOptions;

    public TimeBasedFailureDetectorTests()
    {
        detectorOptions = new FailureDetectorOptions { HeartbeatInterval = TimeSpan.FromMilliseconds(50) }; // Short interval for testing
        
        var optionsMock = new Mock<IOptionsMonitor<FailureDetectorOptions>>();
        optionsMock.Setup(o => o.Get(TestMeshId)).Returns(detectorOptions);
        
        var loggerMock = new Mock<ILogger<TimeBasedFailureDetector>>();
        
        detector = new TimeBasedFailureDetector(TestMeshId, optionsMock.Object, loggerMock.Object);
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

        // Wait to miss > 3 intervals (50ms * 3 = 150ms)
        await Task.Delay(180);

        // Act
        var status = await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None);

        // Assert
        // Since Task.Delay is not 100% precise, we assert Suspect or Dead just in case the delay spiked over 6 intervals.
        status.ShouldBeOneOf(PeerStatus.Suspect, PeerStatus.Dead);
        
        // Generally, it should hit Suspect if the runner executes exactly after 180ms
        if (status == PeerStatus.Dead)
        {
            // Edge case warning if machine is extremely slow
            Console.WriteLine("Warning: Task.Delay took too long, peer reached Dead state.");
        }
    }

    [Fact]
    public async Task EvaluatePeerHealthAsync_MissedSixIntervals_ShouldReturnDead()
    {
        // Arrange
        var peerId = new PeerId(Guid.NewGuid());
        await detector.RecordHeartbeatAsync(peerId, CancellationToken.None);

        // Wait to miss > 6 intervals (50ms * 6 = 300ms)
        await Task.Delay(350);

        // Act
        var status = await detector.EvaluatePeerHealthAsync(peerId, CancellationToken.None);

        // Assert
        status.ShouldBe(PeerStatus.Dead);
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
}