namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Attributes;
using Ama.CRDT.Extensions;
using Ama.CRDT.Models;
using Ama.CRDT.Models.Aot;
using Ama.CRDT.Models.Intents;
using Ama.CRDT.Services.Providers;
using Ama.Enterprise.CRDT.Distributed.Extensions;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.AntiEntropy;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Lifecycle;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Sharding;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Models.Transports;
using Ama.Enterprise.P2p.Services.Core;
using Ama.Enterprise.Project.Tests.Common.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Moq;
using Shouldly;

[CrdtAotType(typeof(StripePipelineGuardrailsIntegrationTests.PipelineBarrierTestState))]
[CrdtAotType(typeof(Dictionary<string, string>))]
public sealed partial class StripePipelineGuardrailsTestAotContext : CrdtAotContext
{
}

[JsonSerializable(typeof(StripePipelineGuardrailsIntegrationTests.PipelineBarrierTestState))]
[JsonSerializable(typeof(CrdtDocument<StripePipelineGuardrailsIntegrationTests.PipelineBarrierTestState>))]
public sealed partial class StripePipelineGuardrailsTestJsonContext : JsonSerializerContext
{
}

/// <summary>
/// Thorough integration tests covering Phase 1 stripe pipeline runtime guardrails:
/// <see cref="StripeExecutionFrame"/> lineage tracking, fail-fast cross-stripe synchronous wait detection,
/// maximum command cascade depth enforcement, external-only bounded queue backpressure (priority-inversion prevention),
/// and lock-free stripe deadlock watchdog diagnostics.
/// </summary>
public sealed class StripePipelineGuardrailsIntegrationTests
{
    private const string TestMeshId = "PipelineBarrierMesh";
    private const string DocTypeAlias = "barrier-doc";
    private const string DefaultReplicaId = "BarrierReplica1";

    public sealed class PipelineBarrierTestState : IEquatable<PipelineBarrierTestState>
    {
        public string Id { get; set; } = "barrier-doc";

        public Dictionary<string, string> Entries { get; set; } = new(StringComparer.Ordinal);

        public bool Equals(PipelineBarrierTestState? other)
        {
            if (other is null)
            {
                return false;
            }

            if (ReferenceEquals(this, other))
            {
                return true;
            }

            if (!string.Equals(Id, other.Id, StringComparison.Ordinal) || Entries.Count != other.Entries.Count)
            {
                return false;
            }

            foreach (var kvp in Entries)
            {
                if (!other.Entries.TryGetValue(kvp.Key, out var val) || !string.Equals(kvp.Value, val, StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => Equals(obj as PipelineBarrierTestState);

        public override int GetHashCode() => HashCode.Combine(Id, Entries.Count);
    }

    public readonly record struct CapturedLogEntryDto(LogLevel Level, string Category, string Message, Exception? Exception)
        : IEquatable<CapturedLogEntryDto>;

    public readonly record struct ShardStripePairDto(string ShardA, int StripeA, string ShardB, int StripeB)
        : IEquatable<ShardStripePairDto>;

    public readonly record struct ScopeShardRoutingProbeDto(string ScopeReplicaId, string ShardId)
        : IEquatable<ScopeShardRoutingProbeDto>;

    public readonly record struct RecordedFrameSnapshotDto(
        int StepOrder,
        StripeExecutionFrame Frame,
        bool IsTargetAffinitized) : IEquatable<RecordedFrameSnapshotDto>;

    [IntegrationFact]
    public async Task ExecutionLineage_SameStripeAndCrossStripeCascades_TracksSpawnDepthLineageAndResetsPooledCommandsCleanly()
    {
        // Arrange
        await using var sp = BuildNode();
        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var pipeline = scope.ServiceProvider.GetRequiredService<IDocumentCommandPipeline>();

        stripePool.CurrentExecutionFrame.ShouldBeNull();
        pipeline.CurrentExecutionFrame.ShouldBeNull();
        stripePool.IsCurrentThreadStripeProcessor.ShouldBeFalse();

        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);
        var recordedFrames = new ConcurrentQueue<RecordedFrameSnapshotDto>();
        var cascadeDoneTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        ProbeCommandTarget? targetA = null;
        ProbeCommandTarget? targetAInline = null;
        ProbeCommandTarget? targetB = null;

        targetAInline = new ProbeCommandTarget(
            DefaultReplicaId,
            "doc-inline-a2",
            distinctPair.ShardA,
            cmd =>
            {
                var frame = stripePool.CurrentExecutionFrame;
                frame.ShouldNotBeNull();
                recordedFrames.Enqueue(new RecordedFrameSnapshotDto(2, frame!.Value, stripePool.IsCurrentThreadProcessingTarget(targetAInline!)));
                return Task.CompletedTask;
            });

        targetB = new ProbeCommandTarget(
            DefaultReplicaId,
            "doc-cross-b",
            distinctPair.ShardB,
            async cmd =>
            {
                var frame = stripePool.CurrentExecutionFrame;
                frame.ShouldNotBeNull();
                var step = cmd.OldReplicaId == "HOP_2_B" ? 3 : 5;
                recordedFrames.Enqueue(new RecordedFrameSnapshotDto(step, frame!.Value, stripePool.IsCurrentThreadProcessingTarget(targetB!)));

                if (cmd.OldReplicaId == "HOP_2_B")
                {
                    // Hop 3 (Depth 2 -> Depth 3) back onto Stripe A via EnqueueFireAndForgetAsync
                    var hop3 = stripePool.RentCommand();
                    hop3.Target = targetA;
                    hop3.Type = DocumentCommandType.CompactMetadata;
                    hop3.OldReplicaId = "HOP_3_A";
                    await stripePool.EnqueueFireAndForgetAsync(hop3, CancellationToken.None);
                }
            });

        targetA = new ProbeCommandTarget(
            DefaultReplicaId,
            "doc-root-a",
            distinctPair.ShardA,
            async cmd =>
            {
                var outerFrame = stripePool.CurrentExecutionFrame;
                outerFrame.ShouldNotBeNull();
                pipeline.CurrentExecutionFrame.ShouldBe(outerFrame);

                if (cmd.OldReplicaId == "ROOT_0")
                {
                    recordedFrames.Enqueue(new RecordedFrameSnapshotDto(1, outerFrame!.Value, stripePool.IsCurrentThreadProcessingTarget(targetA!)));

                    // 1. Same-stripe nested inline EnqueueAndWaitAsync (Depth 0 -> Depth 1)
                    var inlineCmd = stripePool.RentCommand();
                    inlineCmd.Target = targetAInline;
                    inlineCmd.Type = DocumentCommandType.GetSnapshotData;
                    try
                    {
                        await stripePool.EnqueueAndWaitAsync(inlineCmd, CancellationToken.None);
                    }
                    finally
                    {
                        stripePool.ReturnCommand(inlineCmd);
                    }

                    // Verify outer frame was restored immediately after inline child completed
                    stripePool.CurrentExecutionFrame.ShouldBe(outerFrame);

                    // 2. Cross-stripe TryEnqueueFireAndForget (Depth 0 -> Depth 1 on Stripe B -> Depth 2...)
                    var crossCmd = stripePool.RentCommand();
                    crossCmd.Target = targetB;
                    crossCmd.Type = DocumentCommandType.ApplyRemotePatch;
                    crossCmd.OldReplicaId = "HOP_2_B";
                    stripePool.TryEnqueueFireAndForget(crossCmd).ShouldBeTrue();
                }
                else if (cmd.OldReplicaId == "HOP_3_A")
                {
                    recordedFrames.Enqueue(new RecordedFrameSnapshotDto(4, outerFrame!.Value, stripePool.IsCurrentThreadProcessingTarget(targetA!)));

                    // Same-stripe inline EnqueueFireAndForgetAsync (Depth 2 -> Depth 3)
                    var finalInlineFf = stripePool.RentCommand();
                    finalInlineFf.Target = targetAInline;
                    finalInlineFf.Type = DocumentCommandType.Checkpoint;
                    await stripePool.EnqueueFireAndForgetAsync(finalInlineFf, CancellationToken.None);

                    // Verify outer Depth-2 frame was restored after inline fire-and-forget completed
                    stripePool.CurrentExecutionFrame.ShouldBe(outerFrame);
                    cascadeDoneTcs.TrySetResult();
                }
            });

        // Act 1 - Execute multi-hop cascade
        var rootCmd = stripePool.RentCommand();
        rootCmd.Target = targetA;
        rootCmd.Type = DocumentCommandType.ApplyRemoteIntent;
        rootCmd.OldReplicaId = "ROOT_0";
        try
        {
            await stripePool.EnqueueAndWaitAsync(rootCmd, CancellationToken.None);
        }
        finally
        {
            stripePool.ReturnCommand(rootCmd);
        }

        await cascadeDoneTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);

        // External caller context must still be completely detached
        stripePool.CurrentExecutionFrame.ShouldBeNull();

        // Assert 1 - Validate every recorded execution frame in the cascade
        var snapshots = recordedFrames.ToList();
        snapshots.Count.ShouldBe(5);
        snapshots.ShouldAllBe(s => s.IsTargetAffinitized);

        // Step 1: Root command on Stripe A (Depth = 0, no parent lineage)
        var rootSnap = snapshots.Single(s => s.StepOrder == 1).Frame;
        rootSnap.StripeIndex.ShouldBe(distinctPair.StripeA);
        rootSnap.SpawnDepth.ShouldBe(0);
        rootSnap.CommandType.ShouldBe(DocumentCommandType.ApplyRemoteIntent);
        rootSnap.TargetDocumentId.ShouldBe("doc-root-a");
        rootSnap.TargetShardId.ShouldBe(distinctPair.ShardA);
        rootSnap.ScopeReplicaId.ShouldBe(DefaultReplicaId);
        rootSnap.IsInsideObserverCallback.ShouldBeFalse();
        rootSnap.ParentLineage.ShouldBeNull();

        // Step 2: Same-stripe inline EnqueueAndWaitAsync on Stripe A (Depth = 1, single-parent lineage reconstructed cleanly)
        var inlineSnap = snapshots.OrderBy(s => s.Frame.SpawnDepth).First(s => s.StepOrder == 2 && s.Frame.SpawnDepth == 1).Frame;
        inlineSnap.StripeIndex.ShouldBe(distinctPair.StripeA);
        inlineSnap.SpawnDepth.ShouldBe(1);
        inlineSnap.CommandType.ShouldBe(DocumentCommandType.GetSnapshotData);
        inlineSnap.TargetDocumentId.ShouldBe("doc-inline-a2");
        inlineSnap.ParentLineage.ShouldNotBeNullOrWhiteSpace();
        inlineSnap.ParentLineage!.ShouldContain("Cmd=ApplyRemoteIntent");
        inlineSnap.ParentLineage.ShouldContain("Doc='doc-root-a'");

        // Step 3: Cross-stripe TryEnqueueFireAndForget on Stripe B (Depth = 1)
        var hop2Snap = snapshots.Single(s => s.StepOrder == 3).Frame;
        hop2Snap.StripeIndex.ShouldBe(distinctPair.StripeB);
        hop2Snap.SpawnDepth.ShouldBe(1);
        hop2Snap.CommandType.ShouldBe(DocumentCommandType.ApplyRemotePatch);
        hop2Snap.TargetDocumentId.ShouldBe("doc-cross-b");
        hop2Snap.ParentLineage.ShouldNotBeNullOrWhiteSpace();
        hop2Snap.ParentLineage!.ShouldContain($"Stripe={distinctPair.StripeA}");

        // Step 4: Cross-stripe EnqueueFireAndForgetAsync back on Stripe A (Depth = 2, multi-hop lineage chain)
        var hop3Snap = snapshots.Single(s => s.StepOrder == 4).Frame;
        hop3Snap.StripeIndex.ShouldBe(distinctPair.StripeA);
        hop3Snap.SpawnDepth.ShouldBe(2);
        hop3Snap.CommandType.ShouldBe(DocumentCommandType.CompactMetadata);
        hop3Snap.ParentLineage.ShouldNotBeNullOrWhiteSpace();
        hop3Snap.ParentLineage!.ShouldContain(" -> ");
        hop3Snap.ParentLineage.ShouldContain("Doc='doc-root-a'");
        hop3Snap.ParentLineage.ShouldContain("Doc='doc-cross-b'");

        // Step 5 (recorded as StepOrder 2 at Depth 3): Same-stripe inline EnqueueFireAndForgetAsync
        var inlineFfSnap = snapshots.Single(s => s.StepOrder == 2 && s.Frame.SpawnDepth == 3).Frame;
        inlineFfSnap.StripeIndex.ShouldBe(distinctPair.StripeA);
        inlineFfSnap.SpawnDepth.ShouldBe(3);
        inlineFfSnap.CommandType.ShouldBe(DocumentCommandType.Checkpoint);
        inlineFfSnap.FormatLineageChain().ShouldContain("Cmd=CompactMetadata");

        // Act & Assert 2 - Renting recycled commands from the pool for fresh root executions starts at Depth = 0 with null ParentLineage
        for (int i = 0; i < 10; i++)
        {
            StripeExecutionFrame? freshFrame = null;
            var freshTarget = new ProbeCommandTarget(
                DefaultReplicaId,
                $"fresh-doc-{i}",
                distinctPair.ShardA,
                _ =>
                {
                    freshFrame = stripePool.CurrentExecutionFrame;
                    return Task.CompletedTask;
                });

            var recycledCmd = stripePool.RentCommand();
            recycledCmd.Target = freshTarget;
            recycledCmd.Type = DocumentCommandType.ApplyPatch;
            try
            {
                await stripePool.EnqueueAndWaitAsync(recycledCmd, CancellationToken.None);
            }
            finally
            {
                stripePool.ReturnCommand(recycledCmd);
            }

            freshFrame.ShouldNotBeNull();
            freshFrame!.Value.SpawnDepth.ShouldBe(0);
            freshFrame.Value.ParentLineage.ShouldBeNull();
        }
    }

    [IntegrationFact]
    public async Task ExecutionLineage_EnterObserverCallbackScope_PropagatesObserverFlagIntoSpawnedChildLineageAndRestoresState()
    {
        // Arrange
        await using var sp = BuildNode();
        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        // Outside any stripe worker, EnterObserverCallbackScope sets a non-stripe observer frame and restores null on dispose
        using (var outsideScope = stripePool.EnterObserverCallbackScope())
        {
            stripePool.CurrentExecutionFrame.ShouldNotBeNull();
            stripePool.CurrentExecutionFrame!.Value.StripeIndex.ShouldBe(-1);
            stripePool.CurrentExecutionFrame.Value.IsInsideObserverCallback.ShouldBeTrue();
        }

        stripePool.CurrentExecutionFrame.ShouldBeNull();

        var childFrameTcs = new TaskCompletionSource<StripeExecutionFrame>(TaskCreationOptions.RunContinuationsAsynchronously);
        var childTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "observer-child-doc",
            distinctPair.ShardB,
            _ =>
            {
                childFrameTcs.TrySetResult(stripePool.CurrentExecutionFrame!.Value);
                return Task.CompletedTask;
            });

        bool frameBeforeToggle = true;
        bool frameDuringObserver = false;
        bool frameAfterRestore = true;

        ProbeCommandTarget? parentTarget = null;
        parentTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "observer-parent-doc",
            distinctPair.ShardA,
            _ =>
            {
                frameBeforeToggle = stripePool.CurrentExecutionFrame!.Value.IsInsideObserverCallback;

                using (stripePool.EnterObserverCallbackScope(parentTarget))
                {
                    frameDuringObserver = stripePool.CurrentExecutionFrame!.Value.IsInsideObserverCallback;

                    var childCmd = stripePool.RentCommand();
                    childCmd.Target = childTarget;
                    childCmd.Type = DocumentCommandType.ApplyRemoteIntent;
                    stripePool.TryEnqueueFireAndForget(childCmd).ShouldBeTrue();
                }

                frameAfterRestore = stripePool.CurrentExecutionFrame!.Value.IsInsideObserverCallback;
                return Task.CompletedTask;
            });

        // Act
        var rootCmd = stripePool.RentCommand();
        rootCmd.Target = parentTarget;
        rootCmd.Type = DocumentCommandType.ApplyPatch;
        try
        {
            await stripePool.EnqueueAndWaitAsync(rootCmd, CancellationToken.None);
        }
        finally
        {
            stripePool.ReturnCommand(rootCmd);
        }

        var childFrame = await childFrameTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

        // Assert
        frameBeforeToggle.ShouldBeFalse();
        frameDuringObserver.ShouldBeTrue();
        frameAfterRestore.ShouldBeFalse();

        childFrame.SpawnDepth.ShouldBe(1);
        childFrame.IsInsideObserverCallback.ShouldBeFalse(); // Fresh worker frame on Stripe B is not itself inside an observer yet
        childFrame.ParentLineage.ShouldNotBeNull();
        childFrame.ParentLineage!.ShouldContain("Observer=True");
    }

    [IntegrationFact]
    public async Task CrossStripeSynchronousWait_WhenEnabled_ThrowsFailFastWithDetailedParentAndChildDiagnostics()
    {
        // Arrange
        await using var sp = BuildNode(opt =>
        {
            opt.ThrowOnCrossStripeSynchronousWait = true;
        });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        var childExecuted = 0;
        var childTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "child-doc-b",
            distinctPair.ShardB,
            _ =>
            {
                Interlocked.Increment(ref childExecuted);
                return Task.CompletedTask;
            });

        var parentTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "parent-doc-a",
            distinctPair.ShardA,
            async _ =>
            {
                var illegalCrossWaitCmd = stripePool.RentCommand();
                illegalCrossWaitCmd.Target = childTarget;
                illegalCrossWaitCmd.Type = DocumentCommandType.Checkpoint;
                try
                {
                    await stripePool.EnqueueAndWaitAsync(illegalCrossWaitCmd, CancellationToken.None);
                }
                finally
                {
                    stripePool.ReturnCommand(illegalCrossWaitCmd);
                }
            });

        // Act
        var rootCmd = stripePool.RentCommand();
        rootCmd.Target = parentTarget;
        rootCmd.Type = DocumentCommandType.ApplyRemoteIntent;
        InvalidOperationException? thrown;
        try
        {
            thrown = await Should.ThrowAsync<InvalidOperationException>(async () =>
                await stripePool.EnqueueAndWaitAsync(rootCmd, CancellationToken.None));
        }
        finally
        {
            stripePool.ReturnCommand(rootCmd);
        }

        // Assert - Immediate descriptive failure without enqueuing child onto Stripe B
        thrown.ShouldNotBeNull();
        thrown.Message.ShouldContain("Cross-stripe synchronous wait forbidden");
        thrown.Message.ShouldContain($"Active stripe {distinctPair.StripeA}");
        thrown.Message.ShouldContain("Command=ApplyRemoteIntent");
        thrown.Message.ShouldContain("Doc='parent-doc-a'");
        thrown.Message.ShouldContain($"Shard='{distinctPair.ShardA}'");
        thrown.Message.ShouldContain("Command=Checkpoint");
        thrown.Message.ShouldContain("Doc='child-doc-b'");
        thrown.Message.ShouldContain($"Shard='{distinctPair.ShardB}'");
        thrown.Message.ShouldContain($"stripe {distinctPair.StripeB}");
        Volatile.Read(ref childExecuted).ShouldBe(0);
    }

    [IntegrationFact]
    public async Task CrossStripeSynchronousWait_MutualAbBaContention_FailsFastInMillisecondsInsteadOfDeadlocking_AndLeavesStripesHealthy()
    {
        // Arrange - Classic AB-BA deadlock setup: Stripe A and Stripe B both enter active commands simultaneously
        // (synchronized via a two-party barrier) and then attempt to EnqueueAndWaitAsync on each other!
        await using var sp = BuildNode(opt =>
        {
            opt.ThrowOnCrossStripeSynchronousWait = true;
        });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        var bothEnteredCount = 0;
        var bothEnteredBarrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        ProbeCommandTarget? targetA = null;
        ProbeCommandTarget? targetB = null;

        targetA = new ProbeCommandTarget(
            DefaultReplicaId,
            "abba-doc-a",
            distinctPair.ShardA,
            async cmd =>
            {
                if (cmd.OldReplicaId != "DEADLOCK_ATTEMPT")
                {
                    return;
                }

                if (Interlocked.Increment(ref bothEnteredCount) == 2)
                {
                    bothEnteredBarrier.TrySetResult();
                }

                await bothEnteredBarrier.Task.WaitAsync(TimeSpan.FromSeconds(15));

                var waitOnBCmd = stripePool.RentCommand();
                waitOnBCmd.Target = targetB;
                waitOnBCmd.Type = DocumentCommandType.GetSnapshotData;
                try
                {
                    await stripePool.EnqueueAndWaitAsync(waitOnBCmd, CancellationToken.None);
                }
                finally
                {
                    stripePool.ReturnCommand(waitOnBCmd);
                }
            });

        targetB = new ProbeCommandTarget(
            DefaultReplicaId,
            "abba-doc-b",
            distinctPair.ShardB,
            async cmd =>
            {
                if (cmd.OldReplicaId != "DEADLOCK_ATTEMPT")
                {
                    return;
                }

                if (Interlocked.Increment(ref bothEnteredCount) == 2)
                {
                    bothEnteredBarrier.TrySetResult();
                }

                await bothEnteredBarrier.Task.WaitAsync(TimeSpan.FromSeconds(15));

                var waitOnACmd = stripePool.RentCommand();
                waitOnACmd.Target = targetA;
                waitOnACmd.Type = DocumentCommandType.GetSnapshotData;
                try
                {
                    await stripePool.EnqueueAndWaitAsync(waitOnACmd, CancellationToken.None);
                }
                finally
                {
                    stripePool.ReturnCommand(waitOnACmd);
                }
            });

        var sw = Stopwatch.StartNew();
        var cmdA = stripePool.RentCommand();
        cmdA.Target = targetA;
        cmdA.Type = DocumentCommandType.ApplyRemoteIntent;
        cmdA.OldReplicaId = "DEADLOCK_ATTEMPT";

        var cmdB = stripePool.RentCommand();
        cmdB.Target = targetB;
        cmdB.Type = DocumentCommandType.ApplyRemoteIntent;
        cmdB.OldReplicaId = "DEADLOCK_ATTEMPT";

        // Act
        try
        {
            var taskA = Should.ThrowAsync<InvalidOperationException>(async () =>
                await stripePool.EnqueueAndWaitAsync(cmdA, CancellationToken.None));
            var taskB = Should.ThrowAsync<InvalidOperationException>(async () =>
                await stripePool.EnqueueAndWaitAsync(cmdB, CancellationToken.None));

            await Task.WhenAll(taskA, taskB).WaitAsync(TimeSpan.FromSeconds(15));
        }
        finally
        {
            stripePool.ReturnCommand(cmdA);
            stripePool.ReturnCommand(cmdB);
        }

        sw.Stop();

        // Assert - Failed fast without hitting the 15s barrier timeout (with headroom for 4-vCPU CI scheduling jitter) and both stripes remain responsive
        sw.ElapsedMilliseconds.ShouldBeLessThan(10_000);

        var healthyCheckA = stripePool.RentCommand();
        healthyCheckA.Target = targetA;
        healthyCheckA.Type = DocumentCommandType.Checkpoint;

        var healthyCheckB = stripePool.RentCommand();
        healthyCheckB.Target = targetB;
        healthyCheckB.Type = DocumentCommandType.Checkpoint;

        try
        {
            await stripePool.EnqueueAndWaitAsync(healthyCheckA, CancellationToken.None);
            await stripePool.EnqueueAndWaitAsync(healthyCheckB, CancellationToken.None);
        }
        finally
        {
            stripePool.ReturnCommand(healthyCheckA);
            stripePool.ReturnCommand(healthyCheckB);
        }
    }

    [IntegrationFact]
    public async Task CrossStripeSynchronousWait_SameStripeNestedEnqueueAndWait_ExecutesInlineWithoutThrowingAndRestoresParentFrame()
    {
        // Arrange - Find two DIFFERENT shards that collide onto the exact same worker stripe
        await using var sp = BuildNode(opt =>
        {
            opt.ThrowOnCrossStripeSynchronousWait = true;
        });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var collidingPair = FindSameStripeDistinctShards(DefaultReplicaId, stripePool.StripeCount);
        var executionSteps = new List<string>();

        ProbeCommandTarget? depth2Target = null;
        ProbeCommandTarget? depth1Target = null;

        depth2Target = new ProbeCommandTarget(
            DefaultReplicaId,
            "same-stripe-doc-3",
            collidingPair.ShardB,
            _ =>
            {
                var frame = stripePool.CurrentExecutionFrame!.Value;
                frame.StripeIndex.ShouldBe(collidingPair.StripeA);
                frame.SpawnDepth.ShouldBe(2);
                executionSteps.Add("depth-2");
                return Task.CompletedTask;
            });

        depth1Target = new ProbeCommandTarget(
            DefaultReplicaId,
            "same-stripe-doc-2",
            collidingPair.ShardB,
            async _ =>
            {
                var frame1 = stripePool.CurrentExecutionFrame!.Value;
                frame1.StripeIndex.ShouldBe(collidingPair.StripeA);
                frame1.SpawnDepth.ShouldBe(1);
                executionSteps.Add("depth-1-enter");

                var cmd2 = stripePool.RentCommand();
                cmd2.Target = depth2Target;
                cmd2.Type = DocumentCommandType.Checkpoint;
                try
                {
                    await stripePool.EnqueueAndWaitAsync(cmd2, CancellationToken.None);
                }
                finally
                {
                    stripePool.ReturnCommand(cmd2);
                }

                stripePool.CurrentExecutionFrame!.Value.ShouldBe(frame1);
                executionSteps.Add("depth-1-exit");
            });

        var rootTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "same-stripe-doc-1",
            collidingPair.ShardA,
            async _ =>
            {
                var frame0 = stripePool.CurrentExecutionFrame!.Value;
                frame0.StripeIndex.ShouldBe(collidingPair.StripeA);
                frame0.SpawnDepth.ShouldBe(0);
                executionSteps.Add("depth-0-enter");

                var cmd1 = stripePool.RentCommand();
                cmd1.Target = depth1Target;
                cmd1.Type = DocumentCommandType.GetSnapshotData;
                try
                {
                    await stripePool.EnqueueAndWaitAsync(cmd1, CancellationToken.None);
                }
                finally
                {
                    stripePool.ReturnCommand(cmd1);
                }

                stripePool.CurrentExecutionFrame!.Value.ShouldBe(frame0);
                executionSteps.Add("depth-0-exit");
            });

        // Act
        var rootCmd = stripePool.RentCommand();
        rootCmd.Target = rootTarget;
        rootCmd.Type = DocumentCommandType.ApplyRemoteIntent;
        try
        {
            await stripePool.EnqueueAndWaitAsync(rootCmd, CancellationToken.None);
        }
        finally
        {
            stripePool.ReturnCommand(rootCmd);
        }

        // Assert
        executionSteps.ShouldBe(["depth-0-enter", "depth-1-enter", "depth-2", "depth-1-exit", "depth-0-exit"]);
    }

    [IntegrationFact]
    public async Task FlushScopeAsync_WhenCalledFromActiveStripeOrObserverCallbackWithGuardEnabled_ThrowsFailFastInvalidOperationException()
    {
        // Arrange
        await using var sp = BuildNode(opt =>
        {
            opt.ThrowOnCrossStripeSynchronousWait = true;
        });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        var directFlushTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "flush-from-stripe-doc",
            distinctPair.ShardA,
            async _ =>
            {
                await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);
            });

        ProbeCommandTarget? observerFlushTarget = null;
        observerFlushTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "flush-from-observer-doc",
            distinctPair.ShardB,
            async _ =>
            {
                using var observerScope = stripePool.EnterObserverCallbackScope(observerFlushTarget);
                await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);
            });

        // Act & Assert 1 - Direct FlushScopeAsync inside a stripe worker fails fast
        var cmd1 = stripePool.RentCommand();
        cmd1.Target = directFlushTarget;
        cmd1.Type = DocumentCommandType.ReevaluateTopology;
        try
        {
            var ex1 = await Should.ThrowAsync<InvalidOperationException>(async () =>
                await stripePool.EnqueueAndWaitAsync(cmd1, CancellationToken.None));
            ex1.Message.ShouldContain("Cross-stripe synchronous flush barrier forbidden");
            ex1.Message.ShouldContain("FlushScopeAsync");
        }
        finally
        {
            stripePool.ReturnCommand(cmd1);
        }

        // Act & Assert 2 - FlushScopeAsync inside an observer callback fails fast with Observer=True diagnostic
        var cmd2 = stripePool.RentCommand();
        cmd2.Target = observerFlushTarget;
        cmd2.Type = DocumentCommandType.ApplyRemoteIntent;
        try
        {
            var ex2 = await Should.ThrowAsync<InvalidOperationException>(async () =>
                await stripePool.EnqueueAndWaitAsync(cmd2, CancellationToken.None));
            ex2.Message.ShouldContain("Cross-stripe synchronous flush barrier forbidden");
            ex2.Message.ShouldContain("Observer=True");
        }
        finally
        {
            stripePool.ReturnCommand(cmd2);
        }
    }

    [IntegrationFact]
    public async Task CrossStripeSynchronousWait_WhenDisabled_LogsWarningAndCompletesCrossStripeWaitAndFlushBarrier()
    {
        // Arrange - Verify RELEASE-mode fallback behavior (ThrowOnCrossStripeSynchronousWait = false)
        var logCollector = new InMemoryLogCollectorProvider();
        await using var sp = BuildNode(
            opt =>
            {
                opt.ThrowOnCrossStripeSynchronousWait = false;
            },
            services =>
            {
                services.AddSingleton<ILoggerProvider>(logCollector);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        var childRan = false;
        var childTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "warn-child-doc",
            distinctPair.ShardB,
            _ =>
            {
                childRan = true;
                return Task.CompletedTask;
            });

        var parentTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "warn-parent-doc",
            distinctPair.ShardA,
            async _ =>
            {
                var childCmd = stripePool.RentCommand();
                childCmd.Target = childTarget;
                childCmd.Type = DocumentCommandType.Checkpoint;
                try
                {
                    await stripePool.EnqueueAndWaitAsync(childCmd, CancellationToken.None);
                }
                finally
                {
                    stripePool.ReturnCommand(childCmd);
                }

                await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);
            });

        // Act
        var rootCmd = stripePool.RentCommand();
        rootCmd.Target = parentTarget;
        rootCmd.Type = DocumentCommandType.ApplyRemoteIntent;
        try
        {
            await stripePool.EnqueueAndWaitAsync(rootCmd, CancellationToken.None);
        }
        finally
        {
            stripePool.ReturnCommand(rootCmd);
        }

        // Assert - Completed without throwing and emitted warnings for both the cross-stripe wait and cross-stripe flush
        childRan.ShouldBeTrue();
        var warnings = logCollector.Entries.Where(e => e.Level == LogLevel.Warning).ToList();
        warnings.ShouldContain(w => w.Message.Contains("Cross-stripe synchronous wait forbidden", StringComparison.Ordinal));
        warnings.ShouldContain(w => w.Message.Contains("Cross-stripe synchronous flush barrier forbidden", StringComparison.Ordinal));
    }

    [IntegrationFact]
    public async Task MaxCommandSpawnDepth_PingPongCascadeAcrossStripes_ThrowsAndLogsCriticalLineageWhenExceeded_WhileAllowingWithinLimit()
    {
        // Arrange
        var logCollector = new InMemoryLogCollectorProvider();
        await using var sp = BuildNode(
            opt =>
            {
                opt.MaxCommandSpawnDepth = 4;
                opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            },
            services =>
            {
                services.AddSingleton<ILoggerProvider>(logCollector);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        // Part 1: Bounded 5-command cascade reaching exactly Depth == 4 (0 -> 1 -> 2 -> 3 -> 4) MUST SUCCEED
        var legalMaxDepthReachedTcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        ProbeCommandTarget? legalA = null;
        ProbeCommandTarget? legalB = null;

        async Task RunLegalHopAsync(PooledDocumentCommand cmd)
        {
            var currentDepth = stripePool.CurrentExecutionFrame!.Value.SpawnDepth;
            if (currentDepth == 4)
            {
                legalMaxDepthReachedTcs.TrySetResult(currentDepth);
                return;
            }

            var nextTarget = currentDepth % 2 == 0 ? legalB! : legalA!;
            var nextCmd = stripePool.RentCommand();
            nextCmd.Target = nextTarget;
            nextCmd.Type = DocumentCommandType.ApplyRemotePatch;
            await stripePool.EnqueueFireAndForgetAsync(nextCmd, CancellationToken.None);
        }

        legalA = new ProbeCommandTarget(DefaultReplicaId, "legal-ping-a", distinctPair.ShardA, RunLegalHopAsync);
        legalB = new ProbeCommandTarget(DefaultReplicaId, "legal-pong-b", distinctPair.ShardB, RunLegalHopAsync);

        var legalRoot = stripePool.RentCommand();
        legalRoot.Target = legalA;
        legalRoot.Type = DocumentCommandType.ApplyRemoteIntent;
        await stripePool.EnqueueFireAndForgetAsync(legalRoot, CancellationToken.None);

        var reachedDepth = await legalMaxDepthReachedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
        reachedDepth.ShouldBe(4);
        logCollector.Entries.Where(e => e.Level == LogLevel.Critical).ShouldBeEmpty();

        // Part 2: Infinite ping-pong loop between Stripe A and Stripe B MUST ABORT deterministically at Depth == 5 (> 4)
        var runawayCaughtTcs = new TaskCompletionSource<InvalidOperationException>(TaskCreationOptions.RunContinuationsAsynchronously);
        var totalPingPongExecutions = 0;
        ProbeCommandTarget? runawayA = null;
        ProbeCommandTarget? runawayB = null;

        async Task RunInfinitePingPongAsync(PooledDocumentCommand cmd)
        {
            Interlocked.Increment(ref totalPingPongExecutions);
            var currentFrame = stripePool.CurrentExecutionFrame!.Value;
            var nextTarget = currentFrame.StripeIndex == distinctPair.StripeA ? runawayB! : runawayA!;

            var nextCmd = stripePool.RentCommand();
            nextCmd.Target = nextTarget;
            nextCmd.Type = currentFrame.SpawnDepth % 2 == 0
                ? DocumentCommandType.ReconcileRegistryDelta
                : DocumentCommandType.ReevaluateTopology;

            try
            {
                if (cmd.OldReplicaId == "TRY_MODE")
                {
                    nextCmd.OldReplicaId = "TRY_MODE";
                    if (!stripePool.TryEnqueueFireAndForget(nextCmd))
                    {
                        stripePool.ReturnCommand(nextCmd);
                    }
                }
                else
                {
                    await stripePool.EnqueueFireAndForgetAsync(nextCmd, CancellationToken.None);
                }
            }
            catch (InvalidOperationException ex)
            {
                if (cmd.OldReplicaId == "TRY_MODE")
                {
                    stripePool.ReturnCommand(nextCmd);
                }

                runawayCaughtTcs.TrySetResult(ex);
                throw;
            }
        }

        runawayA = new ProbeCommandTarget(DefaultReplicaId, "runaway-ping-a", distinctPair.ShardA, RunInfinitePingPongAsync);
        runawayB = new ProbeCommandTarget(DefaultReplicaId, "runaway-pong-b", distinctPair.ShardB, RunInfinitePingPongAsync);

        var runawayRoot = stripePool.RentCommand();
        runawayRoot.Target = runawayA;
        runawayRoot.Type = DocumentCommandType.CreateDocument;
        await stripePool.EnqueueFireAndForgetAsync(runawayRoot, CancellationToken.None);

        var runawayEx = await runawayCaughtTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);

        // Assert - Aborted at exactly 5 executions (Depth 0, 1, 2, 3, 4; Depth 4 failed to spawn Depth 5)
        Volatile.Read(ref totalPingPongExecutions).ShouldBe(5);
        runawayEx.Message.ShouldContain("Maximum CRDT stripe command cascade spawn depth (4) exceeded at depth 5");
        runawayEx.Message.ShouldContain("Depth=0");
        runawayEx.Message.ShouldContain("Depth=1");
        runawayEx.Message.ShouldContain("Depth=2");
        runawayEx.Message.ShouldContain("Depth=3");
        runawayEx.Message.ShouldContain("Depth=4");
        runawayEx.Message.ShouldContain("Depth=5");
        runawayEx.Message.ShouldContain("Doc='runaway-ping-a'");
        runawayEx.Message.ShouldContain("Doc='runaway-pong-b'");

        var criticalLogs = logCollector.Entries.Where(e => e.Level == LogLevel.Critical).ToList();
        criticalLogs.ShouldContain(c => c.Message.Contains("Potential runaway command loop detected", StringComparison.Ordinal));

        // Also verify TryEnqueueFireAndForget enforces the exact same depth barrier and leaves stripes healthy
        runawayCaughtTcs = new TaskCompletionSource<InvalidOperationException>(TaskCreationOptions.RunContinuationsAsynchronously);
        var tryRoot = stripePool.RentCommand();
        tryRoot.Target = runawayA;
        tryRoot.Type = DocumentCommandType.CreateDocument;
        tryRoot.OldReplicaId = "TRY_MODE";
        stripePool.TryEnqueueFireAndForget(tryRoot).ShouldBeTrue();

        var tryRunawayEx = await runawayCaughtTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
        tryRunawayEx.Message.ShouldContain("exceeded at depth 5");
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);
    }

    [IntegrationFact]
    public async Task MaxCommandSpawnDepth_WhenThrowDisabled_LogsCriticalLineageWithoutThrowing()
    {
        // Arrange
        var logCollector = new InMemoryLogCollectorProvider();
        await using var sp = BuildNode(
            opt =>
            {
                opt.MaxCommandSpawnDepth = 2;
                opt.ThrowOnMaxCommandSpawnDepthExceeded = false;
            },
            services =>
            {
                services.AddSingleton<ILoggerProvider>(logCollector);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);
        var depth3CompletedTcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        ProbeCommandTarget? targetA = null;
        ProbeCommandTarget? targetB = null;

        async Task ExecuteBoundedOverLimitCascadeAsync(PooledDocumentCommand cmd)
        {
            var depth = stripePool.CurrentExecutionFrame!.Value.SpawnDepth;
            if (depth >= 3)
            {
                depth3CompletedTcs.TrySetResult(depth);
                return;
            }

            var nextCmd = stripePool.RentCommand();
            nextCmd.Target = depth % 2 == 0 ? targetB : targetA;
            nextCmd.Type = DocumentCommandType.ApplyPatch;
            await stripePool.EnqueueFireAndForgetAsync(nextCmd, CancellationToken.None);
        }

        targetA = new ProbeCommandTarget(DefaultReplicaId, "soft-depth-a", distinctPair.ShardA, ExecuteBoundedOverLimitCascadeAsync);
        targetB = new ProbeCommandTarget(DefaultReplicaId, "soft-depth-b", distinctPair.ShardB, ExecuteBoundedOverLimitCascadeAsync);

        // Act
        var root = stripePool.RentCommand();
        root.Target = targetA;
        root.Type = DocumentCommandType.ApplyPatch;
        await stripePool.EnqueueFireAndForgetAsync(root, CancellationToken.None);

        var finalDepth = await depth3CompletedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);

        // Assert - Reached depth 3 (> limit 2) without throwing, while still emitting Critical diagnostic
        finalDepth.ShouldBe(3);
        logCollector.Entries.ShouldContain(e =>
            e.Level == LogLevel.Critical &&
            e.Message.Contains("Maximum CRDT stripe command cascade spawn depth (2) exceeded at depth 3", StringComparison.Ordinal));
    }

    [IntegrationFact]
    public async Task PriorityStripeQueue_WhenSaturatedByExternalNormalCommands_BypassesCapacityForHighPriorityInternalStripeSpawnsAndFlushBarriers_AndPreservesExactPermitAccounting()
    {
        // Arrange - ChannelCapacity = 2 so external Normal/Low callers hit bounded backpressure after 2 queued items
        const int TestCapacity = 2;
        await using var sp = BuildNode(opt =>
        {
            opt.ChannelCapacity = TestCapacity;
        });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        var stripeBHoldEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stripeBHoldRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var executedTagsOnStripeB = new ConcurrentQueue<string>();

        var targetB = new ProbeCommandTarget(
            DefaultReplicaId,
            "saturated-doc-b",
            distinctPair.ShardB,
            async cmd =>
            {
                if (cmd.OldReplicaId == "HOLD_GATE_1" || cmd.OldReplicaId == "HOLD_GATE_2")
                {
                    stripeBHoldEntered.TrySetResult();
                    await stripeBHoldRelease.Task.ConfigureAwait(false);
                    return;
                }

                if (!string.IsNullOrEmpty(cmd.OldReplicaId))
                {
                    executedTagsOnStripeB.Enqueue(cmd.OldReplicaId);
                }
            });

        // 1. Hold Stripe B's worker inside an initial High-priority command (High bypasses capacityLimiter -> 0/2 permits used)
        var holdCmd = stripePool.RentCommand();
        holdCmd.Target = targetB;
        holdCmd.Type = DocumentCommandType.Initialize;
        holdCmd.OldReplicaId = "HOLD_GATE_1";
        var holdTask = stripePool.EnqueueAndWaitAsync(holdCmd, CancellationToken.None).AsTask();
        await stripeBHoldEntered.Task.WaitAsync(TimeSpan.FromSeconds(15));

        // 2. Fill both bounded capacity permits (2/2) on Stripe B from external Normal commands
        for (int i = 1; i <= TestCapacity; i++)
        {
            var extNormal = stripePool.RentCommand();
            extNormal.Target = targetB;
            extNormal.Type = DocumentCommandType.ApplyRemoteIntent;
            extNormal.OldReplicaId = $"EXT_NORMAL_{i}";
            stripePool.TryEnqueueFireAndForget(extNormal).ShouldBeTrue();
        }

        // Verify Stripe B's bounded capacity is now 100% saturated for external Normal/Low callers!
        var rejectedExternalNormal = stripePool.RentCommand();
        rejectedExternalNormal.Target = targetB;
        rejectedExternalNormal.Type = DocumentCommandType.ApplyRemoteIntent;
        stripePool.TryEnqueueFireAndForget(rejectedExternalNormal).ShouldBeFalse();
        stripePool.ReturnCommand(rejectedExternalNormal);

        var rejectedExternalLow = stripePool.RentCommand();
        rejectedExternalLow.Target = targetB;
        rejectedExternalLow.Type = DocumentCommandType.CompactMetadata;
        stripePool.TryEnqueueFireAndForget(rejectedExternalLow).ShouldBeFalse();
        stripePool.ReturnCommand(rejectedExternalLow);

        // Start a 3rd external Normal EnqueueFireAndForgetAsync -> must block waiting for a permit until Stripe B dequeues
        var blockedExternalNormal = stripePool.RentCommand();
        blockedExternalNormal.Target = targetB;
        blockedExternalNormal.Type = DocumentCommandType.ApplyRemoteIntent;
        blockedExternalNormal.OldReplicaId = "EXT_NORMAL_BLOCKED_3";
        var blockedExternalWriteTask = stripePool.EnqueueFireAndForgetAsync(blockedExternalNormal, CancellationToken.None).AsTask();
        blockedExternalWriteTask.IsCompleted.ShouldBeFalse();

        // Act 1 - External High-priority commands MUST bypass capacityLimiter even while saturated (2/2 permits held)!
        var extHighTry = stripePool.RentCommand();
        extHighTry.Target = targetB;
        extHighTry.Type = DocumentCommandType.ReevaluateTopology;
        extHighTry.OldReplicaId = "EXT_HIGH_TRY";
        stripePool.TryEnqueueFireAndForget(extHighTry).ShouldBeTrue();

        var extHighAsync = stripePool.RentCommand();
        extHighAsync.Target = targetB;
        extHighAsync.Type = DocumentCommandType.Checkpoint;
        extHighAsync.OldReplicaId = "EXT_HIGH_ASYNC";
        await stripePool.EnqueueFireAndForgetAsync(extHighAsync, CancellationToken.None)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(15));

        // Act 2 - Internal follow-up Normal and Low FireAndForget commands spawned from active Stripe A MUST bypass capacityLimiter!
        var targetA = new ProbeCommandTarget(
            DefaultReplicaId,
            "spawner-doc-a",
            distinctPair.ShardA,
            async _ =>
            {
                var internalNormalTry = stripePool.RentCommand();
                internalNormalTry.Target = targetB;
                internalNormalTry.Type = DocumentCommandType.ApplyPatch;
                internalNormalTry.OldReplicaId = "INTERNAL_NORMAL_TRY";
                stripePool.TryEnqueueFireAndForget(internalNormalTry).ShouldBeTrue();

                var internalLowAsync = stripePool.RentCommand();
                internalLowAsync.Target = targetB;
                internalLowAsync.Type = DocumentCommandType.MergeSnapshot;
                internalLowAsync.OldReplicaId = "INTERNAL_LOW_ASYNC";
                await stripePool.EnqueueFireAndForgetAsync(internalLowAsync, CancellationToken.None);
            });

        var spawnerCmd = stripePool.RentCommand();
        spawnerCmd.Target = targetA;
        spawnerCmd.Type = DocumentCommandType.ApplyRemoteIntent;
        try
        {
            // Stripe A must complete immediately without deadlocking on Stripe B's saturated capacityLimiter!
            await stripePool.EnqueueAndWaitAsync(spawnerCmd, CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(15));
        }
        finally
        {
            stripePool.ReturnCommand(spawnerCmd);
        }

        // Meanwhile, the external Normal caller is STILL blocked on backpressure
        blockedExternalWriteTask.IsCompleted.ShouldBeFalse();

        // Act 3 - Release Stripe B's gate and flush the scope (FlushBarrier also bypasses capacityLimiter)
        stripeBHoldRelease.TrySetResult();
        await holdTask.WaitAsync(TimeSpan.FromSeconds(15));
        stripePool.ReturnCommand(holdCmd);

        await blockedExternalWriteTask.WaitAsync(TimeSpan.FromSeconds(15));
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(15));

        // Assert 1 - High-priority commands executed before Normal/Low commands, and every command ran without loss
        var ordered = executedTagsOnStripeB.ToList();
        ordered.Count.ShouldBe(7);
        ordered[0].ShouldBe("EXT_HIGH_TRY");
        ordered[1].ShouldBe("EXT_HIGH_ASYNC");
        ordered.ShouldContain("EXT_NORMAL_1");
        ordered.ShouldContain("EXT_NORMAL_2");
        ordered.ShouldContain("EXT_NORMAL_BLOCKED_3");
        ordered.ShouldContain("INTERNAL_NORMAL_TRY");
        ordered.ShouldContain("INTERNAL_LOW_ASYNC");

        // Assert 2 - Verify exact permit accounting (neither over-released past TestCapacity nor leaked permits):
        // Hold Stripe B again; exactly TestCapacity (2) external Normal writes must succeed and the 3rd must return false!
        stripeBHoldEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        stripeBHoldRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var holdCmd2 = stripePool.RentCommand();
        holdCmd2.Target = targetB;
        holdCmd2.Type = DocumentCommandType.Initialize;
        holdCmd2.OldReplicaId = "HOLD_GATE_2";
        var holdTask2 = stripePool.EnqueueAndWaitAsync(holdCmd2, CancellationToken.None).AsTask();
        await stripeBHoldEntered.Task.WaitAsync(TimeSpan.FromSeconds(15));

        for (int i = 1; i <= TestCapacity; i++)
        {
            var verifyPermitCmd = stripePool.RentCommand();
            verifyPermitCmd.Target = targetB;
            verifyPermitCmd.Type = DocumentCommandType.ApplyRemoteIntent;
            stripePool.TryEnqueueFireAndForget(verifyPermitCmd).ShouldBeTrue($"Permit {i} of {TestCapacity} should be available.");
        }

        var verifyCapNotInflated = stripePool.RentCommand();
        verifyCapNotInflated.Target = targetB;
        verifyCapNotInflated.Type = DocumentCommandType.ApplyRemoteIntent;
        stripePool.TryEnqueueFireAndForget(verifyCapNotInflated).ShouldBeFalse("Bypassed commands must not over-release capacity permits.");
        stripePool.ReturnCommand(verifyCapNotInflated);

        stripeBHoldRelease.TrySetResult();
        await holdTask2.WaitAsync(TimeSpan.FromSeconds(15));
        stripePool.ReturnCommand(holdCmd2);
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);
    }

    [IntegrationFact]
    public async Task StripeDeadlockWatchdog_WhenStripeStallsWithQueuedBacklog_EmitsDeduplicatedCriticalDiagnosticsDump_AndStaysSilentWhenQueuesAreEmpty()
    {
        // Arrange - Enable watchdog with a short 80ms stall threshold (poll interval clamps to 250ms)
        var logCollector = new InMemoryLogCollectorProvider();
        await using var sp = BuildNode(
            opt =>
            {
                opt.EnableStripeWatchdog = true;
                opt.StripeWatchdogStallThresholdMilliseconds = 80;
            },
            services =>
            {
                services.AddSingleton<ILoggerProvider>(logCollector);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        // Part A: Hold a command for 400ms while ALL queues are empty (totalQueued == 0) -> Watchdog must NOT emit false-positive stall logs!
        var emptyQueueEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var emptyQueueRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var emptyQueueTarget = new ProbeCommandTarget(
            DefaultReplicaId,
            "long-running-no-backlog-doc",
            distinctPair.ShardA,
            async _ =>
            {
                emptyQueueEntered.TrySetResult();
                await emptyQueueRelease.Task.ConfigureAwait(false);
            });

        var noBacklogCmd = stripePool.RentCommand();
        noBacklogCmd.Target = emptyQueueTarget;
        noBacklogCmd.Type = DocumentCommandType.Checkpoint;
        var noBacklogTask = stripePool.EnqueueAndWaitAsync(noBacklogCmd, CancellationToken.None).AsTask();
        await emptyQueueEntered.Task.WaitAsync(TimeSpan.FromSeconds(15));

        await Task.Delay(400, CancellationToken.None);
        logCollector.Entries.Where(e =>
            e.Level == LogLevel.Critical &&
            e.Message.Contains("Watchdog Dump", StringComparison.Ordinal)).ShouldBeEmpty();

        emptyQueueRelease.TrySetResult();
        await noBacklogTask.WaitAsync(TimeSpan.FromSeconds(15));
        stripePool.ReturnCommand(noBacklogCmd);

        // Part B: Spawn a child command onto Stripe B that stalls while another command is queued behind it -> Watchdog MUST emit a deduplicated Critical dump!
        var stall1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stall1Release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var stalledTargetB = new ProbeCommandTarget(
            DefaultReplicaId,
            "stalled-doc-b",
            distinctPair.ShardB,
            async cmd =>
            {
                if (cmd.OldReplicaId == "STALL_1")
                {
                    stall1Entered.TrySetResult();
                    await stall1Release.Task.ConfigureAwait(false);
                }
            });

        var spawnerTargetA = new ProbeCommandTarget(
            DefaultReplicaId,
            "watchdog-spawner-a",
            distinctPair.ShardA,
            _ =>
            {
                var stalledChild = stripePool.RentCommand();
                stalledChild.Target = stalledTargetB;
                stalledChild.Type = DocumentCommandType.MergeSnapshot;
                stalledChild.OldReplicaId = "STALL_1";
                stripePool.TryEnqueueFireAndForget(stalledChild).ShouldBeTrue();
                return Task.CompletedTask;
            });

        var spawnCmd = stripePool.RentCommand();
        spawnCmd.Target = spawnerTargetA;
        spawnCmd.Type = DocumentCommandType.ReevaluateTopology;
        try
        {
            await stripePool.EnqueueAndWaitAsync(spawnCmd, CancellationToken.None);
        }
        finally
        {
            stripePool.ReturnCommand(spawnCmd);
        }

        await stall1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));

        // Enqueue a backlog item behind STALL_1 on Stripe B so totalQueued > 0
        var queuedBehindCmd = stripePool.RentCommand();
        queuedBehindCmd.Target = stalledTargetB;
        queuedBehindCmd.Type = DocumentCommandType.ApplyRemoteIntent;
        stripePool.TryEnqueueFireAndForget(queuedBehindCmd).ShouldBeTrue();

        // Wait for at least 1 watchdog tick (poll interval is 250ms; allow 15s for 4-vCPU CI ThreadPool timer jitter)
        await WaitUntilAsync(
            () => Task.FromResult(logCollector.Entries.Any(e =>
                e.Level == LogLevel.Critical &&
                e.Message.Contains("Watchdog Dump", StringComparison.Ordinal) &&
                e.Message.Contains("[STALLED]", StringComparison.Ordinal))),
            TimeSpan.FromSeconds(15));

        // Inspect on-demand CaptureStripeDiagnosticsDump() while stalled
        var manualDump = stripePool.CaptureStripeDiagnosticsDump();
        manualDump.ShouldContain($"Stripe {distinctPair.StripeB} [Queued=1 (H=0, N=1, L=0)]: ACTIVE for ");
        manualDump.ShouldContain("[STALLED]");
        manualDump.ShouldContain("Cmd=MergeSnapshot");
        manualDump.ShouldContain("Doc='stalled-doc-b'");
        manualDump.ShouldContain($"Shard='{distinctPair.ShardB}'");
        manualDump.ShouldContain("SpawnDepth=1");
        manualDump.ShouldContain("ParentLineage=");
        manualDump.ShouldContain("Doc='watchdog-spawner-a'");

        // Allow another watchdog timer tick while the exact same command remains stalled -> must NOT emit duplicate dumps!
        await Task.Delay(400, CancellationToken.None);
        var stall1CriticalDumps = logCollector.Entries
            .Where(e => e.Level == LogLevel.Critical && e.Message.Contains("Watchdog Dump", StringComparison.Ordinal))
            .ToList();
        stall1CriticalDumps.Count.ShouldBe(1);

        stall1Release.TrySetResult();
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);

        // Part C: Trigger a SECOND distinct stalled command on Stripe B -> Watchdog must report the new stall!
        var stall2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stall2Release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var stalledTargetB2 = new ProbeCommandTarget(
            DefaultReplicaId,
            "stalled-doc-b-second",
            distinctPair.ShardB,
            async cmd =>
            {
                if (cmd.OldReplicaId == "STALL_2")
                {
                    stall2Entered.TrySetResult();
                    await stall2Release.Task.ConfigureAwait(false);
                }
            });

        var stall2Cmd = stripePool.RentCommand();
        stall2Cmd.Target = stalledTargetB2;
        stall2Cmd.Type = DocumentCommandType.CompactMetadata;
        stall2Cmd.OldReplicaId = "STALL_2";
        stripePool.TryEnqueueFireAndForget(stall2Cmd).ShouldBeTrue();
        await stall2Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));

        var backlog2Cmd = stripePool.RentCommand();
        backlog2Cmd.Target = stalledTargetB2;
        backlog2Cmd.Type = DocumentCommandType.ApplyPatch;
        stripePool.TryEnqueueFireAndForget(backlog2Cmd).ShouldBeTrue();

        await WaitUntilAsync(
            () => Task.FromResult(logCollector.Entries.Count(e =>
                e.Level == LogLevel.Critical &&
                e.Message.Contains("Watchdog Dump", StringComparison.Ordinal)) >= 2),
            TimeSpan.FromSeconds(15));

        stall2Release.TrySetResult();
        await stripePool.FlushScopeAsync(DefaultReplicaId, CancellationToken.None);

        var allCriticalDumps = logCollector.Entries
            .Where(e => e.Level == LogLevel.Critical && e.Message.Contains("Watchdog Dump", StringComparison.Ordinal))
            .ToList();
        allCriticalDumps.Count.ShouldBe(2);
        allCriticalDumps[1].Message.ShouldContain("Doc='stalled-doc-b-second'");
    }

    [IntegrationFact]
    public async Task EndToEndOrchestratorAndObserver_CrossShardAcknowledgedIntentInsideStateObserverFailsFast_WhileFireAndForgetConvergesWithTrackedObserverLineage()
    {
        // Arrange - Full end-to-end orchestrator + real CRDT documents + custom IShardIdProvider + IDocumentStateObserver<T>
        var crossShardObserver = new CrossShardReactionStateObserver();

        await using var sp = BuildNode(
            opt =>
            {
                opt.ThrowOnCrossStripeSynchronousWait = true;
            },
            services =>
            {
                services.AddSingleton<IShardIdProvider, DocumentNamedShardIdProvider>();
                services.AddScoped<IDocumentStateObserver<PipelineBarrierTestState>>(_ => crossShardObserver);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(CancellationToken.None);

        // Pick two document IDs whose shards ("shard-{docId}") hash to guaranteed distinct stripes
        var docAId = "trigger-doc-a";
        var shardA = $"shard-{docAId}";
        var stripeA = ComputeExpectedStripeIndex(DefaultReplicaId, shardA, stripePool.StripeCount);

        string? docBId = null;
        for (int i = 1; i < 500; i++)
        {
            var candidateId = $"reaction-doc-b-{i}";
            var candidateShard = $"shard-{candidateId}";
            if (ComputeExpectedStripeIndex(DefaultReplicaId, candidateShard, stripePool.StripeCount) != stripeA)
            {
                docBId = candidateId;
                break;
            }
        }

        docBId.ShouldNotBeNull();

        await orchestrator.CreateDocumentAsync(docAId, DocTypeAlias, CancellationToken.None);
        await orchestrator.CreateDocumentAsync(docBId!, DocTypeAlias, CancellationToken.None);

        crossShardObserver.Configure(orchestrator, stripePool, docAId, docBId!);

        // Act - Mutating docA triggers CrossShardReactionStateObserver on Stripe A, which:
        // 1. Attempts an illegal synchronous Acknowledged write onto docB (Stripe B) -> caught as InvalidOperationException!
        // 2. Dispatches a legal FireAndForget write onto docB (Stripe B) -> converges docB cleanly!
        await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
            docAId,
            new MapSetIntent("SourceKey", "Triggered"),
            nameof(PipelineBarrierTestState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert
        crossShardObserver.ObservedSourceFrame.ShouldNotBeNull();
        crossShardObserver.ObservedSourceFrame!.Value.StripeIndex.ShouldBe(stripeA);
        crossShardObserver.ObservedSourceFrame.Value.TargetDocumentId.ShouldBe(docAId);
        crossShardObserver.ObservedSourceFrame.Value.IsInsideObserverCallback.ShouldBeTrue();

        crossShardObserver.CapturedCrossStripeSyncException.ShouldNotBeNull();
        crossShardObserver.CapturedCrossStripeSyncException!.Message.ShouldContain("Cross-stripe synchronous wait forbidden");
        crossShardObserver.CapturedCrossStripeSyncException.Message.ShouldContain("Observer=True");

        crossShardObserver.ObservedReactionTargetFrame.ShouldNotBeNull();
        crossShardObserver.ObservedReactionTargetFrame!.Value.StripeIndex.ShouldNotBe(stripeA);
        crossShardObserver.ObservedReactionTargetFrame.Value.SpawnDepth.ShouldBe(1);
        crossShardObserver.ObservedReactionTargetFrame.Value.ParentLineage.ShouldNotBeNull();
        crossShardObserver.ObservedReactionTargetFrame.Value.ParentLineage!.ShouldContain("Observer=True");

        var docBData = await orchestrator.GetDocumentDataAsync<PipelineBarrierTestState>(docBId!, CancellationToken.None);
        docBData.Entries.ShouldContainKeyAndValue("ReactionKey", "ConvergedViaFireAndForget");
    }

    [IntegrationFact]
    public async Task Phase3_DocumentStateObserver_SameDocumentAndSameStripeAcknowledgedReentryFailsFast_WhileFireAndForgetAndDetachedBackgroundWorkConvergeInOrder()
    {
        // Arrange - Verify that even on the EXACT SAME document / stripe:
        // 1. DistributedCrdtDocument.NotifyStateChangedAsync automatically marks IsInsideObserverCallback = true.
        // 2. Synchronous Acknowledged re-entry onto the same document fails fast with guidance to use FireAndForget or background work.
        // 3. FireAndForget reaction on the same document does NOT re-enter inline ahead of subsequent observers, preserving strict post-commit notification order!
        // 4. Detached Task.Run background work spawned inside OnStateChangedAsync does NOT retain a stale observer frame and can safely perform Acknowledged mutations.
        var notificationTrace = new ConcurrentQueue<string>();
        var detachedWorkCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InvalidOperationException? capturedSameStripeReentryException = null;
        StripeExecutionFrame? capturedObserverFrame = null;

        var primaryObserver = new DelegatingDocumentStateObserver(async (docId, orch, pool, ct) =>
        {
            var data = await orch.GetDocumentDataAsync<PipelineBarrierTestState>(docId, ct);
            notificationTrace.Enqueue($"obs1-count-{data.Entries.Count}");

            if (data.Entries.Count == 1 && data.Entries.ContainsKey("InitialKey"))
            {
                capturedObserverFrame = pool.CurrentExecutionFrame;

                try
                {
                    await orch.ApplyIntentAsync<PipelineBarrierTestState>(
                        docId,
                        new MapSetIntent("IllegalSameDocAck", "ShouldFailFast"),
                        nameof(PipelineBarrierTestState.Entries),
                        IntentDeliveryMode.Acknowledged,
                        ct);
                }
                catch (InvalidOperationException ex)
                {
                    capturedSameStripeReentryException = ex;
                }

                // Legal FireAndForget post-commit reaction on the exact same document
                await orch.ApplyIntentAsync<PipelineBarrierTestState>(
                    docId,
                    new MapSetIntent("SameDocFireAndForget", "ConvergedPostCommit"),
                    nameof(PipelineBarrierTestState.Entries),
                    IntentDeliveryMode.FireAndForget,
                    ct);

                // Legal detached background Task.Run performing an Acknowledged write after observer returns
                _ = Task.Run(async () =>
                {
                    try
                    {
                        await Task.Delay(25, CancellationToken.None);
                        await orch.ApplyIntentAsync<PipelineBarrierTestState>(
                            docId,
                            new MapSetIntent("DetachedBackgroundAck", "AllowedOutsideObserver"),
                            nameof(PipelineBarrierTestState.Entries),
                            IntentDeliveryMode.Acknowledged,
                            CancellationToken.None);
                        detachedWorkCompleted.TrySetResult();
                    }
                    catch (Exception ex)
                    {
                        detachedWorkCompleted.TrySetException(ex);
                    }
                });
            }
        });

        var secondaryObserver = new DelegatingDocumentStateObserver(async (docId, orch, _, ct) =>
        {
            var data = await orch.GetDocumentDataAsync<PipelineBarrierTestState>(docId, ct);
            notificationTrace.Enqueue($"obs2-count-{data.Entries.Count}");
        });

        await using var sp = BuildNode(
            opt =>
            {
                opt.ThrowOnCrossStripeSynchronousWait = true;
            },
            services =>
            {
                services.AddScoped<IDocumentStateObserver<PipelineBarrierTestState>>(_ => primaryObserver);
                services.AddScoped<IDocumentStateObserver<PipelineBarrierTestState>>(_ => secondaryObserver);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(CancellationToken.None);

        primaryObserver.Bind(orchestrator, stripePool);
        secondaryObserver.Bind(orchestrator, stripePool);

        const string docId = "same-stripe-observer-doc";
        await orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);

        // Act
        await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
            docId,
            new MapSetIntent("InitialKey", "V1"),
            nameof(PipelineBarrierTestState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        await detachedWorkCompleted.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert
        stripePool.CurrentExecutionFrame.ShouldBeNull();

        capturedObserverFrame.ShouldNotBeNull();
        capturedObserverFrame!.Value.IsInsideObserverCallback.ShouldBeTrue();
        capturedObserverFrame.Value.TargetDocumentId.ShouldBe(docId);

        capturedSameStripeReentryException.ShouldNotBeNull();
        capturedSameStripeReentryException!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");
        capturedSameStripeReentryException.Message.ShouldContain("IntentDeliveryMode.FireAndForget");

        // Secondary observer MUST have seen count == 1 before the FireAndForget reaction mutated the document to count == 2!
        var traceList = notificationTrace.ToList();
        traceList.Count.ShouldBeGreaterThanOrEqualTo(4);
        traceList[0].ShouldBe("obs1-count-1");
        traceList[1].ShouldBe("obs2-count-1");

        var finalData = await orchestrator.GetDocumentDataAsync<PipelineBarrierTestState>(docId, CancellationToken.None);
        finalData.Entries.ShouldNotContainKey("IllegalSameDocAck");
        finalData.Entries.ShouldContainKeyAndValue("InitialKey", "V1");
        finalData.Entries.ShouldContainKeyAndValue("SameDocFireAndForget", "ConvergedPostCommit");
        finalData.Entries.ShouldContainKeyAndValue("DetachedBackgroundAck", "AllowedOutsideObserver");
    }

    [IntegrationFact]
    public async Task Phase3_OrchestratorAndClusterObservers_MarkObserverScopeAutomatically_ForbidAcknowledgedReentry_AndAllowFireAndForget()
    {
        // Arrange
        var orchObserver = new GuardrailProbingOrchestratorObserver();
        var clusterObserver = new GuardrailProbingClusterStateObserver();

        await using var sp = BuildNode(
            opt =>
            {
                opt.ThrowOnCrossStripeSynchronousWait = true;
            },
            services =>
            {
                services.AddScoped<ICrdtOrchestratorObserver>(_ => orchObserver);
                services.AddScoped<IClusterStateObserver>(_ => clusterObserver);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(CancellationToken.None);

        orchObserver.Bind(orchestrator, stripePool);
        clusterObserver.Bind(orchestrator, stripePool);

        // Act 1 - Trigger ICrdtOrchestratorObserver.OnTopologyChangedAsync by creating a root document
        await orchestrator.CreateDocumentAsync("orch-obs-trigger-doc", DocTypeAlias, IntentDeliveryMode.Acknowledged, CancellationToken.None);
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert 1 - Orchestrator observer saw IsInsideObserverCallback = true, rejected Acknowledged CreateDocumentAsync, and converged FireAndForget CreateDocumentAsync
        orchObserver.CapturedFrame.ShouldNotBeNull();
        orchObserver.CapturedFrame!.Value.IsInsideObserverCallback.ShouldBeTrue();
        orchObserver.CapturedAcknowledgedException.ShouldNotBeNull();
        orchObserver.CapturedAcknowledgedException!.Message.ShouldContain("observer callback");
        (await orchestrator.DocumentExistsAsync("orch-obs-ff-created-doc", DocTypeAlias, CancellationToken.None)).ShouldBeTrue();

        // Act 2 - Trigger IClusterStateObserver.OnClusterTopologyChanged on an external caller thread
        var dvv = new DottedVersionVector();
        dvv.Add("RemoteReplicaObs", 1);
        scope.ClusterTracker.UpdatePeerState(
            "RemoteReplicaObs",
            Guid.NewGuid().ToString(),
            new ShardVersionVectorMap { ["default"] = dvv });
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert 2 - Cluster observer saw IsInsideObserverCallback = true even on a non-stripe thread, rejected synchronous Acknowledged re-entry, and allowed FireAndForget
        clusterObserver.CapturedFrame.ShouldNotBeNull();
        clusterObserver.CapturedFrame!.Value.IsInsideObserverCallback.ShouldBeTrue();
        clusterObserver.CapturedAcknowledgedException.ShouldNotBeNull();
        clusterObserver.CapturedAcknowledgedException!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");
        (await orchestrator.DocumentExistsAsync("cluster-obs-ff-created-doc", DocTypeAlias, CancellationToken.None)).ShouldBeTrue();
    }

    [IntegrationFact]
    public async Task Phase3_InternalObservers_UnderCapacityOneAndStrictGuardrails_NeverBlockOrTriggerReentryViolations()
    {
        // Arrange - Saturate backpressure settings (ChannelCapacity = 1) with strict ThrowOnCrossStripeSynchronousWait = true
        // and active live migration observer (MigrationSourceStateObserver + OrchestratorRegistryStateObserver + OrchestratorClusterStateObserver).
        var logCollector = new InMemoryLogCollectorProvider();
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(logCollector));
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.ActiveSyncEnabled = false;
            opt.CommandStripeCount = 8;
            opt.ChannelCapacity = 1;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.MaxCommandSpawnDepth = 8;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableSharding = true;
            opt.ShardReplicationFactor = 2;
            opt.TopologyStabilizationDelayMilliseconds = 0;
            opt.CheckpointIntervalSeconds = 3600;
            opt.MaintenanceIntervalSeconds = 3600;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.AntiEntropyIntervalSeconds = 3600;
            opt.AntiEntropyMaxAdaptiveIntervalSeconds = 3600;
            opt.CompactionIntervalSeconds = 3600;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;
            opt.EnableStripeWatchdog = false;
        });

        services.AddCrdt()
                .AddCrdtAotContext(new StripePipelineGuardrailsTestAotContext())
                .AddCrdtJsonTypeInfoResolver(StripePipelineGuardrailsTestJsonContext.Default);

        services.AddDistributedDocumentType<PipelineBarrierTestState>(DocTypeAlias);
        services.AddDistributedCrdtReplica("SourceReplicaPhase3", TestMeshId);
        services.AddDistributedCrdtReplica("TargetReplicaPhase3", TestMeshId);
        services.AddDistributedCrdtMigration<PipelineBarrierTestState, PipelineBarrierTestState, PassThroughBarrierMigrator>(opt =>
        {
            opt.MigrationId = "phase3-guardrail-migration";
            opt.SourceReplicaId = "SourceReplicaPhase3";
            opt.SourceTypeAlias = DocTypeAlias;
            opt.TargetReplicaId = "TargetReplicaPhase3";
            opt.TargetTypeAlias = DocTypeAlias;
        });

        services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
        services.AddSingleton(Mock.Of<IP2pAlgorithm>());
        services.AddSingleton(Mock.Of<IDirectMessageSender>());

        await using var sp = services.BuildServiceProvider();
        var scopeManager = sp.GetRequiredService<DistributedCrdtScopeManager>();
        var sourceScope = await scopeManager.GetOrCreateScopeAsync("SourceReplicaPhase3", "SourceReplicaPhase3", CancellationToken.None);
        var targetScope = await scopeManager.GetOrCreateScopeAsync("TargetReplicaPhase3", "TargetReplicaPhase3", CancellationToken.None);

        // Act - Exercise registry mutations, document mutations, cluster state topology notifications, and live migration draining
        for (int i = 1; i <= 12; i++)
        {
            var mode = i % 2 == 0 ? IntentDeliveryMode.Acknowledged : IntentDeliveryMode.FireAndForget;
            await sourceScope.Orchestrator.CreateDocumentAsync($"internal-obs-doc-{i}", DocTypeAlias, mode, CancellationToken.None);
            await sourceScope.Orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                $"internal-obs-doc-{i}",
                new MapSetIntent("K", $"V-{i}"),
                nameof(PipelineBarrierTestState.Entries),
                mode,
                CancellationToken.None);
        }

        sourceScope.ClusterTracker.UpdatePeerState(
            "PeerInternalObs",
            Guid.NewGuid().ToString(),
            new ShardVersionVectorMap());

        await sourceScope.Orchestrator.FlushAsync(CancellationToken.None);

        var migrationBridge = sp.GetRequiredService<Ama.Enterprise.CRDT.Distributed.Services.Migrations.ICrdtMigrationManager>();
        await migrationBridge.DrainAllAsync(CancellationToken.None);

        // Assert - Zero observer re-entry or cross-stripe errors, and all 12 documents migrated cleanly
        logCollector.Entries.ShouldNotContain(e => e.Message.Contains("observer callback forbidden", StringComparison.Ordinal));
        logCollector.Entries.ShouldNotContain(e => e.Message.Contains("Cross-stripe synchronous wait forbidden", StringComparison.Ordinal));
        logCollector.Entries.ShouldNotContain(e => e.Level >= LogLevel.Error);

        for (int i = 1; i <= 12; i++)
        {
            var migratedData = await targetScope.Orchestrator.GetDocumentDataAsync<PipelineBarrierTestState>($"internal-obs-doc-{i}", CancellationToken.None);
            migratedData.Entries.ShouldContainKeyAndValue("K", $"V-{i}");
        }
    }

    [IntegrationFact]
    public async Task Phase3_OrchestratorAndRegistryObservers_OnOrchestratorStripe_NeverBypassAcknowledgedGuardrail_PreservePostCommitOrder_AndBoundRunawayObserverCascades()
    {
        // Arrange - Verify same-stripe acknowledged shortcuts on CrdtDocumentOrchestrator and DistributedCrdtDocument
        // NEVER bypass Phase 3 observer re-entry protection, preserve strict post-commit notification ordering across
        // multiple ICrdtOrchestratorObserver instances, and deterministically abort runaway observer creation loops.
        var orderingTrace = new ConcurrentQueue<string>();
        InvalidOperationException? capturedReevaluateEx = null;
        InvalidOperationException? capturedRebalanceEx = null;
        InvalidOperationException? capturedPromoteEx = null;
        InvalidOperationException? capturedRegistryObsRebalanceEx = null;
        InvalidOperationException? capturedCheckpointEx = null;

        var orchObserver1 = new DelegatingOrchestratorObserver(async (orch, _, ct) =>
        {
            var count = orch.GetActiveDocuments().Count;
            orderingTrace.Enqueue($"orch1-active-{count}");

            // Only react on the first user document promotion (Registry + 1 user doc => count == 2)
            if (count == 2)
            {
                try
                {
                    await orch.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, ct);
                }
                catch (InvalidOperationException ex)
                {
                    capturedReevaluateEx = ex;
                }

                try
                {
                    await orch.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, ct);
                }
                catch (InvalidOperationException ex)
                {
                    capturedRebalanceEx = ex;
                }

                try
                {
                    await orch.ResolveOrPromoteLocalDocumentAsync("unpromoted-same-stripe-doc", DocTypeAlias, ct);
                }
                catch (InvalidOperationException ex)
                {
                    capturedPromoteEx = ex;
                }

                try
                {
                    await orch.Registry.CheckpointAsync(ct);
                }
                catch (InvalidOperationException ex)
                {
                    capturedCheckpointEx = ex;
                }

                // Legal FireAndForget creation inside observer #1 must NOT re-enter NotifyTopologyChangedAsync inline ahead of observer #2!
                await orch.CreateDocumentAsync("orch-post-commit-ff-doc", DocTypeAlias, IntentDeliveryMode.FireAndForget, ct);
            }
        });

        var orchObserver2 = new DelegatingOrchestratorObserver((orch, _, _) =>
        {
            var count = orch.GetActiveDocuments().Count;
            orderingTrace.Enqueue($"orch2-active-{count}");
            return Task.CompletedTask;
        });

        var registryObserver = new DelegatingRegistryStateObserver(async (_, orch, _, ct) =>
        {
            if (capturedRegistryObsRebalanceEx is not null)
            {
                return;
            }

            try
            {
                await orch.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, ct);
            }
            catch (InvalidOperationException ex)
            {
                capturedRegistryObsRebalanceEx = ex;
            }
        });

        await using var sp = BuildNode(
            opt =>
            {
                opt.ThrowOnCrossStripeSynchronousWait = true;
            },
            services =>
            {
                services.AddScoped<ICrdtOrchestratorObserver>(_ => orchObserver1);
                services.AddScoped<ICrdtOrchestratorObserver>(_ => orchObserver2);
                services.AddScoped<IDocumentStateObserver<CrdtRegistryState>>(_ => registryObserver);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(CancellationToken.None);

        // Pre-populate a registry entry directly on the registry document without promoting it so ResolveOrPromoteLocalDocumentAsync must hit the promotion command path
        var unpromotedKey = CrdtRegistryEntry.GetRegistryKey(DocTypeAlias, "unpromoted-same-stripe-doc");
        var concreteRegistry = (Ama.Enterprise.CRDT.Distributed.Services.Documents.DistributedCrdtDocument<CrdtRegistryState>)orchestrator.Registry;
        var registryPatcher = scope.ServiceProvider.GetRequiredService<Ama.CRDT.Services.IAsyncCrdtPatcher>();
        await concreteRegistry.ApplyRemoteIntentWithTriggerModeAsync(
            new MapSetIntent(unpromotedKey, new CrdtRegistryEntry("unpromoted-same-stripe-doc", DocTypeAlias, false)),
            nameof(CrdtRegistryState.Documents),
            registryPatcher,
            IntentDeliveryMode.Acknowledged,
            RegistryObserverTriggerMode.SuppressAll,
            CancellationToken.None);

        orchObserver1.Bind(orchestrator, stripePool);
        orchObserver2.Bind(orchestrator, stripePool);
        registryObserver.Bind(orchestrator, stripePool);

        // Act 1 - Trigger topology + registry observers
        await orchestrator.CreateDocumentAsync("orch-initial-doc", DocTypeAlias, IntentDeliveryMode.Acknowledged, CancellationToken.None);
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert 1 - Every synchronous acknowledged call on the orchestrator/registry stripe failed fast
        capturedReevaluateEx.ShouldNotBeNull();
        capturedReevaluateEx!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");

        capturedRebalanceEx.ShouldNotBeNull();
        capturedRebalanceEx!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");

        capturedPromoteEx.ShouldNotBeNull();
        capturedPromoteEx!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");

        capturedCheckpointEx.ShouldNotBeNull();
        capturedCheckpointEx!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");

        capturedRegistryObsRebalanceEx.ShouldNotBeNull();
        capturedRegistryObsRebalanceEx!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");

        // Verify strict post-commit ordering: orch2 completed the initial notification BEFORE the queued NotifyTopologyChanged for orch-post-commit-ff-doc ran!
        var trace = orderingTrace.ToList();
        trace.Count.ShouldBeGreaterThanOrEqualTo(4);
        trace[0].ShouldStartWith("orch1-active-");
        trace[1].ShouldStartWith("orch2-active-");
        trace[2].ShouldStartWith("orch1-active-");
        trace[3].ShouldStartWith("orch2-active-");
        (await orchestrator.DocumentExistsAsync("orch-post-commit-ff-doc", DocTypeAlias, CancellationToken.None)).ShouldBeTrue();

        // Act & Assert 2 - A runaway ICrdtOrchestratorObserver unconditionally calling CreateDocumentAsync(..., FireAndForget)
        // must hit MaxCommandSpawnDepth and abort cleanly instead of causing infinite inline recursion / StackOverflowException!
        var logCollector = new InMemoryLogCollectorProvider();
        var runawayCreations = 0;
        var runawayObserver = new DelegatingOrchestratorObserver(async (orch, _, ct) =>
        {
            var idx = Interlocked.Increment(ref runawayCreations);
            await orch.CreateDocumentAsync($"runaway-orch-obs-doc-{idx}", DocTypeAlias, IntentDeliveryMode.FireAndForget, ct);
        });

        await using var runawaySp = BuildNode(
            opt =>
            {
                opt.MaxCommandSpawnDepth = 3;
                opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
                opt.ThrowOnCrossStripeSynchronousWait = true;
            },
            services =>
            {
                services.AddScoped<ICrdtOrchestratorObserver>(_ => runawayObserver);
                services.AddSingleton<ILoggerProvider>(logCollector);
            });

        var runawayPool = runawaySp.GetRequiredService<IDocumentCommandStripePool>();
        var runawayScope = runawaySp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        await runawayScope.Orchestrator.InitializeAsync(CancellationToken.None);
        runawayObserver.Bind(runawayScope.Orchestrator, runawayPool);

        await runawayScope.Orchestrator.CreateDocumentAsync("runaway-seed-doc", DocTypeAlias, IntentDeliveryMode.Acknowledged, CancellationToken.None);
        await runawayScope.Orchestrator.FlushAsync(CancellationToken.None);

        Volatile.Read(ref runawayCreations).ShouldBe(4);
        logCollector.Entries.ShouldContain(e =>
            e.Level == LogLevel.Critical &&
            e.Message.Contains("Maximum CRDT stripe command cascade spawn depth (3) exceeded at depth 4", StringComparison.Ordinal));
    }

    [IntegrationFact]
    public async Task Phase3_DocumentPatchObserver_ImmediateAndDebouncedCallbacks_IsolateObserverScope_ForbidAcknowledgedReentry_AndNeverStallStripesUnderCapacityOne()
    {
        // Arrange - Test IDocumentPatchObserver in both:
        // 1) Immediate active sync (Debounce = 0, ChannelCapacity = 1) with a slow network peer in CrdtPatchBroadcaster.
        // 2) Debounced timer active sync (Debounce = 60ms) running on a detached timer callback.
        // Also verify that a FireAndForget reaction from a patch observer targeting a previously unpromoted storage-backed document
        // hydrates stored state on its own stripe without blocking or losing mutations.
        var immediatePatchObserver = new GuardrailProbingPatchObserver("patch-source-immediate", "unpromoted-stored-target");
        var slowBroadcastEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSlowBroadcast = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var armSlowBroadcastGate = 0;

        var mockDirectSender = new Mock<IDirectMessageSender>();
        mockDirectSender
            .Setup(s => s.SendDirectAsync(It.IsAny<PeerId>(), It.IsAny<ReadOnlyMemory<byte>>(), It.IsAny<CancellationToken>()))
            .Returns(async (PeerId _, ReadOnlyMemory<byte> _, CancellationToken ct) =>
            {
                if (Volatile.Read(ref armSlowBroadcastGate) == 0)
                {
                    return;
                }

                slowBroadcastEntered.TrySetResult();
                await releaseSlowBroadcast.Task.WaitAsync(ct);
            });

        await using var spImmediate = BuildNode(
            opt =>
            {
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 0;
                opt.ChannelCapacity = 1;
                opt.ThrowOnCrossStripeSynchronousWait = true;
            },
            services =>
            {
                services.AddSingleton<IShardIdProvider, DocumentNamedShardIdProvider>();
                services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
                services.AddSingleton<MemoryCrdtStorage>();
                services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(p => p.GetRequiredService<MemoryCrdtStorage>()));
                services.Replace(ServiceDescriptor.Singleton(mockDirectSender.Object));
                services.AddScoped<IDocumentPatchObserver>(_ => immediatePatchObserver);
            });

        var peerRegistry = spImmediate.GetRequiredService<IPeerRegistry>();
        await peerRegistry.AddOrUpdatePeerAsync(
            TestMeshId,
            new PeerNode(new PeerId(Guid.NewGuid()), new TcpPeerEndpoint("127.0.0.1", 19881)),
            PeerStatus.Active,
            CancellationToken.None);

        var stripePool = spImmediate.GetRequiredService<IDocumentCommandStripePool>();
        var sharedStorage = spImmediate.GetRequiredService<MemoryCrdtStorage>();
        var scope = spImmediate.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(CancellationToken.None);

        // Pre-seed storage with an existing checkpoint for "unpromoted-stored-target" before it is promoted in memory
        var metadataManager = scope.ServiceProvider.GetRequiredService<Ama.CRDT.Services.ICrdtMetadataManager>();
        var seedState = new PipelineBarrierTestState { Id = "unpromoted-stored-target" };
        seedState.Entries["StoredBeforePromotion"] = "HydratedCleanly";
        var seedDoc = new CrdtDocument<PipelineBarrierTestState>(seedState, metadataManager.Initialize(seedState));
        await sharedStorage.SaveDocumentAsync(
            "shard-unpromoted-stored-target",
            CrdtRegistryEntry.GetRegistryKey(DocTypeAlias, "unpromoted-stored-target"),
            seedDoc,
            CancellationToken.None);

        await orchestrator.CreateDocumentAsync("patch-source-immediate", DocTypeAlias, CancellationToken.None);
        await orchestrator.FlushAsync(CancellationToken.None);
        foreach (var obs in scope.ServiceProvider.GetServices<IDocumentPatchObserver>())
        {
            await obs.FlushAsync(CancellationToken.None);
        }

        immediatePatchObserver.Bind(orchestrator, stripePool);
        Volatile.Write(ref armSlowBroadcastGate, 1);

        // Act 1 - Issue multiple writes while CrdtPatchBroadcaster's outbound send is held mid-flight and ChannelCapacity = 1.
        // Stripe workers MUST NOT block on CrdtPatchBroadcaster!
        for (int i = 1; i <= 5; i++)
        {
            await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                "patch-source-immediate",
                new MapSetIntent($"K{i}", $"V{i}"),
                nameof(PipelineBarrierTestState.Entries),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(15));
        }

        await slowBroadcastEntered.Task.WaitAsync(TimeSpan.FromSeconds(15));
        releaseSlowBroadcast.TrySetResult();
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert 1 - Immediate patch observer saw Observer=True, rejected Acknowledged re-entry, and hydrated + updated the unpromoted target doc!
        immediatePatchObserver.CapturedFrame.ShouldNotBeNull();
        immediatePatchObserver.CapturedFrame!.Value.IsInsideObserverCallback.ShouldBeTrue();
        immediatePatchObserver.CapturedAcknowledgedException.ShouldNotBeNull();
        immediatePatchObserver.CapturedAcknowledgedException!.Message.ShouldContain("observer callback");

        var hydratedTargetData = await orchestrator.GetDocumentDataAsync<PipelineBarrierTestState>("unpromoted-stored-target", CancellationToken.None);
        hydratedTargetData.Entries.ShouldContainKeyAndValue("StoredBeforePromotion", "HydratedCleanly");
        hydratedTargetData.Entries.ShouldContainKeyAndValue("FromPatchObserver", "ConvergedViaFireAndForget");

        // Act 2 - Debounced timer-driven IDocumentPatchObserver (StripeIndex = -1, IsInsideObserverCallback = true)
        var debouncedDoneTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var debouncedPatchObserver = new GuardrailProbingPatchObserver("patch-source-debounced", "patch-target-debounced", debouncedDoneTcs);

        await using var spDebounced = BuildNode(
            opt =>
            {
                opt.ActiveSyncEnabled = true;
                opt.ActiveSyncDebounceMilliseconds = 60;
                opt.ThrowOnCrossStripeSynchronousWait = true;
            },
            services =>
            {
                services.AddScoped<IDocumentPatchObserver>(_ => debouncedPatchObserver);
            });

        var debouncedPool = spDebounced.GetRequiredService<IDocumentCommandStripePool>();
        var debouncedScope = spDebounced.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var debouncedOrch = debouncedScope.Orchestrator;
        await debouncedOrch.InitializeAsync(CancellationToken.None);

        await debouncedOrch.CreateDocumentAsync("patch-source-debounced", DocTypeAlias, CancellationToken.None);
        await debouncedOrch.CreateDocumentAsync("patch-target-debounced", DocTypeAlias, CancellationToken.None);
        debouncedPatchObserver.Bind(debouncedOrch, debouncedPool);

        await debouncedOrch.ApplyIntentAsync<PipelineBarrierTestState>(
            "patch-source-debounced",
            new MapSetIntent("DebouncedSource", "TriggerTimer"),
            nameof(PipelineBarrierTestState.Entries),
            IntentDeliveryMode.Acknowledged,
            CancellationToken.None);

        await debouncedDoneTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await debouncedOrch.FlushAsync(CancellationToken.None);

        // Assert 2 - Timer-fired patch observer ran with StripeIndex = -1 and IsInsideObserverCallback = true, rejected Acknowledged re-entry, and converged FireAndForget
        debouncedPatchObserver.CapturedFrame.ShouldNotBeNull();
        debouncedPatchObserver.CapturedFrame!.Value.StripeIndex.ShouldBe(-1);
        debouncedPatchObserver.CapturedFrame.Value.IsInsideObserverCallback.ShouldBeTrue();
        debouncedPatchObserver.CapturedAcknowledgedException.ShouldNotBeNull();
        debouncedPatchObserver.CapturedAcknowledgedException!.Message.ShouldContain("Synchronous pipeline re-entry from observer callback forbidden");

        var debouncedTargetData = await debouncedOrch.GetDocumentDataAsync<PipelineBarrierTestState>("patch-target-debounced", CancellationToken.None);
        debouncedTargetData.Entries.ShouldContainKeyAndValue("FromPatchObserver", "ConvergedViaFireAndForget");
    }

    [IntegrationFact]
    public async Task Phase2_StorageJournalForwarder_MultiShardHardAndSoftTrims_WithCrossStripeWaitGuardEnabled_NeverHopsToRegistryStripeOrThrows()
    {
        // Arrange - Phase 2.1 verification:
        // Enable strict cross-stripe synchronous wait throwing alongside aggressive soft (4) and hard (8) journal thresholds
        // across multiple shards whose worker stripes are distinct from Constants.SystemRegistryDocumentId.
        var logCollector = new InMemoryLogCollectorProvider();
        await using var sp = BuildNode(
            opt =>
            {
                opt.ThrowOnCrossStripeSynchronousWait = true;
                opt.EnableSharding = true;
                opt.JournalSoftTrimThreshold = 4;
                opt.JournalHardTrimThreshold = 8;
            },
            services =>
            {
                services.AddSingleton<IShardIdProvider, DocumentNamedShardIdProvider>();
                services.AddSingleton<MemoryCrdtStorage>();
                services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
                services.AddSingleton<ILoggerProvider>(logCollector);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var orchestrator = scope.Orchestrator;
        await orchestrator.InitializeAsync(CancellationToken.None);

        var registryStripe = ComputeExpectedStripeIndex(DefaultReplicaId, Constants.SystemRegistryDocumentId, stripePool.StripeCount);

        // Pick 8 document IDs that hash to worker stripes DISTINCT from the system registry stripe
        var nonRegistryDocIds = new List<string>(8);
        for (int i = 1; i < 500 && nonRegistryDocIds.Count < 8; i++)
        {
            var candidateId = $"trim-guard-doc-{i}";
            var candidateShard = $"shard-{candidateId}";
            if (ComputeExpectedStripeIndex(DefaultReplicaId, candidateShard, stripePool.StripeCount) != registryStripe)
            {
                nonRegistryDocIds.Add(candidateId);
            }
        }

        nonRegistryDocIds.Count.ShouldBe(8);

        foreach (var docId in nonRegistryDocIds)
        {
            await orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
        }

        // Act - Concurrently execute both Acknowledged and FireAndForget writes across all 8 non-registry stripes,
        // crossing soft (4) and hard (8) trim thresholds repeatedly.
        var writeTasks = new List<Task>();
        for (int round = 1; round <= 6; round++)
        {
            var r = round;
            foreach (var docId in nonRegistryDocIds)
            {
                var id = docId;
                writeTasks.Add(Task.Run(async () =>
                {
                    var mode = r % 2 == 0 ? IntentDeliveryMode.Acknowledged : IntentDeliveryMode.FireAndForget;
                    var applied = await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                        id,
                        new MapSetIntent($"k-{r}", $"v-{r}"),
                        nameof(PipelineBarrierTestState.Entries),
                        mode,
                        CancellationToken.None);
                    applied.ShouldBeTrue();
                }));
            }
        }

        await Task.WhenAll(writeTasks);
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert - Zero cross-stripe wait exceptions or warnings, journal trimmed below hard threshold, and all data intact
        logCollector.Entries.ShouldNotContain(e => e.Message.Contains("Cross-stripe synchronous wait forbidden", StringComparison.Ordinal));
        logCollector.Entries.ShouldNotContain(e => e.Level >= LogLevel.Error);

        var remainingJournalOps = await sharedStorage.GetAllJournaledOperationsAsync(CancellationToken.None).ToListAsync();
        remainingJournalOps.Count.ShouldBeLessThan(8);

        foreach (var docId in nonRegistryDocIds)
        {
            var state = await orchestrator.GetDocumentDataAsync<PipelineBarrierTestState>(docId, CancellationToken.None);
            state.Entries.Count.ShouldBe(6);
        }
    }

    [IntegrationFact]
    public async Task Phase2_TopologyReconciler_ShardDemotionAndRePromotion_WithCrossStripeWaitGuardEnabled_DrainsCheckpointsAndRecordsHandoffOnOwnStripe()
    {
        // Arrange - Phase 2.2 verification:
        // Enable strict ThrowOnCrossStripeSynchronousWait = true with ConsistentHash sharding (ReplicationFactor = 1).
        // Verify that demoting documents on stripes distinct from the orchestrator/registry stripe never blocks the orchestrator stripe
        // on data stripes, drains queued mutations on each document's own stripe, saves checkpoints, records handoff DVVs, and re-promotes cleanly.
        var logCollector = new InMemoryLogCollectorProvider();
        await using var sp = BuildNode(
            opt =>
            {
                opt.ThrowOnCrossStripeSynchronousWait = true;
                opt.EnableSharding = true;
                opt.ShardReplicationFactor = 1;
                opt.VirtualNodesPerReplica = 32;
                opt.TopologyStabilizationDelayMilliseconds = 0;
            },
            services =>
            {
                services.AddSingleton<IShardIdProvider, DocumentNamedShardIdProvider>();
                services.AddSingleton<IPeerRegistry, InMemoryPeerRegistry>();
                services.AddSingleton<MemoryCrdtStorage>();
                services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(provider => provider.GetRequiredService<MemoryCrdtStorage>()));
                services.AddSingleton<ILoggerProvider>(logCollector);
            });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var peerRegistry = sp.GetRequiredService<IPeerRegistry>();
        var sharedStorage = sp.GetRequiredService<MemoryCrdtStorage>();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var orchestrator = scope.Orchestrator;
        var distributionManager = scope.ServiceProvider.GetRequiredService<IShardDistributionManager>();
        var handoffRegistry = scope.ServiceProvider.GetRequiredService<IDemotedShardHandoffRegistry>();

        await orchestrator.InitializeAsync(CancellationToken.None);

        var registryStripe = ComputeExpectedStripeIndex(DefaultReplicaId, Constants.SystemRegistryDocumentId, stripePool.StripeCount);
        var docIds = new List<string>(16);
        for (int i = 1; i < 500 && docIds.Count < 16; i++)
        {
            var candidateId = $"demote-guard-doc-{i}";
            var candidateShard = $"shard-{candidateId}";
            if (ComputeExpectedStripeIndex(DefaultReplicaId, candidateShard, stripePool.StripeCount) != registryStripe)
            {
                docIds.Add(candidateId);
            }
        }

        docIds.Count.ShouldBe(16);

        // While DefaultReplicaId is alone on the ring, it owns all 16 shards. Populate uncheckpointed data + fire-and-forget mutations.
        foreach (var docId in docIds)
        {
            await orchestrator.CreateDocumentAsync(docId, DocTypeAlias, CancellationToken.None);
            await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                docId,
                new MapSetIntent("PreDemotionKey", $"SavedBeforeDemote-{docId}"),
                nameof(PipelineBarrierTestState.Entries),
                IntentDeliveryMode.FireAndForget,
                CancellationToken.None);
        }

        // Act 1 - Join a second peer onto the consistent-hash ring and trigger both FireAndForget and Acknowledged ring rebalancing
        var remotePeerId = new PeerId(Guid.NewGuid());
        await peerRegistry.AddOrUpdatePeerAsync(
            TestMeshId,
            new PeerNode(remotePeerId, new TcpPeerEndpoint("127.0.0.1", 19450)),
            PeerStatus.Active,
            CancellationToken.None);
        scope.ClusterTracker.UpdatePeerState("BarrierReplica2", remotePeerId.Value.ToString(), new ShardVersionVectorMap());

        await orchestrator.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.FireAndForget, CancellationToken.None);
        await orchestrator.FlushAsync(CancellationToken.None);

        // Assert 1 - Zero cross-stripe wait errors/warnings, and every demoted document persisted its checkpoint and handoff entry!
        logCollector.Entries.ShouldNotContain(e => e.Message.Contains("Cross-stripe synchronous wait forbidden", StringComparison.Ordinal));
        logCollector.Entries.ShouldNotContain(e => e.Message.Contains("Failed to flush and checkpoint document", StringComparison.Ordinal));

        var demotedDocIds = new List<string>();
        foreach (var docId in docIds)
        {
            var shardId = $"shard-{docId}";
            var isLocal = await distributionManager.IsShardLocalAsync(shardId, CancellationToken.None);
            if (!isLocal)
            {
                demotedDocIds.Add(docId);
                orchestrator.TryGetLocalDocument<PipelineBarrierTestState>(docId).ShouldBeNull();

                var compositeKey = CrdtRegistryEntry.GetRegistryKey(DocTypeAlias, docId);
                var persistedBytes = await sharedStorage.LoadSerializedDocumentAsync(shardId, compositeKey, CancellationToken.None);
                persistedBytes.ShouldNotBeNull();
                persistedBytes!.Length.ShouldBeGreaterThan(0);

                handoffRegistry.TryGetHandoffShard(shardId, out var handoffEntry).ShouldBeTrue();
                handoffEntry.DocumentKeys.ShouldContain(compositeKey);
            }
        }

        demotedDocIds.ShouldNotBeEmpty();

        // Act 2 - Depart the second peer so the ring re-promotes the demoted shards back onto DefaultReplicaId
        await peerRegistry.RemovePeerAsync(TestMeshId, remotePeerId, CancellationToken.None);
        scope.ClusterTracker.RemovePeerByNetworkId(remotePeerId.Value.ToString());
        await orchestrator.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None);

        // Assert 2 - Re-promoted documents restored their pre-demotion checkpoints and accept new writes cleanly
        foreach (var docId in demotedDocIds)
        {
            orchestrator.TryGetLocalDocument<PipelineBarrierTestState>(docId).ShouldNotBeNull();
            var data = await orchestrator.GetDocumentDataAsync<PipelineBarrierTestState>(docId, CancellationToken.None);
            data.Entries.ShouldContainKeyAndValue("PreDemotionKey", $"SavedBeforeDemote-{docId}");
        }
    }

    [IntegrationFact]
    public async Task Phase2_InitializationGate_SameStripeDeadlocksFailFastWithoutWedgingStripe_WhileExternalInitializationUnblocksCleanly()
    {
        // Arrange - Phase 2.3 verification
        await using var sp = BuildNode(opt =>
        {
            opt.ThrowOnCrossStripeSynchronousWait = true;
        });

        var stripePool = sp.GetRequiredService<IDocumentCommandStripePool>();
        var distinctPair = FindDistinctStripeShards(DefaultReplicaId, stripePool.StripeCount);

        // Part A: Same-stripe EnqueueAndWaitAsync onto an uninitialized target that is NOT externally initializing -> must fail fast!
        var uninitializedSameStripeTarget = new ControllableInitCommandTarget(
            DefaultReplicaId,
            "uninit-same-stripe-doc",
            distinctPair.ShardA,
            isInitialized: false,
            isExternallyInitializing: false,
            _ => Task.CompletedTask);

        var activeCallerTargetA = new ProbeCommandTarget(
            DefaultReplicaId,
            "active-caller-doc-a",
            distinctPair.ShardA,
            async _ =>
            {
                var nestedWaitOnUninit = stripePool.RentCommand();
                nestedWaitOnUninit.Target = uninitializedSameStripeTarget;
                nestedWaitOnUninit.Type = DocumentCommandType.ApplyPatch;
                try
                {
                    await stripePool.EnqueueAndWaitAsync(nestedWaitOnUninit, CancellationToken.None);
                }
                finally
                {
                    stripePool.ReturnCommand(nestedWaitOnUninit);
                }
            });

        var rootCmdA = stripePool.RentCommand();
        rootCmdA.Target = activeCallerTargetA;
        rootCmdA.Type = DocumentCommandType.ApplyRemoteIntent;
        try
        {
            var sameStripeEx = await Should.ThrowAsync<InvalidOperationException>(async () =>
                await stripePool.EnqueueAndWaitAsync(rootCmdA, CancellationToken.None));
            sameStripeEx.Message.ShouldContain("Stripe initialization gate deadlock detected");
            sameStripeEx.Message.ShouldContain("uninit-same-stripe-doc");
        }
        finally
        {
            stripePool.ReturnCommand(rootCmdA);
        }

        // Part B: A fire-and-forget command enters WaitForInitializationGateAsync on Stripe B, and THEN DocumentCommandType.Initialize
        // for that exact same target is enqueued onto Stripe B -> must detect the queue deadlock, abort the wedged wait, and throw!
        ControllableInitCommandTarget? blockedGateTargetB = null;
        blockedGateTargetB = new ControllableInitCommandTarget(
            DefaultReplicaId,
            "queued-init-deadlock-doc-b",
            distinctPair.ShardB,
            isInitialized: false,
            isExternallyInitializing: false,
            cmd =>
            {
                if (cmd.Type == DocumentCommandType.Initialize)
                {
                    blockedGateTargetB!.CompleteInitialization();
                }

                return Task.CompletedTask;
            });

        var prematureFfCmd = stripePool.RentCommand();
        prematureFfCmd.Target = blockedGateTargetB;
        prematureFfCmd.Type = DocumentCommandType.ApplyRemotePatch;
        stripePool.TryEnqueueFireAndForget(prematureFfCmd).ShouldBeTrue();

        // Wait until Stripe B's worker loop has actually entered WaitForInitializationGateAsync on blockedGateTargetB
        await blockedGateTargetB.WaitEnteredTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

        var lateInitCmd = stripePool.RentCommand();
        lateInitCmd.Target = blockedGateTargetB;
        lateInitCmd.Type = DocumentCommandType.Initialize;
        try
        {
            var queueDeadlockEx = await Should.ThrowAsync<InvalidOperationException>(async () =>
                await stripePool.EnqueueAndWaitAsync(lateInitCmd, CancellationToken.None));
            queueDeadlockEx.Message.ShouldContain("Stripe initialization gate deadlock detected");
            queueDeadlockEx.Message.ShouldContain("queued-init-deadlock-doc-b");
        }
        finally
        {
            stripePool.ReturnCommand(lateInitCmd);
        }

        // Verify Stripe B was NOT permanently wedged by the aborted WaitForInitializationGateAsync!
        var stripeBHealthyExecuted = false;
        var healthyTargetB = new ProbeCommandTarget(
            DefaultReplicaId,
            "healthy-after-abort-doc-b",
            distinctPair.ShardB,
            _ =>
            {
                stripeBHealthyExecuted = true;
                return Task.CompletedTask;
            });

        var healthyCmdB = stripePool.RentCommand();
        healthyCmdB.Target = healthyTargetB;
        healthyCmdB.Type = DocumentCommandType.Checkpoint;
        try
        {
            await stripePool.EnqueueAndWaitAsync(healthyCmdB, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
        }
        finally
        {
            stripePool.ReturnCommand(healthyCmdB);
        }

        stripeBHealthyExecuted.ShouldBeTrue();

        // Part C: Legitimate external initialization (IsExternallyInitializing = true) while a FireAndForget command waits on the gate -> succeeds cleanly!
        var externalInitRanCommandTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var validExternalInitTarget = new ControllableInitCommandTarget(
            DefaultReplicaId,
            "valid-external-init-doc",
            distinctPair.ShardB,
            isInitialized: false,
            isExternallyInitializing: true,
            _ =>
            {
                externalInitRanCommandTcs.TrySetResult();
                return Task.CompletedTask;
            });

        var waitingFfCmd = stripePool.RentCommand();
        waitingFfCmd.Target = validExternalInitTarget;
        waitingFfCmd.Type = DocumentCommandType.ApplyRemotePatch;
        stripePool.TryEnqueueFireAndForget(waitingFfCmd).ShouldBeTrue();

        await validExternalInitTarget.WaitEnteredTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
        validExternalInitTarget.CompleteInitialization();

        await externalInitRanCommandTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));
    }

    [IntegrationFact]
    public void PooledDocumentCommand_SpawnLineageInfo_RemainsNullOnRootCommands_PopulatesOnNestedSpawns_AndResetsCleanly()
    {
        // Arrange
        var cmd = new PooledDocumentCommand();
        cmd.SpawnDepth.ShouldBe(0);
        cmd.SpawnLineage.ShouldBeNull();
        cmd.GetEffectiveParentLineage().ShouldBeNull();

        var depth0Frame = new StripeExecutionFrame(
            StripeIndex: 2,
            SpawnDepth: 0,
            CommandType: DocumentCommandType.ApplyRemoteIntent,
            TargetDocumentId: "doc-parent-1",
            TargetShardId: "shard-1",
            IsInsideObserverCallback: true,
            ScopeReplicaId: DefaultReplicaId);

        // Act 1 - Depth 1 spawn records SpawnLineageInfo without eagerly allocating multi-hop CommandLineage
        cmd.RecordSpawnParent(depth0Frame, nextSpawnDepth: 1);

        // Assert 1
        cmd.SpawnDepth.ShouldBe(1);
        cmd.SpawnLineage.ShouldNotBeNull();
        var depth1Lineage = cmd.SpawnLineage!.Value;
        depth1Lineage.ParentStripeIndex.ShouldBe(2);
        depth1Lineage.ParentCommandType.ShouldBe(DocumentCommandType.ApplyRemoteIntent);
        depth1Lineage.ParentDocumentId.ShouldBe("doc-parent-1");
        depth1Lineage.ParentShardId.ShouldBe("shard-1");
        depth1Lineage.ParentScopeReplicaId.ShouldBe(DefaultReplicaId);
        depth1Lineage.ParentWasInsideObserverCallback.ShouldBeTrue();
        depth1Lineage.CommandLineage.ShouldBeNull();
        cmd.GetEffectiveParentLineage().ShouldNotBeNull();
        cmd.GetEffectiveParentLineage()!.ShouldContain("Doc='doc-parent-1'");
        cmd.GetEffectiveParentLineage()!.ShouldContain("Observer=True");

        var matchingLineage = SpawnLineageInfo.FromParentFrame(depth0Frame, nextSpawnDepth: 1);
        depth1Lineage.ShouldBe(matchingLineage);
        depth1Lineage.GetHashCode().ShouldBe(matchingLineage.GetHashCode());

        // Act 2 - Depth 2 spawn captures full multi-hop CommandLineage chain
        var depth1Frame = new StripeExecutionFrame(
            StripeIndex: 5,
            SpawnDepth: 1,
            CommandType: DocumentCommandType.ApplyRemotePatch,
            TargetDocumentId: "doc-parent-2",
            TargetShardId: "shard-2",
            IsInsideObserverCallback: false,
            ScopeReplicaId: DefaultReplicaId,
            ParentLineage: cmd.GetEffectiveParentLineage());

        cmd.RecordSpawnParent(depth1Frame, nextSpawnDepth: 2);
        cmd.SpawnDepth.ShouldBe(2);
        cmd.SpawnLineage.ShouldNotBeNull();
        cmd.SpawnLineage!.Value.CommandLineage.ShouldNotBeNull();
        cmd.SpawnLineage.Value.CommandLineage!.ShouldContain(" -> ");

        // Act 3 - Reset returns SpawnLineage to null
        cmd.PrepareExecution();
        cmd.CancelBeforeEnqueue();
        cmd.TryReleaseAndReset().ShouldBeTrue();

        cmd.SpawnDepth.ShouldBe(0);
        cmd.SpawnLineage.ShouldBeNull();
        cmd.GetEffectiveParentLineage().ShouldBeNull();
    }

    [IntegrationFact]
    public void DistributedCrdtModels_StructuralEqualityAndHashCode_CompareDeepPayloadsOperationsAndOptions()
    {
        // 1. DistributedCrdtOptions deep equality (including CommandStripeCount and AzureWebJobsShutdownFilePathOverride)
        var optionsA = new DistributedCrdtOptions
        {
            WalDirectoryPath = "/tmp/wal-a",
            ShutdownPosixSignals = new List<string> { "SIGTERM", "SIGINT" },
            AzureWebJobsShutdownFilePathOverride = "/tmp/webjobs-shutdown.sentinel",
            CommandStripeCount = 8
        };
        var optionsB = new DistributedCrdtOptions
        {
            WalDirectoryPath = "/tmp/wal-a",
            ShutdownPosixSignals = new[] { "SIGTERM", "SIGINT" },
            AzureWebJobsShutdownFilePathOverride = "/tmp/webjobs-shutdown.sentinel",
            CommandStripeCount = 8
        };

        optionsA.Equals(optionsB).ShouldBeTrue();
        optionsA.Equals((object)optionsB).ShouldBeTrue();
        optionsA.GetHashCode().ShouldBe(optionsB.GetHashCode());

        optionsB.ShutdownPosixSignals = new List<string> { "SIGINT", "SIGTERM" };
        optionsA.Equals(optionsB).ShouldBeFalse();

        optionsB.ShutdownPosixSignals = new List<string> { "SIGTERM", "SIGINT" };
        optionsB.CommandStripeCount = 16;
        optionsA.Equals(optionsB).ShouldBeFalse();

        optionsB.CommandStripeCount = null;
        optionsA.Equals(optionsB).ShouldBeFalse();

        optionsB.CommandStripeCount = 8;
        optionsB.AzureWebJobsShutdownFilePathOverride = "/tmp/other-shutdown.sentinel";
        optionsA.Equals(optionsB).ShouldBeFalse();

        optionsB.AzureWebJobsShutdownFilePathOverride = "/tmp/webjobs-shutdown.sentinel";
        optionsB.StripeWatchdogStallThresholdMilliseconds = 7_500;
        optionsA.Equals(optionsB).ShouldBeFalse();
        optionsA.Equals(null).ShouldBeFalse();

        // 2. CrdtMessageWrapper deep byte[] Payload SequenceEqual equality
        var payloadA = new byte[] { 10, 20, 30, 40 };
        var payloadB = new byte[] { 10, 20, 30, 40 };
        var payloadDiff = new byte[] { 10, 20, 99, 40 };

        var wrapperA = new CrdtMessageWrapper("doc-1", "CrdtPatch", payloadA, "replica-1", "alias-a", "scope-1");
        var wrapperB = new CrdtMessageWrapper("doc-1", "CrdtPatch", payloadB, "replica-1", "alias-a", "scope-1");
        var wrapperDiff = new CrdtMessageWrapper("doc-1", "CrdtPatch", payloadDiff, "replica-1", "alias-a", "scope-1");
        var wrapperNullPayload = new CrdtMessageWrapper("doc-1", "CrdtPatch", null, "replica-1", "alias-a", "scope-1");

        ReferenceEquals(payloadA, payloadB).ShouldBeFalse();
        wrapperA.ShouldBe(wrapperB);
        wrapperA.GetHashCode().ShouldBe(wrapperB.GetHashCode());
        wrapperA.ShouldNotBe(wrapperDiff);
        wrapperA.ShouldNotBe(wrapperNullPayload);

        // 3. CrdtPatchMessage deep CrdtPatch Operations sequence equality across distinct collection types
        var op1 = new CrdtOperation(
            Guid.Parse("11111111-1111-1111-1111-111111111111"),
            "replica-1",
            "$.Entries",
            OperationType.Upsert,
            "val-1",
            new CrdtTimestamp(100L),
            1L,
            ShardId: "shard-1");

        var op2 = op1 with
        {
            Id = Guid.Parse("22222222-2222-2222-2222-222222222222"),
            Clock = 2L
        };

        var patchMsgList = new CrdtPatchMessage("replica-1", new CrdtPatch(new List<CrdtOperation> { op1, op2 }));
        var patchMsgArray = new CrdtPatchMessage("replica-1", new CrdtPatch(new[] { op1, op2 }));
        var patchMsgDiffOrder = new CrdtPatchMessage("replica-1", new CrdtPatch(new[] { op2, op1 }));
        var patchMsgDefault = new CrdtPatchMessage("replica-1", default);

        patchMsgList.ShouldBe(patchMsgArray);
        patchMsgList.GetHashCode().ShouldBe(patchMsgArray.GetHashCode());
        patchMsgList.ShouldNotBe(patchMsgDiffOrder);
        patchMsgList.ShouldNotBe(patchMsgDefault);
    }

    [IntegrationFact]
    public async Task ShardVersionVectorManagerAndHandoffRegistry_UseDedicatedPrivateLock_NeverLockingOnSharedMapOrDvvInstances()
    {
        // Arrange
        await using var sp = BuildNode();
        var scope = sp.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
        var replicaContext = scope.ServiceProvider.GetRequiredService<Ama.CRDT.Services.ReplicaContext>();
        var versionVectorManager = scope.ServiceProvider.GetRequiredService<IShardVersionVectorManager>();
        var handoffRegistry = scope.ServiceProvider.GetRequiredService<IDemotedShardHandoffRegistry>();

        versionVectorManager.SyncRoot.ShouldBeOfType<Lock>();
        ReferenceEquals(versionVectorManager.SyncRoot, (object)replicaContext.ShardVersionVectors).ShouldBeFalse();

        versionVectorManager.EnsureShardRegistered("shard-lock-test");
        var storedDvv = replicaContext.ShardVersionVectors["shard-lock-test"];

        var incomingDvv = new DottedVersionVector();
        incomingDvv.Add("remote-replica-1", 1L);
        incomingDvv.Add("evicted-replica", 1L);
        var incomingMap = new ShardVersionVectorMap { ["shard-lock-test"] = incomingDvv };

        var batchDvvA = new DottedVersionVector(
            new Dictionary<string, long>(StringComparer.Ordinal) { ["remote-replica-1"] = 2L },
            new Dictionary<string, ISet<long>>(StringComparer.Ordinal));
        var batchDvvB = new DottedVersionVector(
            new Dictionary<string, long>(StringComparer.Ordinal) { ["remote-replica-1"] = 3L },
            new Dictionary<string, ISet<long>>(StringComparer.Ordinal));
        var batchMapA = new ShardVersionVectorMap { ["shard-lock-batch"] = batchDvvA };
        var batchMapB = new ShardVersionVectorMap { ["shard-lock-batch"] = batchDvvB };
        string[] batchDocs = ["doc-a", "doc-b"];

        // Act - Hold Monitor locks on externally accessible ShardVersionVectors and DottedVersionVector instances
        // on a dedicated lock-owner thread, and execute manager + handoff operations on a separate thread
        // to prove they never lock on those shared mutable objects.
        var locksAcquiredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseLocksEvent = new ManualResetEventSlim(false);

        var lockOwnerTask = Task.Run(() =>
        {
            Monitor.Enter(replicaContext.ShardVersionVectors);
            Monitor.Enter(storedDvv);
            Monitor.Enter(incomingDvv);
            Monitor.Enter(batchDvvA);
            Monitor.Enter(batchDvvB);
            try
            {
                locksAcquiredTcs.TrySetResult();
                releaseLocksEvent.Wait(TimeSpan.FromSeconds(25));
            }
            finally
            {
                Monitor.Exit(batchDvvB);
                Monitor.Exit(batchDvvA);
                Monitor.Exit(incomingDvv);
                Monitor.Exit(storedDvv);
                Monitor.Exit(replicaContext.ShardVersionVectors);
            }
        });

        try
        {
            await locksAcquiredTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

            await Task.Run(() =>
            {
                versionVectorManager.MergeShardState("shard-lock-test", incomingMap);
                versionVectorManager.RecordDocumentSnapshotMerge("shard-lock-batch", "doc-a", batchMapA, batchDocs);
                versionVectorManager.RecordDocumentSnapshotMerge("shard-lock-batch", "doc-b", batchMapB, batchDocs);
                _ = versionVectorManager.GetShardSnapshot("shard-lock-test");
                _ = versionVectorManager.GetFullSnapshot();
                versionVectorManager.EvictReplicas(["evicted-replica"]);

                handoffRegistry.RecordDemotedShard("shard-demoted", incomingDvv, ["barrier-doc:doc-1"]);
                _ = handoffRegistry.GetAvailableHandoffStateSnapshot();
            }).WaitAsync(TimeSpan.FromSeconds(15));
        }
        finally
        {
            releaseLocksEvent.Set();
            await lockOwnerTask.WaitAsync(TimeSpan.FromSeconds(15));
        }

        // Assert
        var fullSnapshot = versionVectorManager.GetFullSnapshot();
        fullSnapshot.ShouldContainKey("shard-lock-test");
        fullSnapshot["shard-lock-test"].Versions.ShouldContainKeyAndValue("remote-replica-1", 1L);
        fullSnapshot["shard-lock-test"].Versions.ShouldNotContainKey("evicted-replica");

        fullSnapshot.ShouldContainKey("shard-lock-batch");
        fullSnapshot["shard-lock-batch"].Versions.ShouldContainKeyAndValue("remote-replica-1", 2L);

        handoffRegistry.TryGetHandoffShard("shard-demoted", out var handoffEntry).ShouldBeTrue();
        handoffEntry.FinalDvv.Versions.ShouldContainKeyAndValue("remote-replica-1", 1L);
    }

    [IntegrationFact]
    public void ExtractedStripeComponents_PriorityFairnessExecutionGuardAndWatchdogMonitor_EnforceFairnessLineageAndDiagnostics()
    {
        // 1. PriorityStripeQueue: verify Low-lane starvation prevention after 32 Normal commands while keeping FlushBarrier strictly ordered last
        using var queue = new PriorityStripeQueue(capacity: 64);

        var lowCompactCmd = new PooledDocumentCommand
        {
            Type = DocumentCommandType.CompactMetadata,
            DocumentId = "low-compact-doc"
        };
        queue.TryWrite(lowCompactCmd, bypassCapacity: false).ShouldBeTrue();

        var flushBarrierCmd = new PooledDocumentCommand
        {
            Type = DocumentCommandType.FlushBarrier,
            PriorityOverride = CrdtCommandPriority.Low
        };
        queue.TryWrite(flushBarrierCmd, bypassCapacity: true).ShouldBeTrue();

        for (int i = 0; i < 40; i++)
        {
            var normalCmd = new PooledDocumentCommand
            {
                Type = DocumentCommandType.ApplyPatch,
                DocumentId = $"normal-doc-{i}"
            };
            queue.TryWrite(normalCmd, bypassCapacity: false).ShouldBeTrue();
        }

        queue.Count.ShouldBe(42);
        queue.NormalCount.ShouldBe(40);
        queue.LowCount.ShouldBe(2);

        var dequeuedOrder = new List<DocumentCommandType>(42);
        var consecutiveHighOrNormal = 0;
        while (queue.TryDequeueNext(ref consecutiveHighOrNormal, out var dequeued))
        {
            dequeuedOrder.Add(dequeued.Type);
        }

        dequeuedOrder.Count.ShouldBe(42);
        dequeuedOrder[32].ShouldBe(DocumentCommandType.CompactMetadata);
        dequeuedOrder[41].ShouldBe(DocumentCommandType.FlushBarrier);

        // 2. StripeExecutionGuard & StripeWatchdogMonitor: verify frame scoping, cross-stripe guard, and active/idle dump formatting
        using var loggerFactory = LoggerFactory.Create(_ => { });
        var logger = loggerFactory.CreateLogger<DocumentCommandStripePool>();
        var guard = new StripeExecutionGuard(
            stripeCount: 4,
            throwOnCrossStripeSynchronousWait: true,
            maxCommandSpawnDepth: 4,
            throwOnMaxCommandSpawnDepthExceeded: true,
            logger);

        guard.CurrentExecutionFrame.ShouldBeNull();
        guard.IsCurrentThreadStripeProcessor.ShouldBeFalse();

        var target = new ProbeCommandTarget(DefaultReplicaId, "component-doc", "shard-0", _ => Task.CompletedTask);
        var activeCmd = new PooledDocumentCommand
        {
            Target = target,
            Type = DocumentCommandType.ApplyRemoteIntent
        };

        using var monitor = new StripeWatchdogMonitor(
            [queue],
            () => 1,
            enableWatchdog: false,
            stallThresholdMilliseconds: 5_000,
            logger);

        using (guard.EnterExecutionScope(new StripeExecutionFrame(
            StripeIndex: 0,
            SpawnDepth: 0,
            CommandType: DocumentCommandType.ApplyRemoteIntent,
            TargetDocumentId: target.DocumentId,
            TargetShardId: target.ShardId,
            IsInsideObserverCallback: false,
            ScopeReplicaId: target.ScopeReplicaId)))
        {
            guard.IsCurrentThreadStripeProcessor.ShouldBeTrue();
            guard.CurrentStripeIndex.ShouldBe(0);

            Should.Throw<InvalidOperationException>(() =>
                guard.ValidateSynchronousWait(guard.CurrentExecutionFrame, targetStripeIndex: 1, activeCmd, target));

            monitor.RecordCommandStarted(0, activeCmd);
            var activeDump = monitor.CaptureDiagnosticsDump();
            activeDump.ShouldContain("Stripe 0");
            activeDump.ShouldContain("Cmd=ApplyRemoteIntent");
            activeDump.ShouldContain("Doc='component-doc'");
            monitor.RecordCommandCompleted(0);
        }

        guard.CurrentExecutionFrame.ShouldBeNull();
        monitor.CaptureDiagnosticsDump().ShouldContain("Stripe 0 [Queued=0 (H=0, N=0, L=0)]: IDLE");
    }

    [IntegrationFact]
    public async Task DocumentCommandStripePool_DeterministicShardRoutingAndExplicitCommandStripeCount_RoutesIdenticallyAcrossInstancesAndDisambiguatesCompositeBoundaries()
    {
        // Arrange - Verify explicit CommandStripeCount pinning and deterministic FNV-1a + Murmur3 routing across independent pool instances
        await using var spPinned7 = BuildNode(opt => opt.CommandStripeCount = 7);
        var poolPinned7 = spPinned7.GetRequiredService<IDocumentCommandStripePool>();
        poolPinned7.StripeCount.ShouldBe(7);

        await using var spPoolA = BuildNode(opt => opt.CommandStripeCount = 8);
        await using var spPoolB = BuildNode(opt => opt.CommandStripeCount = 8);
        var poolA = spPoolA.GetRequiredService<IDocumentCommandStripePool>();
        var poolB = spPoolB.GetRequiredService<IDocumentCommandStripePool>();

        poolA.StripeCount.ShouldBe(8);
        poolB.StripeCount.ShouldBe(8);
        ReferenceEquals(poolA, poolB).ShouldBeFalse();

        var probes = new List<ScopeShardRoutingProbeDto>(72)
        {
            new(DefaultReplicaId, Constants.SystemRegistryDocumentId),
            new("ReplicaAlpha", "default"),
            new("ReplicaBeta@tenant-42", "shard-unicode-Ω-01"),
            new("ReplicaGamma", "s")
        };

        for (int i = 0; i < 64; i++)
        {
            var scopeId = i % 2 == 0 ? DefaultReplicaId : $"TenantHost@scope-{i % 5}";
            probes.Add(new ScopeShardRoutingProbeDto(scopeId, $"deterministic-shard-{i}"));
        }

        var utilizedStripes = new HashSet<int>();

        // Act & Assert 1 - Every (scopeReplicaId, shardId) pair routes identically on both pool instances and matches deterministic FNV-1a + avalanche expected index
        foreach (var probe in probes)
        {
            var expectedStripe = ComputeExpectedStripeIndex(probe.ScopeReplicaId, probe.ShardId, 8);
            expectedStripe.ShouldBeInRange(0, 7);

            var observedStripeA = -1;
            var affinitizedA = false;
            ProbeCommandTarget? targetA = null;
            targetA = new ProbeCommandTarget(
                probe.ScopeReplicaId,
                $"doc-{probe.ShardId}",
                probe.ShardId,
                _ =>
                {
                    observedStripeA = poolA.CurrentExecutionFrame!.Value.StripeIndex;
                    affinitizedA = poolA.IsCurrentThreadProcessingTarget(targetA!);
                    return Task.CompletedTask;
                });

            var observedStripeB = -1;
            var affinitizedB = false;
            ProbeCommandTarget? targetB = null;
            targetB = new ProbeCommandTarget(
                probe.ScopeReplicaId,
                $"doc-{probe.ShardId}",
                probe.ShardId,
                _ =>
                {
                    observedStripeB = poolB.CurrentExecutionFrame!.Value.StripeIndex;
                    affinitizedB = poolB.IsCurrentThreadProcessingTarget(targetB!);
                    return Task.CompletedTask;
                });

            var cmdA = poolA.RentCommand();
            cmdA.Target = targetA;
            cmdA.Type = DocumentCommandType.Checkpoint;
            try
            {
                await poolA.EnqueueAndWaitAsync(cmdA, CancellationToken.None);
            }
            finally
            {
                poolA.ReturnCommand(cmdA);
            }

            var cmdB = poolB.RentCommand();
            cmdB.Target = targetB;
            cmdB.Type = DocumentCommandType.Checkpoint;
            try
            {
                await poolB.EnqueueAndWaitAsync(cmdB, CancellationToken.None);
            }
            finally
            {
                poolB.ReturnCommand(cmdB);
            }

            affinitizedA.ShouldBeTrue();
            affinitizedB.ShouldBeTrue();
            observedStripeA.ShouldBe(expectedStripe);
            observedStripeB.ShouldBe(expectedStripe);
            utilizedStripes.Add(observedStripeA);
        }

        // All 8 configured worker stripes must receive routed shards
        utilizedStripes.Count.ShouldBe(8);

        // Act & Assert 2 - Verify the 0xFF delimiter between scopeReplicaId and shardId prevents trivial prefix/suffix concatenation collisions
        // (e.g., ("ScopeX", "bc-N") vs ("ScopeXb", "c-N") would hash identically without the delimiter)
        await using var spDelimiter = BuildNode(opt => opt.CommandStripeCount = 16);
        var poolDelimiter = spDelimiter.GetRequiredService<IDocumentCommandStripePool>();
        var disambiguatedBoundaryPairs = 0;

        for (int i = 0; i < 12; i++)
        {
            var leftScope = $"Scope{i}";
            var leftShard = $"bc-{i}";
            var rightScope = $"Scope{i}b";
            var rightShard = $"c-{i}";

            var leftObserved = -1;
            var leftTarget = new ProbeCommandTarget(
                leftScope,
                $"delim-left-{i}",
                leftShard,
                _ =>
                {
                    leftObserved = poolDelimiter.CurrentExecutionFrame!.Value.StripeIndex;
                    return Task.CompletedTask;
                });

            var rightObserved = -1;
            var rightTarget = new ProbeCommandTarget(
                rightScope,
                $"delim-right-{i}",
                rightShard,
                _ =>
                {
                    rightObserved = poolDelimiter.CurrentExecutionFrame!.Value.StripeIndex;
                    return Task.CompletedTask;
                });

            var leftCmd = poolDelimiter.RentCommand();
            leftCmd.Target = leftTarget;
            leftCmd.Type = DocumentCommandType.Checkpoint;
            try
            {
                await poolDelimiter.EnqueueAndWaitAsync(leftCmd, CancellationToken.None);
            }
            finally
            {
                poolDelimiter.ReturnCommand(leftCmd);
            }

            var rightCmd = poolDelimiter.RentCommand();
            rightCmd.Target = rightTarget;
            rightCmd.Type = DocumentCommandType.Checkpoint;
            try
            {
                await poolDelimiter.EnqueueAndWaitAsync(rightCmd, CancellationToken.None);
            }
            finally
            {
                poolDelimiter.ReturnCommand(rightCmd);
            }

            leftObserved.ShouldBe(ComputeExpectedStripeIndex(leftScope, leftShard, 16));
            rightObserved.ShouldBe(ComputeExpectedStripeIndex(rightScope, rightShard, 16));

            if (leftObserved != rightObserved)
            {
                disambiguatedBoundaryPairs++;
            }
        }

        disambiguatedBoundaryPairs.ShouldBeGreaterThan(0);
    }

    [IntegrationFact]
    public async Task CrdtShutdownService_WithAzureWebJobsShutdownFilePathOverride_FlushesAndRequestsShutdownPerNode_WithoutMutatingProcessEnvironmentVariable()
    {
        // Arrange - Verify per-node AzureWebJobsShutdownFilePathOverride isolation without touching process-wide WEBJOBS_SHUTDOWN_FILE
        var originalWebJobsEnv = Environment.GetEnvironmentVariable("WEBJOBS_SHUTDOWN_FILE");
        var rootTempDir = Path.Combine(Path.GetTempPath(), $"crdt-webjobs-override-{Guid.NewGuid():N}");
        var dirA = Path.Combine(rootTempDir, "node-a");
        var dirB = Path.Combine(rootTempDir, "node-b");
        var dirPreExisting = Path.Combine(rootTempDir, "node-preexisting");
        Directory.CreateDirectory(dirA);
        Directory.CreateDirectory(dirB);
        Directory.CreateDirectory(dirPreExisting);

        var sentinelPathA = Path.Combine(dirA, "shutdown.sentinel");
        var sentinelPathB = Path.Combine(dirB, "shutdown.sentinel");
        var preExistingSentinelPath = Path.Combine(dirPreExisting, "shutdown.sentinel");

        try
        {
            var stopRequestedA = 0;
            var hostLifetimeMockA = new Mock<IHostApplicationLifetime>();
            hostLifetimeMockA
                .Setup(x => x.StopApplication())
                .Callback(() => Interlocked.Exchange(ref stopRequestedA, 1));

            var stopRequestedB = 0;
            var hostLifetimeMockB = new Mock<IHostApplicationLifetime>();
            hostLifetimeMockB
                .Setup(x => x.StopApplication())
                .Callback(() => Interlocked.Exchange(ref stopRequestedB, 1));

            await using var spA = BuildNode(
                opt =>
                {
                    opt.EnableGracefulShutdown = true;
                    opt.WatchAzureWebJobsShutdownFile = true;
                    opt.AzureWebJobsShutdownFilePathOverride = sentinelPathA;
                    opt.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
                    opt.ShutdownPosixSignals = new List<string>();
                },
                services =>
                {
                    services.AddSingleton(hostLifetimeMockA.Object);
                    services.AddSingleton<MemoryCrdtStorage>();
                    services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(p => p.GetRequiredService<MemoryCrdtStorage>()));
                });

            await using var spB = BuildNode(
                opt =>
                {
                    opt.EnableGracefulShutdown = true;
                    opt.WatchAzureWebJobsShutdownFile = true;
                    opt.AzureWebJobsShutdownFilePathOverride = sentinelPathB;
                    opt.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalAndCheckpoints;
                    opt.ShutdownPosixSignals = new List<string>();
                },
                services =>
                {
                    services.AddSingleton(hostLifetimeMockB.Object);
                    services.AddSingleton<MemoryCrdtStorage>();
                    services.Replace(ServiceDescriptor.Singleton<IDistributedCrdtStorage>(p => p.GetRequiredService<MemoryCrdtStorage>()));
                });

            var shutdownServiceA = spA.GetServices<IHostedService>().OfType<CrdtShutdownService>().Single();
            var shutdownServiceB = spB.GetServices<IHostedService>().OfType<CrdtShutdownService>().Single();
            var coordinatorA = spA.GetRequiredService<ICrdtShutdownCoordinator>();
            var coordinatorB = spB.GetRequiredService<ICrdtShutdownCoordinator>();
            var storageA = spA.GetRequiredService<MemoryCrdtStorage>();

            var scopeA = spA.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
            var scopeB = spB.GetRequiredService<DistributedCrdtScopeManager>().GetOrCreateScope(DefaultReplicaId);
            await scopeA.Orchestrator.InitializeAsync(CancellationToken.None);
            await scopeB.Orchestrator.InitializeAsync(CancellationToken.None);

            const string docIdA = "webjobs-override-doc-a";
            const string docIdB = "webjobs-override-doc-b";
            await scopeA.Orchestrator.CreateDocumentAsync(docIdA, DocTypeAlias, CancellationToken.None);
            await scopeA.Orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                docIdA,
                new MapSetIntent("DirtyBeforeSentinel", "CheckpointedByOverrideWatcher"),
                nameof(PipelineBarrierTestState.Entries),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);

            await scopeB.Orchestrator.CreateDocumentAsync(docIdB, DocTypeAlias, CancellationToken.None);
            await scopeB.Orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                docIdB,
                new MapSetIntent("SiblingNodeKey", "MustRemainActive"),
                nameof(PipelineBarrierTestState.Entries),
                IntentDeliveryMode.Acknowledged,
                CancellationToken.None);

            var localDocA = scopeA.Orchestrator.TryGetLocalDocument<PipelineBarrierTestState>(docIdA);
            localDocA.ShouldNotBeNull();
            var shardIdA = localDocA!.ShardId;
            var compositeKeyA = CrdtRegistryEntry.GetRegistryKey(DocTypeAlias, docIdA);

            try
            {
                await shutdownServiceA.StartAsync(CancellationToken.None);
                await shutdownServiceB.StartAsync(CancellationToken.None);

                coordinatorA.IsShuttingDown.ShouldBeFalse();
                coordinatorB.IsShuttingDown.ShouldBeFalse();

                // Act 1 - Create Node A's override sentinel file -> Node A flushes checkpoints and stops, while Node B stays completely unaffected
                await File.WriteAllTextAsync(sentinelPathA, "shutdown-node-a", CancellationToken.None);

                await WaitUntilAsync(
                    async () =>
                    {
                        if (!coordinatorA.IsShuttingDown || Volatile.Read(ref stopRequestedA) == 0)
                        {
                            return false;
                        }

                        var persistedBytes = await storageA.LoadSerializedDocumentAsync(shardIdA, compositeKeyA, CancellationToken.None);
                        return persistedBytes is { Length: > 0 };
                    },
                    TimeSpan.FromSeconds(15));

                coordinatorA.ShutdownToken.IsCancellationRequested.ShouldBeTrue();
                hostLifetimeMockA.Verify(x => x.StopApplication(), Times.Once);

                coordinatorB.IsShuttingDown.ShouldBeFalse();
                Volatile.Read(ref stopRequestedB).ShouldBe(0);
                hostLifetimeMockB.Verify(x => x.StopApplication(), Times.Never);
            }
            finally
            {
                await shutdownServiceA.StopAsync(CancellationToken.None);
                await shutdownServiceB.StopAsync(CancellationToken.None);
            }

            // Act 2 - Pre-existing override sentinel file at startup immediately triggers flush and shutdown
            await File.WriteAllTextAsync(preExistingSentinelPath, "pre-existing-sentinel", CancellationToken.None);

            var stopRequestedPreExisting = 0;
            var hostLifetimeMockPreExisting = new Mock<IHostApplicationLifetime>();
            hostLifetimeMockPreExisting
                .Setup(x => x.StopApplication())
                .Callback(() => Interlocked.Exchange(ref stopRequestedPreExisting, 1));

            await using var spPreExisting = BuildNode(
                opt =>
                {
                    opt.EnableGracefulShutdown = true;
                    opt.WatchAzureWebJobsShutdownFile = true;
                    opt.AzureWebJobsShutdownFilePathOverride = preExistingSentinelPath;
                    opt.FlushModeOnShutdown = CrdtShutdownFlushMode.JournalOnly;
                    opt.ShutdownPosixSignals = new List<string>();
                },
                services =>
                {
                    services.AddSingleton(hostLifetimeMockPreExisting.Object);
                });

            var shutdownServicePreExisting = spPreExisting.GetServices<IHostedService>().OfType<CrdtShutdownService>().Single();
            var coordinatorPreExisting = spPreExisting.GetRequiredService<ICrdtShutdownCoordinator>();

            try
            {
                await shutdownServicePreExisting.StartAsync(CancellationToken.None);

                await WaitUntilAsync(
                    () => Task.FromResult(coordinatorPreExisting.IsShuttingDown && Volatile.Read(ref stopRequestedPreExisting) == 1),
                    TimeSpan.FromSeconds(15));
            }
            finally
            {
                await shutdownServicePreExisting.StopAsync(CancellationToken.None);
            }

            // Assert process-wide environment variable was never touched
            Environment.GetEnvironmentVariable("WEBJOBS_SHUTDOWN_FILE").ShouldBe(originalWebJobsEnv);
        }
        finally
        {
            try
            {
                if (Directory.Exists(rootTempDir))
                {
                    Directory.Delete(rootTempDir, recursive: true);
                }
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }

    private static ServiceProvider BuildNode(
        Action<DistributedCrdtOptions>? configureOptions = null,
        Action<IServiceCollection>? configureExtra = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetrics();

        services.AddDistributedCrdtCore(opt =>
        {
            opt.ActiveSyncEnabled = false;
            opt.CommandStripeCount = 8;
            opt.ThrowOnCrossStripeSynchronousWait = true;
            opt.MaxCommandSpawnDepth = 8;
            opt.ThrowOnMaxCommandSpawnDepthExceeded = true;
            opt.EnableStripeWatchdog = false;
            opt.CheckpointIntervalSeconds = 3600;
            opt.MaintenanceIntervalSeconds = 3600;
            opt.AntiEntropyInitialDelaySeconds = 3600;
            opt.AntiEntropyIntervalSeconds = 3600;
            opt.AntiEntropyMaxAdaptiveIntervalSeconds = 3600;
            opt.CompactionIntervalSeconds = 3600;
            opt.EnableGracefulShutdown = false;
            opt.WatchAzureWebJobsShutdownFile = false;

            configureOptions?.Invoke(opt);
        });

        services.AddCrdt()
                .AddCrdtAotContext(new StripePipelineGuardrailsTestAotContext())
                .AddCrdtJsonTypeInfoResolver(StripePipelineGuardrailsTestJsonContext.Default);

        services.AddDistributedDocumentType<PipelineBarrierTestState>(DocTypeAlias);
        services.AddDistributedCrdtReplica(DefaultReplicaId, TestMeshId);

        services.AddSingleton(Mock.Of<IP2pAlgorithm>());
        services.AddSingleton(Mock.Of<IDirectMessageSender>());

        configureExtra?.Invoke(services);

        return services.BuildServiceProvider();
    }

    private static int ComputeExpectedStripeIndex(string? scopeReplicaId, string? shardId, int stripeCount)
    {
        const uint fnvOffsetBasis = 2166136261u;
        const uint fnvPrime = 16777619u;

        uint hash = fnvOffsetBasis;

        if (!string.IsNullOrEmpty(scopeReplicaId))
        {
            for (int i = 0; i < scopeReplicaId.Length; i++)
            {
                char c = scopeReplicaId[i];
                hash ^= (byte)c;
                hash *= fnvPrime;
                hash ^= (byte)(c >> 8);
                hash *= fnvPrime;
            }
        }

        hash ^= 0xFFu;
        hash *= fnvPrime;

        if (!string.IsNullOrEmpty(shardId))
        {
            for (int i = 0; i < shardId.Length; i++)
            {
                char c = shardId[i];
                hash ^= (byte)c;
                hash *= fnvPrime;
                hash ^= (byte)(c >> 8);
                hash *= fnvPrime;
            }
        }

        hash ^= hash >> 15;
        hash *= 0x85EBCA77u;
        hash ^= hash >> 13;
        hash *= 0xC2B2AE3Du;
        hash ^= hash >> 16;

        return (int)(hash % (uint)stripeCount);
    }

    private static ShardStripePairDto FindDistinctStripeShards(string scopeReplicaId, int stripeCount)
    {
        const string shardA = "guardrail-shard-a";
        var stripeA = ComputeExpectedStripeIndex(scopeReplicaId, shardA, stripeCount);

        for (int i = 0; i < 10_000; i++)
        {
            var candidateShard = $"guardrail-shard-b-{i}";
            var candidateStripe = ComputeExpectedStripeIndex(scopeReplicaId, candidateShard, stripeCount);
            if (candidateStripe != stripeA)
            {
                return new ShardStripePairDto(shardA, stripeA, candidateShard, candidateStripe);
            }
        }

        throw new InvalidOperationException("Failed to locate two shard IDs mapping to distinct worker stripes.");
    }

    private static ShardStripePairDto FindSameStripeDistinctShards(string scopeReplicaId, int stripeCount)
    {
        const string shardA = "same-stripe-shard-a";
        var stripeA = ComputeExpectedStripeIndex(scopeReplicaId, shardA, stripeCount);

        for (int i = 0; i < 10_000; i++)
        {
            var candidateShard = $"same-stripe-shard-b-{i}";
            var candidateStripe = ComputeExpectedStripeIndex(scopeReplicaId, candidateShard, stripeCount);
            if (candidateStripe == stripeA)
            {
                return new ShardStripePairDto(shardA, stripeA, candidateShard, candidateStripe);
            }
        }

        throw new InvalidOperationException("Failed to locate two distinct shard IDs colliding on the same worker stripe.");
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> conditionAsync, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(conditionAsync);

        using var cts = new CancellationTokenSource(timeout);
        while (!await conditionAsync().ConfigureAwait(false))
        {
            await Task.Delay(25, cts.Token).ConfigureAwait(false);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(condition);

        using var cts = new CancellationTokenSource(timeout);
        while (!condition())
        {
            await Task.Delay(25, cts.Token).ConfigureAwait(false);
        }
    }

    private sealed class ProbeCommandTarget : IDocumentCommandTarget
    {
        private readonly Func<PooledDocumentCommand, Task> handler;

        public ProbeCommandTarget(
            string scopeReplicaId,
            string documentId,
            string shardId,
            Func<PooledDocumentCommand, Task> handler)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(scopeReplicaId);
            ArgumentException.ThrowIfNullOrWhiteSpace(documentId);
            ArgumentException.ThrowIfNullOrWhiteSpace(shardId);
            ArgumentNullException.ThrowIfNull(handler);

            ScopeReplicaId = scopeReplicaId;
            DocumentId = documentId;
            ShardId = shardId;
            this.handler = handler;
        }

        public string ScopeReplicaId { get; }

        public string DocumentId { get; }

        public string ShardId { get; }

        public bool IsInitialized => true;

        public ValueTask WaitForInitializationGateAsync() => ValueTask.CompletedTask;

        public Task ExecuteCommandInternalAsync(PooledDocumentCommand command) => handler(command);
    }

    private sealed class ControllableInitCommandTarget : IDocumentCommandTarget
    {
        private readonly Func<PooledDocumentCommand, Task> handler;
        private readonly TaskCompletionSource initGateTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool isInitialized;
        private volatile bool isExternallyInitializing;

        public ControllableInitCommandTarget(
            string scopeReplicaId,
            string documentId,
            string shardId,
            bool isInitialized,
            bool isExternallyInitializing,
            Func<PooledDocumentCommand, Task> handler)
        {
            ScopeReplicaId = scopeReplicaId;
            DocumentId = documentId;
            ShardId = shardId;
            this.isInitialized = isInitialized;
            this.isExternallyInitializing = isExternallyInitializing;
            this.handler = handler;

            if (isInitialized)
            {
                initGateTcs.TrySetResult();
            }
        }

        public string ScopeReplicaId { get; }

        public string DocumentId { get; }

        public string ShardId { get; }

        public bool IsInitialized => isInitialized;

        public bool IsExternallyInitializing => isExternallyInitializing;

        public TaskCompletionSource WaitEnteredTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask WaitForInitializationGateAsync()
        {
            if (isInitialized)
            {
                return ValueTask.CompletedTask;
            }

            WaitEnteredTcs.TrySetResult();
            return new ValueTask(initGateTcs.Task);
        }

        public void CompleteInitialization()
        {
            isInitialized = true;
            isExternallyInitializing = false;
            initGateTcs.TrySetResult();
        }

        public Task ExecuteCommandInternalAsync(PooledDocumentCommand command) => handler(command);
    }

    private sealed class DocumentNamedShardIdProvider : IShardIdProvider
    {
        public string GetShardId<T>(CrdtDocument<T> document) where T : class
        {
            if (document.Data is CrdtRegistryState)
            {
                return Constants.SystemRegistryDocumentId;
            }

            if (document.Data is PipelineBarrierTestState state && !string.IsNullOrWhiteSpace(state.Id))
            {
                return $"shard-{state.Id}";
            }

            return "shard-default";
        }

        public string GetShardId<T>(IComparable documentId) where T : class
        {
            ArgumentNullException.ThrowIfNull(documentId);
            var id = documentId.ToString() ?? string.Empty;
            return string.Equals(id, Constants.SystemRegistryDocumentId, StringComparison.Ordinal)
                ? Constants.SystemRegistryDocumentId
                : $"shard-{id}";
        }

        public string GetShardId(IComparable documentId, Type documentType)
        {
            ArgumentNullException.ThrowIfNull(documentId);
            ArgumentNullException.ThrowIfNull(documentType);
            if (documentType == typeof(CrdtRegistryState) || documentType == typeof(CrdtRegistryEntry))
            {
                return Constants.SystemRegistryDocumentId;
            }

            var id = documentId.ToString() ?? string.Empty;
            return string.Equals(id, Constants.SystemRegistryDocumentId, StringComparison.Ordinal)
                ? Constants.SystemRegistryDocumentId
                : $"shard-{id}";
        }
    }

    private sealed class CrossShardReactionStateObserver : IDocumentStateObserver<PipelineBarrierTestState>
    {
        private ICrdtDocumentOrchestrator? orchestrator;
        private IDocumentCommandStripePool? stripePool;
        private string? sourceDocumentId;
        private string? targetDocumentId;

        public StripeExecutionFrame? ObservedSourceFrame { get; private set; }

        public StripeExecutionFrame? ObservedReactionTargetFrame { get; private set; }

        public InvalidOperationException? CapturedCrossStripeSyncException { get; private set; }

        public void Configure(
            ICrdtDocumentOrchestrator orchestrator,
            IDocumentCommandStripePool stripePool,
            string sourceDocumentId,
            string targetDocumentId)
        {
            this.orchestrator = orchestrator;
            this.stripePool = stripePool;
            this.sourceDocumentId = sourceDocumentId;
            this.targetDocumentId = targetDocumentId;
        }

        public async Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
        {
            if (orchestrator is null || stripePool is null)
            {
                return;
            }

            if (string.Equals(documentId, sourceDocumentId, StringComparison.Ordinal))
            {
                ObservedSourceFrame = stripePool.CurrentExecutionFrame;
                try
                {
                    await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                        targetDocumentId!,
                        new MapSetIntent("IllegalSyncKey", "ShouldFailFast"),
                        nameof(PipelineBarrierTestState.Entries),
                        IntentDeliveryMode.Acknowledged,
                        cancellationToken);
                }
                catch (InvalidOperationException ex)
                {
                    CapturedCrossStripeSyncException = ex;
                }

                await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                    targetDocumentId!,
                    new MapSetIntent("ReactionKey", "ConvergedViaFireAndForget"),
                    nameof(PipelineBarrierTestState.Entries),
                    IntentDeliveryMode.FireAndForget,
                    cancellationToken);
            }
            else if (string.Equals(documentId, targetDocumentId, StringComparison.Ordinal))
            {
                ObservedReactionTargetFrame = stripePool.CurrentExecutionFrame;
            }
        }
    }

    private sealed class DelegatingDocumentStateObserver(
        Func<string, ICrdtDocumentOrchestrator, IDocumentCommandStripePool, CancellationToken, Task> callback)
        : IDocumentStateObserver<PipelineBarrierTestState>
    {
        private ICrdtDocumentOrchestrator? orchestrator;
        private IDocumentCommandStripePool? stripePool;

        public void Bind(ICrdtDocumentOrchestrator orchestrator, IDocumentCommandStripePool stripePool)
        {
            this.orchestrator = orchestrator;
            this.stripePool = stripePool;
        }

        public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
        {
            if (orchestrator is null || stripePool is null)
            {
                return Task.CompletedTask;
            }

            return callback(documentId, orchestrator, stripePool, cancellationToken);
        }
    }

    private sealed class GuardrailProbingOrchestratorObserver : ICrdtOrchestratorObserver
    {
        private ICrdtDocumentOrchestrator? orchestrator;
        private IDocumentCommandStripePool? stripePool;
        private int triggered;

        public StripeExecutionFrame? CapturedFrame { get; private set; }

        public InvalidOperationException? CapturedAcknowledgedException { get; private set; }

        public void Bind(ICrdtDocumentOrchestrator orchestrator, IDocumentCommandStripePool stripePool)
        {
            this.orchestrator = orchestrator;
            this.stripePool = stripePool;
        }

        public async Task OnTopologyChangedAsync(CancellationToken cancellationToken = default)
        {
            if (orchestrator is null || stripePool is null || Interlocked.Exchange(ref triggered, 1) != 0)
            {
                return;
            }

            CapturedFrame = stripePool.CurrentExecutionFrame;

            try
            {
                await orchestrator.CreateDocumentAsync(
                    "orch-obs-illegal-ack-doc",
                    DocTypeAlias,
                    IntentDeliveryMode.Acknowledged,
                    cancellationToken);
            }
            catch (InvalidOperationException ex)
            {
                CapturedAcknowledgedException = ex;
            }

            await orchestrator.CreateDocumentAsync(
                "orch-obs-ff-created-doc",
                DocTypeAlias,
                IntentDeliveryMode.FireAndForget,
                cancellationToken);
        }
    }

    private sealed class GuardrailProbingClusterStateObserver : IClusterStateObserver
    {
        private ICrdtDocumentOrchestrator? orchestrator;
        private IDocumentCommandStripePool? stripePool;
        private int triggered;

        public StripeExecutionFrame? CapturedFrame { get; private set; }

        public InvalidOperationException? CapturedAcknowledgedException { get; private set; }

        public void Bind(ICrdtDocumentOrchestrator orchestrator, IDocumentCommandStripePool stripePool)
        {
            this.orchestrator = orchestrator;
            this.stripePool = stripePool;
        }

        public void OnClusterTopologyChanged()
        {
            if (orchestrator is null || stripePool is null || Interlocked.Exchange(ref triggered, 1) != 0)
            {
                return;
            }

            CapturedFrame = stripePool.CurrentExecutionFrame;

            try
            {
                orchestrator.ReevaluateTopologyAsync(IntentDeliveryMode.Acknowledged, CancellationToken.None)
                    .GetAwaiter()
                    .GetResult();
            }
            catch (InvalidOperationException ex)
            {
                CapturedAcknowledgedException = ex;
            }

            _ = orchestrator.CreateDocumentAsync(
                "cluster-obs-ff-created-doc",
                DocTypeAlias,
                IntentDeliveryMode.FireAndForget,
                CancellationToken.None);
        }
    }

    private sealed class DelegatingOrchestratorObserver(
        Func<ICrdtDocumentOrchestrator, IDocumentCommandStripePool, CancellationToken, Task> callback)
        : ICrdtOrchestratorObserver
    {
        private ICrdtDocumentOrchestrator? orchestrator;
        private IDocumentCommandStripePool? stripePool;

        public void Bind(ICrdtDocumentOrchestrator orchestrator, IDocumentCommandStripePool stripePool)
        {
            this.orchestrator = orchestrator;
            this.stripePool = stripePool;
        }

        public Task OnTopologyChangedAsync(CancellationToken cancellationToken = default)
        {
            if (orchestrator is null || stripePool is null)
            {
                return Task.CompletedTask;
            }

            return callback(orchestrator, stripePool, cancellationToken);
        }
    }

    private sealed class DelegatingRegistryStateObserver(
        Func<string, ICrdtDocumentOrchestrator, IDocumentCommandStripePool, CancellationToken, Task> callback)
        : IDocumentStateObserver<CrdtRegistryState>
    {
        private ICrdtDocumentOrchestrator? orchestrator;
        private IDocumentCommandStripePool? stripePool;

        public void Bind(ICrdtDocumentOrchestrator orchestrator, IDocumentCommandStripePool stripePool)
        {
            this.orchestrator = orchestrator;
            this.stripePool = stripePool;
        }

        public Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
        {
            if (orchestrator is null || stripePool is null)
            {
                return Task.CompletedTask;
            }

            return callback(documentId, orchestrator, stripePool, cancellationToken);
        }
    }

    private sealed class GuardrailProbingPatchObserver(
        string expectedSourceDocId,
        string reactionTargetDocId,
        TaskCompletionSource? completedSignal = null)
        : IDocumentPatchObserver
    {
        private ICrdtDocumentOrchestrator? orchestrator;
        private IDocumentCommandStripePool? stripePool;
        private int triggered;

        public StripeExecutionFrame? CapturedFrame { get; private set; }

        public InvalidOperationException? CapturedAcknowledgedException { get; private set; }

        public void Bind(ICrdtDocumentOrchestrator orchestrator, IDocumentCommandStripePool stripePool)
        {
            this.orchestrator = orchestrator;
            this.stripePool = stripePool;
        }

        public async Task OnPatchGeneratedAsync(
            string documentId,
            string? documentTypeAlias,
            CrdtPatch patch,
            CancellationToken cancellationToken = default)
        {
            if (orchestrator is null ||
                stripePool is null ||
                !string.Equals(documentId, expectedSourceDocId, StringComparison.Ordinal) ||
                Interlocked.Exchange(ref triggered, 1) != 0)
            {
                return;
            }

            CapturedFrame = stripePool.CurrentExecutionFrame;

            try
            {
                await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                    reactionTargetDocId,
                    new MapSetIntent("IllegalPatchObsAck", "ShouldFailFast"),
                    nameof(PipelineBarrierTestState.Entries),
                    IntentDeliveryMode.Acknowledged,
                    cancellationToken);
            }
            catch (InvalidOperationException ex)
            {
                CapturedAcknowledgedException = ex;
            }

            // Ensure target exists in registry/local cache via FireAndForget if not already created, then apply FireAndForget intent
            if (!await orchestrator.DocumentExistsAsync(reactionTargetDocId, DocTypeAlias, cancellationToken))
            {
                var regKey = CrdtRegistryEntry.GetRegistryKey(DocTypeAlias, reactionTargetDocId);
                await orchestrator.Registry.ApplyIntentAsync(
                    new MapSetIntent(regKey, new CrdtRegistryEntry(reactionTargetDocId, DocTypeAlias, false)),
                    nameof(CrdtRegistryState.Documents),
                    IntentDeliveryMode.FireAndForget,
                    cancellationToken);
            }

            await orchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                reactionTargetDocId,
                new MapSetIntent("FromPatchObserver", "ConvergedViaFireAndForget"),
                nameof(PipelineBarrierTestState.Entries),
                IntentDeliveryMode.FireAndForget,
                cancellationToken);

            completedSignal?.TrySetResult();
        }
    }

    private sealed class PassThroughBarrierMigrator
        : Ama.Enterprise.CRDT.Distributed.Services.Migrations.ICrdtDocumentMigrator<PipelineBarrierTestState, PipelineBarrierTestState>
    {
        public string MapDocumentId(string sourceDocumentId) => sourceDocumentId;

        public async Task MigrateDocumentAsync(
            string targetDocumentId,
            CrdtDocument<PipelineBarrierTestState> sourceDocument,
            CrdtDocument<PipelineBarrierTestState>? previousSourceDocument,
            CrdtDocument<PipelineBarrierTestState> currentTargetDocument,
            ICrdtDocumentOrchestrator targetOrchestrator,
            IntentDeliveryMode deliveryMode,
            CancellationToken cancellationToken = default)
        {
            if (sourceDocument.Data is null)
            {
                return;
            }

            foreach (var kvp in sourceDocument.Data.Entries)
            {
                await targetOrchestrator.ApplyIntentAsync<PipelineBarrierTestState>(
                    targetDocumentId,
                    new MapSetIntent(kvp.Key, kvp.Value),
                    nameof(PipelineBarrierTestState.Entries),
                    deliveryMode,
                    cancellationToken);
            }
        }
    }

    private sealed class InMemoryLogCollectorProvider : ILoggerProvider
    {
        public ConcurrentQueue<CapturedLogEntryDto> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new InMemoryLogger(categoryName, Entries);

        public void Dispose()
        {
        }

        private sealed class InMemoryLogger(string categoryName, ConcurrentQueue<CapturedLogEntryDto> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                entries.Enqueue(new CapturedLogEntryDto(logLevel, categoryName, formatter(state, exception), exception));
            }
        }
    }
}