namespace Ama.Enterprise.Project.Analyzers.UnitTests;

using System.Threading.Tasks;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Testing;
using Microsoft.CodeAnalysis.Testing;
using Xunit;

public sealed class StripeCommandBarrierAnalyzerTests
{
    private const string CommonContractsPreamble = @"
using System;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;

namespace Ama.Enterprise.CRDT.Distributed.Models
{
    [AttributeUsage(AttributeTargets.Method, Inherited = true, AllowMultiple = false)]
    public sealed class StripeExecutionContextAttribute : Attribute { }

    [AttributeUsage(AttributeTargets.Method, Inherited = true, AllowMultiple = false)]
    public sealed class ForbidFromStripeContextAttribute : Attribute { }

    [AttributeUsage(AttributeTargets.Method, Inherited = true, AllowMultiple = false)]
    public sealed class AllowDetachedStripeDispatchAttribute : Attribute { }

    public enum IntentDeliveryMode
    {
        Acknowledged = 0,
        FireAndForget = 1
    }

    public sealed class PooledDocumentCommand { }
}

namespace Ama.Enterprise.CRDT.Distributed.Services.Commands
{
    using Ama.Enterprise.CRDT.Distributed.Models;

    public interface IDocumentCommandTarget
    {
        [StripeExecutionContext]
        Task ExecuteCommandInternalAsync(PooledDocumentCommand command);
    }

    public interface IDocumentCommandStripePool
    {
        [ForbidFromStripeContext]
        ValueTask EnqueueAndWaitAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default);

        bool TryEnqueueFireAndForget(PooledDocumentCommand command);

        ValueTask EnqueueFireAndForgetAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default);

        [ForbidFromStripeContext]
        Task FlushScopeAsync(string scopeReplicaId, CancellationToken cancellationToken = default);
    }

    public interface IDocumentCommandPipeline
    {
        [ForbidFromStripeContext]
        ValueTask EnqueueAndWaitAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default);

        bool TryEnqueueFireAndForget(PooledDocumentCommand command);

        ValueTask EnqueueFireAndForgetAsync(PooledDocumentCommand command, CancellationToken cancellationToken = default);

        [ForbidFromStripeContext]
        Task FlushAsync(CancellationToken cancellationToken = default);
    }
}

namespace Ama.Enterprise.CRDT.Distributed.Services.Observers
{
    public interface IDocumentStateObserver<TState> where TState : class, new()
    {
        Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default);
    }

    public interface ICrdtOrchestratorObserver
    {
        Task OnTopologyChangedAsync(CancellationToken cancellationToken = default);
    }
}

namespace Ama.Enterprise.CRDT.Distributed.Services
{
    using Ama.Enterprise.CRDT.Distributed.Models;

    public interface ICrdtDocumentOrchestrator
    {
        [ForbidFromStripeContext]
        Task CreateDocumentAsync(string documentId, string typeAlias, CancellationToken cancellationToken = default);

        Task CreateDocumentAsync(string documentId, string typeAlias, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

        [ForbidFromStripeContext]
        Task ReevaluateTopologyAsync(CancellationToken cancellationToken = default);

        Task ReevaluateTopologyAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

        [ForbidFromStripeContext]
        Task EnsureRingEpochRebalancedAsync(CancellationToken cancellationToken = default);

        Task EnsureRingEpochRebalancedAsync(IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default);

        [ForbidFromStripeContext]
        Task<bool> ApplyIntentAsync<TState>(string documentId, object intent, string targetProperty, CancellationToken cancellationToken = default) where TState : class, new();

        Task<bool> ApplyIntentAsync<TState>(string documentId, object intent, string targetProperty, IntentDeliveryMode deliveryMode, CancellationToken cancellationToken = default) where TState : class, new();

        [ForbidFromStripeContext]
        Task FlushAsync(CancellationToken cancellationToken = default);
    }
}
";

    [Fact]
    public async Task WhenStripeMethodDirectlyInvokesForbidFromStripeMethod_ShouldReportCRDTPROJ0010()
    {
        var source = CommonContractsPreamble + @"
public sealed class BadStripeWorker
{
    private readonly IDocumentCommandStripePool stripePool;
    private readonly IDocumentCommandPipeline pipeline;

    public BadStripeWorker(IDocumentCommandStripePool stripePool, IDocumentCommandPipeline pipeline)
    {
        this.stripePool = stripePool;
        this.pipeline = pipeline;
    }

    [StripeExecutionContext]
    public async Task ProcessInternalAsync(PooledDocumentCommand cmd, CancellationToken ct)
    {
        await {|#0:stripePool.EnqueueAndWaitAsync(cmd, ct)|};
        await {|#1:pipeline.FlushAsync(ct)|};
    }
}
";

        var test = CreateTest();
        test.TestCode = source;
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.DirectForbiddenCallDiagnosticId, DiagnosticSeverity.Error)
                .WithLocation(0)
                .WithArguments("BadStripeWorker.ProcessInternalAsync", "IDocumentCommandStripePool.EnqueueAndWaitAsync"));
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.DirectForbiddenCallDiagnosticId, DiagnosticSeverity.Error)
                .WithLocation(1)
                .WithArguments("BadStripeWorker.ProcessInternalAsync", "IDocumentCommandPipeline.FlushAsync"));

        await test.RunAsync();
    }

    [Fact]
    public async Task WhenInterfaceInheritedStripeTargetCallsForbiddenMethod_ShouldReportCRDTPROJ0010()
    {
        var source = CommonContractsPreamble + @"
public sealed class CustomCommandTarget : IDocumentCommandTarget
{
    private readonly ICrdtDocumentOrchestrator orchestrator;

    public CustomCommandTarget(ICrdtDocumentOrchestrator orchestrator)
    {
        this.orchestrator = orchestrator;
    }

    public async Task ExecuteCommandInternalAsync(PooledDocumentCommand command)
    {
        await {|#0:orchestrator.FlushAsync()|};
    }
}
";

        var test = CreateTest();
        test.TestCode = source;
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.DirectForbiddenCallDiagnosticId, DiagnosticSeverity.Error)
                .WithLocation(0)
                .WithArguments("CustomCommandTarget.ExecuteCommandInternalAsync", "ICrdtDocumentOrchestrator.FlushAsync"));

        await test.RunAsync();
    }

    [Fact]
    public async Task WhenStripeMethodCallsUnannotatedHelperTransitivelyCallingForbiddenWait_ShouldReportCRDTPROJ0011()
    {
        var source = CommonContractsPreamble + @"
public sealed class TransitiveStripeViolation
{
    private readonly IDocumentCommandStripePool stripePool;

    public TransitiveStripeViolation(IDocumentCommandStripePool stripePool)
    {
        this.stripePool = stripePool;
    }

    [StripeExecutionContext]
    public async Task ExecuteOnStripeAsync(PooledDocumentCommand cmd)
    {
        await {|#0:IntermediateHelperAAsync(cmd)|};
    }

    private Task IntermediateHelperAAsync(PooledDocumentCommand cmd)
    {
        if (cmd == null)
        {
            return IntermediateHelperAAsync(cmd!);
        }

        return IntermediateHelperBAsync(cmd);
    }

    private async Task IntermediateHelperBAsync(PooledDocumentCommand cmd)
    {
        await stripePool.FlushScopeAsync(""replica-1"");
    }
}
";

        var test = CreateTest();
        test.TestCode = source;
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.TransitiveForbiddenCallDiagnosticId, DiagnosticSeverity.Error)
                .WithLocation(0)
                .WithArguments(
                    "TransitiveStripeViolation.ExecuteOnStripeAsync",
                    "TransitiveStripeViolation.IntermediateHelperAAsync",
                    "IDocumentCommandStripePool.FlushScopeAsync"));

        await test.RunAsync();
    }

    [Fact]
    public async Task WhenStripeMethodAwaitsEnqueueFireAndForgetAsync_ShouldReportCRDTPROJ0012()
    {
        var source = CommonContractsPreamble + @"
public sealed class BlockingFireAndForgetWorker
{
    private readonly IDocumentCommandStripePool stripePool;

    public BlockingFireAndForgetWorker(IDocumentCommandStripePool stripePool)
    {
        this.stripePool = stripePool;
    }

    [StripeExecutionContext]
    public async Task ProcessInternalAsync(PooledDocumentCommand followUpCmd, CancellationToken ct)
    {
        await {|#0:stripePool.EnqueueFireAndForgetAsync(followUpCmd, ct)|}.ConfigureAwait(false);
    }
}
";

        var test = CreateTest();
        test.TestCode = source;
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.BlockingFireAndForgetOnStripeDiagnosticId, DiagnosticSeverity.Warning)
                .WithLocation(0)
                .WithArguments("BlockingFireAndForgetWorker.ProcessInternalAsync", "IDocumentCommandStripePool.EnqueueFireAndForgetAsync"));

        await test.RunAsync();
    }

    [Fact]
    public async Task WhenStripeMethodUsesTryEnqueueFireAndForgetOrAllowDetachedEscapeHatch_ShouldNotReportDiagnostic()
    {
        var source = CommonContractsPreamble + @"
public sealed class ValidStripeWorker
{
    private readonly IDocumentCommandStripePool stripePool;

    public ValidStripeWorker(IDocumentCommandStripePool stripePool)
    {
        this.stripePool = stripePool;
    }

    [StripeExecutionContext]
    public Task ProcessInternalAsync(PooledDocumentCommand followUpCmd)
    {
        stripePool.TryEnqueueFireAndForget(followUpCmd);
        ScheduleDetachedWork(followUpCmd);
        return Task.CompletedTask;
    }

    [AllowDetachedStripeDispatch]
    private void ScheduleDetachedWork(PooledDocumentCommand cmd)
    {
        _ = Task.Run(async () => await stripePool.EnqueueAndWaitAsync(cmd));
    }
}
";

        var test = CreateTest();
        test.TestCode = source;
        await test.RunAsync();
    }

    [Fact]
    public async Task WhenObserversCallOrchestratorWithoutFireAndForget_ShouldReportCRDTPROJ0013()
    {
        var source = CommonContractsPreamble + @"
public sealed class SampleDocState { }

public sealed class BadObservers : IDocumentStateObserver<SampleDocState>, ICrdtOrchestratorObserver
{
    private readonly ICrdtDocumentOrchestrator orchestrator;

    public BadObservers(ICrdtDocumentOrchestrator orchestrator)
    {
        this.orchestrator = orchestrator;
    }

    public async Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
    {
        await {|#0:orchestrator.CreateDocumentAsync(""doc-2"", ""sample"", cancellationToken)|};
        await {|#1:orchestrator.ApplyIntentAsync<SampleDocState>(""doc-2"", new object(), ""Prop"", IntentDeliveryMode.Acknowledged, cancellationToken)|};
    }

    public async Task OnTopologyChangedAsync(CancellationToken cancellationToken = default)
    {
        await {|#2:orchestrator.ReevaluateTopologyAsync(cancellationToken)|};
        await {|#3:orchestrator.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.Acknowledged, cancellationToken)|};
    }
}
";

        var test = CreateTest();
        test.TestCode = source;
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.ObserverAcknowledgedOrchestratorCallDiagnosticId, DiagnosticSeverity.Warning)
                .WithLocation(0)
                .WithArguments("BadObservers.OnStateChangedAsync", "ICrdtDocumentOrchestrator.CreateDocumentAsync"));
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.ObserverAcknowledgedOrchestratorCallDiagnosticId, DiagnosticSeverity.Warning)
                .WithLocation(1)
                .WithArguments("BadObservers.OnStateChangedAsync", "ICrdtDocumentOrchestrator.ApplyIntentAsync"));
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.ObserverAcknowledgedOrchestratorCallDiagnosticId, DiagnosticSeverity.Warning)
                .WithLocation(2)
                .WithArguments("BadObservers.OnTopologyChangedAsync", "ICrdtDocumentOrchestrator.ReevaluateTopologyAsync"));
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(StripeCommandBarrierAnalyzer.ObserverAcknowledgedOrchestratorCallDiagnosticId, DiagnosticSeverity.Warning)
                .WithLocation(3)
                .WithArguments("BadObservers.OnTopologyChangedAsync", "ICrdtDocumentOrchestrator.EnsureRingEpochRebalancedAsync"));

        await test.RunAsync();
    }

    [Fact]
    public async Task WhenObserversUseFireAndForgetOrDetachedTaskRun_ShouldNotReportCRDTPROJ0013()
    {
        var source = CommonContractsPreamble + @"
public sealed class SampleDocState { }

public sealed class ValidObservers : IDocumentStateObserver<SampleDocState>, ICrdtOrchestratorObserver
{
    private readonly ICrdtDocumentOrchestrator orchestrator;

    public ValidObservers(ICrdtDocumentOrchestrator orchestrator)
    {
        this.orchestrator = orchestrator;
    }

    public async Task OnStateChangedAsync(string documentId, CancellationToken cancellationToken = default)
    {
        await orchestrator.CreateDocumentAsync(""doc-2"", ""sample"", IntentDeliveryMode.FireAndForget, cancellationToken);
        await orchestrator.ApplyIntentAsync<SampleDocState>(""doc-2"", new object(), ""Prop"", IntentDeliveryMode.FireAndForget, cancellationToken);

        _ = Task.Run(async () =>
        {
            await orchestrator.CreateDocumentAsync(""detached-doc"", ""sample"", IntentDeliveryMode.Acknowledged, CancellationToken.None);
        });
    }

    public Task OnTopologyChangedAsync(CancellationToken cancellationToken = default)
    {
        return orchestrator.EnsureRingEpochRebalancedAsync(IntentDeliveryMode.FireAndForget, cancellationToken);
    }
}
";

        var test = CreateTest();
        test.TestCode = source;
        await test.RunAsync();
    }

    private static CSharpAnalyzerTest<StripeCommandBarrierAnalyzer, DefaultVerifier> CreateTest()
    {
        return new CSharpAnalyzerTest<StripeCommandBarrierAnalyzer, DefaultVerifier>();
    }
}