namespace Ama.Enterprise.Project.Analyzers;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

/// <summary>
/// Roslyn diagnostic analyzer enforcing compile-time command stripe execution barriers, preventing cross-stripe
/// synchronous waits, blocking fire-and-forget queue writes on stripe threads, and acknowledged re-entry inside observers.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class StripeCommandBarrierAnalyzer : DiagnosticAnalyzer
{
    public const string DirectForbiddenCallDiagnosticId = "CRDTPROJ0010";
    public const string TransitiveForbiddenCallDiagnosticId = "CRDTPROJ0011";
    public const string BlockingFireAndForgetOnStripeDiagnosticId = "CRDTPROJ0012";
    public const string ObserverAcknowledgedOrchestratorCallDiagnosticId = "CRDTPROJ0013";

    private const string Category = "Concurrency";

    private const string StripeExecutionContextMetadataName = "Ama.Enterprise.CRDT.Distributed.Models.StripeExecutionContextAttribute";
    private const string ForbidFromStripeContextMetadataName = "Ama.Enterprise.CRDT.Distributed.Models.ForbidFromStripeContextAttribute";
    private const string AllowDetachedStripeDispatchMetadataName = "Ama.Enterprise.CRDT.Distributed.Models.AllowDetachedStripeDispatchAttribute";
    private const string DocumentStateObserverMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.Observers.IDocumentStateObserver`1";
    private const string OrchestratorObserverMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.Observers.ICrdtOrchestratorObserver";
    private const string OrchestratorInterfaceMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.ICrdtDocumentOrchestrator";
    private const string OrchestratorConcreteMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.CrdtDocumentOrchestrator";
    private const string StripePoolInterfaceMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.Commands.IDocumentCommandStripePool";
    private const string StripePoolConcreteMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.Commands.DocumentCommandStripePool";
    private const string PipelineInterfaceMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.Commands.IDocumentCommandPipeline";
    private const string PipelineConcreteMetadataName = "Ama.Enterprise.CRDT.Distributed.Services.Commands.DocumentCommandPipeline";
    private const string IntentDeliveryModeMetadataName = "Ama.Enterprise.CRDT.Distributed.Models.IntentDeliveryMode";
    private const string TaskMetadataName = "System.Threading.Tasks.Task";

    private static readonly DiagnosticDescriptor DirectForbiddenCallRule = new(
        DirectForbiddenCallDiagnosticId,
        "Forbidden cross-stripe blocking call from stripe execution context",
        "Stripe execution context method '{0}' must not invoke '[ForbidFromStripeContext]' method '{1}'",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Methods executing on a DocumentCommandStripePool worker stripe or synchronous observer callback must never invoke cross-stripe synchronous waits or flush barriers.");

    private static readonly DiagnosticDescriptor TransitiveForbiddenCallRule = new(
        TransitiveForbiddenCallDiagnosticId,
        "Unannotated helper called from stripe context transitively invokes forbidden wait",
        "Stripe execution context method '{0}' invokes unannotated helper '{1}' which transitively calls '[ForbidFromStripeContext]' method '{2}'",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Helper methods reachable from a [StripeExecutionContext] method must not transitively invoke [ForbidFromStripeContext] methods unless explicitly detached with [AllowDetachedStripeDispatch].");

    private static readonly DiagnosticDescriptor BlockingFireAndForgetRule = new(
        BlockingFireAndForgetOnStripeDiagnosticId,
        "Avoid awaiting EnqueueFireAndForgetAsync inside stripe execution context",
        "Stripe execution context method '{0}' must use non-blocking 'TryEnqueueFireAndForget' instead of awaiting '{1}'",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Stripe workers must schedule follow-up commands via non-blocking TryEnqueueFireAndForget rather than awaiting bounded channel capacity on EnqueueFireAndForgetAsync.");

    private static readonly DiagnosticDescriptor ObserverAcknowledgedCallRule = new(
        ObserverAcknowledgedOrchestratorCallDiagnosticId,
        "Observer callback invokes orchestrator mutation or topology method without IntentDeliveryMode.FireAndForget",
        "Observer callback '{0}' invokes '{1}' without 'IntentDeliveryMode.FireAndForget'",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "IDocumentStateObserver<T>.OnStateChangedAsync and ICrdtOrchestratorObserver.OnTopologyChangedAsync implementations must pass IntentDeliveryMode.FireAndForget or offload to detached background work.");

    private static readonly ImmutableHashSet<string> OrchestratorMutationAndTopologyMethodNames = ImmutableHashSet.Create(
        StringComparer.Ordinal,
        "ApplyIntentAsync",
        "ApplyPatchAsync",
        "CreateDocumentAsync",
        "DeleteDocumentAsync",
        "ReevaluateTopologyAsync",
        "EnsureRingEpochRebalancedAsync",
        "ResolveOrPromoteLocalDocumentAsync",
        "ReconcileRegistryDeltaAsync",
        "ReconcileRegistryCatalogAsync",
        "RebalanceShardRingAsync");

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(
            DirectForbiddenCallRule,
            TransitiveForbiddenCallRule,
            BlockingFireAndForgetRule,
            ObserverAcknowledgedCallRule);

    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
        {
            return;
        }

        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(OnCompilationStart);
    }

    private static void OnCompilationStart(CompilationStartAnalysisContext compilationContext)
    {
        var compilation = compilationContext.Compilation;
        var symbols = ResolvedBarrierSymbols.TryCreate(compilation);
        if (!symbols.IsRelevantCompilation)
        {
            return;
        }

        var analyzerState = new CompilationBarrierState(compilation, symbols);
        compilationContext.RegisterOperationBlockAction(analyzerState.AnalyzeOperationBlock);
    }

    private sealed class CompilationBarrierState
    {
        private readonly Compilation compilation;
        private readonly ResolvedBarrierSymbols symbols;
        private readonly ConcurrentDictionary<IMethodSymbol, string?> transitiveForbiddenCache = new(SymbolEqualityComparer.Default);

        public CompilationBarrierState(Compilation compilation, ResolvedBarrierSymbols symbols)
        {
            this.compilation = compilation;
            this.symbols = symbols;
        }

        public void AnalyzeOperationBlock(OperationBlockAnalysisContext context)
        {
            if (context.OwningSymbol is not IMethodSymbol owningMethod)
            {
                return;
            }

            if (owningMethod.MethodKind != MethodKind.Ordinary &&
                owningMethod.MethodKind != MethodKind.ExplicitInterfaceImplementation)
            {
                return;
            }

            if (HasDirectOrInheritedAttribute(owningMethod, symbols.AllowDetachedAttribute))
            {
                return;
            }

            var isStripeContext = HasDirectOrInheritedAttribute(owningMethod, symbols.StripeContextAttribute);
            var isAsyncObserverCallback = IsDocumentOrOrchestratorObserverCallback(owningMethod, symbols);

            if (!isStripeContext && !isAsyncObserverCallback)
            {
                return;
            }

            var operationStack = new Stack<IOperation>();
            foreach (var block in context.OperationBlocks)
            {
                if (block is null)
                {
                    continue;
                }

                operationStack.Push(block);
                while (operationStack.Count > 0)
                {
                    var current = operationStack.Pop();

                    if (current is ILocalFunctionOperation localFuncOp &&
                        HasDirectAttribute(localFuncOp.Symbol, symbols.AllowDetachedAttribute))
                    {
                        continue;
                    }

                    if (current is IAnonymousFunctionOperation anonFuncOp &&
                        HasDirectAttribute(anonFuncOp.Symbol, symbols.AllowDetachedAttribute))
                    {
                        continue;
                    }

                    if (current is IInvocationOperation invocation)
                    {
                        if (isStripeContext)
                        {
                            AnalyzeStripeInvocation(context, owningMethod, invocation);
                        }

                        if (isAsyncObserverCallback)
                        {
                            AnalyzeObserverInvocation(context, owningMethod, invocation);
                        }
                    }

                    foreach (var child in current.ChildOperations)
                    {
                        operationStack.Push(child);
                    }
                }
            }
        }

        private void AnalyzeStripeInvocation(
            OperationBlockAnalysisContext context,
            IMethodSymbol owningMethod,
            IInvocationOperation invocation)
        {
            var targetMethod = invocation.TargetMethod;
            if (HasDirectOrInheritedAttribute(targetMethod, symbols.AllowDetachedAttribute))
            {
                return;
            }

            if (IsEnqueueFireAndForgetAsyncOnPipelineOrPool(targetMethod, symbols) &&
                IsAwaitedOrReturnedTask(invocation))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    BlockingFireAndForgetRule,
                    invocation.Syntax.GetLocation(),
                    FormatMethodName(owningMethod),
                    FormatMethodName(targetMethod)));
            }

            if (HasDirectOrInheritedAttribute(targetMethod, symbols.ForbidFromStripeAttribute))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    DirectForbiddenCallRule,
                    invocation.Syntax.GetLocation(),
                    FormatMethodName(owningMethod),
                    FormatMethodName(targetMethod)));
                return;
            }

            if (targetMethod.MethodKind == MethodKind.LocalFunction ||
                targetMethod.MethodKind == MethodKind.LambdaMethod ||
                targetMethod.MethodKind == MethodKind.AnonymousFunction ||
                targetMethod.MethodKind == MethodKind.DelegateInvoke)
            {
                return;
            }

            if (HasDirectOrInheritedAttribute(targetMethod, symbols.StripeContextAttribute))
            {
                return;
            }

            var originalTarget = targetMethod.OriginalDefinition;
            if (!SymbolEqualityComparer.Default.Equals(originalTarget.ContainingAssembly, compilation.Assembly) ||
                originalTarget.DeclaringSyntaxReferences.Length == 0)
            {
                return;
            }

            var forbiddenLeafName = GetOrComputeTransitiveForbiddenTarget(originalTarget);
            if (!string.IsNullOrEmpty(forbiddenLeafName))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    TransitiveForbiddenCallRule,
                    invocation.Syntax.GetLocation(),
                    FormatMethodName(owningMethod),
                    FormatMethodName(targetMethod),
                    forbiddenLeafName!));
            }
        }

        private void AnalyzeObserverInvocation(
            OperationBlockAnalysisContext context,
            IMethodSymbol owningMethod,
            IInvocationOperation invocation)
        {
            if (IsInsideDetachedTaskRunLambda(invocation, symbols.TaskType))
            {
                return;
            }

            var targetMethod = invocation.TargetMethod;
            if (HasDirectOrInheritedAttribute(targetMethod, symbols.AllowDetachedAttribute))
            {
                return;
            }

            if (!IsOrchestratorMutationOrTopologyMethod(targetMethod, symbols))
            {
                return;
            }

            if (HasExplicitFireAndForgetArgument(invocation, symbols))
            {
                return;
            }

            context.ReportDiagnostic(Diagnostic.Create(
                ObserverAcknowledgedCallRule,
                invocation.Syntax.GetLocation(),
                FormatMethodName(owningMethod),
                FormatMethodName(targetMethod)));
        }

        private string? GetOrComputeTransitiveForbiddenTarget(IMethodSymbol rootHelper)
        {
            if (transitiveForbiddenCache.TryGetValue(rootHelper, out var cached))
            {
                return cached;
            }

            var visited = new HashSet<IMethodSymbol>(SymbolEqualityComparer.Default);
            var computed = FindTransitiveForbiddenTargetDfs(rootHelper, visited);
            transitiveForbiddenCache.TryAdd(rootHelper, computed);
            return computed;
        }

        private string? FindTransitiveForbiddenTargetDfs(
            IMethodSymbol method,
            HashSet<IMethodSymbol> visited)
        {
            if (!visited.Add(method))
            {
                return null;
            }

            var opStack = new Stack<IOperation>();
            foreach (var syntaxRef in method.DeclaringSyntaxReferences)
            {
                var syntax = syntaxRef.GetSyntax();
                var semanticModel = compilation.GetSemanticModel(syntax.SyntaxTree);

                foreach (var childNode in syntax.ChildNodes())
                {
                    var rootOp = semanticModel.GetOperation(childNode);
                    if (rootOp is null)
                    {
                        continue;
                    }

                    opStack.Push(rootOp);
                    while (opStack.Count > 0)
                    {
                        var currentOp = opStack.Pop();

                        if (currentOp is ILocalFunctionOperation localFuncOp &&
                            HasDirectAttribute(localFuncOp.Symbol, symbols.AllowDetachedAttribute))
                        {
                            continue;
                        }

                        if (currentOp is IAnonymousFunctionOperation anonFuncOp &&
                            HasDirectAttribute(anonFuncOp.Symbol, symbols.AllowDetachedAttribute))
                        {
                            continue;
                        }

                        if (currentOp is IInvocationOperation inv)
                        {
                            var callee = inv.TargetMethod.OriginalDefinition;
                            if (!HasDirectOrInheritedAttribute(callee, symbols.AllowDetachedAttribute))
                            {
                                if (HasDirectOrInheritedAttribute(callee, symbols.ForbidFromStripeAttribute))
                                {
                                    return FormatMethodName(callee);
                                }

                                if (SymbolEqualityComparer.Default.Equals(callee.ContainingAssembly, compilation.Assembly) &&
                                    callee.DeclaringSyntaxReferences.Length > 0)
                                {
                                    var nested = transitiveForbiddenCache.TryGetValue(callee, out var cachedNested)
                                        ? cachedNested
                                        : FindTransitiveForbiddenTargetDfs(callee, visited);

                                    if (!string.IsNullOrEmpty(nested))
                                    {
                                        return nested;
                                    }
                                }
                            }
                        }

                        foreach (var childOp in currentOp.ChildOperations)
                        {
                            opStack.Push(childOp);
                        }
                    }
                }
            }

            return null;
        }
    }

    private static bool IsAwaitedOrReturnedTask(IInvocationOperation invocation)
    {
        var current = invocation.Parent;
        while (current is IConversionOperation or IParenthesizedOperation)
        {
            current = current.Parent;
        }

        if (current is IAwaitOperation or IReturnOperation)
        {
            return true;
        }

        if (current is IInvocationOperation parentInvocation &&
            (string.Equals(parentInvocation.TargetMethod.Name, "ConfigureAwait", StringComparison.Ordinal) ||
             string.Equals(parentInvocation.TargetMethod.Name, "AsTask", StringComparison.Ordinal) ||
             string.Equals(parentInvocation.TargetMethod.Name, "GetAwaiter", StringComparison.Ordinal)))
        {
            return true;
        }

        return false;
    }

    private static bool IsEnqueueFireAndForgetAsyncOnPipelineOrPool(
        IMethodSymbol method,
        in ResolvedBarrierSymbols symbols)
    {
        if (!string.Equals(method.Name, "EnqueueFireAndForgetAsync", StringComparison.Ordinal))
        {
            return false;
        }

        var containingType = method.ContainingType;
        if (containingType is null)
        {
            return false;
        }

        return MatchesOrImplementsType(containingType, symbols.StripePoolInterface) ||
               MatchesOrImplementsType(containingType, symbols.StripePoolConcrete) ||
               MatchesOrImplementsType(containingType, symbols.PipelineInterface) ||
               MatchesOrImplementsType(containingType, symbols.PipelineConcrete);
    }

    private static bool IsOrchestratorMutationOrTopologyMethod(
        IMethodSymbol method,
        in ResolvedBarrierSymbols symbols)
    {
        var rawName = method.Name;
        var lastDot = rawName.LastIndexOf('.');
        var simpleName = lastDot >= 0 ? rawName.Substring(lastDot + 1) : rawName;

        if (!OrchestratorMutationAndTopologyMethodNames.Contains(simpleName))
        {
            return false;
        }

        var containingType = method.ContainingType;
        if (containingType is null)
        {
            return false;
        }

        return MatchesOrImplementsType(containingType, symbols.OrchestratorInterface) ||
               MatchesOrImplementsType(containingType, symbols.OrchestratorConcrete);
    }

    private static bool HasExplicitFireAndForgetArgument(
        IInvocationOperation invocation,
        in ResolvedBarrierSymbols symbols)
    {
        if (symbols.IntentDeliveryModeType is null || symbols.FireAndForgetConstantValue is null)
        {
            return false;
        }

        foreach (var arg in invocation.Arguments)
        {
            if (arg.Parameter is null)
            {
                continue;
            }

            if (SymbolEqualityComparer.Default.Equals(arg.Parameter.Type, symbols.IntentDeliveryModeType))
            {
                return arg.Value.ConstantValue.HasValue &&
                       Equals(arg.Value.ConstantValue.Value, symbols.FireAndForgetConstantValue);
            }
        }

        return false;
    }

    private static bool IsInsideDetachedTaskRunLambda(IInvocationOperation invocation, INamedTypeSymbol? taskType)
    {
        if (taskType is null)
        {
            return false;
        }

        var current = invocation.Parent;
        while (current is not null)
        {
            if (current is IAnonymousFunctionOperation)
            {
                var anonParent = current.Parent;
                while (anonParent is IDelegateCreationOperation or IConversionOperation or IArgumentOperation)
                {
                    anonParent = anonParent.Parent;
                }

                if (anonParent is IInvocationOperation outerInvocation &&
                    string.Equals(outerInvocation.TargetMethod.Name, "Run", StringComparison.Ordinal) &&
                    SymbolEqualityComparer.Default.Equals(outerInvocation.TargetMethod.ContainingType, taskType))
                {
                    return true;
                }
            }

            current = current.Parent;
        }

        return false;
    }

    private static bool IsDocumentOrOrchestratorObserverCallback(
        IMethodSymbol method,
        in ResolvedBarrierSymbols symbols)
    {
        var containingType = method.ContainingType;
        if (containingType is null)
        {
            return false;
        }

        var methodDef = method.OriginalDefinition;
        foreach (var iface in containingType.AllInterfaces)
        {
            var isDocObserver = symbols.DocumentStateObserverInterface is not null &&
                                SymbolEqualityComparer.Default.Equals(iface.OriginalDefinition, symbols.DocumentStateObserverInterface);
            var isOrchObserver = symbols.OrchestratorObserverInterface is not null &&
                                 SymbolEqualityComparer.Default.Equals(iface, symbols.OrchestratorObserverInterface);

            if (!isDocObserver && !isOrchObserver)
            {
                continue;
            }

            var targetMemberName = isDocObserver ? "OnStateChangedAsync" : "OnTopologyChangedAsync";
            foreach (var member in iface.GetMembers(targetMemberName))
            {
                if (member is IMethodSymbol ifaceMethod)
                {
                    var impl = containingType.FindImplementationForInterfaceMember(ifaceMethod);
                    if (impl is not null && SymbolEqualityComparer.Default.Equals(impl.OriginalDefinition, methodDef))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static bool MatchesOrImplementsType(ITypeSymbol candidate, INamedTypeSymbol? target)
    {
        if (target is null)
        {
            return false;
        }

        if (SymbolEqualityComparer.Default.Equals(candidate, target) ||
            SymbolEqualityComparer.Default.Equals(candidate.OriginalDefinition, target))
        {
            return true;
        }

        foreach (var iface in candidate.AllInterfaces)
        {
            if (SymbolEqualityComparer.Default.Equals(iface, target) ||
                SymbolEqualityComparer.Default.Equals(iface.OriginalDefinition, target))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasDirectAttribute(ISymbol? symbol, INamedTypeSymbol? attributeType)
    {
        if (symbol is null || attributeType is null)
        {
            return false;
        }

        foreach (var attr in symbol.GetAttributes())
        {
            if (SymbolEqualityComparer.Default.Equals(attr.AttributeClass, attributeType))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasDirectOrInheritedAttribute(IMethodSymbol? method, INamedTypeSymbol? attributeType)
    {
        if (method is null || attributeType is null)
        {
            return false;
        }

        var candidate = method.ReducedFrom ?? method;
        var current = candidate;
        while (current is not null)
        {
            if (HasDirectAttribute(current, attributeType) ||
                HasDirectAttribute(current.OriginalDefinition, attributeType))
            {
                return true;
            }

            foreach (var explicitIfaceMethod in current.ExplicitInterfaceImplementations)
            {
                if (HasDirectAttribute(explicitIfaceMethod, attributeType) ||
                    HasDirectAttribute(explicitIfaceMethod.OriginalDefinition, attributeType))
                {
                    return true;
                }
            }

            current = current.OverriddenMethod;
        }

        var containingType = candidate.ContainingType;
        if (containingType is null)
        {
            return false;
        }

        var candidateDef = candidate.OriginalDefinition;
        foreach (var iface in containingType.AllInterfaces)
        {
            foreach (var member in iface.GetMembers(candidateDef.Name))
            {
                if (member is IMethodSymbol ifaceMethod &&
                    (HasDirectAttribute(ifaceMethod, attributeType) ||
                     HasDirectAttribute(ifaceMethod.OriginalDefinition, attributeType)))
                {
                    var impl = containingType.FindImplementationForInterfaceMember(ifaceMethod);
                    if (impl is not null && SymbolEqualityComparer.Default.Equals(impl.OriginalDefinition, candidateDef))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static string FormatMethodName(IMethodSymbol method)
    {
        var rawName = method.Name;
        var lastDot = rawName.LastIndexOf('.');
        var simpleName = lastDot >= 0 ? rawName.Substring(lastDot + 1) : rawName;

        return method.ContainingType is not null
            ? $"{method.ContainingType.Name}.{simpleName}"
            : simpleName;
    }

    private readonly struct ResolvedBarrierSymbols
    {
        public INamedTypeSymbol? StripeContextAttribute { get; }
        public INamedTypeSymbol? ForbidFromStripeAttribute { get; }
        public INamedTypeSymbol? AllowDetachedAttribute { get; }
        public INamedTypeSymbol? DocumentStateObserverInterface { get; }
        public INamedTypeSymbol? OrchestratorObserverInterface { get; }
        public INamedTypeSymbol? OrchestratorInterface { get; }
        public INamedTypeSymbol? OrchestratorConcrete { get; }
        public INamedTypeSymbol? StripePoolInterface { get; }
        public INamedTypeSymbol? StripePoolConcrete { get; }
        public INamedTypeSymbol? PipelineInterface { get; }
        public INamedTypeSymbol? PipelineConcrete { get; }
        public INamedTypeSymbol? IntentDeliveryModeType { get; }
        public object? FireAndForgetConstantValue { get; }
        public INamedTypeSymbol? TaskType { get; }

        public bool IsRelevantCompilation =>
            StripeContextAttribute is not null ||
            DocumentStateObserverInterface is not null ||
            OrchestratorObserverInterface is not null;

        private ResolvedBarrierSymbols(
            INamedTypeSymbol? stripeContextAttribute,
            INamedTypeSymbol? forbidFromStripeAttribute,
            INamedTypeSymbol? allowDetachedAttribute,
            INamedTypeSymbol? documentStateObserverInterface,
            INamedTypeSymbol? orchestratorObserverInterface,
            INamedTypeSymbol? orchestratorInterface,
            INamedTypeSymbol? orchestratorConcrete,
            INamedTypeSymbol? stripePoolInterface,
            INamedTypeSymbol? stripePoolConcrete,
            INamedTypeSymbol? pipelineInterface,
            INamedTypeSymbol? pipelineConcrete,
            INamedTypeSymbol? intentDeliveryModeType,
            object? fireAndForgetConstantValue,
            INamedTypeSymbol? taskType)
        {
            StripeContextAttribute = stripeContextAttribute;
            ForbidFromStripeAttribute = forbidFromStripeAttribute;
            AllowDetachedAttribute = allowDetachedAttribute;
            DocumentStateObserverInterface = documentStateObserverInterface;
            OrchestratorObserverInterface = orchestratorObserverInterface;
            OrchestratorInterface = orchestratorInterface;
            OrchestratorConcrete = orchestratorConcrete;
            StripePoolInterface = stripePoolInterface;
            StripePoolConcrete = stripePoolConcrete;
            PipelineInterface = pipelineInterface;
            PipelineConcrete = pipelineConcrete;
            IntentDeliveryModeType = intentDeliveryModeType;
            FireAndForgetConstantValue = fireAndForgetConstantValue;
            TaskType = taskType;
        }

        public static ResolvedBarrierSymbols TryCreate(Compilation compilation)
        {
            var deliveryModeType = compilation.GetTypeByMetadataName(IntentDeliveryModeMetadataName);
            object? fireAndForgetVal = null;
            if (deliveryModeType is not null)
            {
                foreach (var member in deliveryModeType.GetMembers("FireAndForget"))
                {
                    if (member is IFieldSymbol { HasConstantValue: true } field)
                    {
                        fireAndForgetVal = field.ConstantValue;
                        break;
                    }
                }
            }

            return new ResolvedBarrierSymbols(
                compilation.GetTypeByMetadataName(StripeExecutionContextMetadataName),
                compilation.GetTypeByMetadataName(ForbidFromStripeContextMetadataName),
                compilation.GetTypeByMetadataName(AllowDetachedStripeDispatchMetadataName),
                compilation.GetTypeByMetadataName(DocumentStateObserverMetadataName),
                compilation.GetTypeByMetadataName(OrchestratorObserverMetadataName),
                compilation.GetTypeByMetadataName(OrchestratorInterfaceMetadataName),
                compilation.GetTypeByMetadataName(OrchestratorConcreteMetadataName),
                compilation.GetTypeByMetadataName(StripePoolInterfaceMetadataName),
                compilation.GetTypeByMetadataName(StripePoolConcreteMetadataName),
                compilation.GetTypeByMetadataName(PipelineInterfaceMetadataName),
                compilation.GetTypeByMetadataName(PipelineConcreteMetadataName),
                deliveryModeType,
                fireAndForgetVal,
                compilation.GetTypeByMetadataName(TaskMetadataName));
        }
    }
}