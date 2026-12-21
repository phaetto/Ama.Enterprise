namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests.Architecture;

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services;
using Ama.Enterprise.CRDT.Distributed.Services.Commands;
using Ama.Enterprise.CRDT.Distributed.Services.Documents;
using Ama.Enterprise.CRDT.Distributed.Services.Observers;
using Ama.Enterprise.CRDT.Distributed.Services.Orchestration;
using Shouldly;
using Xunit;

/// <summary>
/// Architectural DAG and attribute enforcement tests ensuring lower-level storage and buffer layers
/// never perform synchronous waits onto the command stripe pool or document orchestrator, and that all
/// command handlers and cross-stripe entry points carry their compile-time barrier attributes.
/// </summary>
public sealed class StripePipelineDagArchitectureTests
{
    private const string StorageNamespace = "Ama.Enterprise.CRDT.Distributed.Services.Storage";
    private const string BuffersNamespace = "Ama.Enterprise.CRDT.Distributed.Services.Documents.Buffers";

    private static readonly OpCode[] SingleByteOpCodes = new OpCode[256];
    private static readonly OpCode[] TwoByteOpCodes = new OpCode[256];

    static StripePipelineDagArchitectureTests()
    {
        foreach (var field in typeof(OpCodes).GetFields(BindingFlags.Public | BindingFlags.Static))
        {
            if (field.GetValue(null) is OpCode opCode)
            {
                var value = unchecked((ushort)opCode.Value);
                if (value < 0x100)
                {
                    SingleByteOpCodes[value] = opCode;
                }
                else if ((value & 0xFF00) == 0xFE00)
                {
                    TwoByteOpCodes[value & 0xFF] = opCode;
                }
            }
        }
    }

    public readonly record struct DagCallViolationDto(
        string CallerType,
        string CallerMethod,
        string CalleeType,
        string CalleeMethod) : IEquatable<DagCallViolationDto>;

    [Fact]
    public void StorageAndDocumentBuffers_MustNeverDependOnStripePoolOrEnqueueSynchronousWaits()
    {
        var assembly = typeof(CrdtDocumentOrchestrator).Assembly;
        var lowerLayerTypes = assembly.GetTypes()
            .Where(IsInLowerLayerNamespace)
            .ToList();

        lowerLayerTypes.ShouldNotBeEmpty();

        var forbiddenCommandTypes = new HashSet<Type>
        {
            typeof(IDocumentCommandStripePool),
            typeof(DocumentCommandStripePool),
            typeof(IDocumentCommandPipeline),
            typeof(DocumentCommandPipeline)
        };

        var violations = new List<DagCallViolationDto>();

        foreach (var type in lowerLayerTypes)
        {
            typeof(IDocumentCommandTarget).IsAssignableFrom(type).ShouldBeFalse(
                $"Lower-layer type '{type.FullName}' must not implement IDocumentCommandTarget or schedule work onto command stripes.");

            foreach (var field in type.GetFields(BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            {
                var fieldType = field.FieldType.IsGenericType ? field.FieldType.GetGenericTypeDefinition() : field.FieldType;
                forbiddenCommandTypes.Contains(fieldType).ShouldBeFalse(
                    $"Lower-layer type '{type.FullName}' must not hold a field reference to '{field.FieldType.Name}'.");
            }

            foreach (var method in GetAllInspectableMethodsAndConstructors(type))
            {
                foreach (var callee in ExtractCalledMethodsFromIl(method))
                {
                    var declaringType = callee.DeclaringType;
                    if (declaringType is null)
                    {
                        continue;
                    }

                    var genericDeclaringType = declaringType.IsGenericType
                        ? declaringType.GetGenericTypeDefinition()
                        : declaringType;

                    if (forbiddenCommandTypes.Contains(genericDeclaringType) ||
                        HasForbidFromStripeAttribute(callee) ||
                        IsOrchestratorSynchronousWaitOrMutation(genericDeclaringType, callee.Name))
                    {
                        violations.Add(new DagCallViolationDto(
                            type.FullName ?? type.Name,
                            method.Name,
                            declaringType.FullName ?? declaringType.Name,
                            callee.Name));
                    }
                }
            }
        }

        violations.ShouldBeEmpty(
            "Storage and Document Buffer layers violated the strict DAG by invoking stripe/orchestrator blocking paths: " +
            string.Join(", ", violations.Select(v => $"{v.CallerType}.{v.CallerMethod} -> {v.CalleeType}.{v.CalleeMethod}")));
    }

    [Fact]
    public void DocumentAndOrchestratorCommandHandlers_MustAllCarryStripeExecutionContextAttribute()
    {
        // 1. Core IDocumentCommandTarget contract and implementations
        var targetExecMethod = typeof(IDocumentCommandTarget).GetMethod(nameof(IDocumentCommandTarget.ExecuteCommandInternalAsync));
        targetExecMethod.ShouldNotBeNull();
        targetExecMethod!.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue();

        var closedDocType = typeof(DistributedCrdtDocument<CrdtRegistryState>);
        var docExecMethod = closedDocType.GetMethod(
            nameof(DistributedCrdtDocument<CrdtRegistryState>.ExecuteCommandInternalAsync),
            BindingFlags.Public | BindingFlags.Instance);
        docExecMethod.ShouldNotBeNull();
        docExecMethod!.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue();

        var orchExecMethod = typeof(CrdtDocumentOrchestrator).GetMethods(BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance)
            .FirstOrDefault(m => m.Name.EndsWith(nameof(IDocumentCommandTarget.ExecuteCommandInternalAsync), StringComparison.Ordinal));
        orchExecMethod.ShouldNotBeNull();
        orchExecMethod!.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue();

        // 2. Verify every DocumentCommandType value is accounted for by an annotated [StripeExecutionContext] handler
        var expectedDocumentHandlers = new Dictionary<DocumentCommandType, string>
        {
            [DocumentCommandType.Initialize] = "ProcessInitializeInternalAsync",
            [DocumentCommandType.ApplyRemoteIntent] = "ProcessApplyRemoteIntentInternalAsync",
            [DocumentCommandType.ApplyPatch] = "ProcessApplyPatchInternalAsync",
            [DocumentCommandType.ApplyRemotePatch] = "ProcessApplyRemotePatchInternalAsync",
            [DocumentCommandType.ApplyJournaledPatch] = "ProcessApplyJournaledPatchInternalAsync",
            [DocumentCommandType.GetSnapshotData] = "ProcessGetSnapshotDataInternalAsync",
            [DocumentCommandType.MergeSnapshot] = "ProcessMergeSnapshotInternalAsync",
            [DocumentCommandType.Checkpoint] = "ProcessCheckpointInternalAsync",
            [DocumentCommandType.EvictReplica] = "ProcessEvictReplicaInternalAsync",
            [DocumentCommandType.ResetLocalState] = "ProcessResetLocalStateInternalAsync",
            [DocumentCommandType.CompactMetadata] = "ProcessCompactMetadataInternalAsync",
            [DocumentCommandType.Demote] = "ProcessDemoteInternalAsync"
        };

        var expectedOrchestratorHandlers = new Dictionary<DocumentCommandType, string>
        {
            [DocumentCommandType.Initialize] = "ProcessInitializeInternalAsync",
            [DocumentCommandType.CreateDocument] = "ProcessPromoteDocumentInternalAsync",
            [DocumentCommandType.ReevaluateTopology] = "DispatchTopologyReconciliationByTypeAsync",
            [DocumentCommandType.ReconcileRegistryDelta] = "DispatchTopologyReconciliationByTypeAsync",
            [DocumentCommandType.ReconcileRegistryCatalog] = "DispatchTopologyReconciliationByTypeAsync",
            [DocumentCommandType.RebalanceShardRing] = "DispatchTopologyReconciliationByTypeAsync",
            [DocumentCommandType.NotifyTopologyChanged] = "NotifyTopologyChangedAsync"
        };

        foreach (var commandType in Enum.GetValues<DocumentCommandType>())
        {
            if (commandType is DocumentCommandType.FlushBarrier or DocumentCommandType.DeleteDocument)
            {
                continue;
            }

            var handledByDoc = expectedDocumentHandlers.TryGetValue(commandType, out var docHandlerName);
            var handledByOrch = expectedOrchestratorHandlers.TryGetValue(commandType, out var orchHandlerName);
            (handledByDoc || handledByOrch).ShouldBeTrue(
                $"DocumentCommandType.{commandType} must be mapped to an explicit [StripeExecutionContext] handler.");

            if (handledByDoc)
            {
                var handler = closedDocType.GetMethod(docHandlerName!, BindingFlags.NonPublic | BindingFlags.Instance);
                handler.ShouldNotBeNull($"Missing handler '{docHandlerName}' on DistributedCrdtDocument.");
                handler!.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue(
                    $"DistributedCrdtDocument.{docHandlerName} must be annotated with [StripeExecutionContext].");
            }

            if (handledByOrch)
            {
                var handler = typeof(CrdtDocumentOrchestrator).GetMethod(orchHandlerName!, BindingFlags.NonPublic | BindingFlags.Instance);
                handler.ShouldNotBeNull($"Missing handler '{orchHandlerName}' on CrdtDocumentOrchestrator.");
                handler!.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue(
                    $"CrdtDocumentOrchestrator.{orchHandlerName} must be annotated with [StripeExecutionContext].");
            }
        }

        // 3. Inspect the compiled IL of ExecuteCommandInternalAsync (including async state machine MoveNext)
        // to ensure every dispatched Process*InternalAsync / Dispatch* / Notify* handler on the owning type carries [StripeExecutionContext]
        foreach (var dispatched in GetSameTypeDispatchedHandlers(docExecMethod, closedDocType))
        {
            dispatched.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue(
                $"Handler '{closedDocType.Name}.{dispatched.Name}' invoked by ExecuteCommandInternalAsync must carry [StripeExecutionContext].");
        }

        foreach (var dispatched in GetSameTypeDispatchedHandlers(orchExecMethod, typeof(CrdtDocumentOrchestrator)))
        {
            if (string.Equals(dispatched.Name, "ResetPendingFlagForCommandType", StringComparison.Ordinal))
            {
                continue;
            }

            dispatched.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue(
                $"Handler 'CrdtDocumentOrchestrator.{dispatched.Name}' invoked by ExecuteCommandInternalAsync must carry [StripeExecutionContext].");
        }
    }

    [Fact]
    public void PipelineBlockingAndTopologyReconcilerContracts_MustCarryExpectedBarrierAttributes()
    {
        typeof(IDocumentCommandStripePool)
            .GetMethod(nameof(IDocumentCommandStripePool.EnqueueAndWaitAsync))!
            .IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(IDocumentCommandStripePool)
            .GetMethod(nameof(IDocumentCommandStripePool.FlushScopeAsync))!
            .IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(IDocumentCommandPipeline)
            .GetMethod(nameof(IDocumentCommandPipeline.EnqueueAndWaitAsync))!
            .IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(IDocumentCommandPipeline)
            .GetMethod(nameof(IDocumentCommandPipeline.FlushAsync))!
            .IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(ICrdtDocumentOrchestrator)
            .GetMethod(nameof(ICrdtDocumentOrchestrator.FlushAsync))!
            .IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(IClusterStateObserver)
            .GetMethod(nameof(IClusterStateObserver.OnClusterTopologyChanged))!
            .IsDefined(typeof(StripeExecutionContextAttribute), inherit: false)
            .ShouldBeTrue();

        foreach (var reconcilerMethod in typeof(ICrdtTopologyReconciler).GetMethods())
        {
            if (reconcilerMethod.Name.StartsWith("WaitFor", StringComparison.Ordinal))
            {
                reconcilerMethod.IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: false).ShouldBeTrue(
                    $"ICrdtTopologyReconciler.{reconcilerMethod.Name} must be marked with [ForbidFromStripeContext].");
            }
            else
            {
                reconcilerMethod.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue(
                    $"ICrdtTopologyReconciler.{reconcilerMethod.Name} must be marked with [StripeExecutionContext].");
            }
        }

        foreach (var demotionMethod in typeof(IDocumentDemotionCoordinator).GetMethods())
        {
            if (demotionMethod.Name.StartsWith("WaitFor", StringComparison.Ordinal))
            {
                demotionMethod.IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: false).ShouldBeTrue(
                    $"IDocumentDemotionCoordinator.{demotionMethod.Name} must be marked with [ForbidFromStripeContext].");
            }
            else if (demotionMethod.Name is nameof(IDocumentDemotionCoordinator.ScheduleDemotionsOnDocumentStripes)
                     or nameof(IDocumentDemotionCoordinator.TryReclaimInFlightDemotedDocument))
            {
                demotionMethod.IsDefined(typeof(StripeExecutionContextAttribute), inherit: false).ShouldBeTrue(
                    $"IDocumentDemotionCoordinator.{demotionMethod.Name} must be marked with [StripeExecutionContext].");
            }
        }

        typeof(IDocumentPromoter)
            .GetMethod(nameof(IDocumentPromoter.PromoteKnownLocalEntryAsync))!
            .IsDefined(typeof(StripeExecutionContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(IDocumentPromoter)
            .GetMethod(nameof(IDocumentPromoter.PromoteLocalDocumentOnStripeAsync))!
            .IsDefined(typeof(StripeExecutionContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(IDocumentPromoter)
            .GetMethod(nameof(IDocumentPromoter.NotifyShardsPromoted))!
            .IsDefined(typeof(StripeExecutionContextAttribute), inherit: false)
            .ShouldBeTrue();

        typeof(IStabilizedRingRebalanceScheduler)
            .GetMethod(nameof(IStabilizedRingRebalanceScheduler.Schedule))!
            .IsDefined(typeof(AllowDetachedStripeDispatchAttribute), inherit: false)
            .ShouldBeTrue();
    }

    private static bool IsInLowerLayerNamespace(Type type)
    {
        var checkType = type;
        while (checkType.DeclaringType is not null)
        {
            checkType = checkType.DeclaringType;
        }

        var ns = checkType.Namespace;
        if (string.IsNullOrEmpty(ns))
        {
            return false;
        }

        return ns.Equals(StorageNamespace, StringComparison.Ordinal) ||
               ns.StartsWith(StorageNamespace + ".", StringComparison.Ordinal) ||
               ns.Equals(BuffersNamespace, StringComparison.Ordinal) ||
               ns.StartsWith(BuffersNamespace + ".", StringComparison.Ordinal);
    }

    private static IEnumerable<MethodBase> GetAllInspectableMethodsAndConstructors(Type type)
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;
        foreach (var ctor in type.GetConstructors(flags))
        {
            yield return ctor;
        }

        foreach (var method in type.GetMethods(flags))
        {
            yield return method;
        }
    }

    private static IEnumerable<MethodInfo> GetSameTypeDispatchedHandlers(MethodInfo entryMethod, Type owningType)
    {
        var methodsToInspect = new List<MethodBase> { entryMethod };
        var asyncAttr = entryMethod.GetCustomAttribute<AsyncStateMachineAttribute>();
        if (asyncAttr?.StateMachineType is not null)
        {
            Type stateMachineType = asyncAttr.StateMachineType;
            if (stateMachineType.IsGenericTypeDefinition && owningType.IsGenericType)
            {
                stateMachineType = stateMachineType.MakeGenericType(owningType.GetGenericArguments());
            }

            var moveNext = stateMachineType.GetMethod("MoveNext", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
            if (moveNext is not null)
            {
                methodsToInspect.Add(moveNext);
            }
        }

        var expectedOwnerDef = owningType.IsGenericType ? owningType.GetGenericTypeDefinition() : owningType;
        var results = new HashSet<MethodInfo>();

        foreach (var bodyOwner in methodsToInspect)
        {
            foreach (var callee in ExtractCalledMethodsFromIl(bodyOwner))
            {
                if (callee is not MethodInfo calleeInfo || calleeInfo.DeclaringType is null)
                {
                    continue;
                }

                var calleeOwnerDef = calleeInfo.DeclaringType.IsGenericType
                    ? calleeInfo.DeclaringType.GetGenericTypeDefinition()
                    : calleeInfo.DeclaringType;

                if (calleeOwnerDef == expectedOwnerDef &&
                    (calleeInfo.Name.StartsWith("Process", StringComparison.Ordinal) ||
                     calleeInfo.Name.StartsWith("Dispatch", StringComparison.Ordinal) ||
                     calleeInfo.Name.StartsWith("Notify", StringComparison.Ordinal)))
                {
                    var resolvedOnClosedOwner = owningType.GetMethod(
                        calleeInfo.Name,
                        BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic);
                    if (resolvedOnClosedOwner is not null)
                    {
                        results.Add(resolvedOnClosedOwner);
                    }
                }
            }
        }

        return results;
    }

    private static bool HasForbidFromStripeAttribute(MethodBase callee)
    {
        if (callee.IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: true))
        {
            return true;
        }

        if (callee is MethodInfo methodInfo && methodInfo.IsGenericMethod)
        {
            return methodInfo.GetGenericMethodDefinition().IsDefined(typeof(ForbidFromStripeContextAttribute), inherit: true);
        }

        return false;
    }

    private static bool IsOrchestratorSynchronousWaitOrMutation(Type genericDeclaringType, string methodName)
    {
        if (genericDeclaringType != typeof(ICrdtDocumentOrchestrator) &&
            genericDeclaringType != typeof(CrdtDocumentOrchestrator))
        {
            return false;
        }

        return methodName switch
        {
            nameof(ICrdtDocumentOrchestrator.GetActiveDocuments) => false,
            nameof(ICrdtDocumentOrchestrator.EnumerateActiveDocuments) => false,
            "get_ActiveDocumentCount" => false,
            "get_Registry" => false,
            "get_InitializationStage" => false,
            "get_PendingCommandCount" => false,
            nameof(ICrdtDocumentOrchestrator.TryGetLocalDocument) => false,
            _ => true
        };
    }

    private static IReadOnlyList<MethodBase> ExtractCalledMethodsFromIl(MethodBase method)
    {
        MethodBody? body;
        try
        {
            body = method.GetMethodBody();
        }
        catch
        {
            return Array.Empty<MethodBase>();
        }

        var il = body?.GetILAsByteArray();
        if (il is null || il.Length == 0)
        {
            return Array.Empty<MethodBase>();
        }

        var module = method.Module;
        Type[]? genericTypeArgs = null;
        if (method.DeclaringType is { IsGenericType: true } declaringType)
        {
            genericTypeArgs = declaringType.GetGenericArguments();
        }

        Type[]? genericMethodArgs = null;
        if (method is MethodInfo { IsGenericMethod: true } mi)
        {
            genericMethodArgs = mi.GetGenericArguments();
        }

        var calledMethods = new List<MethodBase>();
        var pos = 0;

        while (pos < il.Length)
        {
            OpCode opCode;
            var firstByte = il[pos++];
            if (firstByte == 0xFE)
            {
                if (pos >= il.Length)
                {
                    break;
                }

                opCode = TwoByteOpCodes[il[pos++]];
            }
            else
            {
                opCode = SingleByteOpCodes[firstByte];
            }

            switch (opCode.OperandType)
            {
                case OperandType.InlineNone:
                    break;

                case OperandType.ShortInlineBrTarget:
                case OperandType.ShortInlineI:
                case OperandType.ShortInlineVar:
                    pos += 1;
                    break;

                case OperandType.InlineVar:
                    pos += 2;
                    break;

                case OperandType.InlineI:
                case OperandType.InlineBrTarget:
                case OperandType.InlineString:
                case OperandType.InlineSig:
                case OperandType.ShortInlineR:
                    pos += 4;
                    break;

                case OperandType.InlineI8:
                case OperandType.InlineR:
                    pos += 8;
                    break;

                case OperandType.InlineSwitch:
                    if (pos + 4 <= il.Length)
                    {
                        var count = BinaryPrimitives.ReadInt32LittleEndian(il.AsSpan(pos, 4));
                        pos += 4 + (count * 4);
                    }
                    else
                    {
                        pos = il.Length;
                    }

                    break;

                case OperandType.InlineType:
                case OperandType.InlineField:
                case OperandType.InlineTok:
                    pos += 4;
                    break;

                case OperandType.InlineMethod:
                    if (pos + 4 <= il.Length)
                    {
                        var token = BinaryPrimitives.ReadInt32LittleEndian(il.AsSpan(pos, 4));
                        pos += 4;

                        if (opCode == OpCodes.Call || opCode == OpCodes.Callvirt || opCode == OpCodes.Newobj || opCode == OpCodes.Ldftn)
                        {
                            try
                            {
                                var resolved = module.ResolveMethod(token, genericTypeArgs, genericMethodArgs);
                                if (resolved is not null)
                                {
                                    calledMethods.Add(resolved);
                                }
                            }
                            catch
                            {
                            }
                        }
                    }
                    else
                    {
                        pos = il.Length;
                    }

                    break;

                default:
                    pos = il.Length;
                    break;
            }
        }

        return calledMethods;
    }
}