namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Marks a verified escape-hatch method, local function, or lambda that detaches execution from the active command stripe
/// (for example via <c>ExecutionContext.SuppressFlow()</c> and <c>Task.Run</c>) so background work may safely perform
/// asynchronous waits without blocking a stripe worker.
/// </summary>
[AttributeUsage(AttributeTargets.Method, Inherited = true, AllowMultiple = false)]
public sealed class AllowDetachedStripeDispatchAttribute : Attribute
{
}