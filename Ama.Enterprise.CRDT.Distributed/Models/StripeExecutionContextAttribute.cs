namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Marks a method as executing inside a shard-affinitized command stripe worker loop or synchronous observer callback.
/// Methods carrying this attribute are prohibited at compile time from invoking methods marked with
/// <see cref="ForbidFromStripeContextAttribute"/> directly or transitively unless explicitly isolated via
/// <see cref="AllowDetachedStripeDispatchAttribute"/>.
/// </summary>
[AttributeUsage(AttributeTargets.Method, Inherited = true, AllowMultiple = false)]
public sealed class StripeExecutionContextAttribute : Attribute
{
}