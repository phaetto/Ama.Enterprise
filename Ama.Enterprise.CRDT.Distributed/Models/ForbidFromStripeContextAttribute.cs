namespace Ama.Enterprise.CRDT.Distributed.Models;

using System;

/// <summary>
/// Marks a method that performs a synchronous cross-stripe wait, pipeline flush barrier, or acknowledged cross-shard RPC
/// and therefore must never be invoked from inside a <see cref="StripeExecutionContextAttribute"/> execution path.
/// </summary>
[AttributeUsage(AttributeTargets.Method, Inherited = true, AllowMultiple = false)]
public sealed class ForbidFromStripeContextAttribute : Attribute
{
}