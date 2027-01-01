namespace Ama.Enterprise.CRDT.Distributed.IntegrationTests;

using System;
using System.Runtime.CompilerServices;
using System.Threading;

internal static class IntegrationTestModuleInitializer
{
    private const int MinimumThreadCount = 32;

    [ModuleInitializer]
    internal static void Initialize()
    {
        ThreadPool.GetMaxThreads(out var maxWorkerThreads, out var maxCompletionPortThreads);
        ThreadPool.GetMinThreads(out var currentWorkerThreads, out var currentCompletionPortThreads);

        var targetWorkerThreads = Math.Min(maxWorkerThreads, Math.Max(currentWorkerThreads, MinimumThreadCount));
        var targetCompletionPortThreads = Math.Min(maxCompletionPortThreads, Math.Max(currentCompletionPortThreads, MinimumThreadCount));

        _ = ThreadPool.SetMinThreads(targetWorkerThreads, targetCompletionPortThreads);
    }
}