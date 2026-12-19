namespace Ama.Enterprise.CRDT.Distributed.Extensions;

using Ama.Enterprise.CRDT.Distributed.Services.Storage;

/// <summary>
/// Extension methods for inspecting <see cref="IDistributedCrdtStorage"/> instances and decorator chains.
/// </summary>
public static class DistributedCrdtStorageExtensions
{
    /// <summary>
    /// Determines whether the specified storage is backed purely by ephemeral in-memory <see cref="MemoryCrdtStorage"/>,
    /// unwrapping any <see cref="BufferedDistributedCrdtStorageDecorator"/> and <see cref="SeedFallbackDistributedCrdtStorageDecorator"/> decorators.
    /// </summary>
    /// <param name="storage">The storage instance to inspect.</param>
    /// <returns><see langword="true"/> if the underlying primary storage is <see cref="MemoryCrdtStorage"/>; otherwise, <see langword="false"/>.</returns>
    public static bool IsPureMemoryStorage(this IDistributedCrdtStorage? storage)
    {
        var current = storage;
        while (current is not null)
        {
            if (current is BufferedDistributedCrdtStorageDecorator buffered)
            {
                current = buffered.InnerStorage;
                continue;
            }

            if (current is SeedFallbackDistributedCrdtStorageDecorator seedFallback)
            {
                current = seedFallback.PrimaryStorage;
                continue;
            }

            return current is MemoryCrdtStorage;
        }

        return false;
    }
}