namespace Ama.Enterprise.Project.Tests.Common.Models;

using System;

/// <summary>
/// Represents an inclusive-start, exclusive-end network port partition assigned to a process.
/// </summary>
public readonly record struct PortPartitionRangeDto : IEquatable<PortPartitionRangeDto>
{
    /// <summary>
    /// Gets the zero-based partition index.
    /// </summary>
    public int PartitionIndex { get; init; }

    /// <summary>
    /// Gets the inclusive starting port number of the partition.
    /// </summary>
    public int StartPort { get; init; }

    /// <summary>
    /// Gets the exclusive ending port number of the partition.
    /// </summary>
    public int EndPortExclusive { get; init; }

    /// <summary>
    /// Initializes a new instance of the <see cref="PortPartitionRangeDto"/> struct.
    /// </summary>
    /// <param name="partitionIndex">The zero-based partition index.</param>
    /// <param name="startPort">The inclusive starting port number.</param>
    /// <param name="endPortExclusive">The exclusive ending port number.</param>
    public PortPartitionRangeDto(int partitionIndex, int startPort, int endPortExclusive)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(partitionIndex);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(startPort, 0);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(endPortExclusive, startPort);

        this.PartitionIndex = partitionIndex;
        this.StartPort = startPort;
        this.EndPortExclusive = endPortExclusive;
    }

    /// <summary>
    /// Determines whether the specified port number falls within this partition.
    /// </summary>
    /// <param name="port">The port number to check.</param>
    /// <returns><see langword="true"/> if the port is within the partition; otherwise, <see langword="false"/>.</returns>
    public bool Contains(int port) => port >= this.StartPort && port < this.EndPortExclusive;

    /// <inheritdoc />
    public bool Equals(PortPartitionRangeDto other) =>
        this.PartitionIndex == other.PartitionIndex &&
        this.StartPort == other.StartPort &&
        this.EndPortExclusive == other.EndPortExclusive;

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(this.PartitionIndex, this.StartPort, this.EndPortExclusive);
}