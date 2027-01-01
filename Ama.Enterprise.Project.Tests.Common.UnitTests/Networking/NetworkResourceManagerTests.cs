namespace Ama.Enterprise.Project.Tests.Common.UnitTests.Networking;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Threading.Tasks;
using Ama.Enterprise.Project.Tests.Common.Models;
using Ama.Enterprise.Project.Tests.Common.Networking;
using Shouldly;

public sealed class NetworkResourceManagerTests : IDisposable
{
    private readonly List<string> createdScopes = [];

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(-500)]
    public void Create_WithNonPositiveProcessId_ShouldThrowArgumentOutOfRangeException(int invalidProcessId)
    {
        Should.Throw<ArgumentOutOfRangeException>(() =>
            NetworkResourceManager.Create(invalidProcessId, "test-scope", TimeSpan.FromMinutes(1)));
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Create_WithEmptyOrWhitespaceScopeName_ShouldThrowArgumentException(string invalidScope)
    {
        Should.Throw<ArgumentException>(() =>
            NetworkResourceManager.Create(1000, invalidScope, TimeSpan.FromMinutes(1)));
    }

    [Fact]
    public void Create_WithNullScopeName_ShouldThrowArgumentNullException()
    {
        Should.Throw<ArgumentNullException>(() =>
            NetworkResourceManager.Create(1000, null!, TimeSpan.FromMinutes(1)));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-10)]
    public void Create_WithNonPositiveLeaseTtl_ShouldThrowArgumentOutOfRangeException(int seconds)
    {
        Should.Throw<ArgumentOutOfRangeException>(() =>
            NetworkResourceManager.Create(1000, "test-scope", TimeSpan.FromSeconds(seconds)));
    }

    [Fact]
    public void GetPartitionForProcess_AcrossPartitionModulo_ShouldAssignDisjointDeterministicRanges()
    {
        var seenRanges = new List<PortPartitionRangeDto>(NetworkResourceManager.PartitionCount);

        for (var i = 0; i < NetworkResourceManager.PartitionCount; i++)
        {
            var pid = 1000 + i;
            var partition = NetworkResourceManager.GetPartitionForProcess(pid);
            var repeated = NetworkResourceManager.GetPartitionForProcess(pid);
            var moduloColliding = NetworkResourceManager.GetPartitionForProcess(pid + NetworkResourceManager.PartitionCount);

            partition.ShouldBe(repeated);
            partition.ShouldBe(moduloColliding);
            (partition.EndPortExclusive - partition.StartPort).ShouldBe(NetworkResourceManager.PartitionSize);
            partition.StartPort.ShouldBeGreaterThanOrEqualTo(NetworkResourceManager.BasePort);
            partition.EndPortExclusive.ShouldBeLessThanOrEqualTo(NetworkResourceManager.MaxPortExclusive);
            partition.Contains(partition.StartPort).ShouldBeTrue();
            partition.Contains(partition.EndPortExclusive).ShouldBeFalse();

            foreach (var previous in seenRanges)
            {
                var overlaps = partition.StartPort < previous.EndPortExclusive &&
                               previous.StartPort < partition.EndPortExclusive;
                overlaps.ShouldBeFalse();
            }

            seenRanges.Add(partition);
        }
    }

    [Fact]
    public void GetNextPort_WithDistinctProcessIds_ShouldAllocateWithinRespectivePartitions()
    {
        var scopeName = CreateIsolatedScope();
        var pidA = 2101;
        var pidB = 2102;
        var partitionA = NetworkResourceManager.GetPartitionForProcess(pidA);
        var partitionB = NetworkResourceManager.GetPartitionForProcess(pidB);

        using var managerA = NetworkResourceManager.Create(pidA, scopeName, TimeSpan.FromMinutes(1));
        using var managerB = NetworkResourceManager.Create(pidB, scopeName, TimeSpan.FromMinutes(1));

        for (var i = 0; i < 10; i++)
        {
            var portA = managerA.GetNextPort();
            var portB = managerB.GetNextPort();

            partitionA.Contains(portA).ShouldBeTrue();
            partitionB.Contains(portB).ShouldBeTrue();
            portA.ShouldNotBe(portB);
        }
    }

    [Fact]
    public async Task GetNextPort_ConcurrentThreadsInSameProcess_ShouldReturnUniquePortsWithoutToctouCollisions()
    {
        var scopeName = CreateIsolatedScope();
        const int processId = 3205;
        const int workerCount = 16;
        const int portsPerWorker = 20;
        var partition = NetworkResourceManager.GetPartitionForProcess(processId);
        var allocatedPorts = new ConcurrentBag<int>();

        var tasks = new Task[workerCount];
        for (var w = 0; w < workerCount; w++)
        {
            tasks[w] = Task.Run(() =>
            {
                using var manager = NetworkResourceManager.Create(processId, scopeName, TimeSpan.FromMinutes(2));
                for (var i = 0; i < portsPerWorker; i++)
                {
                    allocatedPorts.Add(manager.GetNextPort());
                }
            }, TestContext.Current.CancellationToken);
        }

        await Task.WhenAll(tasks);

        const int expectedTotal = workerCount * portsPerWorker;
        allocatedPorts.Count.ShouldBe(expectedTotal);

        var uniquePorts = new HashSet<int>(allocatedPorts);
        uniquePorts.Count.ShouldBe(expectedTotal);

        foreach (var port in uniquePorts)
        {
            partition.Contains(port).ShouldBeTrue();
        }
    }

    [Fact]
    public async Task GetNextPort_ConcurrentSimulatedProcessesWithCollidingPartitions_ShouldPreventCrossProcessCollisions()
    {
        var scopeName = CreateIsolatedScope();
        const int basePid = 4100;
        const int simulatedProcessCount = 4;
        const int workersPerProcess = 4;
        const int portsPerWorker = 15;
        var partition = NetworkResourceManager.GetPartitionForProcess(basePid);
        var allocatedPorts = new ConcurrentBag<int>();

        var tasks = new List<Task>(simulatedProcessCount * workersPerProcess);
        for (var p = 0; p < simulatedProcessCount; p++)
        {
            // All simulated PIDs share the exact same modulo partition and start from offset 0,
            // exercising cross-process mutex locking and persisted lease-file collision avoidance
            // even when callers have not bound any sockets yet.
            var collidingPid = basePid + (p * NetworkResourceManager.PartitionCount);
            NetworkResourceManager.GetPartitionForProcess(collidingPid).ShouldBe(partition);

            for (var w = 0; w < workersPerProcess; w++)
            {
                tasks.Add(Task.Run(() =>
                {
                    using var manager = NetworkResourceManager.Create(collidingPid, scopeName, TimeSpan.FromMinutes(2));
                    for (var i = 0; i < portsPerWorker; i++)
                    {
                        allocatedPorts.Add(manager.GetNextPort());
                    }
                }, TestContext.Current.CancellationToken));
            }
        }

        await Task.WhenAll(tasks);

        const int expectedTotal = simulatedProcessCount * workersPerProcess * portsPerWorker;
        allocatedPorts.Count.ShouldBe(expectedTotal);

        var uniquePorts = new HashSet<int>(allocatedPorts);
        uniquePorts.Count.ShouldBe(expectedTotal);

        foreach (var port in uniquePorts)
        {
            partition.Contains(port).ShouldBeTrue();
        }
    }

    [Fact]
    public void GetNextPort_WhenCandidateTcpAndUdpPortsAreExternallyBound_ShouldSkipOccupiedPorts()
    {
        var scopeName = CreateIsolatedScope();
        const int processId = 5112;
        var partition = NetworkResourceManager.GetPartitionForProcess(processId);

        using var manager = NetworkResourceManager.Create(processId, scopeName, TimeSpan.FromMinutes(1));
        var initialPort = manager.GetNextPort();
        partition.Contains(initialPort).ShouldBeTrue();

        using var occupiedTcpSocket = BindNextAvailableInPartition(
            partition,
            initialPort + 1,
            SocketType.Stream,
            ProtocolType.Tcp,
            IPAddress.Loopback,
            out var occupiedTcpPort);

        using var occupiedUdpSocket = BindNextAvailableInPartition(
            partition,
            occupiedTcpPort + 1,
            SocketType.Dgram,
            ProtocolType.Udp,
            IPAddress.Any,
            out var occupiedUdpPort);

        var allocated = new HashSet<int>();
        for (var i = 0; i < 5; i++)
        {
            allocated.Add(manager.GetNextPort());
        }

        allocated.ShouldNotContain(occupiedTcpPort);
        allocated.ShouldNotContain(occupiedUdpPort);
    }

    [Fact]
    public void GetNextPort_WhenLeaseExpires_ShouldReclaimExpiredPortForSubsequentProcess()
    {
        var scopeName = CreateIsolatedScope();
        var timeProvider = new ManualTimeProvider(new DateTimeOffset(2026, 4, 19, 12, 0, 0, TimeSpan.Zero));
        var leaseTtl = TimeSpan.FromMinutes(1);

        const int firstPid = 6200;
        const int secondCollidingPid = firstPid + NetworkResourceManager.PartitionCount;
        const int thirdCollidingPid = firstPid + (2 * NetworkResourceManager.PartitionCount);

        using var firstManager = NetworkResourceManager.Create(firstPid, scopeName, leaseTtl, timeProvider);
        var initialPort = firstManager.GetNextPort();

        // Before lease expiration, a colliding process starting from offset 0 must skip initialPort.
        using var secondManager = NetworkResourceManager.Create(secondCollidingPid, scopeName, leaseTtl, timeProvider);
        var secondPort = secondManager.GetNextPort();
        secondPort.ShouldNotBe(initialPort);

        // Advance time past the lease TTL so expired leases are pruned and available ports can be reused.
        timeProvider.Advance(TimeSpan.FromMinutes(2));

        using var thirdManager = NetworkResourceManager.Create(thirdCollidingPid, scopeName, leaseTtl, timeProvider);
        var reclaimedPort = thirdManager.GetNextPort();
        reclaimedPort.ShouldBe(initialPort);
    }

    [Fact]
    public void GetNextPort_WhenPrimaryPartitionIsSaturated_ShouldSpillOverIntoAdjacentPartitions()
    {
        var scopeName = CreateIsolatedScope();
        const int processId = 7300;
        var primaryPartition = NetworkResourceManager.GetPartitionForProcess(processId);
        using var manager = NetworkResourceManager.Create(processId, scopeName, TimeSpan.FromMinutes(5));

        const int totalAllocations = NetworkResourceManager.PartitionSize + 5;
        var allocatedPorts = new HashSet<int>(totalAllocations);
        var spilloverCount = 0;

        for (var i = 0; i < totalAllocations; i++)
        {
            var port = manager.GetNextPort();
            allocatedPorts.Add(port).ShouldBeTrue();
            port.ShouldBeGreaterThanOrEqualTo(NetworkResourceManager.BasePort);
            port.ShouldBeLessThan(NetworkResourceManager.MaxPortExclusive);

            if (!primaryPartition.Contains(port))
            {
                spilloverCount++;
            }
        }

        spilloverCount.ShouldBeGreaterThanOrEqualTo(5);
    }

    public void Dispose()
    {
        foreach (var scopeName in this.createdScopes)
        {
            using var cleanupManager = NetworkResourceManager.Create(1, scopeName, TimeSpan.FromSeconds(1));
            cleanupManager.ResetScopeLeases();
        }
    }

    private string CreateIsolatedScope()
    {
        var scopeName = string.Concat("unit-test-", Guid.NewGuid().ToString("N"));
        this.createdScopes.Add(scopeName);
        return scopeName;
    }

    private static Socket BindNextAvailableInPartition(
        PortPartitionRangeDto partition,
        int startingPort,
        SocketType socketType,
        ProtocolType protocolType,
        IPAddress bindAddress,
        out int boundPort)
    {
        for (var candidate = startingPort; candidate < partition.EndPortExclusive; candidate++)
        {
            var socket = new Socket(AddressFamily.InterNetwork, socketType, protocolType);
            try
            {
                if (OperatingSystem.IsWindows())
                {
                    socket.ExclusiveAddressUse = true;
                }

                socket.Bind(new IPEndPoint(bindAddress, candidate));
                boundPort = candidate;
                return socket;
            }
            catch (SocketException)
            {
                socket.Dispose();
            }
        }

        throw new InvalidOperationException("Could not find a free port inside the test partition to bind.");
    }

    private sealed class ManualTimeProvider : TimeProvider
    {
        private DateTimeOffset currentUtc;

        public ManualTimeProvider(DateTimeOffset initialUtc)
        {
            this.currentUtc = initialUtc;
        }

        public override DateTimeOffset GetUtcNow() => this.currentUtc;

        public void Advance(TimeSpan delta)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(delta, TimeSpan.Zero);
            this.currentUtc = this.currentUtc.Add(delta);
        }
    }
}