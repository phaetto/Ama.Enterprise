namespace Ama.Enterprise.Project.Tests.Common.Networking;

using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using Ama.Enterprise.Project.Tests.Common.Models;

/// <summary>
/// A lock-free in-process and per-port cross-process synchronized resource manager for reserving unique network ports during parallel testing.
/// </summary>
public sealed class NetworkResourceManager : IDisposable
{
    /// <summary>
    /// The inclusive base port of the managed test port pool, chosen above privileged and common local development ports.
    /// </summary>
    public const int BasePort = 12000;

    /// <summary>
    /// The prime number of deterministic per-process partitions in the managed port pool.
    /// Using a prime count prevents modulo clustering on operating systems where process IDs are multiples of 4.
    /// </summary>
    public const int PartitionCount = 31;

    /// <summary>
    /// The number of ports within each deterministic process partition.
    /// </summary>
    public const int PartitionSize = 600;

    /// <summary>
    /// The total number of ports across all partitions in the managed port pool.
    /// </summary>
    public const int TotalPortPoolSize = PartitionCount * PartitionSize;

    /// <summary>
    /// The exclusive upper bound port of the managed test port pool, kept strictly below Linux (32768..60999)
    /// and Windows/macOS (49152..65535) ephemeral outbound port ranges.
    /// </summary>
    public const int MaxPortExclusive = BasePort + TotalPortPoolSize;

    private const string DefaultScopePrefix = "Ama.Enterprise.Tests.NetworkResourceManager.v3";
    private const uint PortLockMagic = 0x414D504CU;
    private const int PortLockRecordBytes = 16;

    private static readonly TimeSpan DefaultReservationLeaseTtl = TimeSpan.FromMinutes(15);
    private static readonly ConcurrentDictionary<string, ProcessPortReservationState> StateByScopeAndProcess = new(StringComparer.Ordinal);

    private readonly int processId;
    private readonly string scopeToken;
    private readonly string lockDirectoryPath;
    private readonly TimeSpan reservationLeaseTtl;
    private readonly TimeProvider timeProvider;

    /// <summary>
    /// Gets the cross-process directory path containing per-port lock files for this synchronization scope.
    /// </summary>
    public string LockDirectoryPath => this.lockDirectoryPath;

    /// <summary>
    /// Initializes a new instance of the <see cref="NetworkResourceManager"/> class bound to the current OS process.
    /// </summary>
    public NetworkResourceManager()
        : this(
            Environment.ProcessId,
            string.Concat(DefaultScopePrefix, ":", Environment.UserName),
            DefaultReservationLeaseTtl,
            TimeProvider.System)
    {
    }

    private NetworkResourceManager(
        int processId,
        string scopeName,
        TimeSpan reservationLeaseTtl,
        TimeProvider? timeProvider = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(processId, 0);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeName);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(reservationLeaseTtl, TimeSpan.Zero);

        this.processId = processId;
        this.scopeToken = BuildScopeToken(scopeName);
        this.lockDirectoryPath = Path.Combine(Path.GetTempPath(), string.Concat("ama-netport-locks-", this.scopeToken));
        this.reservationLeaseTtl = reservationLeaseTtl;
        this.timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Creates a new <see cref="NetworkResourceManager"/> instance with explicit process and synchronization settings.
    /// </summary>
    /// <param name="processId">The positive OS process identifier used for deterministic port range partitioning.</param>
    /// <param name="scopeName">The cross-process synchronization scope name.</param>
    /// <param name="reservationLeaseTtl">The duration for which a claimed port lock remains active across processes.</param>
    /// <param name="timeProvider">An optional <see cref="TimeProvider"/> used to evaluate port lock expirations.</param>
    /// <returns>A configured <see cref="NetworkResourceManager"/> instance.</returns>
    public static NetworkResourceManager Create(
        int processId,
        string scopeName,
        TimeSpan reservationLeaseTtl,
        TimeProvider? timeProvider = null) =>
        new(processId, scopeName, reservationLeaseTtl, timeProvider);

    /// <summary>
    /// Computes the deterministic port partition range assigned to the specified process identifier.
    /// </summary>
    /// <param name="processId">The positive OS process identifier.</param>
    /// <returns>The deterministic <see cref="PortPartitionRangeDto"/> for the process.</returns>
    public static PortPartitionRangeDto GetPartitionForProcess(int processId)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(processId, 0);

        var partitionIndex = (int)((uint)processId % PartitionCount);
        var startPort = BasePort + (partitionIndex * PartitionSize);
        return new PortPartitionRangeDto(partitionIndex, startPort, startPort + PartitionSize);
    }

    /// <summary>
    /// Gets the cross-process lock file path corresponding to a specific managed port number.
    /// </summary>
    /// <param name="port">The port number within <c>[BasePort, MaxPortExclusive)</c>.</param>
    /// <returns>The full path to the per-port lock file.</returns>
    public string GetPortLockFilePath(int port)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(port, BasePort);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(port, MaxPortExclusive);

        return Path.Combine(
            this.lockDirectoryPath,
            string.Concat("port-", port.ToString(CultureInfo.InvariantCulture), ".lock"));
    }

    /// <summary>
    /// Determines whether the specified port is currently locked by an active test reservation in this synchronization scope.
    /// </summary>
    /// <param name="port">The port number within <c>[BasePort, MaxPortExclusive)</c>.</param>
    /// <returns><see langword="true"/> if the port is actively locked; otherwise, <see langword="false"/>.</returns>
    public bool IsPortLocked(int port)
    {
        var lockFilePath = this.GetPortLockFilePath(port);
        if (!File.Exists(lockFilePath))
        {
            return false;
        }

        try
        {
            using var stream = new FileStream(
                lockFilePath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.None,
                bufferSize: PortLockRecordBytes,
                FileOptions.None);

            if (stream.Length < PortLockRecordBytes)
            {
                return false;
            }

            Span<byte> buffer = stackalloc byte[PortLockRecordBytes];
            stream.ReadExactly(buffer);

            var magic = BinaryPrimitives.ReadUInt32LittleEndian(buffer[..4]);
            var expiresUtcTicks = BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(8, 8));
            return magic == PortLockMagic && expiresUtcTicks > this.timeProvider.GetUtcNow().UtcTicks;
        }
        catch (FileNotFoundException)
        {
            return false;
        }
        catch (DirectoryNotFoundException)
        {
            return false;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Another process currently holds an exclusive FileShare.None handle on this port's lock file.
            return true;
        }
    }

    /// <summary>
    /// Atomically locks and returns a unique available network port without blocking parallel callers on other candidate ports.
    /// </summary>
    /// <returns>A guaranteed unique port number locked for the caller.</returns>
    public int GetNextPort()
    {
        var partition = GetPartitionForProcess(this.processId);
        var stateKey = BuildStateKey(this.scopeToken, this.processId);
        var processState = StateByScopeAndProcess.GetOrAdd(
            stateKey,
            static (_, part) => new ProcessPortReservationState(part.EndPortExclusive - BasePort),
            partition);

        var nowUtcTicks = this.timeProvider.GetUtcNow().UtcTicks;
        var expiresUtcTicks = nowUtcTicks + this.reservationLeaseTtl.Ticks;

        for (var i = 0; i < PartitionSize; i++)
        {
            var offset = processState.NextPrimaryOffset();
            var candidatePort = partition.StartPort + offset;

            if (this.TryLockAndVerifyPort(processState, candidatePort, nowUtcTicks, expiresUtcTicks))
            {
                return candidatePort;
            }
        }

        for (var j = 0; j < TotalPortPoolSize; j++)
        {
            var poolOffset = processState.NextSpilloverOffset();
            var candidatePort = BasePort + poolOffset;

            if (partition.Contains(candidatePort))
            {
                continue;
            }

            if (this.TryLockAndVerifyPort(processState, candidatePort, nowUtcTicks, expiresUtcTicks))
            {
                return candidatePort;
            }
        }

        throw new InvalidOperationException(
            $"Unable to allocate an available network port in range [{BasePort}, {MaxPortExclusive}) for process {this.processId}.");
    }

    /// <summary>
    /// Clears persisted cross-process per-port locks and in-process cursors for this synchronization scope.
    /// </summary>
    public void ResetScopeLeases()
    {
        var scopePrefix = string.Concat(this.scopeToken, ":");
        foreach (var key in StateByScopeAndProcess.Keys)
        {
            if (key.StartsWith(scopePrefix, StringComparison.Ordinal))
            {
                StateByScopeAndProcess.TryRemove(key, out _);
            }
        }

        if (!Directory.Exists(this.lockDirectoryPath))
        {
            return;
        }

        try
        {
            foreach (var lockFile in Directory.EnumerateFiles(this.lockDirectoryPath, "port-*.lock"))
            {
                try
                {
                    using (var stream = new FileStream(
                        lockFile,
                        FileMode.Open,
                        FileAccess.ReadWrite,
                        FileShare.None,
                        bufferSize: PortLockRecordBytes,
                        FileOptions.None))
                    {
                        WritePortLockRecord(stream, 0, 0L);
                    }

                    File.Delete(lockFile);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    // Another process currently owns an active handle on this specific port lock file.
                }
            }

            Directory.Delete(this.lockDirectoryPath, recursive: false);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Ignore cleanup contention if another process is actively creating port locks in the same scope.
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        // Per-port locks intentionally outlive individual fixture instances so sockets stay protected from parallel tests and TIME_WAIT reuse.
    }

    private bool TryLockAndVerifyPort(
        ProcessPortReservationState processState,
        int candidatePort,
        long nowUtcTicks,
        long expiresUtcTicks)
    {
        if (!TryClaimInProcessPort(processState.ClaimedPorts, candidatePort, nowUtcTicks, expiresUtcTicks))
        {
            return false;
        }

        if (!this.TryAcquireCrossProcessPortLock(
            candidatePort,
            nowUtcTicks,
            expiresUtcTicks,
            out var remoteExpiresUtcTicks,
            out var heldPortLockStream))
        {
            if (remoteExpiresUtcTicks > nowUtcTicks)
            {
                // Cache the remote owner's lease expiration locally so threads in this process skip disk I/O until it expires.
                processState.ClaimedPorts.TryUpdate(candidatePort, remoteExpiresUtcTicks, expiresUtcTicks);
            }
            else
            {
                processState.ClaimedPorts.TryRemove(KeyValuePair.Create(candidatePort, expiresUtcTicks));
            }

            return false;
        }

        // Hold the exclusive FileShare.None handle on this port's lock file while verifying OS availability
        // so no other parallel test process can touch or probe the same port number simultaneously.
        using (heldPortLockStream)
        {
            if (IsPortAvailable(candidatePort))
            {
                return true;
            }

            if (heldPortLockStream is not null)
            {
                WritePortLockRecord(heldPortLockStream, 0, 0L);
            }
        }

        processState.ClaimedPorts.TryRemove(KeyValuePair.Create(candidatePort, expiresUtcTicks));
        return false;
    }

    private bool TryAcquireCrossProcessPortLock(
        int port,
        long nowUtcTicks,
        long expiresUtcTicks,
        out long observedRemoteExpiresUtcTicks,
        out FileStream? heldLockStream)
    {
        observedRemoteExpiresUtcTicks = 0L;
        heldLockStream = null;
        var lockFilePath = this.GetPortLockFilePath(port);
        FileStream? stream = null;

        try
        {
            Directory.CreateDirectory(this.lockDirectoryPath);

            // Non-blocking per-port kernel lock: if another process is currently claiming or probing this exact port,
            // FileShare.None immediately throws IOException and the caller moves to the next port without waiting.
            stream = new FileStream(
                lockFilePath,
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.None,
                bufferSize: PortLockRecordBytes,
                FileOptions.None);

            if (stream.Length >= PortLockRecordBytes)
            {
                Span<byte> buffer = stackalloc byte[PortLockRecordBytes];
                stream.Position = 0;
                stream.ReadExactly(buffer);

                var magic = BinaryPrimitives.ReadUInt32LittleEndian(buffer[..4]);
                var existingExpiresUtcTicks = BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(8, 8));

                if (magic == PortLockMagic && existingExpiresUtcTicks > nowUtcTicks)
                {
                    observedRemoteExpiresUtcTicks = existingExpiresUtcTicks;
                    stream.Dispose();
                    return false;
                }
            }

            WritePortLockRecord(stream, this.processId, expiresUtcTicks);
            heldLockStream = stream;
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            stream?.Dispose();
            return false;
        }
    }

    private static void WritePortLockRecord(FileStream stream, int ownerProcessId, long expiresUtcTicks)
    {
        Span<byte> buffer = stackalloc byte[PortLockRecordBytes];
        BinaryPrimitives.WriteUInt32LittleEndian(buffer[..4], PortLockMagic);
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(4, 4), ownerProcessId);
        BinaryPrimitives.WriteInt64LittleEndian(buffer.Slice(8, 8), expiresUtcTicks);

        stream.Position = 0;
        stream.Write(buffer);
        if (stream.Length != PortLockRecordBytes)
        {
            stream.SetLength(PortLockRecordBytes);
        }

        stream.Flush();
    }

    private static bool TryClaimInProcessPort(
        ConcurrentDictionary<int, long> claimedPorts,
        int port,
        long nowUtcTicks,
        long expiresUtcTicks)
    {
        while (true)
        {
            if (claimedPorts.TryAdd(port, expiresUtcTicks))
            {
                return true;
            }

            if (!claimedPorts.TryGetValue(port, out var existingExpiresUtcTicks))
            {
                continue;
            }

            if (existingExpiresUtcTicks > nowUtcTicks)
            {
                return false;
            }

            if (claimedPorts.TryUpdate(port, expiresUtcTicks, existingExpiresUtcTicks))
            {
                return true;
            }
        }
    }

    private static string BuildStateKey(string scopeToken, int processId) =>
        string.Concat(scopeToken, ":", processId.ToString(CultureInfo.InvariantCulture));

    private static string BuildScopeToken(string scopeName)
    {
        Span<byte> hashBytes = stackalloc byte[SHA256.HashSizeInBytes];
        var utf8ByteCount = Encoding.UTF8.GetByteCount(scopeName);
        var rentedUtf8 = ArrayPool<byte>.Shared.Rent(utf8ByteCount);
        try
        {
            var written = Encoding.UTF8.GetBytes(scopeName.AsSpan(), rentedUtf8);
            SHA256.HashData(rentedUtf8.AsSpan(0, written), hashBytes);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rentedUtf8);
        }

        var high = BinaryPrimitives.ReadUInt64BigEndian(hashBytes[..8]);
        var low = BinaryPrimitives.ReadUInt64BigEndian(hashBytes.Slice(8, 8));
        return string.Concat(
            high.ToString("x16", CultureInfo.InvariantCulture),
            low.ToString("x16", CultureInfo.InvariantCulture));
    }

    private static bool IsPortAvailable(int port)
    {
        if (!TryProbeIPv4Socket(SocketType.Stream, ProtocolType.Tcp, IPAddress.Loopback, port) ||
            !TryProbeIPv4Socket(SocketType.Stream, ProtocolType.Tcp, IPAddress.Any, port) ||
            !TryProbeIPv4Socket(SocketType.Dgram, ProtocolType.Udp, IPAddress.Loopback, port) ||
            !TryProbeIPv4Socket(SocketType.Dgram, ProtocolType.Udp, IPAddress.Any, port))
        {
            return false;
        }

        if (Socket.OSSupportsIPv6)
        {
            if (!TryProbeIPv6Socket(SocketType.Stream, ProtocolType.Tcp, IPAddress.IPv6Loopback, port) ||
                !TryProbeIPv6Socket(SocketType.Stream, ProtocolType.Tcp, IPAddress.IPv6Any, port) ||
                !TryProbeIPv6Socket(SocketType.Dgram, ProtocolType.Udp, IPAddress.IPv6Loopback, port) ||
                !TryProbeIPv6Socket(SocketType.Dgram, ProtocolType.Udp, IPAddress.IPv6Any, port))
            {
                return false;
            }
        }

        return true;
    }

    private static bool TryProbeIPv4Socket(SocketType socketType, ProtocolType protocolType, IPAddress address, int port)
    {
        try
        {
            using var socket = new Socket(AddressFamily.InterNetwork, socketType, protocolType);
            ConfigureExclusiveSocketProbeOptions(socket);
            socket.Bind(new IPEndPoint(address, port));
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
    }

    private static bool TryProbeIPv6Socket(SocketType socketType, ProtocolType protocolType, IPAddress address, int port)
    {
        try
        {
            using var socket = new Socket(AddressFamily.InterNetworkV6, socketType, protocolType);
            socket.DualMode = false;
            ConfigureExclusiveSocketProbeOptions(socket);
            socket.Bind(new IPEndPoint(address, port));
            return true;
        }
        catch (SocketException ex) when (ex.SocketErrorCode is SocketError.AddressAlreadyInUse or SocketError.AccessDenied)
        {
            return false;
        }
        catch (SocketException)
        {
            // IPv6 interface may not be configured inside minimal container environments; do not reject the port.
            return true;
        }
    }

    private static void ConfigureExclusiveSocketProbeOptions(Socket socket)
    {
        socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, false);

        try
        {
            // Required on both Windows (SO_EXCLUSIVEADDRUSE) and Unix/Linux (prevents .NET's SocketPal.Bind
            // from implicitly enabling SO_REUSEADDR = 1 on TCP sockets right before the OS bind syscall).
            socket.ExclusiveAddressUse = true;
        }
        catch (PlatformNotSupportedException)
        {
            // Ignore on platforms where ExclusiveAddressUse is unsupported.
        }
        catch (SocketException)
        {
            // Ignore on platforms where exclusive address use cannot be toggled for this socket type.
        }

        if (!OperatingSystem.IsWindows())
        {
            try
            {
                socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseUnicastPort, false);
            }
            catch (SocketException)
            {
                // Ignore on platforms where SO_REUSEPORT is unsupported.
            }
            catch (PlatformNotSupportedException)
            {
                // Ignore on platforms where ReuseUnicastPort is unsupported.
            }
        }
    }

    private sealed class ProcessPortReservationState
    {
        private int primaryCounter = -1;
        private int spilloverCounter;

        public ConcurrentDictionary<int, long> ClaimedPorts { get; } = new();

        public ProcessPortReservationState(int initialSpilloverOffset)
        {
            this.spilloverCounter = initialSpilloverOffset - 1;
        }

        public int NextPrimaryOffset()
        {
            var next = unchecked((uint)Interlocked.Increment(ref this.primaryCounter));
            return (int)(next % PartitionSize);
        }

        public int NextSpilloverOffset()
        {
            var next = unchecked((uint)Interlocked.Increment(ref this.spilloverCounter));
            return (int)(next % TotalPortPoolSize);
        }
    }
}