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
/// A thread-safe and cross-process synchronized resource manager for reserving unique network ports during testing.
/// </summary>
public sealed class NetworkResourceManager : IDisposable
{
    /// <summary>
    /// The inclusive base port of the managed test port pool.
    /// </summary>
    public const int BasePort = 15000;

    /// <summary>
    /// The number of deterministic per-process partitions in the managed port pool.
    /// </summary>
    public const int PartitionCount = 30;

    /// <summary>
    /// The number of ports within each deterministic process partition.
    /// </summary>
    public const int PartitionSize = 1000;

    /// <summary>
    /// The total number of ports across all partitions in the managed port pool.
    /// </summary>
    public const int TotalPortPoolSize = PartitionCount * PartitionSize;

    /// <summary>
    /// The exclusive upper bound port of the managed test port pool.
    /// </summary>
    public const int MaxPortExclusive = BasePort + TotalPortPoolSize;

    private const string DefaultScopePrefix = "Ama.Enterprise.Tests.NetworkResourceManager.v1";
    private const uint LeaseFileMagic = 0x414D4150U;
    private const int LeaseFileVersion = 1;
    private const int LeaseFileHeaderBytes = 12;
    private const int LeaseFileEntryBytes = 12;
    private const int MaxLeaseFileBytes = LeaseFileHeaderBytes + (TotalPortPoolSize * LeaseFileEntryBytes);

    private static readonly TimeSpan DefaultReservationLeaseTtl = TimeSpan.FromMinutes(2);
    private static readonly TimeSpan LockAcquireTimeout = TimeSpan.FromSeconds(30);
    private static readonly Lock InProcessLock = new();
    private static readonly ConcurrentDictionary<string, int> NextOffsetByScopeAndProcess = new(StringComparer.Ordinal);

    private readonly int processId;
    private readonly string scopeToken;
    private readonly string mutexName;
    private readonly string leaseFilePath;
    private readonly TimeSpan reservationLeaseTtl;
    private readonly TimeProvider timeProvider;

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
        this.mutexName = string.Concat("AmaEnterpriseNetPort_", this.scopeToken);
        this.leaseFilePath = Path.Combine(Path.GetTempPath(), string.Concat("ama-netports-", this.scopeToken, ".bin"));
        this.reservationLeaseTtl = reservationLeaseTtl;
        this.timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Creates a new <see cref="NetworkResourceManager"/> instance with explicit process and synchronization settings.
    /// </summary>
    /// <param name="processId">The positive OS process identifier used for deterministic port range partitioning.</param>
    /// <param name="scopeName">The cross-process synchronization scope name.</param>
    /// <param name="reservationLeaseTtl">The duration for which a reserved port remains leased across processes to prevent TOCTOU races before binding.</param>
    /// <param name="timeProvider">An optional <see cref="TimeProvider"/> used to evaluate lease expirations.</param>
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
    /// Reserves and returns the next available unique network port, guarded by in-process and cross-process locks.
    /// </summary>
    /// <returns>A unique port number that is currently unbound and leased to the caller.</returns>
    public int GetNextPort()
    {
        var partition = GetPartitionForProcess(this.processId);
        var cursorKey = BuildCursorKey(this.scopeToken, this.processId);

        lock (InProcessLock)
        {
            using var mutex = new Mutex(initiallyOwned: false, this.mutexName);
            var acquired = false;
            try
            {
                acquired = AcquireMutex(mutex);

                var nowUtcTicks = this.timeProvider.GetUtcNow().UtcTicks;
                var activeLeases = LoadActiveLeases(this.leaseFilePath, nowUtcTicks);
                var startOffset = NextOffsetByScopeAndProcess.GetOrAdd(cursorKey, 0);

                for (var i = 0; i < PartitionSize; i++)
                {
                    var offset = (startOffset + i) % PartitionSize;
                    var candidatePort = partition.StartPort + offset;

                    if (activeLeases.ContainsKey(candidatePort) || !IsPortAvailable(candidatePort))
                    {
                        continue;
                    }

                    NextOffsetByScopeAndProcess[cursorKey] = (offset + 1) % PartitionSize;
                    activeLeases[candidatePort] = nowUtcTicks + this.reservationLeaseTtl.Ticks;
                    SaveActiveLeases(this.leaseFilePath, activeLeases);
                    return candidatePort;
                }

                var remainingPoolCount = TotalPortPoolSize - PartitionSize;
                var spilloverStartIndex = partition.EndPortExclusive - BasePort;

                for (var j = 0; j < remainingPoolCount; j++)
                {
                    var poolOffset = (spilloverStartIndex + j) % TotalPortPoolSize;
                    var candidatePort = BasePort + poolOffset;

                    if (activeLeases.ContainsKey(candidatePort) || !IsPortAvailable(candidatePort))
                    {
                        continue;
                    }

                    activeLeases[candidatePort] = nowUtcTicks + this.reservationLeaseTtl.Ticks;
                    SaveActiveLeases(this.leaseFilePath, activeLeases);
                    return candidatePort;
                }

                throw new InvalidOperationException(
                    $"Unable to allocate an available network port in range [{BasePort}, {MaxPortExclusive}) for process {this.processId}.");
            }
            finally
            {
                if (acquired)
                {
                    mutex.ReleaseMutex();
                }
            }
        }
    }

    /// <summary>
    /// Clears persisted cross-process port leases and in-process cursors for this instance's synchronization scope.
    /// </summary>
    public void ResetScopeLeases()
    {
        lock (InProcessLock)
        {
            using var mutex = new Mutex(initiallyOwned: false, this.mutexName);
            var acquired = false;
            try
            {
                acquired = AcquireMutex(mutex);

                if (File.Exists(this.leaseFilePath))
                {
                    File.Delete(this.leaseFilePath);
                }

                var scopePrefix = string.Concat(this.scopeToken, ":");
                foreach (var key in NextOffsetByScopeAndProcess.Keys)
                {
                    if (key.StartsWith(scopePrefix, StringComparison.Ordinal))
                    {
                        NextOffsetByScopeAndProcess.TryRemove(key, out _);
                    }
                }
            }
            finally
            {
                if (acquired)
                {
                    mutex.ReleaseMutex();
                }
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        // Lease state intentionally outlives individual manager instances to guard against TOCTOU races until sockets bind.
    }

    private static bool AcquireMutex(Mutex mutex)
    {
        bool acquired;
        try
        {
            acquired = mutex.WaitOne(LockAcquireTimeout);
        }
        catch (AbandonedMutexException)
        {
            // Another process exited abruptly while owning the mutex; WaitOne transfers ownership to the current thread.
            acquired = true;
        }

        if (!acquired)
        {
            throw new TimeoutException(
                $"Timed out after {LockAcquireTimeout.TotalSeconds}s waiting for cross-process port reservation lock.");
        }

        return true;
    }

    private static string BuildCursorKey(string scopeToken, int processId) =>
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

    private static IDictionary<int, long> LoadActiveLeases(string filePath, long nowUtcTicks)
    {
        var leases = new Dictionary<int, long>();
        if (!File.Exists(filePath))
        {
            return leases;
        }

        byte[]? rentedBuffer = null;
        try
        {
            using var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            var length = stream.Length;
            if (length < LeaseFileHeaderBytes || length > MaxLeaseFileBytes)
            {
                return leases;
            }

            var byteLength = (int)length;
            rentedBuffer = ArrayPool<byte>.Shared.Rent(byteLength);
            var span = rentedBuffer.AsSpan(0, byteLength);
            stream.ReadExactly(span);

            var magic = BinaryPrimitives.ReadUInt32LittleEndian(span[..4]);
            var version = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(4, 4));
            var entryCount = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(8, 4));

            if (magic != LeaseFileMagic ||
                version != LeaseFileVersion ||
                entryCount < 0 ||
                LeaseFileHeaderBytes + ((long)entryCount * LeaseFileEntryBytes) > byteLength)
            {
                return leases;
            }

            var offset = LeaseFileHeaderBytes;
            for (var i = 0; i < entryCount; i++)
            {
                var port = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(offset, 4));
                var expiresUtcTicks = BinaryPrimitives.ReadInt64LittleEndian(span.Slice(offset + 4, 8));
                offset += LeaseFileEntryBytes;

                if (port >= BasePort && port < MaxPortExclusive && expiresUtcTicks > nowUtcTicks)
                {
                    leases[port] = expiresUtcTicks;
                }
            }
        }
        catch (IOException)
        {
            return leases;
        }
        finally
        {
            if (rentedBuffer is not null)
            {
                ArrayPool<byte>.Shared.Return(rentedBuffer);
            }
        }

        return leases;
    }

    private static void SaveActiveLeases(string filePath, IDictionary<int, long> activeLeases)
    {
        var totalBytes = LeaseFileHeaderBytes + (activeLeases.Count * LeaseFileEntryBytes);
        var rentedBuffer = ArrayPool<byte>.Shared.Rent(totalBytes);
        try
        {
            var span = rentedBuffer.AsSpan(0, totalBytes);
            BinaryPrimitives.WriteUInt32LittleEndian(span[..4], LeaseFileMagic);
            BinaryPrimitives.WriteInt32LittleEndian(span.Slice(4, 4), LeaseFileVersion);
            BinaryPrimitives.WriteInt32LittleEndian(span.Slice(8, 4), activeLeases.Count);

            var offset = LeaseFileHeaderBytes;
            foreach (var entry in activeLeases)
            {
                BinaryPrimitives.WriteInt32LittleEndian(span.Slice(offset, 4), entry.Key);
                BinaryPrimitives.WriteInt64LittleEndian(span.Slice(offset + 4, 8), entry.Value);
                offset += LeaseFileEntryBytes;
            }

            var directory = Path.GetDirectoryName(filePath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            using var stream = new FileStream(filePath, FileMode.OpenOrCreate, FileAccess.Write, FileShare.None);
            stream.SetLength(0);
            stream.Write(span);
            stream.Flush();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rentedBuffer);
        }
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
            if (OperatingSystem.IsWindows())
            {
                socket.ExclusiveAddressUse = true;
            }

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
            if (OperatingSystem.IsWindows())
            {
                socket.ExclusiveAddressUse = true;
            }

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
}