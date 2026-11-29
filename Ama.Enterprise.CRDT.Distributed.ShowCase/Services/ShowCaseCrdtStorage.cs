namespace Ama.Enterprise.CRDT.Distributed.ShowCase.Services;

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Models;
using Ama.CRDT.Services;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.CRDT.Distributed.Models;
using Ama.Enterprise.CRDT.Distributed.Services.Storage;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

/// <summary>
/// Showcase implementation of a unified storage mechanism mapping the entire CRDT state tree, global DVV, and journaling locally via Native AOT friendly SQLite.
/// Utilizes the Single-Writer / Multiple-Reader WAL pattern maximizing extreme asynchronous throughput without DB lock contention.
/// </summary>
public sealed class ShowCaseCrdtStorage : IDistributedCrdtStorage, IDisposable
{
    private readonly ICrdtSerializer serializer;
    private readonly ILogger<ShowCaseCrdtStorage> logger;
    private readonly string connectionString;
    private readonly IDistributedCrdtReadOnlyStorage? seedStorage;
    
    // SQLite allows unlimited concurrent readers, but strictly 1 writer.
    // To prevent the managed Connection Pool from thrashing and throwing "database is locked" errors during heavy Hammer tests,
    // we dedicate a single permanently open connection for all writes and protect it with an in-memory Semaphore.
    private readonly SqliteConnection writeConnection;
    private readonly SqliteConnection readConnection;
    private readonly SemaphoreSlim writeLock = new(1, 1);
    private readonly SemaphoreSlim readLock = new(1, 1);
    private bool disposed;

    /// <inheritdoc />
    public IDistributedCrdtReadOnlyStorage? SeedStorage => seedStorage;

    public ShowCaseCrdtStorage(
        ReplicaContext replicaContext,
        ICrdtSerializer serializer,
        ILogger<ShowCaseCrdtStorage> logger)
    {
        ArgumentNullException.ThrowIfNull(replicaContext);
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        var safeReplicaId = SanitizeFileName(replicaContext.ReplicaId);
        var dbFilePath = $"showcase_crdt_{safeReplicaId}.db";
        var isNewDatabaseFile = !File.Exists(dbFilePath);
        this.connectionString = $"Data Source={dbFilePath};Pooling=True;Default Timeout=60;";
        
        InitializeDatabase();

        if (isNewDatabaseFile)
        {
            var seedDbPath = TryResolveSeedDatabasePath(dbFilePath);
            if (!string.IsNullOrWhiteSpace(seedDbPath) && File.Exists(seedDbPath))
            {
                this.seedStorage = new ReadOnlySqliteSeedStorage(seedDbPath, this.serializer, this.logger);
                this.logger.LogInformation("Configured read-only SQLite seed storage from '{SeedDatabasePath}' for new replica '{ReplicaId}'.", seedDbPath, replicaContext.ReplicaId);
            }
        }

        // Establish the dedicated write connection
        this.writeConnection = new SqliteConnection(connectionString);
        this.writeConnection.Open();
        using (var pragmaCmd = this.writeConnection.CreateCommand())
        {
            pragmaCmd.CommandText = "PRAGMA busy_timeout = 60000; PRAGMA synchronous = OFF; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -32000; PRAGMA mmap_size = 0; PRAGMA journal_size_limit = 67108864;";
            pragmaCmd.ExecuteNonQuery();
        }

        // Establish a permanently open read connection so high-volume point lookups do not thrash SqliteConnection pool or re-parse schemas.
        this.readConnection = new SqliteConnection(connectionString);
        this.readConnection.Open();
        using (var readPragmaCmd = this.readConnection.CreateCommand())
        {
            readPragmaCmd.CommandText = "PRAGMA busy_timeout = 60000; PRAGMA synchronous = OFF; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -32000; PRAGMA mmap_size = 0;";
            readPragmaCmd.ExecuteNonQuery();
        }
    }

    public async Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        var bytes = await LoadSerializedDocumentAsync(shardId, documentId, cancellationToken).ConfigureAwait(false);
        if (bytes is { Length: > 0 })
        {
            return serializer.DeserializeFromBytes<CrdtDocument<TState>>(bytes);
        }

        return null;
    }

    public async Task<CrdtDocument<TState>?> LoadDocumentFromAnyShardAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        var bytes = await LoadSerializedDocumentFromAnyShardAsync(documentId, cancellationToken).ConfigureAwait(false);
        if (bytes is { Length: > 0 })
        {
            return serializer.DeserializeFromBytes<CrdtDocument<TState>>(bytes);
        }

        return null;
    }

    public async Task<byte[]?> LoadSerializedDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(documentId)) throw new ArgumentException("Value cannot be null or empty.", nameof(documentId));

        await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = readConnection.CreateCommand();
            command.CommandText = "SELECT Payload FROM Documents WHERE ShardId = @ShardId AND DocumentId = @DocId";
            AddParameter(command, "@ShardId", shardId);
            AddParameter(command, "@DocId", documentId);

            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is byte[] bytes)
            {
                return bytes;
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to load document '{DocumentId}' from SQLite", documentId);
            throw;
        }
        finally
        {
            readLock.Release();
        }

        return null;
    }

    public async Task<byte[]?> LoadSerializedDocumentFromAnyShardAsync(string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(documentId)) throw new ArgumentException("Value cannot be null or empty.", nameof(documentId));

        await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = readConnection.CreateCommand();
            command.CommandText = "SELECT Payload FROM Documents WHERE DocumentId = @DocId LIMIT 1";
            AddParameter(command, "@DocId", documentId);

            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is byte[] bytes)
            {
                return bytes;
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to load document '{DocumentId}' from any shard in SQLite", documentId);
            throw;
        }
        finally
        {
            readLock.Release();
        }

        return null;
    }

    public Task<CrdtDocument<TState>?> LoadOrphanedDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
    {
        // Showcase SQLite storage maps databases explicitly to localized ReplicaId files. 
        // Orphaned partitioned logic across shared storage mediums is not applicable here.
        return Task.FromResult<CrdtDocument<TState>?>(null);
    }

    public Task SaveDocumentAsync<TState>(string shardId, string documentId, CrdtDocument<TState> document, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrEmpty(documentId)) throw new ArgumentException("Value cannot be null or empty.", nameof(documentId));

        var bytes = serializer.SerializeToBytes(document);
        return SaveSerializedDocumentAsync<TState>(shardId, documentId, bytes, cancellationToken);
    }

    public async Task SaveSerializedDocumentAsync<TState>(string shardId, string documentId, byte[] serializedDocument, CancellationToken cancellationToken = default) where TState : class, new()
    {
        if (string.IsNullOrEmpty(documentId)) throw new ArgumentException("Value cannot be null or empty.", nameof(documentId));
        ArgumentNullException.ThrowIfNull(serializedDocument);

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = writeConnection.CreateCommand();
            command.CommandText = "INSERT OR REPLACE INTO Documents (DocumentId, ShardId, Payload) VALUES (@DocId, @ShardId, @Payload)";
            AddParameter(command, "@DocId", documentId);
            AddParameter(command, "@ShardId", shardId);
            AddParameter(command, "@Payload", serializedDocument);
            
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to save document '{DocumentId}' to SQLite", documentId);
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public async Task SaveSerializedDocumentBatchAsync(IReadOnlyList<SerializedDocumentCheckpointDto> checkpoints, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoints);
        if (checkpoints.Count == 0)
        {
            return;
        }

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var transaction = writeConnection.BeginTransaction();
            using var command = writeConnection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "INSERT OR REPLACE INTO Documents (DocumentId, ShardId, Payload) VALUES (@DocId, @ShardId, @Payload)";

            var pDocId = command.CreateParameter();
            pDocId.ParameterName = "@DocId";
            command.Parameters.Add(pDocId);

            var pShardId = command.CreateParameter();
            pShardId.ParameterName = "@ShardId";
            command.Parameters.Add(pShardId);

            var pPayload = command.CreateParameter();
            pPayload.ParameterName = "@Payload";
            command.Parameters.Add(pPayload);

            for (int i = 0; i < checkpoints.Count; i++)
            {
                var item = checkpoints[i];
                pDocId.Value = item.DocumentId;
                pShardId.Value = item.ShardId;
                pPayload.Value = item.SerializedDocument;
                await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }

            await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to save batch of {Count} documents to SQLite", checkpoints.Count);
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public async Task DeleteDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(documentId)) return;

        var rawDocId = ExtractRawDocumentId(documentId);

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var transaction = writeConnection.BeginTransaction();

            using var cmd1 = writeConnection.CreateCommand();
            cmd1.Transaction = transaction;
            cmd1.CommandText = "DELETE FROM Documents WHERE ShardId = @ShardId AND DocumentId = @DocId";
            AddParameter(cmd1, "@ShardId", shardId);
            AddParameter(cmd1, "@DocId", documentId);
            await cmd1.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

            using var cmd2 = writeConnection.CreateCommand();
            cmd2.Transaction = transaction;
            cmd2.CommandText = "DELETE FROM Journal WHERE ShardId = @ShardId AND (DocumentId = @DocId OR DocumentId = @RawDocId)";
            AddParameter(cmd2, "@ShardId", shardId);
            AddParameter(cmd2, "@DocId", documentId);
            AddParameter(cmd2, "@RawDocId", rawDocId);
            await cmd2.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to completely actively delete mapped CRDT document '{DocumentId}' from SQLite", documentId);
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public async Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(replicaId)) throw new ArgumentException("Value cannot be null or empty.", nameof(replicaId));

        await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = readConnection.CreateCommand();
            command.CommandText = "SELECT Payload FROM GlobalDvv WHERE ReplicaId = @RepId";
            AddParameter(command, "@RepId", replicaId);

            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is byte[] bytes)
            {
                return serializer.DeserializeFromBytes<ShardVersionVectorMap>(bytes);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to load global DVV for '{ReplicaId}' from SQLite", replicaId);
            throw;
        }
        finally
        {
            readLock.Release();
        }

        return null;
    }

    public async Task SaveShardVersionVectorMapAsync(string replicaId, ShardVersionVectorMap shardVersionVectorMap, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(replicaId)) throw new ArgumentException("Value cannot be null or empty.", nameof(replicaId));
        ArgumentNullException.ThrowIfNull(shardVersionVectorMap);

        var bytes = serializer.SerializeToBytes(shardVersionVectorMap);

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = writeConnection.CreateCommand();
            command.CommandText = "INSERT OR REPLACE INTO GlobalDvv (ReplicaId, Payload) VALUES (@RepId, @Payload)";
            AddParameter(command, "@RepId", replicaId);
            AddParameter(command, "@Payload", bytes);
            
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to save global DVV to SQLite");
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public async Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(replicaId)) throw new ArgumentException("Value cannot be null or empty.", nameof(replicaId));

        await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = readConnection.CreateCommand();
            command.CommandText = "SELECT Payload FROM ClusterState WHERE ReplicaId = @RepId";
            AddParameter(command, "@RepId", replicaId);

            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is byte[] bytes)
            {
                return serializer.DeserializeFromBytes<ClusterStateSnapshotDto>(bytes);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to load explicit overarching cluster states structurally resolving amnesia limits safely natively.");
            throw;
        }
        finally
        {
            readLock.Release();
        }

        return null;
    }

    public async Task SaveClusterStateAsync(string replicaId, ClusterStateSnapshotDto state, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(replicaId)) throw new ArgumentException("Value cannot be null or empty.", nameof(replicaId));
        ArgumentNullException.ThrowIfNull(state);

        var bytes = serializer.SerializeToBytes(state);

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = writeConnection.CreateCommand();
            command.CommandText = "INSERT OR REPLACE INTO ClusterState (ReplicaId, Payload) VALUES (@RepId, @Payload)";
            AddParameter(command, "@RepId", replicaId);
            AddParameter(command, "@Payload", bytes);
            
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to explicitly persist complete cluster map matrices preventing zombie edge cases seamlessly natively.");
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public void Append(IComparable documentId, IReadOnlyList<CrdtOperation> operationsList)
    {
        var docIdStr = documentId?.ToString();
        if (string.IsNullOrEmpty(docIdStr)) throw new ArgumentException("Value cannot be null or empty.", nameof(documentId));
        ArgumentNullException.ThrowIfNull(operationsList);
        if (operationsList.Count == 0) return;

        writeLock.Wait();
        try
        {
            using var transaction = writeConnection.BeginTransaction();
            
            using var command = writeConnection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "INSERT OR IGNORE INTO Journal (Id, DocumentId, ShardId, OriginReplicaId, ShardClock, InsertedAt, Payload) VALUES (@Id, @DocId, @ShardId, @OriginRepId, @Clock, @InsertedAt, @Payload)";

            var pId = command.CreateParameter(); pId.ParameterName = "@Id"; command.Parameters.Add(pId);
            var pDoc = command.CreateParameter(); pDoc.ParameterName = "@DocId"; command.Parameters.Add(pDoc);
            var pShard = command.CreateParameter(); pShard.ParameterName = "@ShardId"; command.Parameters.Add(pShard);
            var pRep = command.CreateParameter(); pRep.ParameterName = "@OriginRepId"; command.Parameters.Add(pRep);
            var pClock = command.CreateParameter(); pClock.ParameterName = "@Clock"; command.Parameters.Add(pClock);
            var pInsertedAt = command.CreateParameter(); pInsertedAt.ParameterName = "@InsertedAt"; command.Parameters.Add(pInsertedAt);
            var pPayload = command.CreateParameter(); pPayload.ParameterName = "@Payload"; command.Parameters.Add(pPayload);

            foreach (var op in operationsList)
            {
                var journaled = new JournaledOperation(documentId, op);
                pId.Value = op.Id;
                pDoc.Value = docIdStr;
                pShard.Value = op.ShardId;
                pRep.Value = op.ReplicaId;
                pClock.Value = op.ShardClock;
                pInsertedAt.Value = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                pPayload.Value = serializer.SerializeToBytes(journaled);
                
                command.ExecuteNonQuery();
            }

            transaction.Commit();
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to append synchronously to SQLite journal");
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public async Task AppendAsync(IComparable documentId, IReadOnlyList<CrdtOperation> operationsList, CancellationToken cancellationToken = default)
    {
        var docIdStr = documentId?.ToString();
        if (string.IsNullOrEmpty(docIdStr)) throw new ArgumentException("Value cannot be null or empty.", nameof(documentId));
        ArgumentNullException.ThrowIfNull(operationsList);
        if (operationsList.Count == 0) return;

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var transaction = writeConnection.BeginTransaction();
            
            using var command = writeConnection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "INSERT OR IGNORE INTO Journal (Id, DocumentId, ShardId, OriginReplicaId, ShardClock, InsertedAt, Payload) VALUES (@Id, @DocId, @ShardId, @OriginRepId, @Clock, @InsertedAt, @Payload)";

            var pId = command.CreateParameter(); pId.ParameterName = "@Id"; command.Parameters.Add(pId);
            var pDoc = command.CreateParameter(); pDoc.ParameterName = "@DocId"; command.Parameters.Add(pDoc);
            var pShard = command.CreateParameter(); pShard.ParameterName = "@ShardId"; command.Parameters.Add(pShard);
            var pRep = command.CreateParameter(); pRep.ParameterName = "@OriginRepId"; command.Parameters.Add(pRep);
            var pClock = command.CreateParameter(); pClock.ParameterName = "@Clock"; command.Parameters.Add(pClock);
            var pInsertedAt = command.CreateParameter(); pInsertedAt.ParameterName = "@InsertedAt"; command.Parameters.Add(pInsertedAt);
            var pPayload = command.CreateParameter(); pPayload.ParameterName = "@Payload"; command.Parameters.Add(pPayload);

            foreach (var op in operationsList)
            {
                var journaled = new JournaledOperation(documentId, op);
                pId.Value = op.Id;
                pDoc.Value = docIdStr;
                pShard.Value = op.ShardId;
                pRep.Value = op.ReplicaId;
                pClock.Value = op.ShardClock;
                pInsertedAt.Value = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                pPayload.Value = serializer.SerializeToBytes(journaled);
                
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to asynchronously save operations to SQLite journal");
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public async Task AppendBatchAsync(IReadOnlyList<JournaledOperation> operations, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(operations);
        if (operations.Count == 0) return;

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var transaction = writeConnection.BeginTransaction();

            using var command = writeConnection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "INSERT OR IGNORE INTO Journal (Id, DocumentId, ShardId, OriginReplicaId, ShardClock, InsertedAt, Payload) VALUES (@Id, @DocId, @ShardId, @OriginRepId, @Clock, @InsertedAt, @Payload)";

            var pId = command.CreateParameter(); pId.ParameterName = "@Id"; command.Parameters.Add(pId);
            var pDoc = command.CreateParameter(); pDoc.ParameterName = "@DocId"; command.Parameters.Add(pDoc);
            var pShard = command.CreateParameter(); pShard.ParameterName = "@ShardId"; command.Parameters.Add(pShard);
            var pRep = command.CreateParameter(); pRep.ParameterName = "@OriginRepId"; command.Parameters.Add(pRep);
            var pClock = command.CreateParameter(); pClock.ParameterName = "@Clock"; command.Parameters.Add(pClock);
            var pInsertedAt = command.CreateParameter(); pInsertedAt.ParameterName = "@InsertedAt"; command.Parameters.Add(pInsertedAt);
            var pPayload = command.CreateParameter(); pPayload.ParameterName = "@Payload"; command.Parameters.Add(pPayload);

            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (var journaled in operations)
            {
                var op = journaled.Operation;
                pId.Value = op.Id;
                pDoc.Value = journaled.DocumentId?.ToString() ?? string.Empty;
                pShard.Value = op.ShardId;
                pRep.Value = op.ReplicaId;
                pClock.Value = op.ShardClock;
                pInsertedAt.Value = now;
                pPayload.Value = serializer.SerializeToBytes(journaled);

                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to asynchronously save operation batch to SQLite journal");
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public async IAsyncEnumerable<JournaledOperation> GetOperationsByRangeAsync(string shardId, string originReplicaId, long minShardClock, long maxShardClock, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(shardId)) throw new ArgumentException("Value cannot be null or empty.", nameof(shardId));
        if (string.IsNullOrEmpty(originReplicaId)) throw new ArgumentException("Value cannot be null or empty.", nameof(originReplicaId));

        using var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT Payload FROM Journal WHERE ShardId = @ShardId AND OriginReplicaId = @RepId AND ShardClock > @Min AND ShardClock <= @Max ORDER BY ShardClock ASC";
        AddParameter(command, "@ShardId", shardId);
        AddParameter(command, "@RepId", originReplicaId);
        AddParameter(command, "@Min", minShardClock);
        AddParameter(command, "@Max", maxShardClock);

        using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (reader["Payload"] is byte[] bytes)
            {
                var op = serializer.DeserializeFromBytes<JournaledOperation>(bytes);
                if (op != null)
                {
                    yield return op;
                }
            }
        }
    }

    public async IAsyncEnumerable<JournaledOperation> GetOperationsByDotsAsync(string shardId, string originReplicaId, IEnumerable<long> shardClocks, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(shardId)) throw new ArgumentException("Value cannot be null or empty.", nameof(shardId));
        if (string.IsNullOrEmpty(originReplicaId)) throw new ArgumentException("Value cannot be null or empty.", nameof(originReplicaId));
        ArgumentNullException.ThrowIfNull(shardClocks);

        var clocksList = shardClocks.ToList();
        if (clocksList.Count == 0) yield break;

        using var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        foreach (var chunk in clocksList.Chunk(900))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var inClause = string.Join(",", chunk);
            
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT Payload FROM Journal WHERE ShardId = @ShardId AND OriginReplicaId = @RepId AND ShardClock IN ({inClause}) ORDER BY ShardClock ASC";
            AddParameter(command, "@ShardId", shardId);
            AddParameter(command, "@RepId", originReplicaId);

            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                if (reader["Payload"] is byte[] bytes)
                {
                    var op = serializer.DeserializeFromBytes<JournaledOperation>(bytes);
                    if (op != null)
                    {
                        yield return op;
                    }
                }
            }
        }
    }

    public async IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        using var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT Payload FROM Journal ORDER BY ShardId, ShardClock ASC";

        using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (reader["Payload"] is byte[] bytes)
            {
                var op = serializer.DeserializeFromBytes<JournaledOperation>(bytes);
                if (op != null)
                {
                    yield return op;
                }
            }
        }
    }

    public async Task<long> GetJournalCountAsync(string shardId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardId);

        await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = readConnection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM Journal WHERE ShardId = @ShardId";
            AddParameter(command, "@ShardId", shardId);

            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return Convert.ToInt64(result);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to get SQLite journal count");
            throw;
        }
        finally
        {
            readLock.Release();
        }
    }

    public void Trim(string shardId, IReadOnlyDictionary<string, long> gmvv) => Trim(shardId, gmvv, null);

    public void Trim(string shardId, IReadOnlyDictionary<string, long> gmvv, DateTimeOffset? retainBufferTime)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardId);
        ArgumentNullException.ThrowIfNull(gmvv);
        if (gmvv.Count == 0) return;

        writeLock.Wait();
        try
        {
            using var transaction = writeConnection.BeginTransaction();
            
            using var command = writeConnection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "DELETE FROM Journal WHERE ShardId = @ShardId AND OriginReplicaId = @OriginRepId AND ShardClock <= @MaxClock";
            
            if (retainBufferTime.HasValue)
            {
                command.CommandText += " AND InsertedAt < @RetainTime";
                var pTime = command.CreateParameter(); 
                pTime.ParameterName = "@RetainTime"; 
                pTime.Value = retainBufferTime.Value.ToUnixTimeMilliseconds();
                command.Parameters.Add(pTime);
            }

            var pShardId = command.CreateParameter(); pShardId.ParameterName = "@ShardId"; command.Parameters.Add(pShardId);
            var pRepId = command.CreateParameter(); pRepId.ParameterName = "@OriginRepId"; command.Parameters.Add(pRepId);
            var pMax = command.CreateParameter(); pMax.ParameterName = "@MaxClock"; command.Parameters.Add(pMax);

            pShardId.Value = shardId;
            foreach (var kvp in gmvv)
            {
                pRepId.Value = kvp.Key;
                pMax.Value = kvp.Value;
                command.ExecuteNonQuery();
            }

            transaction.Commit();
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to synchronously trim SQLite journal natively");
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    public Task TrimAsync(string shardId, IReadOnlyDictionary<string, long> globalMinimumVersionVector, CancellationToken cancellationToken = default)
        => TrimAsync(shardId, globalMinimumVersionVector, null, cancellationToken);

    public async Task TrimAsync(string shardId, IReadOnlyDictionary<string, long> globalMinimumVersionVector, DateTimeOffset? retainBufferTime, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardId);
        ArgumentNullException.ThrowIfNull(globalMinimumVersionVector);
        if (globalMinimumVersionVector.Count == 0) return;

        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var transaction = writeConnection.BeginTransaction();
            
            using var command = writeConnection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "DELETE FROM Journal WHERE ShardId = @ShardId AND OriginReplicaId = @OriginRepId AND ShardClock <= @MaxClock";
            
            if (retainBufferTime.HasValue)
            {
                command.CommandText += " AND InsertedAt < @RetainTime";
                var pTime = command.CreateParameter(); 
                pTime.ParameterName = "@RetainTime"; 
                pTime.Value = retainBufferTime.Value.ToUnixTimeMilliseconds();
                command.Parameters.Add(pTime);
            }

            var pShardId = command.CreateParameter(); pShardId.ParameterName = "@ShardId"; command.Parameters.Add(pShardId);
            var pRepId = command.CreateParameter(); pRepId.ParameterName = "@OriginRepId"; command.Parameters.Add(pRepId);
            var pMax = command.CreateParameter(); pMax.ParameterName = "@MaxClock"; command.Parameters.Add(pMax);

            pShardId.Value = shardId;
            foreach (var kvp in globalMinimumVersionVector)
            {
                pRepId.Value = kvp.Key;
                pMax.Value = kvp.Value;
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to asynchronously trim SQLite journal gracefully");
            throw;
        }
        finally
        {
            writeLock.Release();
        }
    }

    private void InitializeDatabase()
    {
        try
        {
            using var connection = new SqliteConnection(connectionString);
            connection.Open();
            
            using var initCommand = connection.CreateCommand();
            initCommand.CommandText = "PRAGMA journal_mode = 'wal'; PRAGMA synchronous = OFF; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -8000; PRAGMA mmap_size = 0; PRAGMA journal_size_limit = 67108864;";
            initCommand.ExecuteNonQuery();

            using var command = connection.CreateCommand();
            command.CommandText = @"
                CREATE TABLE IF NOT EXISTS Documents (
                    DocumentId TEXT PRIMARY KEY,
                    Payload BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS GlobalDvv (
                    ReplicaId TEXT PRIMARY KEY,
                    Payload BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS ClusterState (
                    ReplicaId TEXT PRIMARY KEY,
                    Payload BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS Journal (
                    Id TEXT PRIMARY KEY,
                    DocumentId TEXT NOT NULL,
                    ShardId TEXT NOT NULL,
                    OriginReplicaId TEXT NOT NULL,
                    ShardClock INTEGER NOT NULL,
                    Payload BLOB NOT NULL
                );
                CREATE INDEX IF NOT EXISTS IDX_Journal_Shard_Clock ON Journal(ShardId, ShardClock);
                CREATE INDEX IF NOT EXISTS IDX_Journal_Shard_Origin_Clock ON Journal(ShardId, OriginReplicaId, ShardClock);
            ";
            command.ExecuteNonQuery();
            
            using var checkDocCmd = connection.CreateCommand();
            checkDocCmd.CommandText = "PRAGMA table_info(Documents);";
            using var docReader = checkDocCmd.ExecuteReader();
            bool docHasShardId = false;
            while(docReader.Read())
            {
                if (docReader["name"].ToString() == "ShardId") docHasShardId = true;
            }

            if (!docHasShardId)
            {
                using var alterDocCmd = connection.CreateCommand();
                alterDocCmd.CommandText = "ALTER TABLE Documents ADD COLUMN ShardId TEXT NOT NULL DEFAULT '';";
                alterDocCmd.ExecuteNonQuery();
            }

            // Safely migrate mapping bounds appending InsertedAt tracking explicitly for temporal delays gracefully
            using var checkCmd = connection.CreateCommand();
            checkCmd.CommandText = "PRAGMA table_info(Journal);";
            using var reader = checkCmd.ExecuteReader();
            bool hasInsertedAt = false;
            bool hasShardId = false;
            while(reader.Read())
            {
                var colName = reader["name"].ToString();
                if (colName == "InsertedAt") hasInsertedAt = true;
                if (colName == "ShardId") hasShardId = true;
            }

            if (!hasInsertedAt)
            {
                using var alterCmd = connection.CreateCommand();
                alterCmd.CommandText = "ALTER TABLE Journal ADD COLUMN InsertedAt INTEGER NOT NULL DEFAULT 0;";
                alterCmd.ExecuteNonQuery();
            }

            if (!hasShardId)
            {
                using var alterCmd = connection.CreateCommand();
                alterCmd.CommandText = @"
                    ALTER TABLE Journal ADD COLUMN ShardId TEXT NOT NULL DEFAULT '';
                    ALTER TABLE Journal ADD COLUMN OriginReplicaId TEXT NOT NULL DEFAULT '';
                    ALTER TABLE Journal ADD COLUMN ShardClock INTEGER NOT NULL DEFAULT 0;
                ";
                alterCmd.ExecuteNonQuery();
            }

            using var indexCmd = connection.CreateCommand();
            indexCmd.CommandText = @"
                CREATE INDEX IF NOT EXISTS IDX_Documents_Shard_Doc ON Documents(ShardId, DocumentId);
                CREATE INDEX IF NOT EXISTS IDX_Journal_Shard_Origin_Clock ON Journal(ShardId, OriginReplicaId, ShardClock);
            ";
            indexCmd.ExecuteNonQuery();
        }
        catch (Exception ex)
        {
            logger.LogCritical(ex, "Failed to natively structurally initialize SQLite showcase schema");
            throw;
        }
    }

    private static void AddParameter(SqliteCommand command, string name, object value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value ?? DBNull.Value;
        command.Parameters.Add(parameter);
    }

    private static string ExtractRawDocumentId(string documentId)
    {
        var colonIndex = documentId.IndexOf(':', StringComparison.Ordinal);
        return colonIndex >= 0 && colonIndex < documentId.Length - 1
            ? documentId[(colonIndex + 1)..]
            : documentId;
    }

    private static string SanitizeFileName(string name)
    {
        var invalidChars = Path.GetInvalidFileNameChars();
        return new string(name.Select(ch => invalidChars.Contains(ch) || ch == ':' || ch == '@' ? '_' : ch).ToArray());
    }

    private static string? TryResolveSeedDatabasePath(string currentDbFilePath)
    {
        var configuredSeedPath = Environment.GetEnvironmentVariable("AMA_CRDT_SEED_DB");
        if (!string.IsNullOrWhiteSpace(configuredSeedPath) &&
            !string.Equals(Path.GetFullPath(configuredSeedPath), Path.GetFullPath(currentDbFilePath), StringComparison.OrdinalIgnoreCase) &&
            File.Exists(configuredSeedPath))
        {
            return configuredSeedPath;
        }

        return null;
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        
        if (seedStorage is IDisposable disposableSeed)
        {
            disposableSeed.Dispose();
        }

        writeConnection.Dispose();
        readConnection.Dispose();
        writeLock.Dispose();
        readLock.Dispose();
    }

    private sealed class ReadOnlySqliteSeedStorage : IDistributedCrdtReadOnlyStorage, IDisposable
    {
        private readonly string seedConnectionString;
        private readonly ICrdtSerializer serializer;
        private readonly ILogger logger;
        private readonly SqliteConnection readConnection;
        private readonly SemaphoreSlim readLock = new(1, 1);
        private bool disposed;

        public ReadOnlySqliteSeedStorage(string seedDbFilePath, ICrdtSerializer serializer, ILogger logger)
        {
            this.serializer = serializer;
            this.logger = logger;
            this.seedConnectionString = $"Data Source={seedDbFilePath};Mode=ReadOnly;Pooling=True;Default Timeout=60;";
            this.readConnection = new SqliteConnection(this.seedConnectionString);
            this.readConnection.Open();
        }

        public async Task<ShardVersionVectorMap?> LoadShardVersionVectorMapAsync(string replicaId, CancellationToken cancellationToken = default)
        {
            await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                using var command = readConnection.CreateCommand();
                command.CommandText = "SELECT Payload FROM GlobalDvv WHERE ReplicaId = @RepId UNION ALL SELECT Payload FROM GlobalDvv LIMIT 1";
                AddParameter(command, "@RepId", replicaId);

                var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (result is byte[] bytes)
                {
                    return serializer.DeserializeFromBytes<ShardVersionVectorMap>(bytes);
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to read global DVV from read-only SQLite seed storage.");
            }
            finally
            {
                readLock.Release();
            }

            return null;
        }

        public async Task<ClusterStateSnapshotDto?> LoadClusterStateAsync(string replicaId, CancellationToken cancellationToken = default)
        {
            await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                using var command = readConnection.CreateCommand();
                command.CommandText = "SELECT Payload FROM ClusterState WHERE ReplicaId = @RepId UNION ALL SELECT Payload FROM ClusterState LIMIT 1";
                AddParameter(command, "@RepId", replicaId);

                var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (result is byte[] bytes)
                {
                    return serializer.DeserializeFromBytes<ClusterStateSnapshotDto>(bytes);
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to read cluster state from read-only SQLite seed storage.");
            }
            finally
            {
                readLock.Release();
            }

            return null;
        }

        public async Task<CrdtDocument<TState>?> LoadDocumentAsync<TState>(string shardId, string documentId, CancellationToken cancellationToken = default) where TState : class, new()
        {
            var bytes = await LoadSerializedDocumentAsync(shardId, documentId, cancellationToken).ConfigureAwait(false);
            return bytes is { Length: > 0 } ? serializer.DeserializeFromBytes<CrdtDocument<TState>>(bytes) : null;
        }

        public async Task<CrdtDocument<TState>?> LoadDocumentFromAnyShardAsync<TState>(string documentId, CancellationToken cancellationToken = default) where TState : class, new()
        {
            var bytes = await LoadSerializedDocumentFromAnyShardAsync(documentId, cancellationToken).ConfigureAwait(false);
            return bytes is { Length: > 0 } ? serializer.DeserializeFromBytes<CrdtDocument<TState>>(bytes) : null;
        }

        public async Task<byte[]?> LoadSerializedDocumentAsync(string shardId, string documentId, CancellationToken cancellationToken = default)
        {
            if (string.IsNullOrEmpty(documentId))
            {
                return null;
            }

            await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                using var command = readConnection.CreateCommand();
                command.CommandText = "SELECT Payload FROM Documents WHERE ShardId = @ShardId AND DocumentId = @DocId";
                AddParameter(command, "@ShardId", shardId);
                AddParameter(command, "@DocId", documentId);

                var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (result is byte[] bytes)
                {
                    return bytes;
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to read document '{DocumentId}' from read-only SQLite seed storage.", documentId);
            }
            finally
            {
                readLock.Release();
            }

            return null;
        }

        public async Task<byte[]?> LoadSerializedDocumentFromAnyShardAsync(string documentId, CancellationToken cancellationToken = default)
        {
            if (string.IsNullOrEmpty(documentId))
            {
                return null;
            }

            await readLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                using var command = readConnection.CreateCommand();
                command.CommandText = "SELECT Payload FROM Documents WHERE DocumentId = @DocId LIMIT 1";
                AddParameter(command, "@DocId", documentId);

                var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (result is byte[] bytes)
                {
                    return bytes;
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to read document '{DocumentId}' from any shard in read-only SQLite seed storage.", documentId);
            }
            finally
            {
                readLock.Release();
            }

            return null;
        }

        public async IAsyncEnumerable<JournaledOperation> GetAllJournaledOperationsAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            using var connection = new SqliteConnection(seedConnectionString);
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

            using var command = connection.CreateCommand();
            command.CommandText = "SELECT Payload FROM Journal ORDER BY ShardId, ShardClock ASC";

            using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                if (reader["Payload"] is byte[] bytes)
                {
                    var op = serializer.DeserializeFromBytes<JournaledOperation>(bytes);
                    if (op != null)
                    {
                        yield return op;
                    }
                }
            }
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;

            readConnection.Dispose();
            readLock.Dispose();
        }
    }
}