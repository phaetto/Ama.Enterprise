namespace Ama.Enterprise.CRDT.Distributed.TableStorage.Models;

/// <summary>
/// Configuration structure holding Azure Table Storage endpoints and table bindings.
/// </summary>
public sealed class TableStorageCrdtOptions
{
    /// <summary>
    /// Gets or sets the Azure Table Storage connection string used to authenticate the client.
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the target table name where distributed CRDT state and journal structures reside.
    /// </summary>
    public string TableName { get; set; } = "DistributedCrdtStorage";

    /// <summary>
    /// Gets or sets a value indicating whether to use binary serialization for storage payloads.
    /// When true, a registered binary <see cref="Ama.CRDT.Services.Serialization.ICrdtSerializer"/> (like MessagePack) will be used.
    /// When false, the default <see cref="Ama.CRDT.Services.Serialization.JsonCrdtSerializer"/> is utilized allowing for human-readable rows.
    /// </summary>
    public bool UseBinarySerialization { get; set; }

    /// <summary>
    /// Gets or sets an optional read-only seed Azure Table Storage connection string used to hydrate a new node
    /// when the primary table is empty. When omitted but <see cref="SeedTableName"/> or <see cref="SeedReplicaId"/> is configured,
    /// <see cref="ConnectionString"/> is used.
    /// </summary>
    public string? SeedConnectionString { get; set; }

    /// <summary>
    /// Gets or sets an optional read-only seed table name used to hydrate a new node when the primary table is empty.
    /// When omitted but <see cref="SeedConnectionString"/> or <see cref="SeedReplicaId"/> is configured, <see cref="TableName"/> is used.
    /// </summary>
    public string? SeedTableName { get; set; }

    /// <summary>
    /// Gets or sets an optional source replica identifier in the seed table from which to hydrate documents, version vectors, and journals
    /// when bootstrapping a brand-new node with a different local replica ID.
    /// </summary>
    public string? SeedReplicaId { get; set; }
}