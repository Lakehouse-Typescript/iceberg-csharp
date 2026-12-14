using Iceberg.Updates;

namespace Iceberg;

/// <summary>
/// The contents of a table metadata file (<c>vN.metadata.json</c>): schemas, partition specs,
/// sort orders, snapshots, refs, and properties. Instances are immutable.
/// </summary>
public sealed class TableMetadata
{
    public const int SupportedFormatVersionMax = 3;

    public required int FormatVersion { get; init; }
    public Guid? TableUuid { get; init; }
    public required string Location { get; init; }
    public long LastSequenceNumber { get; init; }
    public required long LastUpdatedMs { get; init; }
    public required int LastColumnId { get; init; }

    public required IReadOnlyList<Schema> Schemas { get; init; }
    public required int CurrentSchemaId { get; init; }

    public required IReadOnlyList<PartitionSpec> PartitionSpecs { get; init; }
    public required int DefaultSpecId { get; init; }
    public required int LastPartitionId { get; init; }

    public required IReadOnlyList<SortOrder> SortOrders { get; init; }
    public required int DefaultSortOrderId { get; init; }

    public IReadOnlyDictionary<string, string> Properties { get; init; } = new Dictionary<string, string>();
    public long? CurrentSnapshotId { get; init; }
    public IReadOnlyList<Snapshot> Snapshots { get; init; } = [];
    public IReadOnlyDictionary<string, SnapshotRef> Refs { get; init; } = new Dictionary<string, SnapshotRef>();
    public IReadOnlyList<SnapshotLogEntry> SnapshotLog { get; init; } = [];
    public IReadOnlyList<MetadataLogEntry> MetadataLog { get; init; } = [];

    /// <summary>v3 row lineage: the next row id to assign.</summary>
    public long? NextRowId { get; init; }

    /// <summary>Table statistics (Puffin) files, at most one per snapshot.</summary>
    public IReadOnlyList<StatisticsFile> Statistics { get; init; } = [];

    /// <summary>Partition statistics files, at most one per snapshot.</summary>
    public IReadOnlyList<PartitionStatisticsFile> PartitionStatistics { get; init; } = [];

    /// <summary>v3 encryption keys.</summary>
    public IReadOnlyList<EncryptedKey> EncryptionKeys { get; init; } = [];

    internal IReadOnlyList<MetadataUpdate> Changes { get; init; } = [];

    /// <summary>Properties the metadata builder maintains.</summary>
    public const string PreviousVersionsMaxProperty = "write.metadata.previous-versions-max";
    public const string DeleteAfterCommitProperty = "write.metadata.delete-after-commit.enabled";
    public const string FormatVersionProperty = "format-version";

    public Schema CurrentSchema => SchemaById(CurrentSchemaId)!;
    public PartitionSpec Spec => SpecById(DefaultSpecId)!;
    public SortOrder SortOrder => SortOrderById(DefaultSortOrderId)!;

    public Schema? SchemaById(int id) => Schemas.FirstOrDefault(s => s.SchemaId == id);
    public PartitionSpec? SpecById(int id) => PartitionSpecs.FirstOrDefault(s => s.SpecId == id);
    public SortOrder? SortOrderById(int id) => SortOrders.FirstOrDefault(s => s.OrderId == id);
    public Snapshot? SnapshotById(long id) => Snapshots.FirstOrDefault(s => s.SnapshotId == id);

    public Snapshot? CurrentSnapshot => CurrentSnapshotId is { } id ? SnapshotById(id) : null;

    /// <summary>Resolves a branch or tag name to its snapshot.</summary>
    public Snapshot? SnapshotByRef(string name) =>
        Refs.TryGetValue(name, out var r) ? SnapshotById(r.SnapshotId)
        : name == SnapshotRef.MainBranch ? CurrentSnapshot
        : null;

    /// <summary>The snapshot that was current at <paramref name="timestampMs"/>, using the snapshot log.</summary>
    public Snapshot? SnapshotAsOf(long timestampMs)
    {
        long? id = null;
        foreach (var entry in SnapshotLog)
        {
            if (entry.TimestampMs <= timestampMs)
            {
                id = entry.SnapshotId;
            }
        }

        return id is null ? null : SnapshotById(id.Value);
    }

    /// <summary>Walks parent pointers from <paramref name="snapshot"/> back to the oldest retained ancestor.</summary>
    public IEnumerable<Snapshot> Ancestors(Snapshot snapshot)
    {
        var seen = new HashSet<long>();
        for (Snapshot? s = snapshot; s is not null && seen.Add(s.SnapshotId); s = s.ParentSnapshotId is { } p ? SnapshotById(p) : null)
        {
            yield return s;
        }
    }

    /// <summary>The schema a snapshot was written with (falls back to the current schema).</summary>
    public Schema SchemaFor(Snapshot? snapshot) =>
        snapshot?.SchemaId is { } id && SchemaById(id) is { } schema ? schema : CurrentSchema;

    public string? Property(string key) => Properties.GetValueOrDefault(key);
}
