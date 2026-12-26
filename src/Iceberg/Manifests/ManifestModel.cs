using Iceberg.Types;

namespace Iceberg.Manifests;

public enum ManifestContent
{
    Data = 0,
    Deletes = 1,
}

public enum FileContent
{
    Data = 0,
    PositionDeletes = 1,
    EqualityDeletes = 2,
}

public enum ManifestEntryStatus
{
    Existing = 0,
    Added = 1,
    Deleted = 2,
}

/// <summary>Bounds and null/NaN flags for one partition field across all files of a manifest.</summary>
public sealed record PartitionFieldSummary(bool ContainsNull, bool? ContainsNan, byte[]? LowerBound, byte[]? UpperBound);

/// <summary>An entry of a manifest list: one manifest file and its summary statistics.</summary>
public sealed record ManifestFile
{
    /// <summary>Marks a sequence number or first row id that is assigned when the manifest list is written.</summary>
    public const long Unassigned = -1;

    public required string ManifestPath { get; init; }
    public long ManifestLength { get; init; }

    /// <summary>Spec id; -1 when unknown (v1 snapshots that embed manifest paths), resolved from the file.</summary>
    public int PartitionSpecId { get; init; }

    public ManifestContent Content { get; init; } = ManifestContent.Data;
    public long SequenceNumber { get; init; }
    public long MinSequenceNumber { get; init; }
    public long? AddedSnapshotId { get; init; }
    public int? AddedFilesCount { get; init; }
    public int? ExistingFilesCount { get; init; }
    public int? DeletedFilesCount { get; init; }
    public long? AddedRowsCount { get; init; }
    public long? ExistingRowsCount { get; init; }
    public long? DeletedRowsCount { get; init; }
    public IReadOnlyList<PartitionFieldSummary>? Partitions { get; init; }
    public byte[]? KeyMetadata { get; init; }

    /// <summary>v3 row lineage: first row id assigned to rows added by this manifest.</summary>
    public long? FirstRowId { get; init; }

    public bool HasAddedFiles => AddedFilesCount is null or > 0;
    public bool HasExistingFiles => ExistingFilesCount is null or > 0;

    public override string ToString() => $"{Content} manifest {ManifestPath} (spec {PartitionSpecId}, seq {SequenceNumber})";
}

/// <summary>A partition tuple: one value per field of the partition spec, in spec order.</summary>
public sealed class PartitionData : IEquatable<PartitionData>
{
    public PartitionData(StructType type, IReadOnlyList<object?> values)
    {
        ValidationException.Check(type.Fields.Count == values.Count,
            $"Partition tuple has {values.Count} values but the partition type has {type.Fields.Count} fields");
        Type = type;
        Values = values;
    }

    public static PartitionData Empty { get; } = new(new StructType(), []);

    public StructType Type { get; }
    public IReadOnlyList<object?> Values { get; }
    public int Count => Values.Count;

    public object? this[int position] => Values[position];

    public object? GetByFieldId(int fieldId)
    {
        for (var i = 0; i < Type.Fields.Count; i++)
        {
            if (Type.Fields[i].Id == fieldId)
            {
                return Values[i];
            }
        }

        return null;
    }

    public bool Equals(PartitionData? other)
    {
        if (other is null || other.Values.Count != Values.Count)
        {
            return false;
        }

        for (var i = 0; i < Values.Count; i++)
        {
            var (a, b) = (Values[i], other.Values[i]);
            var equal = (a, b) switch
            {
                (null, null) => true,
                (null, _) or (_, null) => false,
                (byte[] x, byte[] y) => x.AsSpan().SequenceEqual(y),
                _ => a.Equals(b),
            };
            if (!equal)
            {
                return false;
            }
        }

        return true;
    }

    public override bool Equals(object? obj) => obj is PartitionData p && Equals(p);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        foreach (var v in Values)
        {
            hash.Add(v is byte[] b ? Convert.ToHexString(b) : v);
        }

        return hash.ToHashCode();
    }

    public override string ToString() =>
        "{" + string.Join(", ", Type.Fields.Select((f, i) => $"{f.Name}={Iceberg.Values.ToHumanString(f.Type, Values[i])}")) + "}";
}

// A Puffin file may contain several independently tracked deletion vectors.
internal readonly record struct ContentFileId(string Path, long? Offset = null, long? Size = null);

/// <summary>A data or delete file tracked by a manifest, with its column-level metrics.</summary>
public sealed record DataFile
{
    public FileContent Content { get; init; } = FileContent.Data;
    public required string FilePath { get; init; }
    public required string FileFormat { get; init; }
    public required int SpecId { get; init; }
    public required PartitionData Partition { get; init; }
    public required long RecordCount { get; init; }
    public required long FileSizeInBytes { get; init; }
    public IReadOnlyDictionary<int, long>? ColumnSizes { get; init; }
    public IReadOnlyDictionary<int, long>? ValueCounts { get; init; }
    public IReadOnlyDictionary<int, long>? NullValueCounts { get; init; }
    public IReadOnlyDictionary<int, long>? NanValueCounts { get; init; }
    public IReadOnlyDictionary<int, byte[]>? LowerBounds { get; init; }
    public IReadOnlyDictionary<int, byte[]>? UpperBounds { get; init; }
    public byte[]? KeyMetadata { get; init; }
    public IReadOnlyList<long>? SplitOffsets { get; init; }
    public IReadOnlyList<int>? EqualityIds { get; init; }
    public int? SortOrderId { get; init; }
    public long? FirstRowId { get; init; }

    /// <summary>For position deletes and deletion vectors: the single data file they apply to.</summary>
    public string? ReferencedDataFile { get; init; }

    public long? ContentOffset { get; init; }
    public long? ContentSizeInBytes { get; init; }

    /// <summary>Data sequence number, after inheritance from the manifest.</summary>
    public long? DataSequenceNumber { get; init; }

    /// <summary>File sequence number, after inheritance from the manifest.</summary>
    public long? FileSequenceNumber { get; init; }

    public bool IsDeletionVector => Content == FileContent.PositionDeletes && string.Equals(FileFormat, "PUFFIN", StringComparison.OrdinalIgnoreCase);

    internal ContentFileId Identity => IsDeletionVector ? new(FilePath, ContentOffset, ContentSizeInBytes) : new(FilePath);

    public override string ToString() => $"{Content} {FileFormat} {FilePath} ({RecordCount} records, {FileSizeInBytes} bytes)";
}

/// <summary>A row of a manifest: a file plus its status and the snapshot/sequence numbers that track it.</summary>
public sealed record ManifestEntry
{
    public required ManifestEntryStatus Status { get; init; }
    public long? SnapshotId { get; init; }
    public long? SequenceNumber { get; init; }
    public long? FileSequenceNumber { get; init; }
    public required DataFile DataFile { get; init; }

    public bool IsLive => Status != ManifestEntryStatus.Deleted;
}
