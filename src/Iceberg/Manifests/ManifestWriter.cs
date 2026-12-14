using System.Globalization;
using Iceberg.Avro;
using Iceberg.Data;
using Iceberg.Encryption;
using Iceberg.IO;
using Iceberg.Types;

namespace Iceberg.Manifests;

/// <summary>Iceberg schemas of manifest and manifest list rows for each format version (field ids per spec).</summary>
public static class ManifestSchemas
{
    private static MapType IntMap(int keyId, int valueId, IcebergType value) => new(keyId, IcebergTypes.Int, valueId, value, true);

    public static StructType DataFileType(int formatVersion, StructType partitionType)
    {
        var fields = new List<NestedField>();
        if (formatVersion >= 2)
        {
            fields.Add(NestedField.Required(134, "content", IcebergTypes.Int));
        }

        fields.AddRange([
            NestedField.Required(100, "file_path", IcebergTypes.String),
            NestedField.Required(101, "file_format", IcebergTypes.String),
            NestedField.Required(102, "partition", partitionType),
            NestedField.Required(103, "record_count", IcebergTypes.Long),
            NestedField.Required(104, "file_size_in_bytes", IcebergTypes.Long),
        ]);
        if (formatVersion == 1)
        {
            fields.Add(NestedField.Required(105, "block_size_in_bytes", IcebergTypes.Long));
        }

        fields.AddRange([
            NestedField.Optional(108, "column_sizes", IntMap(117, 118, IcebergTypes.Long)),
            NestedField.Optional(109, "value_counts", IntMap(119, 120, IcebergTypes.Long)),
            NestedField.Optional(110, "null_value_counts", IntMap(121, 122, IcebergTypes.Long)),
            NestedField.Optional(137, "nan_value_counts", IntMap(138, 139, IcebergTypes.Long)),
            NestedField.Optional(125, "lower_bounds", IntMap(126, 127, IcebergTypes.Binary)),
            NestedField.Optional(128, "upper_bounds", IntMap(129, 130, IcebergTypes.Binary)),
            NestedField.Optional(131, "key_metadata", IcebergTypes.Binary),
            NestedField.Optional(132, "split_offsets", new ListType(133, IcebergTypes.Long, true)),
        ]);
        if (formatVersion >= 2)
        {
            fields.Add(NestedField.Optional(135, "equality_ids", new ListType(136, IcebergTypes.Int, true)));
        }

        fields.Add(NestedField.Optional(140, "sort_order_id", IcebergTypes.Int));
        if (formatVersion >= 3)
        {
            fields.Add(NestedField.Optional(142, "first_row_id", IcebergTypes.Long));
        }

        if (formatVersion >= 2)
        {
            fields.Add(NestedField.Optional(143, "referenced_data_file", IcebergTypes.String));
        }

        if (formatVersion >= 3)
        {
            fields.Add(NestedField.Optional(144, "content_offset", IcebergTypes.Long));
            fields.Add(NestedField.Optional(145, "content_size_in_bytes", IcebergTypes.Long));
        }

        return new StructType(fields);
    }

    public static StructType EntryType(int formatVersion, StructType partitionType)
    {
        var fields = new List<NestedField> { NestedField.Required(0, "status", IcebergTypes.Int) };
        fields.Add(formatVersion == 1
            ? NestedField.Required(1, "snapshot_id", IcebergTypes.Long)
            : NestedField.Optional(1, "snapshot_id", IcebergTypes.Long));
        if (formatVersion >= 2)
        {
            fields.Add(NestedField.Optional(3, "sequence_number", IcebergTypes.Long));
            fields.Add(NestedField.Optional(4, "file_sequence_number", IcebergTypes.Long));
        }

        fields.Add(NestedField.Required(2, "data_file", DataFileType(formatVersion, partitionType)));
        return new StructType(fields);
    }

    public static readonly StructType FieldSummaryType = new(
        NestedField.Required(509, "contains_null", IcebergTypes.Boolean),
        NestedField.Optional(518, "contains_nan", IcebergTypes.Boolean),
        NestedField.Optional(510, "lower_bound", IcebergTypes.Binary),
        NestedField.Optional(511, "upper_bound", IcebergTypes.Binary));

    public static StructType ManifestFileType(int formatVersion)
    {
        var partitions = NestedField.Optional(507, "partitions", new ListType(508, FieldSummaryType, true));
        if (formatVersion == 1)
        {
            return new StructType(
                NestedField.Required(500, "manifest_path", IcebergTypes.String),
                NestedField.Required(501, "manifest_length", IcebergTypes.Long),
                NestedField.Required(502, "partition_spec_id", IcebergTypes.Int),
                NestedField.Required(503, "added_snapshot_id", IcebergTypes.Long),
                NestedField.Optional(504, "added_data_files_count", IcebergTypes.Int),
                NestedField.Optional(505, "existing_data_files_count", IcebergTypes.Int),
                NestedField.Optional(506, "deleted_data_files_count", IcebergTypes.Int),
                partitions,
                NestedField.Optional(512, "added_rows_count", IcebergTypes.Long),
                NestedField.Optional(513, "existing_rows_count", IcebergTypes.Long),
                NestedField.Optional(514, "deleted_rows_count", IcebergTypes.Long),
                NestedField.Optional(519, "key_metadata", IcebergTypes.Binary));
        }

        var fields = new List<NestedField>
        {
            NestedField.Required(500, "manifest_path", IcebergTypes.String),
            NestedField.Required(501, "manifest_length", IcebergTypes.Long),
            NestedField.Required(502, "partition_spec_id", IcebergTypes.Int),
            NestedField.Required(517, "content", IcebergTypes.Int),
            NestedField.Required(515, "sequence_number", IcebergTypes.Long),
            NestedField.Required(516, "min_sequence_number", IcebergTypes.Long),
            NestedField.Required(503, "added_snapshot_id", IcebergTypes.Long),
            NestedField.Required(504, "added_files_count", IcebergTypes.Int),
            NestedField.Required(505, "existing_files_count", IcebergTypes.Int),
            NestedField.Required(506, "deleted_files_count", IcebergTypes.Int),
            NestedField.Required(512, "added_rows_count", IcebergTypes.Long),
            NestedField.Required(513, "existing_rows_count", IcebergTypes.Long),
            NestedField.Required(514, "deleted_rows_count", IcebergTypes.Long),
            partitions,
            NestedField.Optional(519, "key_metadata", IcebergTypes.Binary),
        };
        if (formatVersion >= 3)
        {
            fields.Add(NestedField.Optional(520, "first_row_id", IcebergTypes.Long));
        }

        return new StructType(fields);
    }

    /// <summary>The partition struct type of a spec: result types of its transforms over the schema.</summary>
    public static StructType PartitionType(PartitionSpec spec, IReadOnlyList<Schema> schemas) =>
        new(spec.Fields.Select(f =>
        {
            var source = schemas.Reverse().Select(s => s.FindType(f.SourceId)).FirstOrDefault(t => t is not null);
            return NestedField.Optional(f.FieldId, f.Name, source is null ? IcebergTypes.Unknown : f.Transform.ResultType(source));
        }));
}

/// <summary>
/// Writes one manifest file. New files get status ADDED with null sequence numbers and first_row_id
/// (inherited at read time); carried-over files are EXISTING or DELETED with explicit values.
/// </summary>
public sealed class ManifestWriter : IDisposable
{
    /// <summary>Written for v1's required (deprecated) block_size_in_bytes.</summary>
    public const long DefaultBlockSize = 64L * 1024 * 1024;

    private readonly Stream _stream;
    private readonly IFileIO _io;
    private readonly TableEncryption? _encryption;
    private readonly AvroFormat.AvroAppender _appender;
    private readonly string _location;
    private readonly int _formatVersion;
    private readonly PartitionSpec _spec;
    private readonly long? _snapshotId;
    private readonly ManifestContent _content;
    private readonly StructType _partitionType;
    private readonly StructType _entryType;
    private readonly PartitionSummary _summary;
    private int _added, _existing, _deleted;
    private long _addedRows, _existingRows, _deletedRows;
    private long? _minSequence;
    private ManifestFile? _result;

    public ManifestWriter(IFileIO io, string location, int formatVersion, PartitionSpec spec, Schema schema, IReadOnlyList<Schema> allSchemas,
        long? snapshotId, ManifestContent content = ManifestContent.Data, string codec = "deflate", TableEncryption? encryption = null)
    {
        _io = io;
        _encryption = encryption;
        ValidationException.Check(formatVersion >= 2 || content == ManifestContent.Data, "v1 manifests can only track data files");
        _location = location;
        _formatVersion = formatVersion;
        _spec = spec;
        _snapshotId = snapshotId;
        _content = content;
        _partitionType = ManifestSchemas.PartitionType(spec, allSchemas.Count > 0 ? allSchemas : [schema]);
        _entryType = ManifestSchemas.EntryType(formatVersion, _partitionType);
        _summary = new PartitionSummary(_partitionType);

        var metadata = new Dictionary<string, string>
        {
            ["schema"] = schema.ToJson(),
            ["schema-id"] = schema.SchemaId.ToString(CultureInfo.InvariantCulture),
            ["partition-spec"] = PartitionFieldsJson(spec),
            ["partition-spec-id"] = spec.SpecId.ToString(CultureInfo.InvariantCulture),
            ["format-version"] = formatVersion.ToString(CultureInfo.InvariantCulture),
        };
        if (formatVersion >= 2)
        {
            metadata["content"] = content == ManifestContent.Data ? "data" : "deletes";
        }

        // Encrypted manifests are buffered, then written as one AGS1 stream on close.
        _stream = encryption is null ? io.Create(location) : new MemoryStream();
        var options = new WriteOptions { Properties = new Dictionary<string, string> { [AvroFormat.CodecProperty] = codec } };
        _appender = new AvroFormat.AvroAppender(_stream, new Schema(0, _entryType.Fields), options, metadata, "manifest_entry", collectMetrics: false);
    }

    private static string PartitionFieldsJson(PartitionSpec spec)
    {
        using var buffer = new MemoryStream();
        using (var w = new System.Text.Json.Utf8JsonWriter(buffer, Json.JsonUtil.WriterOptions))
        {
            spec.WriteFields(w, null);
        }

        return System.Text.Encoding.UTF8.GetString(buffer.ToArray());
    }

    /// <summary>Adds a new file. Leave <paramref name="dataSequenceNumber"/> null to inherit the commit's.</summary>
    public void Add(DataFile file, long? dataSequenceNumber = null)
    {
        _added++;
        _addedRows += file.RecordCount;
        // A file that inherits the commit's sequence number never lowers the minimum: every sequence
        // number already assigned is older than the one this commit will get.
        if (dataSequenceNumber is { } seq)
        {
            TrackSequence(seq);
        }

        // New data files never carry a first_row_id: it is assigned through inheritance.
        Write(ManifestEntryStatus.Added, _snapshotId, dataSequenceNumber, null, file with { FirstRowId = null });
    }

    /// <summary>Carries an existing live file into this manifest (its ids and sequence numbers are preserved).</summary>
    public void Existing(ManifestEntry entry)
    {
        _existing++;
        _existingRows += entry.DataFile.RecordCount;
        TrackSequence(entry.SequenceNumber ?? 0);
        Write(ManifestEntryStatus.Existing, entry.SnapshotId, entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
    }

    /// <summary>Records that a file was removed by this manifest's snapshot.</summary>
    public void Delete(ManifestEntry entry)
    {
        _deleted++;
        _deletedRows += entry.DataFile.RecordCount;
        Write(ManifestEntryStatus.Deleted, _snapshotId, entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
    }

    private void TrackSequence(long seq) => _minSequence = _minSequence is null ? seq : Math.Min(_minSequence.Value, seq);

    private void Write(ManifestEntryStatus status, long? snapshotId, long? dataSeq, long? fileSeq, DataFile file)
    {
        ValidationException.Check(_formatVersion >= 2 || file.Content == FileContent.Data, "v1 manifests can only track data files");
        ValidationException.Check(file.SpecId == _spec.SpecId, $"File {file.FilePath} uses spec {file.SpecId}, manifest uses {_spec.SpecId}");
        ValidationException.Check((_content == ManifestContent.Data) == (file.Content == FileContent.Data),
            $"Cannot write a {file.Content} file into a {_content} manifest");
        if (_formatVersion == 1)
        {
            ValidationException.Check(snapshotId is not null, "v1 manifest entries require a snapshot id");
        }

        _summary.Update(file.Partition);
        var values = new List<object?> { (int)status, snapshotId };
        if (_formatVersion >= 2)
        {
            values.Add(dataSeq);
            values.Add(fileSeq);
        }

        values.Add(DataFileRecord(file));
        _appender.Add(new Record(_entryType, [.. values]));
    }

    private Record DataFileRecord(DataFile f)
    {
        var type = (StructType)_entryType.Fields[^1].Type;
        var partition = new Record(_partitionType, f.Partition.Values.ToArray());
        var values = new List<object?>();
        if (_formatVersion >= 2)
        {
            values.Add((int)f.Content);
        }

        values.AddRange([f.FilePath, f.FileFormat, partition, f.RecordCount, f.FileSizeInBytes]);
        if (_formatVersion == 1)
        {
            values.Add(DefaultBlockSize);
        }

        values.AddRange([f.ColumnSizes, f.ValueCounts, f.NullValueCounts, f.NanValueCounts, f.LowerBounds, f.UpperBounds,
            f.KeyMetadata, f.SplitOffsets?.Cast<object?>().ToList()]);
        if (_formatVersion >= 2)
        {
            values.Add(f.EqualityIds?.Cast<object?>().ToList());
        }

        values.Add(f.Content == FileContent.PositionDeletes ? null : f.SortOrderId);
        if (_formatVersion >= 3)
        {
            values.Add(f.Content == FileContent.Data ? f.FirstRowId : null);
        }

        if (_formatVersion >= 2)
        {
            values.Add(f.ReferencedDataFile);
        }

        if (_formatVersion >= 3)
        {
            values.Add(f.ContentOffset);
            values.Add(f.ContentSizeInBytes);
        }

        return new Record(type, [.. values]);
    }

    public long Length => _appender.Length;

    /// <summary>Finishes the file and returns its manifest list entry (sequence numbers unassigned for new files).</summary>
    public ManifestFile Close()
    {
        if (_result is not null)
        {
            return _result;
        }

        _appender.Close();
        _stream.Flush();
        var length = _stream.CanSeek ? _stream.Length : 0;
        byte[]? keyMetadata = null;
        if (_encryption is not null)
        {
            (length, keyMetadata) = EncryptedFiles.Write(_io, _location, ((MemoryStream)_stream).ToArray(), _encryption);
        }

        _appender.Dispose();
        _stream.Dispose();
        _result = new ManifestFile
        {
            ManifestPath = _location,
            ManifestLength = length,
            PartitionSpecId = _spec.SpecId,
            Content = _content,
            SequenceNumber = ManifestFile.Unassigned,
            // Unassigned only when no live entry carries a sequence number; the manifest list then assigns the commit's.
            MinSequenceNumber = _minSequence ?? ManifestFile.Unassigned,
            AddedSnapshotId = _snapshotId,
            AddedFilesCount = _added,
            ExistingFilesCount = _existing,
            DeletedFilesCount = _deleted,
            AddedRowsCount = _addedRows,
            ExistingRowsCount = _existingRows,
            DeletedRowsCount = _deletedRows,
            Partitions = _summary.Summaries(),
            KeyMetadata = keyMetadata,
            FirstRowId = null,
        };
        return _result;
    }

    public void Dispose() => Close();
}

/// <summary>Accumulates the per-partition-field summaries stored in manifest lists.</summary>
internal sealed class PartitionSummary(StructType partitionType)
{
    private readonly bool[] _containsNull = new bool[partitionType.Fields.Count];
    private readonly bool[] _containsNan = new bool[partitionType.Fields.Count];
    private readonly object?[] _lower = new object?[partitionType.Fields.Count];
    private readonly object?[] _upper = new object?[partitionType.Fields.Count];

    public void Update(PartitionData partition)
    {
        for (var i = 0; i < _lower.Length && i < partition.Count; i++)
        {
            var type = partitionType.Fields[i].Type;
            var v = partition[i];
            if (v is null)
            {
                _containsNull[i] = true;
            }
            else if (v is double d && double.IsNaN(d) || v is float f && float.IsNaN(f))
            {
                _containsNan[i] = true;
            }
            else if (type.TypeId != TypeId.Unknown)
            {
                if (_lower[i] is null || Compare(type, v, _lower[i]!) < 0)
                {
                    _lower[i] = v;
                }

                if (_upper[i] is null || Compare(type, v, _upper[i]!) > 0)
                {
                    _upper[i] = v;
                }
            }
        }
    }

    private static int Compare(IcebergType type, object a, object b)
    {
        var c = Values.Compare(type, a, b);
        if (c == 0 && type.TypeId is TypeId.Float or TypeId.Double)
        {
            // -0.0 sorts before +0.0 in bounds.
            return double.IsNegative(Convert.ToDouble(b, CultureInfo.InvariantCulture)).CompareTo(double.IsNegative(Convert.ToDouble(a, CultureInfo.InvariantCulture)));
        }

        return c;
    }

    public IReadOnlyList<PartitionFieldSummary> Summaries() => Enumerable.Range(0, _lower.Length).Select(i =>
    {
        var type = partitionType.Fields[i].Type;
        bool? nan = type.TypeId is TypeId.Float or TypeId.Double ? _containsNan[i] : false;
        return new PartitionFieldSummary(
            _containsNull[i], nan,
            _lower[i] is null ? null : Conversions.ToBytes(type, _lower[i]!),
            _upper[i] is null ? null : Conversions.ToBytes(type, _upper[i]!));
    }).ToList();
}

/// <summary>Writes manifest lists (snapshot root files), assigning commit-time values to new manifests.</summary>
public static class ManifestListWriter
{
    /// <summary>
    /// Writes the list. Manifests with unassigned sequence numbers get <paramref name="sequenceNumber"/>;
    /// in v3, data manifests without a first_row_id are assigned one starting at <paramref name="firstRowId"/>.
    /// </summary>
    /// <returns>The manifests as written, and the next unassigned row id (v3).</returns>
    public static (IReadOnlyList<ManifestFile> Manifests, long? NextRowId, EncryptedKey? Key) Write(
        IFileIO io, string location, int formatVersion, long snapshotId, long? parentSnapshotId, long sequenceNumber,
        long? firstRowId, IEnumerable<ManifestFile> manifests, string codec = "deflate", TableEncryption? encryption = null)
    {
        var written = new List<ManifestFile>();
        var nextRowId = firstRowId;
        foreach (var m in manifests)
        {
            var assigned = m with
            {
                SequenceNumber = m.SequenceNumber == ManifestFile.Unassigned ? sequenceNumber : m.SequenceNumber,
                MinSequenceNumber = m.MinSequenceNumber == ManifestFile.Unassigned ? sequenceNumber : m.MinSequenceNumber,
                AddedSnapshotId = m.AddedSnapshotId ?? snapshotId,
            };

            if (formatVersion >= 3 && assigned.Content == ManifestContent.Data && assigned.FirstRowId is null && nextRowId is { } next)
            {
                assigned = assigned with { FirstRowId = next };
                nextRowId = next + (assigned.AddedRowsCount ?? 0) + (assigned.ExistingRowsCount ?? 0);
            }
            else if (assigned.Content == ManifestContent.Deletes || formatVersion < 3)
            {
                assigned = assigned with { FirstRowId = null };
            }

            if (formatVersion == 1)
            {
                assigned = assigned with { SequenceNumber = 0, MinSequenceNumber = 0 };
            }

            written.Add(assigned);
        }

        var metadata = new Dictionary<string, string>
        {
            ["snapshot-id"] = snapshotId.ToString(CultureInfo.InvariantCulture),
            ["parent-snapshot-id"] = parentSnapshotId?.ToString(CultureInfo.InvariantCulture) ?? "null",
            ["format-version"] = formatVersion.ToString(CultureInfo.InvariantCulture),
        };
        if (formatVersion >= 2)
        {
            metadata["sequence-number"] = sequenceNumber.ToString(CultureInfo.InvariantCulture);
        }

        if (formatVersion >= 3 && firstRowId is { } frid)
        {
            metadata["first-row-id"] = frid.ToString(CultureInfo.InvariantCulture);
        }

        var type = ManifestSchemas.ManifestFileType(formatVersion);
        using var stream = new MemoryStream();
        var options = new WriteOptions { Properties = new Dictionary<string, string> { [AvroFormat.CodecProperty] = codec } };
        using (var appender = new AvroFormat.AvroAppender(stream, new Schema(0, type.Fields), options, metadata, "manifest_file", collectMetrics: false))
        {
            foreach (var m in written)
            {
                appender.Add(new Record(type, [.. ToRow(m, formatVersion)]));
            }
        }

        // An encrypted manifest list's key is wrapped by the table master key and tracked in table metadata.
        var (_, keyMetadata) = EncryptedFiles.Write(io, location, stream.ToArray(), encryption);
        var key = keyMetadata is null ? null : encryption!.Wrap(StandardKeyMetadata.Parse(keyMetadata));
        return (written, nextRowId, key);
    }

    private static List<object?> ToRow(ManifestFile m, int formatVersion)
    {
        var partitions = m.Partitions?.Select(p => (object?)new Record(ManifestSchemas.FieldSummaryType, p.ContainsNull, p.ContainsNan, p.LowerBound, p.UpperBound)).ToList();
        if (formatVersion == 1)
        {
            return [m.ManifestPath, m.ManifestLength, m.PartitionSpecId, m.AddedSnapshotId, m.AddedFilesCount, m.ExistingFilesCount,
                m.DeletedFilesCount, partitions, m.AddedRowsCount, m.ExistingRowsCount, m.DeletedRowsCount, m.KeyMetadata];
        }

        var row = new List<object?>
        {
            m.ManifestPath, m.ManifestLength, m.PartitionSpecId, (int)m.Content, m.SequenceNumber, m.MinSequenceNumber,
            m.AddedSnapshotId, m.AddedFilesCount ?? 0, m.ExistingFilesCount ?? 0, m.DeletedFilesCount ?? 0,
            m.AddedRowsCount ?? 0L, m.ExistingRowsCount ?? 0L, m.DeletedRowsCount ?? 0L, partitions, m.KeyMetadata,
        };
        if (formatVersion >= 3)
        {
            row.Add(m.FirstRowId);
        }

        return row;
    }
}
