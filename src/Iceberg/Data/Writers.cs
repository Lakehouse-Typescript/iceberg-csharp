using System.Globalization;
using Iceberg.Catalog;
using Iceberg.Encryption;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Types;

namespace Iceberg.Data;

/// <summary>Reads/writes deletion vectors; registered by the Puffin module (keeps core free of the dependency).</summary>
public interface IDeletionVectorCodec
{
    /// <summary>Reads the DV a delete-file entry points to (Puffin file + content offset/size).</summary>
    IReadOnlySet<long> Read(IFileIO io, DataFile deletionVector);

    /// <summary>Writes one Puffin file holding a DV per referenced data file; returns the manifest entries.</summary>
    IReadOnlyList<DataFile> Write(IFileIO io, string location, IReadOnlyDictionary<DataFile, IReadOnlySet<long>> deletesByDataFile);
}

public static class DeletionVectors
{
    public static IDeletionVectorCodec? Codec { get; set; }

    internal static IDeletionVectorCodec Required
    {
        get
        {
            if (Codec is null)
            {
                Modules.EnsureLoaded();
            }

            return Codec ?? throw new NotSupportedException("No deletion vector codec registered; reference the Iceberg.Puffin module");
        }
    }
}

/// <summary>Computes partition tuples for rows.</summary>
public static class PartitionKeys
{
    /// <summary>Accessors from field id to value, through nested (non-repeated) structs.</summary>
    public static Dictionary<int, Func<Record, object?>> Accessors(StructType type)
    {
        var result = new Dictionary<int, Func<Record, object?>>();
        void Walk(StructType s, Func<Record, Record?> parent)
        {
            for (var i = 0; i < s.Fields.Count; i++)
            {
                var pos = i;
                var f = s.Fields[i];
                object? Get(Record r) => parent(r) is { } p ? p[pos] : null;
                result[f.Id] = Get;
                if (f.Type is StructType child)
                {
                    Walk(child, r => Get(r) as Record);
                }
            }
        }

        Walk(type, r => r);
        return result;
    }

    public static PartitionData Of(PartitionSpec spec, StructType partitionType, Schema schema, Dictionary<int, Func<Record, object?>> accessors, Record row)
    {
        if (spec.Fields.Count == 0)
        {
            return PartitionData.Empty;
        }

        var values = new object?[spec.Fields.Count];
        for (var i = 0; i < spec.Fields.Count; i++)
        {
            var f = spec.Fields[i];
            var source = schema.FindType(f.SourceId) ?? throw new ValidationException($"Missing partition source column {f.SourceId}");
            values[i] = f.Transform.Apply(source, accessors[f.SourceId](row));
        }

        return new PartitionData(partitionType, values);
    }
}

/// <summary>
/// Computes the partition tuples of rows for one spec, resolving source columns once. The tuple it returns is
/// reused for the next row: callers copy it (<see cref="Detach"/>) before keeping it.
/// </summary>
internal sealed class PartitionKeyBuilder
{
    private readonly PartitionSpec _spec;
    private readonly StructType _partitionType;
    private readonly Schema _schema;
    private readonly Dictionary<int, Func<Record, object?>> _accessors;
    private readonly object?[] _values;
    private readonly PartitionData _probe;
    private (Transforms.Transform Transform, IcebergType Source, Func<Record, object?> Get)[]? _fields;

    public PartitionKeyBuilder(PartitionSpec spec, StructType partitionType, Schema schema, Dictionary<int, Func<Record, object?>> accessors)
    {
        _spec = spec;
        _partitionType = partitionType;
        _schema = schema;
        _accessors = accessors;
        _values = new object?[spec.Fields.Count];
        _probe = spec.Fields.Count == 0 ? PartitionData.Empty : new PartitionData(partitionType, _values);
    }

    /// <summary>The partition of <paramref name="row"/>, valid until the next call.</summary>
    public PartitionData Of(Record row)
    {
        var fields = _fields ??= Resolve();
        var values = _values;
        for (var i = 0; i < fields.Length; i++)
        {
            ref readonly var f = ref fields[i];
            values[i] = f.Transform.Apply(f.Source, f.Get(row));
        }

        return _probe;
    }

    /// <summary>A copy of the current tuple that later rows do not change.</summary>
    public PartitionData Detach() =>
        _values.Length == 0 ? PartitionData.Empty : new PartitionData(_partitionType, (object?[])_values.Clone());

    // Resolved on first use, so an unusable spec is reported by the first write as before.
    private (Transforms.Transform, IcebergType, Func<Record, object?>)[] Resolve()
    {
        var fields = new (Transforms.Transform, IcebergType, Func<Record, object?>)[_spec.Fields.Count];
        for (var i = 0; i < fields.Length; i++)
        {
            var f = _spec.Fields[i];
            var source = _schema.FindType(f.SourceId) ?? throw new ValidationException($"Missing partition source column {f.SourceId}");
            fields[i] = (f.Transform, source, _accessors[f.SourceId]);
        }

        return fields;
    }
}

/// <summary>
/// Writes rows to data files of a table: routes each row to its partition (fanout), rolls files at
/// <c>write.target-file-size-bytes</c>, and returns <see cref="DataFile"/>s ready to commit.
/// </summary>
public sealed class TableWriter : IDisposable
{
    private readonly Table _table;
    private readonly TableMetadata _metadata;
    private readonly Schema _schema;
    private readonly PartitionSpec _spec;
    private readonly StructType _partitionType;
    private readonly IFileFormat _format;
    private readonly WriteOptions _options;
    private readonly long _targetSize;
    private readonly LocationProvider _locations;
    private readonly PartitionKeyBuilder _partitions;
    private readonly Dictionary<PartitionData, OpenFile> _open = [];
    private readonly List<DataFile> _completed = [];
    private readonly int _sortOrderId;
    private readonly TableEncryption? _encryption;
    private int _fileCount;

    private sealed record OpenFile(string Location, Stream Stream, IFileAppender Appender, PartitionData Partition)
    {
        /// <summary>Rows buffered for sorting (null when the table is unsorted and rows stream straight through).</summary>
        public List<Record>? Buffer { get; init; }

        /// <summary>The key of a natively encrypted file.</summary>
        public StandardKeyMetadata? NativeKey { get; init; }
    }

    private readonly Comparison<Record>? _sort;
    private readonly int _sortBufferRows;

    /// <param name="format">AVRO, PARQUET, or ORC (default: the table's <c>write.format.default</c>, else PARQUET).</param>
    /// <param name="writeLineage">Also write <c>_row_id</c> and <c>_last_updated_sequence_number</c> (v3: when rewriting existing rows).</param>
    public TableWriter(Table table, string? format = null, bool writeLineage = false)
    {
        _table = table;
        _metadata = table.Metadata;
        _schema = writeLineage
            ? new Schema(_metadata.CurrentSchemaId, [.. _metadata.CurrentSchema.Columns, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber], _metadata.CurrentSchema.IdentifierFieldIds)
            : _metadata.CurrentSchema;
        _spec = _metadata.Spec;
        _partitionType = ManifestSchemas.PartitionType(_spec, _metadata.Schemas);
        _format = FileFormats.Get(format ?? _metadata.Properties.GetValueOrDefault("write.format.default", "parquet"));
        _options = new WriteOptions
        {
            Metrics = MetricsConfig.FromProperties(_metadata.Properties, _schema, _metadata.SortOrder),
            Properties = _metadata.Properties,
        };
        _targetSize = long.Parse(_metadata.Properties.GetValueOrDefault("write.target-file-size-bytes", (512L * 1024 * 1024).ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);
        _locations = new LocationProvider(_metadata);
        _partitions = new PartitionKeyBuilder(_spec, _partitionType, _schema, PartitionKeys.Accessors(_schema.AsStruct));
        // Files claim the table's sort order only when rows are actually sorted, which requires buffering them.
        var order = _metadata.SortOrder;
        _sort = order.IsUnsorted ? null : SortOrders.Comparer(order, _schema);
        _sortOrderId = order.IsUnsorted ? SortOrder.UnsortedOrderId : order.OrderId;
        _sortBufferRows = int.Parse(_metadata.Properties.GetValueOrDefault("write.sort.buffer-rows", "1000000"), CultureInfo.InvariantCulture);
        _encryption = TableEncryption.For(_metadata);
    }

    public Schema Schema => _schema;

    /// <summary>A new row for the table's schema with every field set to its v3 <c>write-default</c>.</summary>
    public Record NewRecord() => Records.WithWriteDefaults(_schema.AsStruct);

    public void Write(Record row)
    {
        // The tuple is a scratch value shared between rows; a new file gets its own copy.
        var partition = _partitions.Of(row);
        if (!_open.TryGetValue(partition, out var file))
        {
            file = Open(_partitions.Detach());
        }

        if (file.Buffer is not null)
        {
            file.Buffer.Add(row);
            if (file.Buffer.Count >= _sortBufferRows)
            {
                Close(file);
            }

            return;
        }

        file.Appender.Add(row);
        if (file.Appender.Length >= _targetSize)
        {
            Close(file);
        }
    }

    public void WriteAll(IEnumerable<Record> rows)
    {
        foreach (var r in rows)
        {
            Write(r);
        }
    }

    private OpenFile Open(PartitionData partition)
    {
        var name = LocationProvider.NewFileName(_format.Name, fileCount: ++_fileCount);
        var location = _locations.NewDataLocation(_spec, _partitionType, partition, name);
        // Encrypted tables use the format's native encryption when it has one; otherwise each file is buffered and
        // written as one AGS1 stream when it is closed.
        var native = _encryption is not null && _format.SupportsNativeEncryption ? _encryption.NewFileKey() : null;
        var stream = _encryption is null || native is not null ? _table.IO.Create(location) : new MemoryStream();
        var options = native is null ? _options : new WriteOptions
        {
            Metrics = _options.Metrics,
            Properties = _options.Properties,
            Encryption = new FileEncryptionKey(native.EncryptionKey, native.AadPrefix ?? []),
        };
        var file = new OpenFile(location, stream, _format.CreateAppender(stream, _schema, options), partition)
        {
            Buffer = _sort is null ? null : [],
            NativeKey = native,
        };
        _open[partition] = file;
        return file;
    }

    private void Close(OpenFile file)
    {
        if (file.Buffer is not null)
        {
            file.Buffer.Sort(_sort!);
            foreach (var row in file.Buffer)
            {
                file.Appender.Add(row);
            }
        }

        file.Appender.Close();
        file.Stream.Flush();
        var length = file.Stream.Length;
        var metrics = file.Appender.Metrics;
        var keyMetadata = file.NativeKey?.Serialize();
        if (_encryption is not null && file.NativeKey is null)
        {
            (length, keyMetadata) = EncryptedFiles.Write(_table.IO, file.Location, ((MemoryStream)file.Stream).ToArray(), _encryption);
        }

        file.Appender.Dispose();
        file.Stream.Dispose();
        _open.Remove(file.Partition);
        _completed.Add(DataFiles.FromMetrics(file.Location, _format.Name, _spec.SpecId, file.Partition, length, metrics,
            file.Appender.SplitOffsets, sortOrderId: _sortOrderId) with { KeyMetadata = keyMetadata });
    }

    /// <summary>Closes all open files and returns every written data file.</summary>
    public IReadOnlyList<DataFile> Complete()
    {
        foreach (var f in _open.Values.ToList())
        {
            Close(f);
        }

        return _completed.ToList();
    }

    public void Dispose()
    {
        foreach (var f in _open.Values.ToList())
        {
            f.Appender.Dispose();
            f.Stream.Dispose();
        }
    }
}

/// <summary>Builds <see cref="DataFile"/> entries.</summary>
public static class DataFiles
{
    public static DataFile FromMetrics(string location, string format, int specId, PartitionData partition, long fileSize, Metrics metrics,
        IReadOnlyList<long>? splitOffsets = null, FileContent content = FileContent.Data, IReadOnlyList<int>? equalityIds = null,
        int? sortOrderId = null, string? referencedDataFile = null) => new()
    {
        Content = content,
        FilePath = location,
        FileFormat = format.ToUpperInvariant(),
        SpecId = specId,
        Partition = partition,
        RecordCount = metrics.RecordCount,
        FileSizeInBytes = fileSize,
        ColumnSizes = metrics.ColumnSizes,
        ValueCounts = metrics.ValueCounts,
        NullValueCounts = metrics.NullValueCounts,
        NanValueCounts = metrics.NanValueCounts,
        LowerBounds = metrics.LowerBounds,
        UpperBounds = metrics.UpperBounds,
        SplitOffsets = splitOffsets,
        EqualityIds = equalityIds,
        SortOrderId = content == FileContent.PositionDeletes ? null : sortOrderId,
        ReferencedDataFile = referencedDataFile,
    };
}

/// <summary>Helpers for building rows.</summary>
public static class Records
{
    /// <summary>A record with each field set to its <c>write-default</c> (null when none).</summary>
    public static Record WithWriteDefaults(StructType type) =>
        new(type, type.Fields.Select(f => f.WriteDefault is null
            ? f.Type is StructType s && f.IsRequired ? WithWriteDefaults(s) : null
            : SingleValueJson.FromJson(f.Type, f.WriteDefault)).ToArray());
}

/// <summary>
/// Writes v2 position delete files (rows of file_path, pos, optional deleted row), sorted by path and position
/// as the spec requires. For v3 tables use deletion vectors instead.
/// </summary>
public sealed class PositionDeleteWriter
{
    private readonly Table _table;
    private readonly SortedDictionary<string, SortedDictionary<long, Record?>> _deletes = new(StringComparer.Ordinal);
    private readonly StructType? _rowType;

    public PositionDeleteWriter(Table table, bool includeRows = false)
    {
        _table = table;
        _rowType = includeRows ? table.Schema.AsStruct : null;
    }

    public void Delete(string dataFilePath, long position, Record? row = null)
    {
        if (!_deletes.TryGetValue(dataFilePath, out var positions))
        {
            _deletes[dataFilePath] = positions = new SortedDictionary<long, Record?>();
        }

        positions[position] = row;
    }

    /// <summary>Writes one delete file for the given partition; returns its manifest entry.</summary>
    public DataFile Write(PartitionSpec spec, PartitionData partition, string? format = null)
    {
        var metadata = _table.Metadata;
        ValidationException.Check(metadata.FormatVersion == 2, metadata.FormatVersion > 2
            ? "v3 tables must use deletion vectors instead of position delete files"
            : "Position deletes require format version 2");
        var schema = MetadataColumns.PositionDeleteSchema(_rowType);
        var fmt = FileFormats.Get(format ?? metadata.Properties.GetValueOrDefault("write.delete.format.default", metadata.Properties.GetValueOrDefault("write.format.default", "parquet")));
        var partitionType = ManifestSchemas.PartitionType(spec, metadata.Schemas);
        var location = new LocationProvider(metadata).NewDataLocation(spec, partitionType, partition, "delete-" + LocationProvider.NewFileName(fmt.Name));
        var (length, keyMetadata, metrics) = DeleteFileWriting.Write(_table, fmt, location, schema, appender =>
        {
            foreach (var (path, positions) in _deletes)
            {
                foreach (var (pos, row) in positions)
                {
                    appender.Add(_rowType is null ? new Record(schema, path, pos) : new Record(schema, path, pos, row));
                }
            }
        });
        return DataFiles.FromMetrics(location, fmt.Name, spec.SpecId, partition, length, metrics, content: FileContent.PositionDeletes,
            referencedDataFile: _deletes.Count == 1 ? _deletes.Keys.First() : null) with { KeyMetadata = keyMetadata };
    }
}

/// <summary>Writes equality delete files: rows whose <c>equality_ids</c> columns identify deleted rows.</summary>
public sealed class EqualityDeleteWriter
{
    private readonly Table _table;
    private readonly Schema _deleteSchema;
    private readonly List<Record> _rows = [];

    /// <param name="columns">Names of the equality columns (e.g. the identifier fields).</param>
    public EqualityDeleteWriter(Table table, params string[] columns)
    {
        _table = table;
        var schema = table.Schema;
        var ids = columns.Select(c => schema.FindFieldId(c) ?? throw new ValidationException($"Unknown column {c}")).ToArray();
        ValidationException.Check(ids.Length > 0 && ids.Distinct().Count() == ids.Length,
            "Equality delete keys must contain at least one column and cannot repeat columns");
        var fields = new List<NestedField>();
        foreach (var id in ids)
        {
            var path = DeleteProjection.FindPath(schema, id)!;
            ValidationException.Check(path[^1].Type.TypeId != TypeId.Variant, "Variant fields cannot be equality delete keys");
            DeleteProjection.Include(fields, path);
        }

        _deleteSchema = new Schema(0, fields);
        EqualityIds = ids;
    }

    public IReadOnlyList<int> EqualityIds { get; }
    public Schema DeleteSchema => _deleteSchema;

    public void Delete(params object?[] key)
    {
        ValidationException.Check(key.Length == EqualityIds.Count,
            $"Equality delete key has {key.Length} values but needs {EqualityIds.Count}");
        var values = new Dictionary<int, object?>(key.Length);
        for (var i = 0; i < key.Length; i++)
        {
            values.Add(EqualityIds[i], key[i]);
        }

        _rows.Add(DeleteProjection.WriteKey(_deleteSchema.AsStruct, values));
    }

    public DataFile Write(PartitionSpec spec, PartitionData partition, string? format = null)
    {
        var metadata = _table.Metadata;
        ValidationException.Check(metadata.FormatVersion >= 2, "Equality deletes require format version 2");
        var fmt = FileFormats.Get(format ?? metadata.Properties.GetValueOrDefault("write.delete.format.default", metadata.Properties.GetValueOrDefault("write.format.default", "parquet")));
        var partitionType = ManifestSchemas.PartitionType(spec, metadata.Schemas);
        var location = new LocationProvider(metadata).NewDataLocation(spec, partitionType, partition, "eq-delete-" + LocationProvider.NewFileName(fmt.Name));
        var (length, keyMetadata, metrics) = DeleteFileWriting.Write(_table, fmt, location, _deleteSchema, appender =>
        {
            foreach (var r in _rows)
            {
                appender.Add(r);
            }
        });
        return DataFiles.FromMetrics(location, fmt.Name, spec.SpecId, partition, length, metrics, content: FileContent.EqualityDeletes, equalityIds: EqualityIds)
            with { KeyMetadata = keyMetadata };
    }
}

/// <summary>Comparators implementing a table sort order (transforms, direction, null order).</summary>
public static class SortOrders
{
    public static Comparison<Record> Comparer(SortOrder order, Schema schema)
    {
        var accessors = PartitionKeys.Accessors(schema.AsStruct);
        var fields = order.Fields.Select(f =>
        {
            var type = schema.FindType(f.SourceId) ?? throw new ValidationException($"Sort order references unknown field {f.SourceId}");
            return (Get: accessors[f.SourceId], Type: type, Result: f.Transform.ResultType(type), Field: f);
        }).ToList();

        return (a, b) =>
        {
            foreach (var (get, type, result, f) in fields)
            {
                var x = f.Transform.Apply(type, get(a));
                var y = f.Transform.Apply(type, get(b));
                var nullsFirst = f.NullOrder == NullOrder.NullsFirst;
                var c = (x, y) switch
                {
                    (null, null) => 0,
                    (null, _) => nullsFirst ? -1 : 1,
                    (_, null) => nullsFirst ? 1 : -1,
                    _ => Values.Compare(result, x, y) * (f.Direction == SortDirection.Desc ? -1 : 1),
                };
                if (c != 0)
                {
                    return c;
                }
            }

            return 0;
        };
    }
}

/// <summary>Writes delete files, encrypting them natively or as AGS1 streams for encrypted tables.</summary>
internal static class DeleteFileWriting
{
    public static (long Length, byte[]? KeyMetadata, Metrics Metrics) Write(Table table, IFileFormat format, string location, Schema schema, Action<IFileAppender> fill)
    {
        var metadata = table.Metadata;
        var encryption = TableEncryption.For(metadata);
        var native = encryption is not null && format.SupportsNativeEncryption ? encryption.NewFileKey() : null;
        var options = new WriteOptions
        {
            Metrics = MetricsConfig.ForDeletes,
            Properties = metadata.Properties,
            Encryption = native is null ? null : new FileEncryptionKey(native.EncryptionKey, native.AadPrefix ?? []),
        };

        using var buffer = new MemoryStream();
        Metrics metrics;
        using (var appender = format.CreateAppender(buffer, schema, options))
        {
            fill(appender);
            appender.Close();
            metrics = appender.Metrics;
        }

        if (native is not null)
        {
            var (length, _) = EncryptedFiles.Write(table.IO, location, buffer.ToArray(), null);
            return (length, native.Serialize(), metrics);
        }

        var (len, key) = EncryptedFiles.Write(table.IO, location, buffer.ToArray(), encryption);
        return (len, key, metrics);
    }
}
