using System.Globalization;
using System.Numerics;
using System.Text.Json.Nodes;
using Iceberg.Avro;
using Iceberg.Types;

namespace Iceberg.Manifests;

/// <summary>Reads manifest lists (snap-*.avro) into <see cref="ManifestFile"/>s.</summary>
public static class ManifestListReader
{
    public static IReadOnlyList<ManifestFile> Read(Stream stream)
    {
        var avro = AvroFile.Read(stream);
        return avro.Records.Select(ToManifestFile).ToList();
    }

    private static ManifestFile ToManifestFile(AvroRecord r) => new()
    {
        ManifestPath = (string)(r["manifest_path"] ?? throw new ValidationException("manifest list entry is missing manifest_path")),
        ManifestLength = AsLong(r["manifest_length"]) ?? 0,
        PartitionSpecId = AsInt(r["partition_spec_id"]) ?? 0,
        Content = (ManifestContent)(AsInt(r["content"]) ?? 0),
        SequenceNumber = AsLong(r["sequence_number"]) ?? 0,
        MinSequenceNumber = AsLong(r["min_sequence_number"]) ?? 0,
        AddedSnapshotId = AsLong(r["added_snapshot_id"]),
        // v1 manifest lists name these *_data_files_count.
        AddedFilesCount = AsInt(r["added_files_count"] ?? r["added_data_files_count"]),
        ExistingFilesCount = AsInt(r["existing_files_count"] ?? r["existing_data_files_count"]),
        DeletedFilesCount = AsInt(r["deleted_files_count"] ?? r["deleted_data_files_count"]),
        AddedRowsCount = AsLong(r["added_rows_count"]),
        ExistingRowsCount = AsLong(r["existing_rows_count"]),
        DeletedRowsCount = AsLong(r["deleted_rows_count"]),
        Partitions = (r["partitions"] as List<object?>)?.Select(p =>
        {
            var s = (AvroRecord)p!;
            return new PartitionFieldSummary((bool)(s["contains_null"] ?? false), s["contains_nan"] as bool?, s["lower_bound"] as byte[], s["upper_bound"] as byte[]);
        }).ToList(),
        KeyMetadata = r["key_metadata"] as byte[],
        FirstRowId = AsLong(r["first_row_id"]),
    };

    internal static long? AsLong(object? v) => v switch { null => null, long l => l, int i => i, _ => Convert.ToInt64(v, CultureInfo.InvariantCulture) };
    internal static int? AsInt(object? v) => v switch { null => null, int i => i, long l => checked((int)l), _ => Convert.ToInt32(v, CultureInfo.InvariantCulture) };
}

/// <summary>Reads manifest files into <see cref="ManifestEntry"/>s, applying metadata inheritance.</summary>
public static class ManifestReader
{
    /// <summary>
    /// Reads all entries of <paramref name="manifest"/>. Partition tuples are typed using the spec from
    /// <paramref name="metadata"/>; snapshot ids and sequence numbers missing from entries are inherited
    /// from the manifest list entry, per the spec.
    /// </summary>
    public static IReadOnlyList<ManifestEntry> Read(Stream stream, ManifestFile manifest, TableMetadata metadata)
    {
        var container = AvroContainer.Open(AvroContainer.ReadAll(stream));
        var plan = EntryPlan.Create(container.Schema);
        if (plan is null)
        {
            // An unusual entry schema: decode generically.
            var avro = AvroFile.Read(container.Data);
            return Read(avro.MetadataString, avro.Records.Count, EntryFields.Enumerate(avro.Records), manifest, metadata);
        }

        // Entries are converted as they are decoded: nothing is kept per record but the entry itself.
        var expected = (long)(manifest.AddedFilesCount ?? 0) + (manifest.ExistingFilesCount ?? 0) + (manifest.DeletedFilesCount ?? 0);
        return Read(container.MetadataString, (int)Math.Clamp(expected, 0, 1 << 20), plan.ReadAll(container), manifest, metadata);
    }

    private static List<ManifestEntry> Read(Func<string, string?> fileMetadata, int count, IEnumerable<EntryFields> records,
        ManifestFile manifest, TableMetadata metadata)
    {
        var specId = manifest.PartitionSpecId;
        if (specId < 0 && int.TryParse(fileMetadata("partition-spec-id"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var fileSpecId))
        {
            specId = fileSpecId;
        }

        var spec = metadata.SpecById(specId < 0 ? metadata.DefaultSpecId : specId)
            ?? throw new ValidationException($"Manifest {manifest.ManifestPath} uses unknown partition spec {specId}");

        // Partition source columns may since have been dropped, so keep the schema the manifest was written with.
        var schema = ManifestSchema(fileMetadata("schema"), metadata);
        var partitionType = PartitionTypeFor(spec, schema, metadata);
        var partitions = new PartitionReader(partitionType);

        var entries = new List<ManifestEntry>(count);
        // v3 row lineage: data files with a null first_row_id inherit the manifest's, offset by the
        // record counts of the preceding data files that also inherited.
        var nextRowId = manifest.FirstRowId;
        foreach (var r in records)
        {
            var status = (ManifestEntryStatus)(ManifestListReader.AsInt(r.Status) ?? throw new ValidationException("manifest entry is missing status"));
            var snapshotId = ManifestListReader.AsLong(r.SnapshotId);
            var dataSeq = ManifestListReader.AsLong(r.SequenceNumber);
            var fileSeq = ManifestListReader.AsLong(r.FileSequenceNumber);

            // Inheritance: v1 manifests carry no sequence numbers (they are 0); in v2+ a null means "inherit",
            // which applies to ADDED entries only.
            snapshotId ??= manifest.AddedSnapshotId;
            var inherits = status == ManifestEntryStatus.Added || metadata.FormatVersion == 1;
            if (dataSeq is null && inherits)
            {
                dataSeq = manifest.SequenceNumber;
            }

            if (fileSeq is null && inherits)
            {
                fileSeq = manifest.SequenceNumber;
            }

            var df = r.DataFile ?? throw new ValidationException("manifest entry is missing data_file");
            var file = ToDataFile(df, spec.SpecId, partitions, dataSeq, fileSeq);
            if (file.Content == FileContent.Data && file.FirstRowId is null && nextRowId is { } next)
            {
                file = file with { FirstRowId = next };
                nextRowId = next + file.RecordCount;
            }
            else if (file.Content != FileContent.Data)
            {
                file = file with { FirstRowId = null };
            }

            entries.Add(new ManifestEntry
            {
                Status = status,
                SnapshotId = snapshotId,
                SequenceNumber = dataSeq,
                FileSequenceNumber = fileSeq,
                DataFile = file,
            });
        }

        return entries;
    }

    private static Schema ManifestSchema(string? json, TableMetadata metadata)
    {
        if (json is not null)
        {
            try
            {
                return Schema.FromJson(JsonNode.Parse(json));
            }
            catch (Exception e) when (e is ValidationException or System.Text.Json.JsonException)
            {
                // Fall through to the table's current schema.
            }
        }

        return metadata.CurrentSchema;
    }

    /// <summary>
    /// Types partition tuples with the table's latest type for each source column (as
    /// <see cref="ManifestSchemas.PartitionType"/> does for writers), so that tuples read from manifests written
    /// before a type promotion, such as int to long, equal the ones written after it. A column the table no
    /// longer knows falls back to the schema the manifest was written with.
    /// </summary>
    private static StructType PartitionTypeFor(PartitionSpec spec, Schema schema, TableMetadata metadata) =>
        new(spec.Fields.Select(f =>
        {
            var source = metadata.Schemas.Reverse().Select(s => s.FindType(f.SourceId)).FirstOrDefault(t => t is not null)
                ?? schema.FindType(f.SourceId)
                ?? throw new ValidationException($"Cannot find source column {f.SourceId} for partition field {f.Name}");
            return NestedField.Optional(f.FieldId, f.Name, f.Transform.ResultType(source));
        }));

    private static DataFile ToDataFile(object?[] r, int specId, PartitionReader partitions, long? dataSeq, long? fileSeq) => new()
    {
        Content = (FileContent)(ManifestListReader.AsInt(r[(int)FileField.Content]) ?? 0),
        FilePath = (string)(r[(int)FileField.FilePath] ?? throw new ValidationException("data file is missing file_path")),
        FileFormat = ((string?)r[(int)FileField.FileFormat] ?? "PARQUET").ToUpperInvariant(),
        SpecId = specId,
        Partition = partitions.Read(r[(int)FileField.Partition] as AvroRecord),
        RecordCount = ManifestListReader.AsLong(r[(int)FileField.RecordCount]) ?? 0,
        FileSizeInBytes = ManifestListReader.AsLong(r[(int)FileField.FileSizeInBytes]) ?? 0,
        ColumnSizes = IntLongMap(r[(int)FileField.ColumnSizes]),
        ValueCounts = IntLongMap(r[(int)FileField.ValueCounts]),
        NullValueCounts = IntLongMap(r[(int)FileField.NullValueCounts]),
        NanValueCounts = IntLongMap(r[(int)FileField.NanValueCounts]),
        LowerBounds = IntBytesMap(r[(int)FileField.LowerBounds]),
        UpperBounds = IntBytesMap(r[(int)FileField.UpperBounds]),
        KeyMetadata = r[(int)FileField.KeyMetadata] as byte[],
        SplitOffsets = r[(int)FileField.SplitOffsets] switch
        {
            List<long> offsets => offsets,
            var other => (other as List<object?>)?.Select(o => ManifestListReader.AsLong(o) ?? 0).ToList(),
        },
        EqualityIds = r[(int)FileField.EqualityIds] switch
        {
            List<int> ids => ids,
            var other => (other as List<object?>)?.Select(o => ManifestListReader.AsInt(o) ?? 0).ToList(),
        },
        SortOrderId = ManifestListReader.AsInt(r[(int)FileField.SortOrderId]),
        FirstRowId = ManifestListReader.AsLong(r[(int)FileField.FirstRowId]),
        ReferencedDataFile = r[(int)FileField.ReferencedDataFile] as string,
        ContentOffset = ManifestListReader.AsLong(r[(int)FileField.ContentOffset]),
        ContentSizeInBytes = ManifestListReader.AsLong(r[(int)FileField.ContentSizeInBytes]),
        DataSequenceNumber = dataSeq,
        FileSequenceNumber = fileSeq,
    };

    /// <summary>The <c>data_file</c> fields this reader uses, as indexes into a decoded field array.</summary>
    private enum FileField
    {
        Content,
        FilePath,
        FileFormat,
        Partition,
        RecordCount,
        FileSizeInBytes,
        ColumnSizes,
        ValueCounts,
        NullValueCounts,
        NanValueCounts,
        LowerBounds,
        UpperBounds,
        KeyMetadata,
        SplitOffsets,
        EqualityIds,
        SortOrderId,
        FirstRowId,
        ReferencedDataFile,
        ContentOffset,
        ContentSizeInBytes,
        Count,
    }

    private static readonly string[] FileFieldNames =
    [
        "content", "file_path", "file_format", "partition", "record_count", "file_size_in_bytes", "column_sizes",
        "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds", "key_metadata",
        "split_offsets", "equality_ids", "sort_order_id", "first_row_id", "referenced_data_file", "content_offset",
        "content_size_in_bytes",
    ];

    /// <summary>The fields of one manifest entry, decoded but not yet interpreted.</summary>
    private readonly record struct EntryFields(object? Status, object? SnapshotId, object? SequenceNumber, object? FileSequenceNumber, object?[]? DataFile)
    {
        /// <summary>Entries of generically decoded records (fields are looked up by name).</summary>
        public static IEnumerable<EntryFields> Enumerate(IReadOnlyList<AvroRecord> records)
        {
            foreach (var r in records)
            {
                object?[]? file = null;
                if (r["data_file"] is { } value)
                {
                    var df = (AvroRecord)value;
                    file = new object?[(int)FileField.Count];
                    for (var i = 0; i < file.Length; i++)
                    {
                        file[i] = df[FileFieldNames[i]];
                    }
                }

                yield return new EntryFields(r["status"], r["snapshot_id"], r["sequence_number"], r["file_sequence_number"], file);
            }
        }
    }

    /// <summary>
    /// Decodes manifest entries straight from Avro data, using the positions of the known fields in the file's
    /// writer schema. Metrics maps and offset lists with the spec's shapes are decoded into their final collections;
    /// every other field is decoded generically, so values are interpreted exactly as for a generic record.
    /// </summary>
    private sealed class EntryPlan
    {
        private enum Shape
        {
            /// <summary>Decoded generically.</summary>
            Generic,

            /// <summary>An array of {key: int, value: long} records.</summary>
            IntLongMap,

            /// <summary>An array of {key: int, value: bytes} records.</summary>
            IntBytesMap,
            LongList,
            IntList,
        }

        private readonly record struct Step(int Target, Shape Shape, int NullBranch, AvroSchema Schema);

        private readonly Step[] _entry;
        private readonly Step[] _file;
        private readonly int _fileNullBranch;

        private EntryPlan(Step[] entry, Step[] file, int fileNullBranch)
        {
            _entry = entry;
            _file = file;
            _fileNullBranch = fileNullBranch;
        }

        private const int Status = 0;
        private const int SnapshotId = 1;
        private const int SequenceNumber = 2;
        private const int FileSequenceNumber = 3;
        private const int DataFileTarget = 4;
        private static readonly string[] EntryFieldNames = ["status", "snapshot_id", "sequence_number", "file_sequence_number", "data_file"];

        /// <summary>The plan for a manifest whose entries are records with a (possibly nullable) record <c>data_file</c>; else null.</summary>
        public static EntryPlan? Create(AvroSchema schema)
        {
            if (schema is not AvroRecordSchema entry || entry.Position("data_file") is not { } filePosition)
            {
                return null;
            }

            var fileSchema = Nullable(entry.Fields[filePosition].Schema, out var fileNullBranch);
            if (fileSchema is not AvroRecordSchema file)
            {
                return null;
            }

            var entrySteps = Steps(entry, EntryFieldNames, typed: false);
            return new EntryPlan(entrySteps, Steps(file, FileFieldNames, typed: true), fileNullBranch);
        }

        /// <summary>Strips a two-branch union with null, reporting which branch is null (-1 when not a union).</summary>
        private static AvroSchema Nullable(AvroSchema schema, out int nullBranch)
        {
            nullBranch = -1;
            if (schema is AvroUnionSchema { Branches.Count: 2 } union)
            {
                var index = union.Branches[0].Kind == AvroKind.Null ? 0 : union.Branches[1].Kind == AvroKind.Null ? 1 : -1;
                if (index >= 0 && union.Branches[1 - index].Kind is not (AvroKind.Null or AvroKind.Union))
                {
                    nullBranch = index;
                    return union.Branches[1 - index];
                }
            }

            return schema;
        }

        private static Step[] Steps(AvroRecordSchema record, string[] names, bool typed)
        {
            var steps = new Step[record.Fields.Count];
            for (var j = 0; j < steps.Length; j++)
            {
                steps[j] = new Step(-1, Shape.Generic, -1, record.Fields[j].Schema);
            }

            for (var target = 0; target < names.Length; target++)
            {
                // A name resolves to its last field, as it does for a generic record.
                if (record.Position(names[target]) is not { } position)
                {
                    continue;
                }

                var schema = record.Fields[position].Schema;
                var shape = Shape.Generic;
                var nullBranch = -1;
                if (typed)
                {
                    var inner = Nullable(schema, out var branch);
                    shape = ShapeOf(inner, (FileField)target);
                    if (shape != Shape.Generic)
                    {
                        schema = inner;
                        nullBranch = branch;
                    }
                }

                steps[position] = new Step(target, shape, nullBranch, schema);
            }

            return steps;
        }

        private static Shape ShapeOf(AvroSchema schema, FileField field)
        {
            if (schema is not AvroArraySchema array)
            {
                return Shape.Generic;
            }

            static bool Is(AvroSchema s, AvroKind kind) => s is AvroPrimitiveSchema p && p.Kind == kind;
            switch (field)
            {
                case FileField.ColumnSizes or FileField.ValueCounts or FileField.NullValueCounts or FileField.NanValueCounts
                    or FileField.LowerBounds or FileField.UpperBounds:
                {
                    if (array.Items is not AvroRecordSchema { Fields.Count: 2 } kv || kv.Position("key") != 0 || kv.Position("value") != 1
                        || !Is(kv.Fields[0].Schema, AvroKind.Int))
                    {
                        return Shape.Generic;
                    }

                    var bounds = field is FileField.LowerBounds or FileField.UpperBounds;
                    return bounds && Is(kv.Fields[1].Schema, AvroKind.Bytes) ? Shape.IntBytesMap
                        : !bounds && Is(kv.Fields[1].Schema, AvroKind.Long) ? Shape.IntLongMap
                        : Shape.Generic;
                }

                case FileField.SplitOffsets:
                    return Is(array.Items, AvroKind.Long) ? Shape.LongList : Shape.Generic;
                case FileField.EqualityIds:
                    return Is(array.Items, AvroKind.Int) ? Shape.IntList : Shape.Generic;
                default:
                    return Shape.Generic;
            }
        }

        public IEnumerable<EntryFields> ReadAll(AvroContainer container)
        {
            var entry = new object?[EntryFieldNames.Length];
            while (container.NextBlock(out _, out var count))
            {
                var decoder = container.OpenBlock();
                for (var i = 0L; i < count; i++)
                {
                    Array.Clear(entry);
                    foreach (var step in _entry)
                    {
                        if (step.Target == DataFileTarget)
                        {
                            entry[DataFileTarget] = ReadFile(decoder);
                        }
                        else if (step.Target >= 0)
                        {
                            entry[step.Target] = decoder.Read(step.Schema);
                        }
                        else
                        {
                            decoder.Skip(step.Schema);
                        }
                    }

                    yield return new EntryFields(entry[Status], entry[SnapshotId], entry[SequenceNumber], entry[FileSequenceNumber], (object?[]?)entry[DataFileTarget]);
                }

                container.EndBlock();
            }
        }

        private object?[]? ReadFile(AvroDecoder decoder)
        {
            if (_fileNullBranch >= 0 && decoder.ReadUnionBranch(2) == _fileNullBranch)
            {
                return null;
            }

            var values = new object?[(int)FileField.Count];
            foreach (var step in _file)
            {
                if (step.Target < 0)
                {
                    decoder.Skip(step.Schema);
                }
                else if (step.Shape == Shape.Generic)
                {
                    values[step.Target] = decoder.Read(step.Schema);
                }
                else if (step.NullBranch < 0 || decoder.ReadUnionBranch(2) != step.NullBranch)
                {
                    values[step.Target] = step.Shape switch
                    {
                        Shape.IntLongMap => ReadIntLongMap(decoder),
                        Shape.IntBytesMap => ReadIntBytesMap(decoder),
                        Shape.LongList => ReadLongList(decoder),
                        _ => ReadIntList(decoder),
                    };
                }
            }

            return values;
        }

        private static Dictionary<int, long> ReadIntLongMap(AvroDecoder decoder)
        {
            var map = new Dictionary<int, long>();
            for (var count = decoder.ReadBlockCount(); count != 0; count = decoder.ReadBlockCount())
            {
                if (count > 0)
                {
                    map.EnsureCapacity((int)Math.Min(map.Count + count, 1 << 16));
                }

                for (var i = 0L; i < count; i++)
                {
                    var key = decoder.ReadInt();
                    map.Add(key, decoder.ReadLong());
                }
            }

            return map;
        }

        private static Dictionary<int, byte[]> ReadIntBytesMap(AvroDecoder decoder)
        {
            var map = new Dictionary<int, byte[]>();
            for (var count = decoder.ReadBlockCount(); count != 0; count = decoder.ReadBlockCount())
            {
                if (count > 0)
                {
                    map.EnsureCapacity((int)Math.Min(map.Count + count, 1 << 16));
                }

                for (var i = 0L; i < count; i++)
                {
                    var key = decoder.ReadInt();
                    map.Add(key, decoder.ReadBytes());
                }
            }

            return map;
        }

        private static List<long> ReadLongList(AvroDecoder decoder)
        {
            var list = new List<long>();
            for (var count = decoder.ReadBlockCount(); count != 0; count = decoder.ReadBlockCount())
            {
                for (var i = 0L; i < count; i++)
                {
                    list.Add(decoder.ReadLong());
                }
            }

            return list;
        }

        private static List<int> ReadIntList(AvroDecoder decoder)
        {
            var list = new List<int>();
            for (var count = decoder.ReadBlockCount(); count != 0; count = decoder.ReadBlockCount())
            {
                for (var i = 0L; i < count; i++)
                {
                    list.Add(decoder.ReadInt());
                }
            }

            return list;
        }
    }

    /// <summary>Reads partition tuples, resolving the positions of the partition fields once per record schema.</summary>
    private sealed class PartitionReader(StructType partitionType)
    {
        private AvroRecordSchema? _schema;
        private int[] _positions = [];

        public PartitionData Read(AvroRecord? record)
        {
            var fields = partitionType.Fields;
            if (fields.Count == 0)
            {
                return PartitionData.Empty;
            }

            var values = new object?[fields.Count];
            if (record is not null)
            {
                if (!ReferenceEquals(record.Schema, _schema))
                {
                    _schema = record.Schema;
                    _positions = new int[fields.Count];
                    for (var i = 0; i < fields.Count; i++)
                    {
                        // Match by Iceberg field id when the writer recorded it, else by name, else by position.
                        var pos = -1;
                        for (var j = 0; j < record.Schema.Fields.Count && pos < 0; j++)
                        {
                            if (record.Schema.Fields[j].FieldId == fields[i].Id)
                            {
                                pos = j;
                            }
                        }

                        _positions[i] = pos >= 0 ? pos : record.Schema.Position(fields[i].Name) ?? i;
                    }
                }

                for (var i = 0; i < fields.Count; i++)
                {
                    var pos = _positions[i];
                    values[i] = pos < record.Values.Count ? FromAvro(fields[i].Type, record.Values[pos]) : null;
                }
            }

            return new PartitionData(partitionType, values);
        }
    }

    /// <summary>Converts a decoded Avro value to this library's representation of <paramref name="type"/>.</summary>
    internal static object? FromAvro(IcebergType type, object? value)
    {
        if (value is null)
        {
            return null;
        }

        return type.TypeId switch
        {
            TypeId.Int or TypeId.Date => value is long l ? checked((int)l) : value,
            TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs
                => value is int i ? (long)i : value,
            TypeId.Double => value is float f ? (double)f : value,
            TypeId.Uuid => value switch
            {
                byte[] b => Values.UuidFromBytes(b),
                string s => Guid.Parse(s),
                _ => value,
            },
            TypeId.Decimal => value is byte[] d
                ? new IcebergDecimal(new BigInteger(d, isUnsigned: false, isBigEndian: true), ((DecimalType)type).Scale)
                : value,
            _ => value,
        };
    }

    private static Dictionary<int, long>? IntLongMap(object? value) => value as Dictionary<int, long>
        ?? KeyValues(value)?.ToDictionary(kv => ManifestListReader.AsInt(kv.Key) ?? 0, kv => ManifestListReader.AsLong(kv.Value) ?? 0);

    private static Dictionary<int, byte[]>? IntBytesMap(object? value) => value as Dictionary<int, byte[]>
        ?? KeyValues(value)?.Where(kv => kv.Value is byte[]).ToDictionary(kv => ManifestListReader.AsInt(kv.Key) ?? 0, kv => (byte[])kv.Value!);

    /// <summary>Iceberg stores int-keyed maps as Avro arrays of {key, value} records; accept string maps too.</summary>
    private static IEnumerable<KeyValuePair<object?, object?>>? KeyValues(object? value) => value switch
    {
        List<object?> list => list.OfType<AvroRecord>().Select(e => new KeyValuePair<object?, object?>(e["key"], e["value"])),
        Dictionary<string, object?> map => map.Select(kv => new KeyValuePair<object?, object?>(int.Parse(kv.Key, CultureInfo.InvariantCulture), kv.Value)),
        _ => null,
    };
}
