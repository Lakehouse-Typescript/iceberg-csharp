using System.Globalization;
using System.Numerics;
using Iceberg.Data;
using Iceberg.Mapping;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Avro;

/// <summary>Avro data files (spec Appendix A): rows in Avro object container files with Iceberg field ids.</summary>
public sealed class AvroFormat : IFileFormat
{
    public const string CodecProperty = "write.avro.compression-codec";

    public static AvroFormat Instance { get; } = new();

    public string Name => "AVRO";

    public bool ReturnsIndependentRecords => true;

    Schema IFileFormat.ReadFileSchema(Stream input, ReadOptions options) =>
        AvroFile.ReadSchema(input) is AvroRecordSchema record
            ? AvroSchemaUtil.ToIceberg(record, options.NameMapping)
            : throw new IcebergException("Avro data file root is not a record");

    public IEnumerable<(long Position, Record Row)> Read(Stream input, Schema projection, ReadOptions options)
    {
        var container = AvroContainer.Open(AvroContainer.ReadAll(input));
        var reader = container.Schema is AvroRecordSchema root
            ? AvroValueReader.CompileRecord(projection.AsStruct, root, options.NameMapping)
            : null;
        if (reader is null)
        {
            foreach (var row in ReadGeneric(container.Data, projection, options))
            {
                yield return row;
            }

            yield break;
        }

        // Rows of the blocks that start in the split are decoded one block at a time.
        var splitStart = options.SplitStart;
        var splitEnd = options.SplitLength is { } length ? splitStart + length : long.MaxValue;
        long position = 0;
        while (container.NextBlock(out var offset, out var count))
        {
            if (offset >= splitStart && offset < splitEnd)
            {
                var decoder = container.OpenBlock();
                for (var i = 0L; i < count; i++)
                {
                    yield return (position + i, (Record)reader.Read(decoder)!);
                }
            }

            container.EndBlock();
            position += Math.Max(count, 0);
        }
    }

    /// <summary>Reads files whose shape has no compiled reader through the generic decoder.</summary>
    private static IEnumerable<(long Position, Record Row)> ReadGeneric(byte[] data, Schema projection, ReadOptions options)
    {
        var file = AvroFile.Read(data);
        var record = file.Schema as AvroRecordSchema ?? throw new IcebergException("Avro data file root is not a record");
        var mapping = options.NameMapping;
        var splitEnd = options.SplitLength is { } len ? options.SplitStart + len : long.MaxValue;

        for (var b = 0; b < file.Blocks.Count; b++)
        {
            var block = file.Blocks[b];
            if (block.Offset < options.SplitStart || block.Offset >= splitEnd)
            {
                continue;
            }

            var end = b + 1 < file.Blocks.Count ? file.Blocks[b + 1].FirstRecord : file.Records.Count;
            for (var i = block.FirstRecord; i < end; i++)
            {
                yield return (i, (Record)AvroValues.ToIceberg(projection.AsStruct, record, file.Records[i], mapping)!);
            }
        }
    }

    public IFileAppender CreateAppender(Stream output, Schema schema, WriteOptions options) =>
        new AvroAppender(output, schema, options, new Dictionary<string, string> { ["iceberg.schema"] = schema.ToJson() });

    internal sealed class AvroAppender : IFileAppender
    {
        private readonly AvroFileWriter _writer;
        private readonly AvroValueWriter _rowWriter;
        private readonly MetricsCollector? _metrics;
        private Metrics? _result;

        public AvroAppender(Stream output, Schema schema, WriteOptions options, IReadOnlyDictionary<string, string> metadata,
            string recordName = "table", bool collectMetrics = true)
        {
            var json = AvroSchemaUtil.ToAvroJson(schema.AsStruct, recordName);
            _rowWriter = AvroValueWriter.Compile(schema.AsStruct, (AvroRecordSchema)AvroSchema.Parse(json));
            var codec = options.Properties.GetValueOrDefault(CodecProperty, "gzip").ToLowerInvariant();
            _writer = new AvroFileWriter(output, json, codec, metadata);
            _metrics = collectMetrics ? new MetricsCollector(schema, options.Metrics) : null;
        }

        public long Length => _writer.Length;

        public Metrics Metrics => _result ?? throw new InvalidOperationException("Appender is not closed");

        public IReadOnlyList<long>? SplitOffsets => null;

        public void Add(Record row)
        {
            _metrics?.Add(row);
            var block = _writer.BeginRecord();
            var start = block.Count;
            try
            {
                _rowWriter.Write(block, row);
            }
            catch
            {
                // A rejected row leaves no partial record behind.
                block.Truncate(start);
                throw;
            }

            _writer.EndRecord();
        }

        public void Close()
        {
            if (_result is null)
            {
                _writer.Close();
                // Row-oriented formats leave column sizes null.
                _result = _metrics?.Build() ?? new Metrics { RecordCount = _writer.RecordCount };
            }
        }

        public void Dispose()
        {
            Close();
            _writer.Dispose();
        }
    }
}

/// <summary>Converts between Avro-decoded values and Iceberg values.</summary>
internal static class AvroValues
{
    public static byte[] DecimalToFixed(IcebergDecimal value, int size)
    {
        var bytes = value.Unscaled.ToByteArray(isUnsigned: false, isBigEndian: true);
        if (bytes.Length > size)
        {
            throw new ValidationException($"Decimal {value} does not fit in {size} bytes");
        }

        var result = new byte[size];
        var fill = value.Unscaled.Sign < 0 ? (byte)0xFF : (byte)0;
        Array.Fill(result, fill, 0, size - bytes.Length);
        bytes.CopyTo(result, size - bytes.Length);
        return result;
    }

    // ---- Iceberg → Avro ----

    public static object? ToAvro(IcebergType type, AvroSchema schema, object? value)
    {
        if (value is null || type.TypeId == TypeId.Unknown)
        {
            return null;
        }

        var (s, _) = AvroSchemaUtil.Unwrap(schema);
        switch (type)
        {
            case StructType st:
            {
                var record = (Record)value;
                var rs = (AvroRecordSchema)s;
                var values = new object?[rs.Fields.Count];
                for (var i = 0; i < st.Fields.Count; i++)
                {
                    values[i] = ToAvro(st.Fields[i].Type, rs.Fields[i].Schema, record[i]);
                }

                return new AvroRecord(rs, values);
            }

            case ListType l:
            {
                var items = ((AvroArraySchema)s).Items;
                return DataValues.ListElements(value).Select(e => ToAvro(l.ElementType, items, e)).ToList();
            }

            case MapType m when s is AvroMapSchema ms:
                return DataValues.MapEntries(value).Select(e => new KeyValuePair<string, object?>((string)e.Key!, ToAvro(m.ValueType, ms.Values, e.Value))).ToList();
            case MapType m:
            {
                var kv = (AvroRecordSchema)((AvroArraySchema)s).Items;
                return DataValues.MapEntries(value)
                    .Select(e => new AvroRecord(kv, [ToAvro(m.KeyType, kv.Fields[0].Schema, e.Key), ToAvro(m.ValueType, kv.Fields[1].Schema, e.Value)]))
                    .ToList();
            }
        }

        return type.TypeId switch
        {
            TypeId.Decimal => DecimalToFixed((IcebergDecimal)value, ((AvroFixedSchema)s).Size),
            TypeId.Uuid => Values.UuidToBytes((Guid)value),
            TypeId.Variant => new AvroRecord((AvroRecordSchema)s, OrderVariant((AvroRecordSchema)s, (Variant)value)),
            _ => value,
        };
    }

    private static object?[] OrderVariant(AvroRecordSchema s, Variant v) =>
        s.Fields.Select(f => (object?)(f.Name == "metadata" ? v.Metadata : v.Value)).ToArray();

    // ---- Avro → Iceberg ----

    /// <summary>Converts an Avro value written with <paramref name="fileSchema"/> into <paramref name="readType"/>.</summary>
    public static object? ToIceberg(IcebergType readType, AvroSchema fileSchema, object? value, NameMapping? mapping)
    {
        if (value is null)
        {
            return null;
        }

        var (s, _) = AvroSchemaUtil.Unwrap(fileSchema);
        switch (readType)
        {
            case StructType st:
                return ReadStruct(st, (AvroRecordSchema)s, (AvroRecord)value, mapping);
            case ListType l:
            {
                var items = ((AvroArraySchema)s).Items;
                var nested = mapping?.Find("element")?.Nested;
                return ((List<object?>)value).Select(e => ToIceberg(l.ElementType, items, e, nested)).ToList();
            }

            case MapType m:
            {
                var keyMapping = mapping?.Find("key")?.Nested;
                var valueMapping = mapping?.Find("value")?.Nested;
                if (s is AvroMapSchema ms)
                {
                    return ((Dictionary<string, object?>)value)
                        .Select(kv => new KeyValuePair<object?, object?>(Projections.Promote(IcebergTypes.String, m.KeyType, kv.Key), ToIceberg(m.ValueType, ms.Values, kv.Value, valueMapping)))
                        .ToList();
                }

                var kvSchema = (AvroRecordSchema)((AvroArraySchema)s).Items;
                return ((List<object?>)value).Cast<AvroRecord>()
                    .Select(r => new KeyValuePair<object?, object?>(
                        ToIceberg(m.KeyType, kvSchema.Fields[0].Schema, r[0], keyMapping),
                        ToIceberg(m.ValueType, kvSchema.Fields[1].Schema, r[1], valueMapping)))
                    .ToList();
            }
        }

        if (readType.TypeId == TypeId.Variant)
        {
            var r = (AvroRecord)value;
            return new Variant((byte[])r["metadata"]!, (byte[])r["value"]!);
        }

        var fileType = PrimitiveFileType(s);
        return Projections.Promote(fileType, readType, Primitive(s, fileType, value));
    }

    private static Record ReadStruct(StructType readType, AvroRecordSchema schema, AvroRecord record, NameMapping? mapping)
    {
        var values = new object?[readType.Fields.Count];
        for (var i = 0; i < readType.Fields.Count; i++)
        {
            var field = readType.Fields[i];
            var pos = FindField(schema, field, mapping);
            if (pos < 0)
            {
                values[i] = Projections.MissingValue(field);
                continue;
            }

            var avroField = schema.Fields[pos];
            var nested = mapping?.Find(avroField.Name)?.Nested;
            values[i] = ToIceberg(field.Type, avroField.Schema, record[pos], nested);
        }

        return new Record(readType, values);
    }

    internal static int FindField(AvroRecordSchema schema, NestedField field, NameMapping? mapping)
    {
        for (var i = 0; i < schema.Fields.Count; i++)
        {
            var f = schema.Fields[i];
            var id = f.FieldId ?? mapping?.Find(f.Name)?.FieldId;
            if (id == field.Id)
            {
                return i;
            }
        }

        return -1;
    }

    internal static IcebergType PrimitiveFileType(AvroSchema s)
    {
        var temp = new AvroRecordSchema("probe");
        temp.AddField(new AvroField("v", s, 1, null, false));
        var type = AvroSchemaUtil.ToIceberg(temp).Columns.FirstOrDefault()?.Type;
        return type ?? throw new IcebergException($"Unsupported Avro type {s.Kind}");
    }

    private static object? Primitive(AvroSchema s, IcebergType fileType, object value)
    {
        switch (fileType.TypeId)
        {
            case TypeId.Decimal:
                return new IcebergDecimal(new BigInteger((byte[])value, isUnsigned: false, isBigEndian: true), ((DecimalType)fileType).Scale);
            case TypeId.Uuid:
                return value is string str ? Guid.Parse(str) : Values.UuidFromBytes((byte[])value);
            case TypeId.Time when s.LogicalType == "time-millis":
                return Convert.ToInt64(value, CultureInfo.InvariantCulture) * 1000;
            case TypeId.Timestamp or TypeId.TimestampTz when s.LogicalType is "timestamp-millis" or "local-timestamp-millis":
                return (long)value * 1000;
            case TypeId.Unknown:
                return null;
            default:
                return value;
        }
    }
}
