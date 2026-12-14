using System.Numerics;
using Iceberg.Data;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Types;
using Iceberg.Variants;
using TextEncoding = System.Text.Encoding;

namespace Iceberg.Parquet.Writing;

/// <summary>
/// Shreds values into leaf columns (Dremel striping). <c>dl</c> is the definition level reached by the
/// ancestors; <c>rl</c> the repetition level of the first triple this value emits.
/// </summary>
internal abstract class FieldWriter
{
    /// <summary>Writes a value; only optional/required wrappers accept null.</summary>
    public abstract void Write(object? value, int rl, int dl);

    public abstract void WriteNull(int rl, int dl);
}

internal sealed class OptionalWriter(FieldWriter inner) : FieldWriter
{
    public override void Write(object? value, int rl, int dl)
    {
        if (value is null)
        {
            inner.WriteNull(rl, dl);
        }
        else
        {
            inner.Write(value, rl, dl + 1);
        }
    }

    public override void WriteNull(int rl, int dl) => inner.WriteNull(rl, dl);
}

internal sealed class RequiredWriter(FieldWriter inner, string name) : FieldWriter
{
    public override void Write(object? value, int rl, int dl)
    {
        if (value is null)
        {
            throw new ValidationException($"Null value for required field {name}");
        }

        inner.Write(value, rl, dl);
    }

    public override void WriteNull(int rl, int dl) => inner.WriteNull(rl, dl);
}

internal sealed class LeafWriter<T>(ColumnWriter<T> column, Func<object, T> convert) : FieldWriter
    where T : notnull
{
    public override void Write(object? value, int rl, int dl) => column.Add(rl, dl, convert(value!));

    public override void WriteNull(int rl, int dl) => column.AddNull(rl, dl);
}

/// <summary>
/// Writes string values. A string seen before in the current column chunk is added through its dictionary entry,
/// without encoding it to UTF-8 or hashing its bytes again.
/// </summary>
internal sealed class StringLeafWriter(ColumnWriter<byte[]> column, Func<object, byte[]> convert) : FieldWriter
{
    private const int ReviewInterval = 16384;

    private readonly Dictionary<string, int> _entries = new(StringComparer.Ordinal);
    private int _chunk = -1;
    private bool _enabled;
    private int _lookups;
    private int _hits;

    public override void Write(object? value, int rl, int dl)
    {
        if (value is not string text)
        {
            column.Add(rl, dl, convert(value!));
            return;
        }

        if (column.ChunkOrdinal != _chunk)
        {
            // A new chunk starts a new dictionary.
            _chunk = column.ChunkOrdinal;
            _entries.Clear();
            _enabled = true;
            _lookups = _hits = 0;
        }

        if (!_enabled)
        {
            column.Add(rl, dl, TextEncoding.UTF8.GetBytes(text));
            return;
        }

        _lookups++;
        if (_entries.TryGetValue(text, out var known) && column.TryAddEntry(rl, dl, known))
        {
            _hits++;
            return;
        }

        var index = column.Add(rl, dl, TextEncoding.UTF8.GetBytes(text));
        if (index >= 0)
        {
            _entries[text] = index;
        }

        // Stop tracking when the column left dictionary encoding, or when values rarely repeat.
        if (index < 0 || (_lookups >= ReviewInterval && _hits < _lookups / 4))
        {
            _enabled = false;
            _entries.Clear();
        }
        else if (_lookups >= ReviewInterval)
        {
            _lookups = _hits = 0;
        }
    }

    public override void WriteNull(int rl, int dl) => column.AddNull(rl, dl);
}

/// <summary>Writes nothing (unknown-typed fields are omitted from files).</summary>
internal sealed class SkipWriter : FieldWriter
{
    public static readonly SkipWriter Instance = new();

    public override void Write(object? value, int rl, int dl) { }

    public override void WriteNull(int rl, int dl) { }
}

internal sealed class StructWriter(StructType type, FieldWriter[] fields) : FieldWriter
{
    public override void Write(object? value, int rl, int dl)
    {
        if (value is not Record record)
        {
            throw new ValidationException($"Expected a Record for {type}, got {value?.GetType().Name}");
        }

        if (record.Count != fields.Length)
        {
            throw new ValidationException($"Record has {record.Count} values but {type} has {fields.Length} fields");
        }

        for (var i = 0; i < fields.Length; i++)
        {
            fields[i].Write(record[i], rl, dl);
        }
    }

    public override void WriteNull(int rl, int dl)
    {
        foreach (var f in fields)
        {
            f.WriteNull(rl, dl);
        }
    }
}

internal sealed class ListWriter(int repetitionLevel, FieldWriter element) : FieldWriter
{
    public override void Write(object? value, int rl, int dl)
    {
        var r = rl;
        var any = false;
        foreach (var e in DataValues.ListElements(value!))
        {
            element.Write(e, r, dl + 1);
            r = repetitionLevel;
            any = true;
        }

        if (!any)
        {
            element.WriteNull(rl, dl);
        }
    }

    public override void WriteNull(int rl, int dl) => element.WriteNull(rl, dl);
}

internal sealed class MapWriter(int repetitionLevel, FieldWriter key, FieldWriter value) : FieldWriter
{
    public override void Write(object? map, int rl, int dl)
    {
        var r = rl;
        var any = false;
        foreach (var (k, v) in DataValues.MapEntries(map!))
        {
            key.Write(k, r, dl + 1);
            value.Write(v, r, dl + 1);
            r = repetitionLevel;
            any = true;
        }

        if (!any)
        {
            key.WriteNull(rl, dl);
            value.WriteNull(rl, dl);
        }
    }

    public override void WriteNull(int rl, int dl)
    {
        key.WriteNull(rl, dl);
        value.WriteNull(rl, dl);
    }
}

internal sealed class VariantWriter(ColumnWriter<byte[]> metadata, ColumnWriter<byte[]> value) : FieldWriter
{
    public override void Write(object? v, int rl, int dl)
    {
        var variant = v switch
        {
            Variant x => x,
            VariantValue vv => new Variant(VariantMetadata.Encode(vv.Metadata.Keys, vv.Metadata.SortedStrings), vv.ValueBytes()),
            null => throw new ValidationException("Null variant value"),
            _ => Variant.Of(v),
        };
        if (variant.Metadata is null)
        {
            throw new ValidationException("Cannot write an uninitialized Variant");
        }

        metadata.Add(rl, dl, variant.Metadata);
        value.Add(rl, dl, variant.Value);
    }

    public override void WriteNull(int rl, int dl)
    {
        metadata.AddNull(rl, dl);
        value.AddNull(rl, dl);
    }
}

/// <summary>Builds the column writers and the shredding tree for an Iceberg schema.</summary>
internal static class WriterBuilder
{
    public static FieldWriter Build(Iceberg.Schema schema, ParquetSchema file, WriterSettings settings, List<ColumnWriter> columns)
    {
        var root = BuildStruct(schema.AsStruct, file.Root, settings, columns);
        return root;
    }

    private static StructWriter BuildStruct(StructType type, SchemaNode group, WriterSettings settings, List<ColumnWriter> columns)
    {
        var writers = new FieldWriter[type.Fields.Count];
        var childIndex = 0;
        for (var i = 0; i < type.Fields.Count; i++)
        {
            var field = type.Fields[i];
            if (field.Type.TypeId == TypeId.Unknown)
            {
                writers[i] = SkipWriter.Instance;
                continue;
            }

            var node = group.Children[childIndex++];
            writers[i] = BuildField(field, node, settings, columns);
        }

        return new StructWriter(type, writers);
    }

    private static FieldWriter BuildField(NestedField field, SchemaNode node, WriterSettings settings, List<ColumnWriter> columns)
    {
        var inner = BuildType(field.Type, node, field.Id, settings, columns);
        return node.Repetition == Repetition.Optional ? new OptionalWriter(inner) : new RequiredWriter(inner, field.Name);
    }

    private static FieldWriter BuildType(IcebergType type, SchemaNode node, int fieldId, WriterSettings settings, List<ColumnWriter> columns)
    {
        switch (type)
        {
            case StructType s:
                return BuildStruct(s, node, settings, columns);
            case ListType l:
            {
                var repeated = node.Children[0];
                var element = BuildField(l.ElementField, repeated.Children[0], settings, columns);
                return new ListWriter(repeated.MaxRep, element);
            }

            case MapType m:
            {
                var repeated = node.Children[0];
                var key = BuildField(m.KeyField, repeated.Children[0], settings, columns);
                var value = BuildField(m.ValueField, repeated.Children[1], settings, columns);
                return new MapWriter(repeated.MaxRep, key, value);
            }
        }

        if (type.TypeId == TypeId.Variant && node.Child("typed_value") is not null)
        {
            var metadataColumn = new ColumnWriter<byte[]>(node.Children[0], fieldId, settings, new BinaryCodec(false, false), collectStats: false);
            columns.Add(metadataColumn);
            return new ShreddedVariantWriter(metadataColumn, ShreddingSchema.BuildNode(node, fieldId, settings, columns));
        }

        if (type.TypeId == TypeId.Variant)
        {
            var metadata = new ColumnWriter<byte[]>(node.Children[0], fieldId, settings, new BinaryCodec(false, false), collectStats: false);
            var value = new ColumnWriter<byte[]>(node.Children[1], fieldId, settings, new BinaryCodec(false, false), collectStats: false);
            columns.Add(metadata);
            columns.Add(value);
            return new VariantWriter(metadata, value);
        }

        return Leaf(type, node, fieldId, settings, columns);
    }

    private static FieldWriter Leaf(IcebergType type, SchemaNode node, int fieldId, WriterSettings settings, List<ColumnWriter> columns)
    {
        LeafWriter<T> Make<T>(PhysicalCodec<T> codec, Func<object, T> convert, bool stats = true)
            where T : notnull
        {
            var column = new ColumnWriter<T>(node, fieldId, settings, codec, stats);
            columns.Add(column);
            return new LeafWriter<T>(column, convert);
        }

        object Norm(object v) => Values.Normalize(type, v);

        switch (type.TypeId)
        {
            case TypeId.Unknown:
                return Make(Int32Codec.Instance, _ => 0, stats: false);
            case TypeId.Boolean:
                return Make(BooleanCodec.Instance, v => v is bool b ? b : (bool)Norm(v));
            case TypeId.Int or TypeId.Date:
                return Make(Int32Codec.Instance, v => v is int i ? i : (int)Norm(v));
            case TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs:
                return Make(Int64Codec.Instance, v => v is long l ? l : (long)Norm(v));
            case TypeId.Float:
                return Make(FloatCodec.Instance, v => v is float f ? f : (float)Norm(v));
            case TypeId.Double:
                return Make(DoubleCodec.Instance, v => v is double d ? d : (double)Norm(v));
            case TypeId.String:
            {
                // Strings longer than .NET allows arrive as Utf8String (their UTF-8 bytes).
                var column = new ColumnWriter<byte[]>(node, fieldId, settings, new BinaryCodec(false, false, utf8: true), collectStats: true);
                columns.Add(column);
                return new StringLeafWriter(column, v => v switch
                {
                    string s => TextEncoding.UTF8.GetBytes(s),
                    Utf8String u => u.Bytes,
                    _ => Utf8String.GetBytes(Norm(v)),
                });
            }

            case TypeId.Uuid:
                return Make(new BinaryCodec(true, false), v => Values.UuidToBytes(v is Guid g ? g : (Guid)Norm(v)));
            case TypeId.Fixed:
            {
                var length = ((FixedType)type).Length;
                return Make(new BinaryCodec(true, false), v =>
                {
                    var b = v as byte[] ?? (byte[])Norm(v);
                    return b.Length == length ? b : throw new ValidationException($"Value of {b.Length} bytes does not fit {type}");
                });
            }

            case TypeId.Binary:
                return Make(new BinaryCodec(false, false), v => v as byte[] ?? (byte[])Norm(v));
            case TypeId.Geometry or TypeId.Geography:
                return Make(new BinaryCodec(false, false), v => v switch
                {
                    byte[] b => b,
                    string wkt => Geo.Wkt.ToWkb(wkt),
                    _ => throw new ValidationException($"Expected WKB bytes for {type}, got {v.GetType().Name}"),
                }, stats: false);
            case TypeId.Decimal:
            {
                // Values were validated (scale and precision) by RowNormalizer.
                var scale = ((DecimalType)type).Scale;
                BigInteger Unscaled(object v) => (v is IcebergDecimal d ? d : (IcebergDecimal)Norm(v)).Rescale(scale).Unscaled;
                switch (node.PhysicalType)
                {
                    case PhysicalType.Int32:
                        return Make(Int32Codec.Instance, v => (int)Unscaled(v));
                    case PhysicalType.Int64:
                        return Make(Int64Codec.Instance, v => (long)Unscaled(v));
                    default:
                    {
                        var width = node.TypeLength;
                        return Make(new BinaryCodec(true, true), v => ToFixedBigEndian(Unscaled(v), width));
                    }
                }
            }

            default:
                throw new NotSupportedException($"Cannot write Iceberg type {type} to Parquet");
        }
    }

    /// <summary>Two's complement big-endian bytes, sign-extended to <paramref name="width"/>.</summary>
    public static byte[] ToFixedBigEndian(BigInteger value, int width)
    {
        var bytes = value.ToByteArray(isUnsigned: false, isBigEndian: true);
        if (bytes.Length > width)
        {
            throw new ValidationException($"Decimal value {value} does not fit in {width} bytes");
        }

        if (bytes.Length == width)
        {
            return bytes;
        }

        var result = new byte[width];
        if (value.Sign < 0)
        {
            result.AsSpan(0, width - bytes.Length).Fill(0xFF);
        }

        bytes.CopyTo(result, width - bytes.Length);
        return result;
    }
}
