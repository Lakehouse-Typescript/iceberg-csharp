using System.Numerics;
using System.Text;
using Iceberg.Data;
using Iceberg.Mapping;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Avro;

/// <summary>
/// Reads Iceberg values straight from Avro binary data. A reader is compiled once per file from the projected
/// Iceberg type and the file's writer schema, so rows are decoded without an intermediate <see cref="AvroRecord"/>
/// tree and without resolving fields or types again for every value. Shapes without a dedicated reader are decoded
/// generically and converted by <see cref="AvroValues.ToIceberg"/>, exactly as before.
/// </summary>
internal abstract class AvroValueReader
{
    public abstract object? Read(AvroDecoder decoder);

    /// <summary>Compiles a reader of <paramref name="readType"/> values stored as <paramref name="fileSchema"/>.</summary>
    public static AvroValueReader Compile(IcebergType readType, AvroSchema fileSchema, NameMapping? mapping)
    {
        if (fileSchema is not AvroUnionSchema union)
        {
            return CompileValue(readType, fileSchema, mapping);
        }

        if (union.Branches.Count == 2)
        {
            var nullIndex = union.Branches[0].Kind == AvroKind.Null ? 0 : union.Branches[1].Kind == AvroKind.Null ? 1 : -1;
            if (nullIndex >= 0 && union.Branches[1 - nullIndex].Kind is not (AvroKind.Null or AvroKind.Union))
            {
                return new NullableReader(nullIndex, CompileValue(readType, union.Branches[1 - nullIndex], mapping));
            }
        }

        return new GenericReader(readType, fileSchema, mapping);
    }

    /// <summary>The root reader of a data file, or null when the generic conversion must be used.</summary>
    public static AvroValueReader? CompileRecord(StructType readType, AvroRecordSchema schema, NameMapping? mapping)
    {
        var fields = readType.Fields;
        var targets = new int[schema.Fields.Count];
        Array.Fill(targets, -1);
        var missing = new List<(int Index, NestedField Field)>();
        for (var i = 0; i < fields.Count; i++)
        {
            var pos = AvroValues.FindField(schema, fields[i], mapping);
            if (pos < 0)
            {
                missing.Add((i, fields[i]));
            }
            else if (targets[pos] >= 0)
            {
                // Two projected fields read the same file field.
                return null;
            }
            else
            {
                targets[pos] = i;
            }
        }

        var readers = new AvroValueReader?[targets.Length];
        var schemas = new AvroSchema[targets.Length];
        for (var j = 0; j < targets.Length; j++)
        {
            var avroField = schema.Fields[j];
            schemas[j] = avroField.Schema;
            if (targets[j] >= 0)
            {
                readers[j] = Compile(fields[targets[j]].Type, avroField.Schema, mapping?.Find(avroField.Name)?.Nested);
            }
        }

        return new RecordReader(readType, targets, readers, schemas, [.. missing]);
    }

    private static AvroValueReader CompileValue(IcebergType readType, AvroSchema schema, NameMapping? mapping)
    {
        if (schema.Kind == AvroKind.Null)
        {
            return NullReader.Instance;
        }

        switch (readType)
        {
            case StructType st:
                return (schema is AvroRecordSchema record ? CompileRecord(st, record, mapping) : null)
                    ?? new GenericReader(readType, schema, mapping);
            case ListType list:
                return schema is AvroArraySchema array
                    ? new ListReader(Compile(list.ElementType, array.Items, mapping?.Find("element")?.Nested))
                    : new GenericReader(readType, schema, mapping);
            case MapType map:
            {
                var keyMapping = mapping?.Find("key")?.Nested;
                var valueMapping = mapping?.Find("value")?.Nested;
                if (schema is AvroMapSchema avroMap && map.KeyType.TypeId == TypeId.String)
                {
                    return new StringMapReader(Compile(map.ValueType, avroMap.Values, valueMapping));
                }

                if (schema is AvroArraySchema { Items: AvroRecordSchema { Fields.Count: >= 2 } entry })
                {
                    return new EntryMapReader(
                        Compile(map.KeyType, entry.Fields[0].Schema, keyMapping),
                        Compile(map.ValueType, entry.Fields[1].Schema, valueMapping),
                        [.. entry.Fields.Skip(2).Select(f => f.Schema)]);
                }

                return new GenericReader(readType, schema, mapping);
            }
        }

        if (readType.TypeId == TypeId.Variant)
        {
            return schema is AvroRecordSchema variant
                && variant.Position("metadata") is { } metadata && variant.Position("value") is { } value
                && variant.Fields[metadata].Schema is AvroPrimitiveSchema { Kind: AvroKind.Bytes }
                && variant.Fields[value].Schema is AvroPrimitiveSchema { Kind: AvroKind.Bytes }
                ? new VariantReader(metadata, value, [.. variant.Fields.Select(f => f.Schema)])
                : new GenericReader(readType, schema, mapping);
        }

        return CompilePrimitive(readType, schema) ?? new GenericReader(readType, schema, mapping);
    }

    /// <summary>
    /// A typed reader for the primitive conversions <see cref="AvroValues.ToIceberg"/> performs; null for the
    /// combinations it rejects (they fail when a value is read, as before) or that are too rare to specialize.
    /// </summary>
    private static AvroValueReader? CompilePrimitive(IcebergType readType, AvroSchema schema)
    {
        IcebergType fileType;
        try
        {
            fileType = AvroValues.PrimitiveFileType(schema);
        }
        catch (Exception)
        {
            // The generic path reports the problem when (and only when) a value is read.
            return null;
        }

        var file = fileType.TypeId;
        var read = readType.TypeId;
        var same = file == read && fileType is not DecimalType;
        switch (schema.Kind)
        {
            case AvroKind.Boolean when same:
                return BooleanReader.Instance;
            case AvroKind.Int when file == TypeId.Time:
                return same ? new IntReader(IntConversion.TimeMillis) : null;
            case AvroKind.Int when file is TypeId.Int or TypeId.Date:
                return (file, read) switch
                {
                    _ when same => new IntReader(IntConversion.None),
                    (TypeId.Int, TypeId.Long) => new IntReader(IntConversion.Long),
                    (TypeId.Date, TypeId.Timestamp) => new IntReader(IntConversion.DateToMicros),
                    (TypeId.Date, TypeId.TimestampNs) => new IntReader(IntConversion.DateToNanos),
                    _ => null,
                };
            case AvroKind.Long when same:
                return new LongReader(file is TypeId.Timestamp or TypeId.TimestampTz
                    && schema.LogicalType is "timestamp-millis" or "local-timestamp-millis");
            case AvroKind.Float:
                return same ? new FloatReader(widen: false) : (file, read) == (TypeId.Float, TypeId.Double) ? new FloatReader(widen: true) : null;
            case AvroKind.Double when same:
                return DoubleReader.Instance;
            case AvroKind.String when same && file == TypeId.String:
                return StringReader.Instance;
            case AvroKind.Enum when same && file == TypeId.String:
                return new EnumReader(((AvroEnumSchema)schema).Symbols);
            case AvroKind.Bytes when file == TypeId.Binary:
                return same || read is TypeId.Geometry or TypeId.Geography ? new BytesReader(-1) : null;
            case AvroKind.Fixed when file == TypeId.Fixed:
                return same ? new BytesReader(((AvroFixedSchema)schema).Size) : null;
            case AvroKind.Fixed when file == TypeId.Uuid:
                return same ? new UuidReader(((AvroFixedSchema)schema).Size) : null;
            case AvroKind.Bytes or AvroKind.Fixed when fileType is DecimalType fileDecimal && readType is DecimalType readDecimal:
                return new DecimalReader(schema is AvroFixedSchema f ? f.Size : -1, fileDecimal.Scale, readDecimal.Scale);
            default:
                return null;
        }
    }

    // ---------------------------------------------------------------- structure

    /// <summary>Decodes generically and converts, for shapes without a dedicated reader.</summary>
    private sealed class GenericReader(IcebergType readType, AvroSchema schema, NameMapping? mapping) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder) => AvroValues.ToIceberg(readType, schema, decoder.Read(schema), mapping);
    }

    private sealed class NullReader : AvroValueReader
    {
        public static readonly NullReader Instance = new();

        public override object? Read(AvroDecoder decoder) => null;
    }

    /// <summary>A <c>["null", T]</c> (or <c>[T, "null"]</c>) union.</summary>
    private sealed class NullableReader(int nullIndex, AvroValueReader inner) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder) => decoder.ReadUnionBranch(2) == nullIndex ? null : inner.Read(decoder);
    }

    private sealed class RecordReader(StructType type, int[] targets, AvroValueReader?[] readers, AvroSchema[] schemas,
        (int Index, NestedField Field)[] missing) : AvroValueReader
    {
        private readonly int _width = type.Fields.Count;

        public override object? Read(AvroDecoder decoder)
        {
            var values = new object?[_width];
            for (var j = 0; j < targets.Length; j++)
            {
                var reader = readers[j];
                if (reader is null)
                {
                    decoder.Skip(schemas[j]);
                }
                else
                {
                    values[targets[j]] = reader.Read(decoder);
                }
            }

            foreach (var (index, field) in missing)
            {
                if (field.InitialDefault is not null)
                {
                    values[index] = Projections.MissingValue(field);
                }
            }

            return new Record(type, values);
        }
    }

    private sealed class ListReader(AvroValueReader element) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            var list = new List<object?>();
            for (var count = decoder.ReadBlockCount(); count != 0; count = decoder.ReadBlockCount())
            {
                for (var i = 0L; i < count; i++)
                {
                    list.Add(element.Read(decoder));
                }
            }

            return list;
        }
    }

    /// <summary>An Avro map (string keys). A repeated key keeps its first position and its last value.</summary>
    private sealed class StringMapReader(AvroValueReader value) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            var entries = new List<KeyValuePair<object?, object?>>();
            Dictionary<string, int>? positions = null;
            for (var count = decoder.ReadBlockCount(); count != 0; count = decoder.ReadBlockCount())
            {
                for (var i = 0L; i < count; i++)
                {
                    var key = decoder.ReadString();
                    var item = value.Read(decoder);
                    var existing = Find(entries, ref positions, key);
                    if (existing >= 0)
                    {
                        entries[existing] = new KeyValuePair<object?, object?>(key, item);
                    }
                    else
                    {
                        positions?.Add(key, entries.Count);
                        entries.Add(new KeyValuePair<object?, object?>(key, item));
                    }
                }
            }

            return entries;
        }

        private static int Find(List<KeyValuePair<object?, object?>> entries, ref Dictionary<string, int>? positions, string key)
        {
            const int linearLimit = 8;
            if (positions is null && entries.Count < linearLimit)
            {
                for (var i = 0; i < entries.Count; i++)
                {
                    if (string.Equals((string)entries[i].Key!, key, StringComparison.Ordinal))
                    {
                        return i;
                    }
                }

                return -1;
            }

            if (positions is null)
            {
                positions = new Dictionary<string, int>(StringComparer.Ordinal);
                for (var i = 0; i < entries.Count; i++)
                {
                    positions.Add((string)entries[i].Key!, i);
                }
            }

            return positions.TryGetValue(key, out var index) ? index : -1;
        }
    }

    /// <summary>A map stored as an array of key/value records.</summary>
    private sealed class EntryMapReader(AvroValueReader key, AvroValueReader value, AvroSchema[] extra) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            var entries = new List<KeyValuePair<object?, object?>>();
            for (var count = decoder.ReadBlockCount(); count != 0; count = decoder.ReadBlockCount())
            {
                for (var i = 0L; i < count; i++)
                {
                    var k = key.Read(decoder);
                    var v = value.Read(decoder);
                    foreach (var schema in extra)
                    {
                        decoder.Skip(schema);
                    }

                    entries.Add(new KeyValuePair<object?, object?>(k, v));
                }
            }

            return entries;
        }
    }

    private sealed class VariantReader(int metadataField, int valueField, AvroSchema[] schemas) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            byte[]? metadata = null;
            byte[]? value = null;
            for (var j = 0; j < schemas.Length; j++)
            {
                if (j == metadataField)
                {
                    metadata = decoder.ReadBytes();
                }
                else if (j == valueField)
                {
                    value = decoder.ReadBytes();
                }
                else
                {
                    decoder.Skip(schemas[j]);
                }
            }

            return new Variant(metadata!, value!);
        }
    }

    // ---------------------------------------------------------------- primitives

    private sealed class BooleanReader : AvroValueReader
    {
        public static readonly BooleanReader Instance = new();
        private static readonly object True = true;
        private static readonly object False = false;

        public override object? Read(AvroDecoder decoder) => decoder.ReadByte() != 0 ? True : False;
    }

    private enum IntConversion
    {
        None,
        Long,
        TimeMillis,
        DateToMicros,
        DateToNanos,
    }

    private sealed class IntReader(IntConversion conversion) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            // Each arm boxes its own type: an int stays an int.
            var value = decoder.ReadInt();
            return conversion switch
            {
                IntConversion.None => (object)value,
                IntConversion.Long => (long)value,
                IntConversion.TimeMillis => (long)value * 1000,
                IntConversion.DateToMicros => checked(value * Values.MicrosPerDay),
                _ => checked(value * Values.MicrosPerDay * 1000),
            };
        }
    }

    private sealed class LongReader(bool millis) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            var value = decoder.ReadLong();
            return millis ? unchecked(value * 1000) : value;
        }
    }

    private sealed class FloatReader(bool widen) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            var value = decoder.ReadFloat();
            return widen ? (double)value : (object)value;
        }
    }

    private sealed class DoubleReader : AvroValueReader
    {
        public static readonly DoubleReader Instance = new();

        public override object? Read(AvroDecoder decoder) => decoder.ReadDouble();
    }

    private sealed class StringReader : AvroValueReader
    {
        public static readonly StringReader Instance = new();

        public override object? Read(AvroDecoder decoder) => decoder.ReadStringValue();
    }

    private sealed class EnumReader(IReadOnlyList<string> symbols) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            var index = decoder.ReadInt();
            return index >= 0 && index < symbols.Count ? symbols[index] : throw new IcebergException($"Invalid enum index {index}");
        }
    }

    /// <summary>Raw bytes: an Avro <c>bytes</c> value (<paramref name="size"/> -1) or a <c>fixed</c> of that size.</summary>
    private sealed class BytesReader(int size) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder) => size < 0 ? decoder.ReadBytes() : decoder.ReadFixed(size);
    }

    private sealed class UuidReader(int size) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder) => Values.UuidFromBytes(decoder.ReadSpan(size));
    }

    private sealed class DecimalReader(int size, int fileScale, int readScale) : AvroValueReader
    {
        public override object? Read(AvroDecoder decoder)
        {
            var bytes = decoder.ReadSpan(size < 0 ? checked((int)decoder.ReadLong()) : size);
            return new IcebergDecimal(new BigInteger(bytes, isUnsigned: false, isBigEndian: true), fileScale).Rescale(readScale);
        }
    }
}
