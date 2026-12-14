using System.Buffers.Binary;
using System.Text;
using Iceberg.Data;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Avro;

/// <summary>
/// The in-memory block of an Avro container file being written. Compiled writers append to it directly; the
/// generic <see cref="AvroEncoder"/> appends through the <see cref="Stream"/> interface.
/// </summary>
internal sealed class AvroBuffer : Stream
{
    private byte[] _data = new byte[4096];
    private int _count;
    private AvroEncoder? _encoder;

    /// <summary>Bytes written so far.</summary>
    public int Count => _count;

    public ReadOnlySpan<byte> WrittenSpan => _data.AsSpan(0, _count);

    /// <summary>The generic encoder appending to this buffer.</summary>
    public AvroEncoder Encoder => _encoder ??= new AvroEncoder(this);

    public void Reset() => _count = 0;

    /// <summary>Drops everything written after <paramref name="count"/> bytes.</summary>
    public void Truncate(int count) => _count = count;

    private void Grow(int extra)
    {
        var needed = (long)_count + extra;
        if (needed > Array.MaxLength)
        {
            throw new IcebergException($"An Avro block of {needed} bytes exceeds the largest .NET array");
        }

        Array.Resize(ref _data, (int)Math.Min(Math.Max((long)_data.Length * 2, needed), Array.MaxLength));
    }

    private Span<byte> Reserve(int length)
    {
        if (length > _data.Length - _count)
        {
            Grow(length);
        }

        var span = _data.AsSpan(_count, length);
        _count += length;
        return span;
    }

    public void WriteRawByte(byte value)
    {
        if (_count == _data.Length)
        {
            Grow(1);
        }

        _data[_count++] = value;
    }

    /// <summary>Writes a zig-zag variable-length long (also used for ints, lengths and union branches).</summary>
    public void WriteVarLong(long value)
    {
        if (_data.Length - _count < 10)
        {
            Grow(10);
        }

        var n = (ulong)((value << 1) ^ (value >> 63));
        var data = _data;
        var pos = _count;
        while (n >= 0x80)
        {
            data[pos++] = (byte)(n | 0x80);
            n >>= 7;
        }

        data[pos++] = (byte)n;
        _count = pos;
    }

    public void WriteFloat(float value) => BinaryPrimitives.WriteSingleLittleEndian(Reserve(4), value);

    public void WriteDouble(double value) => BinaryPrimitives.WriteDoubleLittleEndian(Reserve(8), value);

    public void WriteRaw(ReadOnlySpan<byte> bytes) => bytes.CopyTo(Reserve(bytes.Length));

    public void WriteBytes(ReadOnlySpan<byte> bytes)
    {
        WriteVarLong(bytes.Length);
        WriteRaw(bytes);
    }

    public void WriteString(string value)
    {
        // Up to 21 UTF-16 units encode to at most 63 bytes, whose length prefix is a single byte.
        if (value.Length <= 21)
        {
            if (_data.Length - _count < 64)
            {
                Grow(64);
            }

            var written = Encoding.UTF8.GetBytes(value, _data.AsSpan(_count + 1));
            _data[_count] = (byte)(written << 1);
            _count += written + 1;
            return;
        }

        var length = Encoding.UTF8.GetByteCount(value);
        WriteVarLong(length);
        Encoding.UTF8.GetBytes(value, Reserve(length));
    }

    // ---- Stream ----

    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => true;
    public override long Length => _count;

    public override long Position
    {
        get => _count;
        set => throw new NotSupportedException();
    }

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => WriteRaw(buffer.AsSpan(offset, count));
    public override void Write(ReadOnlySpan<byte> buffer) => WriteRaw(buffer);
    public override void WriteByte(byte value) => WriteRawByte(value);
}

/// <summary>
/// Writes Iceberg values straight to Avro binary data. A writer is compiled once per file from the Iceberg type
/// and the Avro schema it is written with. Values in this library's canonical representation take a typed path;
/// anything else is converted by <see cref="AvroValues.ToAvro"/> and encoded generically, exactly as before.
/// </summary>
internal abstract class AvroValueWriter
{
    public abstract void Write(AvroBuffer output, object? value);

    public static AvroValueWriter Compile(IcebergType type, AvroSchema schema)
    {
        var generic = new GenericWriter(type, schema);
        if (type.TypeId == TypeId.Unknown)
        {
            return generic;
        }

        if (schema is not AvroUnionSchema union)
        {
            return CompileTyped(type, schema) is { } typed ? new RequiredWriter(typed, generic) : generic;
        }

        if (union.Branches.Count == 2)
        {
            var nullIndex = union.Branches[0].Kind == AvroKind.Null ? 0 : union.Branches[1].Kind == AvroKind.Null ? 1 : -1;
            if (nullIndex >= 0 && union.Branches[1 - nullIndex].Kind is not (AvroKind.Null or AvroKind.Union)
                && CompileTyped(type, union.Branches[1 - nullIndex]) is { } typed)
            {
                return new NullableWriter(nullIndex, typed, generic);
            }
        }

        return generic;
    }

    private static TypedWriter? CompileTyped(IcebergType type, AvroSchema schema)
    {
        switch (type)
        {
            case StructType st:
                return schema is AvroRecordSchema record && record.Fields.Count == st.Fields.Count
                    ? new StructWriter([.. st.Fields.Select((f, i) => Compile(f.Type, record.Fields[i].Schema))])
                    : null;
            case ListType list:
                return schema is AvroArraySchema array ? new ListWriter(Compile(list.ElementType, array.Items)) : null;
            case MapType map when schema is AvroMapSchema avroMap:
                return new StringMapWriter(Compile(map.ValueType, avroMap.Values));
            case MapType map:
                return schema is AvroArraySchema { Items: AvroRecordSchema { Fields.Count: 2 } entry }
                    ? new EntryMapWriter(Compile(map.KeyType, entry.Fields[0].Schema), Compile(map.ValueType, entry.Fields[1].Schema))
                    : null;
        }

        return (type.TypeId, schema.Kind) switch
        {
            (TypeId.Boolean, AvroKind.Boolean) => BooleanWriter.Instance,
            (TypeId.Int or TypeId.Date, AvroKind.Int) => IntWriter.Instance,
            (TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs, AvroKind.Long) => LongWriter.Instance,
            (TypeId.Float, AvroKind.Float) => FloatWriter.Instance,
            (TypeId.Double, AvroKind.Double) => DoubleWriter.Instance,
            (TypeId.String, AvroKind.String) => StringWriter.Instance,
            (TypeId.Binary or TypeId.Geometry or TypeId.Geography, AvroKind.Bytes) => BytesWriter.Instance,
            (TypeId.Fixed, AvroKind.Fixed) => new FixedWriter(((AvroFixedSchema)schema).Size),
            (TypeId.Uuid, AvroKind.Fixed) when ((AvroFixedSchema)schema).Size == 16 => UuidWriter.Instance,
            (TypeId.Decimal, AvroKind.Fixed) when ((AvroFixedSchema)schema).Size <= DecimalWriter.MaxSize => new DecimalWriter(((AvroFixedSchema)schema).Size),
            (TypeId.Variant, AvroKind.Record) when schema is AvroRecordSchema { Fields.Count: 2 } variant
                && variant.Fields.All(f => f.Schema is AvroPrimitiveSchema { Kind: AvroKind.Bytes })
                && variant.Position("metadata") is { } metadata && variant.Position("value") is not null => new VariantWriter(metadata == 0),
            _ => null,
        };
    }

    /// <summary>Whether this writer takes boxed ints (or longs) directly, so callers may pass them unboxed.</summary>
    private bool Takes<TWriter>()
        where TWriter : TypedWriter => this is RequiredWriter required && required.Inner is TWriter;

    // ---------------------------------------------------------------- wrappers

    /// <summary>Converts and encodes generically.</summary>
    private sealed class GenericWriter(IcebergType type, AvroSchema schema) : AvroValueWriter
    {
        public override void Write(AvroBuffer output, object? value) => output.Encoder.Write(schema, AvroValues.ToAvro(type, schema, value));
    }

    private sealed class RequiredWriter(TypedWriter inner, GenericWriter generic) : AvroValueWriter
    {
        public TypedWriter Inner => inner;

        public override void Write(AvroBuffer output, object? value)
        {
            if (value is null || !inner.TryWrite(output, value))
            {
                generic.Write(output, value);
            }
        }
    }

    /// <summary>A <c>["null", T]</c> (or <c>[T, "null"]</c>) union.</summary>
    private sealed class NullableWriter(int nullIndex, TypedWriter inner, GenericWriter generic) : AvroValueWriter
    {
        public override void Write(AvroBuffer output, object? value)
        {
            if (value is null)
            {
                output.WriteRawByte((byte)(nullIndex << 1));
                return;
            }

            var start = output.Count;
            output.WriteRawByte((byte)((1 - nullIndex) << 1));
            if (!inner.TryWrite(output, value))
            {
                output.Truncate(start);
                generic.Write(output, value);
            }
        }
    }

    /// <summary>Writes a non-null value in its canonical representation.</summary>
    private abstract class TypedWriter
    {
        /// <summary>Returns false, having written nothing, when <paramref name="value"/> needs the generic path.</summary>
        public abstract bool TryWrite(AvroBuffer output, object value);
    }

    // ---------------------------------------------------------------- structure

    private sealed class StructWriter(AvroValueWriter[] fields) : TypedWriter
    {
        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not Record record || record.Count < fields.Length)
            {
                return false;
            }

            for (var i = 0; i < fields.Length; i++)
            {
                fields[i].Write(output, record[i]);
            }

            return true;
        }
    }

    private sealed class ListWriter(AvroValueWriter element) : TypedWriter
    {
        public override bool TryWrite(AvroBuffer output, object value)
        {
            switch (value)
            {
                case List<object?> list:
                    if (list.Count > 0)
                    {
                        output.WriteVarLong(list.Count);
                        foreach (var item in list)
                        {
                            element.Write(output, item);
                        }
                    }

                    break;
                case IReadOnlyList<long> longs when element.Takes<LongWriter>():
                    if (longs.Count > 0)
                    {
                        output.WriteVarLong(longs.Count);
                        for (var i = 0; i < longs.Count; i++)
                        {
                            output.WriteVarLong(longs[i]);
                        }
                    }

                    break;
                case IReadOnlyList<int> ints when element.Takes<IntWriter>():
                    if (ints.Count > 0)
                    {
                        output.WriteVarLong(ints.Count);
                        for (var i = 0; i < ints.Count; i++)
                        {
                            output.WriteVarLong(ints[i]);
                        }
                    }

                    break;
                default:
                    return false;
            }

            output.WriteRawByte(0);
            return true;
        }
    }

    /// <summary>An Avro map: string keys.</summary>
    private sealed class StringMapWriter(AvroValueWriter value) : TypedWriter
    {
        public override bool TryWrite(AvroBuffer output, object map)
        {
            if (map is not List<KeyValuePair<object?, object?>> entries)
            {
                return false;
            }

            foreach (var entry in entries)
            {
                if (entry.Key is not string)
                {
                    return false;
                }
            }

            if (entries.Count > 0)
            {
                output.WriteVarLong(entries.Count);
                foreach (var entry in entries)
                {
                    output.WriteString((string)entry.Key!);
                    value.Write(output, entry.Value);
                }
            }

            output.WriteRawByte(0);
            return true;
        }
    }

    /// <summary>A map stored as an array of key/value records.</summary>
    private sealed class EntryMapWriter(AvroValueWriter key, AvroValueWriter value) : TypedWriter
    {
        private readonly bool _intKeys = key.Takes<IntWriter>();
        private readonly bool _longValues = value.Takes<LongWriter>();
        private readonly bool _bytesValues = value.Takes<BytesWriter>();

        public override bool TryWrite(AvroBuffer output, object map)
        {
            switch (map)
            {
                case List<KeyValuePair<object?, object?>> entries:
                    if (entries.Count > 0)
                    {
                        output.WriteVarLong(entries.Count);
                        foreach (var entry in entries)
                        {
                            key.Write(output, entry.Key);
                            value.Write(output, entry.Value);
                        }
                    }

                    break;

                // Manifest metrics: maps from field id to a count or a bound.
                case Dictionary<int, long> counts when _intKeys && _longValues:
                    if (counts.Count > 0)
                    {
                        output.WriteVarLong(counts.Count);
                        foreach (var (k, v) in counts)
                        {
                            output.WriteVarLong(k);
                            output.WriteVarLong(v);
                        }
                    }

                    break;
                case Dictionary<int, byte[]> bounds when _intKeys && _bytesValues && !bounds.ContainsValue(null!):
                    if (bounds.Count > 0)
                    {
                        output.WriteVarLong(bounds.Count);
                        foreach (var (k, v) in bounds)
                        {
                            output.WriteVarLong(k);
                            output.WriteBytes(v);
                        }
                    }

                    break;
                default:
                    return false;
            }

            output.WriteRawByte(0);
            return true;
        }
    }

    private sealed class VariantWriter(bool metadataFirst) : TypedWriter
    {
        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not Variant { Metadata: not null, Value: not null } variant)
            {
                return false;
            }

            output.WriteBytes(metadataFirst ? variant.Metadata : variant.Value);
            output.WriteBytes(metadataFirst ? variant.Value : variant.Metadata);
            return true;
        }
    }

    // ---------------------------------------------------------------- primitives

    private sealed class BooleanWriter : TypedWriter
    {
        public static readonly BooleanWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not bool b)
            {
                return false;
            }

            output.WriteRawByte(b ? (byte)1 : (byte)0);
            return true;
        }
    }

    private sealed class IntWriter : TypedWriter
    {
        public static readonly IntWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not int i)
            {
                return false;
            }

            output.WriteVarLong(i);
            return true;
        }
    }

    private sealed class LongWriter : TypedWriter
    {
        public static readonly LongWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not long l)
            {
                return false;
            }

            output.WriteVarLong(l);
            return true;
        }
    }

    private sealed class FloatWriter : TypedWriter
    {
        public static readonly FloatWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not float f)
            {
                return false;
            }

            output.WriteFloat(f);
            return true;
        }
    }

    private sealed class DoubleWriter : TypedWriter
    {
        public static readonly DoubleWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not double d)
            {
                return false;
            }

            output.WriteDouble(d);
            return true;
        }
    }

    private sealed class StringWriter : TypedWriter
    {
        public static readonly StringWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            switch (value)
            {
                case string s:
                    output.WriteString(s);
                    return true;
                case Utf8String u:
                    output.WriteBytes(u.Bytes);
                    return true;
                default:
                    return false;
            }
        }
    }

    private sealed class BytesWriter : TypedWriter
    {
        public static readonly BytesWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not byte[] bytes)
            {
                return false;
            }

            output.WriteBytes(bytes);
            return true;
        }
    }

    private sealed class FixedWriter(int size) : TypedWriter
    {
        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not byte[] bytes || bytes.Length != size)
            {
                return false;
            }

            output.WriteRaw(bytes);
            return true;
        }
    }

    private sealed class UuidWriter : TypedWriter
    {
        public static readonly UuidWriter Instance = new();

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not Guid guid)
            {
                return false;
            }

            Span<byte> bytes = stackalloc byte[16];
            guid.TryWriteBytes(bytes, bigEndian: true, out _);
            output.WriteRaw(bytes);
            return true;
        }
    }

    /// <summary>The unscaled value as a sign-extended two's-complement big-endian fixed.</summary>
    private sealed class DecimalWriter(int size) : TypedWriter
    {
        public const int MaxSize = 64;

        public override bool TryWrite(AvroBuffer output, object value)
        {
            if (value is not IcebergDecimal dec)
            {
                return false;
            }

            Span<byte> bytes = stackalloc byte[MaxSize];
            bytes = bytes[..size];
            if (!dec.Unscaled.TryWriteBytes(bytes, out var written, isUnsigned: false, isBigEndian: true))
            {
                // Too large for the column: the generic path reports it.
                return false;
            }

            if (written < size)
            {
                bytes[..written].CopyTo(bytes[(size - written)..]);
                bytes[..(size - written)].Fill(dec.Unscaled.Sign < 0 ? (byte)0xFF : (byte)0);
            }

            output.WriteRaw(bytes);
            return true;
        }
    }
}
