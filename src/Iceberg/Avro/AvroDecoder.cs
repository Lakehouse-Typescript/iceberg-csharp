using System.Buffers.Binary;
using System.Text;

namespace Iceberg.Avro;

/// <summary>A decoded Avro record: values by field position, addressable by field name.</summary>
public sealed class AvroRecord
{
    public AvroRecord(AvroRecordSchema schema, object?[] values)
    {
        if (values.Length != schema.Fields.Count)
        {
            throw new IcebergException($"Record {schema.Name} needs {schema.Fields.Count} values, got {values.Length}");
        }

        Schema = schema;
        Values = values;
    }

    public AvroRecordSchema Schema { get; }
    public IReadOnlyList<object?> Values { get; }

    public bool Has(string field) => Schema.Position(field) is not null;

    public object? this[string field] => Schema.Position(field) is { } p ? Values[p] : null;

    public object? this[int position] => Values[position];

    public override string ToString() =>
        "{" + string.Join(", ", Schema.Fields.Select((f, i) => $"{f.Name}: {Values[i]}")) + "}";
}

/// <summary>Decodes Avro binary encoding against a writer schema.</summary>
internal sealed class AvroDecoder(byte[] buffer, int offset, int length)
{
    private readonly int _end = offset + length;
    private int _pos = offset;

    public bool AtEnd => _pos >= _end;

    /// <summary>Absolute offset of the next unread byte in the underlying buffer.</summary>
    public int Position => _pos;

    /// <summary>
    /// Consumes a datum of <paramref name="schema"/> without materializing it. It reads exactly what
    /// <see cref="Read"/> would and rejects the same malformed input.
    /// </summary>
    public void Skip(AvroSchema schema)
    {
        switch (schema)
        {
            case AvroPrimitiveSchema p:
                switch (p.Kind)
                {
                    case AvroKind.Null:
                        return;
                    case AvroKind.Boolean:
                        ReadByte();
                        return;
                    case AvroKind.Int:
                        ReadInt();
                        return;
                    case AvroKind.Long:
                        ReadLong();
                        return;
                    case AvroKind.Float:
                        SkipBytes(4);
                        return;
                    case AvroKind.Double:
                        SkipBytes(8);
                        return;
                    case AvroKind.Bytes or AvroKind.String:
                        SkipBytes(checked((int)ReadLong()));
                        return;
                    default:
                        throw new IcebergException($"Unexpected Avro primitive {p.Kind}");
                }

            case AvroRecordSchema r:
            {
                var fields = r.Fields;
                for (var i = 0; i < fields.Count; i++)
                {
                    Skip(fields[i].Schema);
                }

                return;
            }

            case AvroEnumSchema e:
            {
                var index = ReadInt();
                if (index < 0 || index >= e.Symbols.Count)
                {
                    throw new IcebergException($"Invalid enum index {index}");
                }

                return;
            }

            case AvroFixedSchema f:
                SkipBytes(f.Size);
                return;
            case AvroArraySchema a:
                for (var count = ReadBlockCount(); count != 0; count = ReadBlockCount())
                {
                    for (var i = 0L; i < count; i++)
                    {
                        Skip(a.Items);
                    }
                }

                return;
            case AvroMapSchema m:
                for (var count = ReadBlockCount(); count != 0; count = ReadBlockCount())
                {
                    for (var i = 0L; i < count; i++)
                    {
                        SkipBytes(checked((int)ReadLong()));
                        Skip(m.Values);
                    }
                }

                return;
            case AvroUnionSchema u:
                Skip(u.Branches[ReadUnionBranch(u.Branches.Count)]);
                return;
            default:
                throw new IcebergException($"Unsupported Avro schema {schema.Kind}");
        }
    }

    /// <summary>Reads a union's branch index, rejecting indexes the union does not have.</summary>
    public int ReadUnionBranch(int branches)
    {
        var branch = (int)ReadLong();
        if (branch < 0 || branch >= branches)
        {
            throw new IcebergException($"Invalid union branch {branch}");
        }

        return branch;
    }

    public object? Read(AvroSchema schema)
    {
        switch (schema)
        {
            case AvroPrimitiveSchema p:
                return p.Kind switch
                {
                    AvroKind.Null => null,
                    AvroKind.Boolean => ReadByte() != 0,
                    AvroKind.Int => ReadInt(),
                    AvroKind.Long => ReadLong(),
                    AvroKind.Float => ReadFloat(),
                    AvroKind.Double => ReadDouble(),
                    AvroKind.Bytes => ReadBytes(),
                    AvroKind.String => ReadStringValue(),
                    _ => throw new IcebergException($"Unexpected Avro primitive {p.Kind}"),
                };
            case AvroRecordSchema r:
            {
                var values = new object?[r.Fields.Count];
                for (var i = 0; i < values.Length; i++)
                {
                    values[i] = Read(r.Fields[i].Schema);
                }

                return new AvroRecord(r, values);
            }

            case AvroEnumSchema e:
            {
                var index = ReadInt();
                return index >= 0 && index < e.Symbols.Count ? e.Symbols[index] : throw new IcebergException($"Invalid enum index {index}");
            }

            case AvroFixedSchema f:
                return ReadFixed(f.Size);
            case AvroArraySchema a:
            {
                var list = new List<object?>();
                for (var count = ReadBlockCount(); count != 0; count = ReadBlockCount())
                {
                    for (var i = 0L; i < count; i++)
                    {
                        list.Add(Read(a.Items));
                    }
                }

                return list;
            }

            case AvroMapSchema m:
            {
                var map = new Dictionary<string, object?>(StringComparer.Ordinal);
                for (var count = ReadBlockCount(); count != 0; count = ReadBlockCount())
                {
                    for (var i = 0L; i < count; i++)
                    {
                        var key = ReadString();
                        map[key] = Read(m.Values);
                    }
                }

                return map;
            }

            case AvroUnionSchema u:
                return Read(u.Branches[ReadUnionBranch(u.Branches.Count)]);

            default:
                throw new IcebergException($"Unsupported Avro schema {schema.Kind}");
        }
    }

    /// <summary>Reads an array/map block count; negative counts are followed by the block's byte size.</summary>
    public long ReadBlockCount()
    {
        var count = ReadLong();
        if (count < 0)
        {
            ReadLong();
            count = -count;
        }

        return count;
    }

    public byte ReadByte()
    {
        EnsureAvailable(1);
        return buffer[_pos++];
    }

    public int ReadInt() => checked((int)ReadLong());

    public long ReadLong()
    {
        // Most varints (branch indexes, small numbers, lengths) fit in one byte.
        var pos = _pos;
        if (pos < _end)
        {
            var first = buffer[pos];
            if (first < 0x80)
            {
                _pos = pos + 1;
                return (first >> 1) ^ -(first & 1);
            }
        }

        return ReadLongSlow();
    }

    private long ReadLongSlow()
    {
        ulong value = 0;
        var shift = 0;
        while (true)
        {
            var b = ReadByte();
            value |= (ulong)(b & 0x7f) << shift;
            if ((b & 0x80) == 0)
            {
                break;
            }

            shift += 7;
            if (shift > 63)
            {
                throw new IcebergException("Malformed Avro varint");
            }
        }

        return (long)(value >> 1) ^ -(long)(value & 1);
    }

    public float ReadFloat()
    {
        EnsureAvailable(4);
        var v = BinaryPrimitives.ReadSingleLittleEndian(buffer.AsSpan(_pos, 4));
        _pos += 4;
        return v;
    }

    public double ReadDouble()
    {
        EnsureAvailable(8);
        var v = BinaryPrimitives.ReadDoubleLittleEndian(buffer.AsSpan(_pos, 8));
        _pos += 8;
        return v;
    }

    public byte[] ReadBytes() => ReadFixed(checked((int)ReadLong()));

    public string ReadString()
    {
        var length = checked((int)ReadLong());
        EnsureAvailable(length);
        var s = Encoding.UTF8.GetString(buffer, _pos, length);
        _pos += length;
        return s;
    }

    /// <summary>Reads a string datum, as <see cref="Utf8String"/> when it is too long for a .NET string.</summary>
    public object ReadStringValue()
    {
        var length = checked((int)ReadLong());
        EnsureAvailable(length);
        var start = _pos;
        _pos += length;
        return length <= Utf8String.MaxDotNetStringLength
            ? Encoding.UTF8.GetString(buffer, start, length)
            : new Utf8String(buffer.AsSpan(start, length).ToArray());
    }

    /// <summary>Consumes <paramref name="size"/> bytes and returns them as a view of the underlying buffer.</summary>
    public ReadOnlySpan<byte> ReadSpan(int size)
    {
        EnsureAvailable(size);
        var span = buffer.AsSpan(_pos, size);
        _pos += size;
        return span;
    }

    public void SkipBytes(int count)
    {
        EnsureAvailable(count);
        _pos += count;
    }

    public byte[] ReadFixed(int size)
    {
        EnsureAvailable(size);
        var bytes = buffer.AsSpan(_pos, size).ToArray();
        _pos += size;
        return bytes;
    }

    private void EnsureAvailable(int count)
    {
        if (count < 0 || count > _end - _pos)
        {
            throw new IcebergException("Unexpected end of Avro data");
        }
    }
}
