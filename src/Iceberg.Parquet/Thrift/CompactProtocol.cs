using System.Buffers.Binary;
using System.Text;

namespace Iceberg.Parquet.Thrift;

/// <summary>Wire types of the Thrift compact protocol.</summary>
internal enum CompactType : byte
{
    Stop = 0,
    BooleanTrue = 1,
    BooleanFalse = 2,
    Byte = 3,
    I16 = 4,
    I32 = 5,
    I64 = 6,
    Double = 7,
    Binary = 8,
    List = 9,
    Set = 10,
    Map = 11,
    Struct = 12,
}

/// <summary>A reader for the Thrift compact protocol over an in-memory buffer.</summary>
internal sealed class CompactReader
{
    private const int MaxDepth = 64;
    private readonly byte[] _buffer;
    private readonly int _end;
    private readonly Stack<short> _lastIds = new();
    private short _lastId;
    private bool? _pendingBool;
    private int _pos;

    public CompactReader(byte[] buffer, int offset, int length)
    {
        _buffer = buffer;
        _pos = offset;
        _end = offset + length;
    }

    public CompactReader(byte[] buffer) : this(buffer, 0, buffer.Length) { }

    public int Position => _pos;

    /// <summary>True once a read ran past the end of the buffer (the data may just be truncated).</summary>
    public bool HitEnd { get; private set; }

    public void ReadStructBegin()
    {
        if (_lastIds.Count >= MaxDepth)
        {
            throw new ParquetException("Thrift structure nested too deeply");
        }

        _lastIds.Push(_lastId);
        _lastId = 0;
    }

    public void ReadStructEnd() => _lastId = _lastIds.Pop();

    /// <summary>Reads the next field header; false at the end of the struct.</summary>
    public bool ReadFieldBegin(out short id, out CompactType type)
    {
        var b = ReadByte();
        if (b == 0)
        {
            id = 0;
            type = CompactType.Stop;
            return false;
        }

        type = (CompactType)(b & 0x0F);
        var delta = b >> 4;
        id = delta != 0 ? (short)(_lastId + delta) : ReadI16();
        _lastId = id;
        _pendingBool = type switch
        {
            CompactType.BooleanTrue => true,
            CompactType.BooleanFalse => false,
            _ => null,
        };
        return true;
    }

    public bool ReadBool()
    {
        if (_pendingBool is { } b)
        {
            _pendingBool = null;
            return b;
        }

        return ReadByte() == (byte)CompactType.BooleanTrue;
    }

    public byte ReadByte()
    {
        if (_pos >= _end)
        {
            HitEnd = true;
            throw new ParquetException("Unexpected end of Thrift data");
        }

        return _buffer[_pos++];
    }

    public sbyte ReadI8() => (sbyte)ReadByte();

    public short ReadI16() => (short)ZigZag((uint)ReadVarint());

    public int ReadI32() => ZigZag((uint)ReadVarint());

    public long ReadI64()
    {
        var v = ReadVarint();
        return (long)(v >> 1) ^ -(long)(v & 1);
    }

    public double ReadDouble()
    {
        Require(8);
        var v = BinaryPrimitives.ReadDoubleLittleEndian(_buffer.AsSpan(_pos, 8));
        _pos += 8;
        return v;
    }

    public byte[] ReadBinary()
    {
        var length = checked((int)ReadVarint());
        Require(length);
        var v = _buffer.AsSpan(_pos, length).ToArray();
        _pos += length;
        return v;
    }

    public string ReadString()
    {
        var length = checked((int)ReadVarint());
        Require(length);
        var v = Encoding.UTF8.GetString(_buffer, _pos, length);
        _pos += length;
        return v;
    }

    public (CompactType ElementType, int Count) ReadListBegin()
    {
        var b = ReadByte();
        var count = b >> 4;
        if (count == 15)
        {
            count = checked((int)ReadVarint());
        }

        if (count < 0 || count > _end - _pos)
        {
            // Every element takes at least one byte except booleans/empty structs; this is a sanity bound.
            if (count < 0 || count > (_end - _pos) * 8L + 1024)
            {
                throw new ParquetException($"Invalid Thrift list size {count}");
            }
        }

        return ((CompactType)(b & 0x0F), count);
    }

    public ulong ReadVarint()
    {
        ulong result = 0;
        var shift = 0;
        while (true)
        {
            var b = ReadByte();
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                return result;
            }

            shift += 7;
            if (shift > 63)
            {
                throw new ParquetException("Invalid Thrift varint");
            }
        }
    }

    /// <summary>Skips a value of the given type (the field header has already been read).</summary>
    public void Skip(CompactType type)
    {
        switch (type)
        {
            case CompactType.BooleanTrue or CompactType.BooleanFalse:
                _pendingBool = null;
                return;
            case CompactType.Byte:
                ReadByte();
                return;
            case CompactType.I16 or CompactType.I32 or CompactType.I64:
                ReadVarint();
                return;
            case CompactType.Double:
                Require(8);
                _pos += 8;
                return;
            case CompactType.Binary:
            {
                var length = checked((int)ReadVarint());
                Require(length);
                _pos += length;
                return;
            }

            case CompactType.List or CompactType.Set:
            {
                var (elementType, count) = ReadListBegin();
                for (var i = 0; i < count; i++)
                {
                    SkipElement(elementType);
                }

                return;
            }

            case CompactType.Map:
            {
                var count = checked((int)ReadVarint());
                if (count == 0)
                {
                    return;
                }

                var kinds = ReadByte();
                var keyType = (CompactType)(kinds >> 4);
                var valueType = (CompactType)(kinds & 0x0F);
                for (var i = 0; i < count; i++)
                {
                    SkipElement(keyType);
                    SkipElement(valueType);
                }

                return;
            }

            case CompactType.Struct:
                ReadStructBegin();
                while (ReadFieldBegin(out _, out var fieldType))
                {
                    Skip(fieldType);
                }

                ReadStructEnd();
                return;
            default:
                throw new ParquetException($"Unknown Thrift type {(int)type}");
        }
    }

    private void SkipElement(CompactType type)
    {
        if (type is CompactType.BooleanTrue or CompactType.BooleanFalse)
        {
            ReadByte();
        }
        else
        {
            Skip(type);
        }
    }

    private void Require(int length)
    {
        if (length < 0 || _pos + length > _end)
        {
            HitEnd |= length >= 0;
            throw new ParquetException("Unexpected end of Thrift data");
        }
    }

    private static int ZigZag(uint n) => (int)(n >> 1) ^ -(int)(n & 1);
}

/// <summary>A writer for the Thrift compact protocol.</summary>
internal sealed class CompactWriter
{
    private readonly MemoryStream _out;
    private readonly Stack<short> _lastIds = new();
    private short _lastId;

    public CompactWriter(MemoryStream output)
    {
        _out = output;
    }

    public CompactWriter() : this(new MemoryStream()) { }

    public byte[] ToArray() => _out.ToArray();

    public void WriteStructBegin()
    {
        _lastIds.Push(_lastId);
        _lastId = 0;
    }

    public void WriteStructEnd()
    {
        _out.WriteByte(0);
        _lastId = _lastIds.Pop();
    }

    public void WriteFieldBegin(short id, CompactType type)
    {
        var delta = id - _lastId;
        if (delta is > 0 and <= 15)
        {
            _out.WriteByte((byte)((delta << 4) | (int)type));
        }
        else
        {
            _out.WriteByte((byte)type);
            WriteI16(id);
        }

        _lastId = id;
    }

    public void WriteBoolField(short id, bool value) => WriteFieldBegin(id, value ? CompactType.BooleanTrue : CompactType.BooleanFalse);

    public void WriteI8Field(short id, sbyte value)
    {
        WriteFieldBegin(id, CompactType.Byte);
        _out.WriteByte((byte)value);
    }

    public void WriteI16Field(short id, short value)
    {
        WriteFieldBegin(id, CompactType.I16);
        WriteI16(value);
    }

    public void WriteI32Field(short id, int value)
    {
        WriteFieldBegin(id, CompactType.I32);
        WriteI32(value);
    }

    public void WriteI64Field(short id, long value)
    {
        WriteFieldBegin(id, CompactType.I64);
        WriteI64(value);
    }

    public void WriteBinaryField(short id, ReadOnlySpan<byte> value)
    {
        WriteFieldBegin(id, CompactType.Binary);
        WriteBinary(value);
    }

    public void WriteStringField(short id, string value) => WriteBinaryField(id, Encoding.UTF8.GetBytes(value));

    public void WriteListBegin(CompactType elementType, int count)
    {
        if (count < 15)
        {
            _out.WriteByte((byte)((count << 4) | (int)elementType));
        }
        else
        {
            _out.WriteByte((byte)(0xF0 | (int)elementType));
            WriteVarint((ulong)count);
        }
    }

    public void WriteI16(short value) => WriteVarint((uint)((value << 1) ^ (value >> 31)));

    public void WriteI32(int value) => WriteVarint((uint)((value << 1) ^ (value >> 31)));

    public void WriteI64(long value) => WriteVarint((ulong)((value << 1) ^ (value >> 63)));

    public void WriteBinary(ReadOnlySpan<byte> value)
    {
        WriteVarint((ulong)value.Length);
        _out.Write(value);
    }

    public void WriteString(string value) => WriteBinary(Encoding.UTF8.GetBytes(value));

    public void WriteVarint(ulong value)
    {
        while (value >= 0x80)
        {
            _out.WriteByte((byte)(value | 0x80));
            value >>= 7;
        }

        _out.WriteByte((byte)value);
    }
}
