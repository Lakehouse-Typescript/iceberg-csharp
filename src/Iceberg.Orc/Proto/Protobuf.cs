using System.Buffers.Binary;
using System.Text;

namespace Iceberg.Orc.Proto;

/// <summary>Minimal protobuf (proto2) wire-format reader for ORC's metadata messages.</summary>
internal ref struct ProtoReader
{
    private readonly ReadOnlySpan<byte> _buffer;
    private int _pos;

    public ProtoReader(ReadOnlySpan<byte> buffer)
    {
        _buffer = buffer;
        _pos = 0;
    }

    public const int Varint = 0;
    public const int Fixed64 = 1;
    public const int LengthDelimited = 2;
    public const int Fixed32 = 5;

    /// <summary>Reads the next field key; false at the end of the message.</summary>
    public bool Next(out int field, out int wireType)
    {
        if (_pos >= _buffer.Length)
        {
            field = 0;
            wireType = 0;
            return false;
        }

        var key = ReadVarint();
        field = (int)(key >> 3);
        wireType = (int)(key & 7);
        if (field <= 0)
        {
            throw new InvalidDataException("Corrupt ORC metadata: invalid protobuf field number");
        }

        return true;
    }

    public ulong ReadVarint()
    {
        ulong result = 0;
        for (var shift = 0; shift < 64; shift += 7)
        {
            if (_pos >= _buffer.Length)
            {
                throw new InvalidDataException("Corrupt ORC metadata: truncated varint");
            }

            var b = _buffer[_pos++];
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                return result;
            }
        }

        throw new InvalidDataException("Corrupt ORC metadata: varint too long");
    }

    public long ReadInt64() => (long)ReadVarint();

    public int ReadInt32() => (int)ReadVarint();

    public uint ReadUInt32() => (uint)ReadVarint();

    public bool ReadBool() => ReadVarint() != 0;

    public long ReadSInt64()
    {
        var n = ReadVarint();
        return (long)(n >> 1) ^ -(long)(n & 1);
    }

    public int ReadSInt32() => (int)ReadSInt64();

    public double ReadDouble()
    {
        var span = Take(8);
        return BinaryPrimitives.ReadDoubleLittleEndian(span);
    }

    public ulong ReadFixed64() => BinaryPrimitives.ReadUInt64LittleEndian(Take(8));

    public ReadOnlySpan<byte> ReadBytes()
    {
        var length = ReadVarint();
        if (length > (ulong)(_buffer.Length - _pos))
        {
            throw new InvalidDataException("Corrupt ORC metadata: length-delimited field exceeds message");
        }

        return Take((int)length);
    }

    public string ReadString() => Encoding.UTF8.GetString(ReadBytes());

    /// <summary>Reads a repeated varint field, accepting both packed and unpacked encodings.</summary>
    public void ReadRepeatedVarint(int wireType, List<ulong> target)
    {
        if (wireType == LengthDelimited)
        {
            var inner = new ProtoReader(ReadBytes());
            while (inner._pos < inner._buffer.Length)
            {
                target.Add(inner.ReadVarint());
            }
        }
        else
        {
            target.Add(ReadVarint());
        }
    }

    public void Skip(int wireType)
    {
        switch (wireType)
        {
            case Varint:
                ReadVarint();
                break;
            case Fixed64:
                Take(8);
                break;
            case LengthDelimited:
                ReadBytes();
                break;
            case Fixed32:
                Take(4);
                break;
            default:
                throw new InvalidDataException($"Corrupt ORC metadata: unsupported protobuf wire type {wireType}");
        }
    }

    private ReadOnlySpan<byte> Take(int length)
    {
        if (_pos + length > _buffer.Length)
        {
            throw new InvalidDataException("Corrupt ORC metadata: truncated message");
        }

        var span = _buffer.Slice(_pos, length);
        _pos += length;
        return span;
    }
}

/// <summary>Minimal protobuf wire-format writer.</summary>
internal sealed class ProtoWriter
{
    private readonly MemoryStream _buffer = new();

    public int Length => (int)_buffer.Length;

    public byte[] ToArray() => _buffer.ToArray();

    private void Key(int field, int wireType) => WriteRawVarint(((ulong)field << 3) | (uint)wireType);

    public void WriteRawVarint(ulong value)
    {
        while (value >= 0x80)
        {
            _buffer.WriteByte((byte)(value | 0x80));
            value >>= 7;
        }

        _buffer.WriteByte((byte)value);
    }

    public void UInt64(int field, ulong value)
    {
        Key(field, ProtoReader.Varint);
        WriteRawVarint(value);
    }

    public void UInt64(int field, long value) => UInt64(field, (ulong)value);

    public void Bool(int field, bool value) => UInt64(field, value ? 1UL : 0UL);

    public void SInt64(int field, long value)
    {
        Key(field, ProtoReader.Varint);
        WriteRawVarint((ulong)((value << 1) ^ (value >> 63)));
    }

    public void Double(int field, double value)
    {
        Key(field, ProtoReader.Fixed64);
        Span<byte> b = stackalloc byte[8];
        BinaryPrimitives.WriteDoubleLittleEndian(b, value);
        _buffer.Write(b);
    }

    public void Bytes(int field, ReadOnlySpan<byte> value)
    {
        Key(field, ProtoReader.LengthDelimited);
        WriteRawVarint((ulong)value.Length);
        _buffer.Write(value);
    }

    public void String(int field, string value) => Bytes(field, Encoding.UTF8.GetBytes(value));

    public void Message(int field, ProtoWriter message) => Bytes(field, message.ToArray());

    public void Message(int field, Action<ProtoWriter> build)
    {
        var inner = new ProtoWriter();
        build(inner);
        Message(field, inner);
    }

    public void PackedVarints(int field, IEnumerable<ulong> values)
    {
        var inner = new ProtoWriter();
        foreach (var v in values)
        {
            inner.WriteRawVarint(v);
        }

        if (inner.Length > 0)
        {
            Bytes(field, inner.ToArray());
        }
    }
}
