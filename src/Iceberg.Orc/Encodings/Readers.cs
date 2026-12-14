using System.Buffers.Binary;
using System.Numerics;

namespace Iceberg.Orc.Encodings;

/// <summary>Reads the positions of one row index entry in order.</summary>
internal sealed class PositionCursor(IReadOnlyList<ulong> positions)
{
    private int _next;

    public long Next()
    {
        if (_next >= positions.Count)
        {
            throw new InvalidDataException("Corrupt ORC row index: too few positions for the column's streams");
        }

        return checked((long)positions[_next++]);
    }
}

/// <summary>A cursor over one decompressed ORC stream.</summary>
internal sealed class ByteInput
{
    private readonly byte[] _data;
    private readonly List<(long Compressed, long Decompressed)>? _chunks;
    private int _pos;

    /// <param name="chunks">For compressed streams: compressed offset of every chunk and where its data starts.</param>
    public ByteInput(byte[] data, List<(long Compressed, long Decompressed)>? chunks = null)
    {
        _data = data;
        _chunks = chunks;
    }

    /// <summary>Moves to a row index position: [offset] for uncompressed streams, [chunk offset, offset in chunk] otherwise.</summary>
    public void Seek(PositionCursor positions)
    {
        long target;
        if (_chunks is null)
        {
            target = positions.Next();
        }
        else
        {
            var compressed = positions.Next();
            var within = positions.Next();
            var index = _chunks.BinarySearch((compressed, 0), Comparer<(long Compressed, long Decompressed)>.Create((a, b) => a.Compressed.CompareTo(b.Compressed)));
            if (index < 0)
            {
                throw new InvalidDataException($"Corrupt ORC row index: no compression chunk starts at {compressed}");
            }

            target = _chunks[index].Decompressed + within;
        }

        if (target < 0 || target > _data.Length)
        {
            throw new InvalidDataException($"Corrupt ORC row index: position {target} is outside the stream");
        }

        _pos = (int)target;
    }

    public static ByteInput Empty { get; } = new([]);

    public bool AtEnd => _pos >= _data.Length;

    public int Remaining => _data.Length - _pos;

    public byte ReadByte()
    {
        if (_pos >= _data.Length)
        {
            throw new InvalidDataException("Corrupt ORC stream: unexpected end of stream");
        }

        return _data[_pos++];
    }

    public ReadOnlySpan<byte> ReadSpan(int length)
    {
        if (length < 0 || (long)_pos + length > _data.Length)
        {
            throw new InvalidDataException("Corrupt ORC stream: unexpected end of stream");
        }

        var span = _data.AsSpan(_pos, length);
        _pos += length;
        return span;
    }

    public byte[] ReadBytes(int length) => ReadSpan(length).ToArray();

    public ulong ReadVarint()
    {
        ulong result = 0;
        for (var shift = 0; shift < 64; shift += 7)
        {
            var b = ReadByte();
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                return result;
            }
        }

        throw new InvalidDataException("Corrupt ORC stream: varint too long");
    }

    public long ReadSignedVarint() => Zigzag.Decode(ReadVarint());

    /// <summary>An unbounded zigzag varint (ORC decimal DATA stream).</summary>
    public BigInteger ReadBigSignedVarint()
    {
        // Up to 9 bytes (63 bits) fit a ulong; wider values continue in a BigInteger.
        ulong low = 0;
        for (var i = 0; i < 9; i++)
        {
            var b = ReadByte();
            low |= (ulong)(b & 0x7F) << (7 * i);
            if ((b & 0x80) == 0)
            {
                var magnitude = new BigInteger(low >> 1);
                return (low & 1) == 0 ? magnitude : -magnitude - 1;
            }
        }

        var big = new BigInteger(low);
        var shift = 63;
        while (true)
        {
            var b = ReadByte();
            big |= new BigInteger(b & 0x7F) << shift;
            shift += 7;
            if ((b & 0x80) == 0)
            {
                break;
            }

            if (shift > 1024)
            {
                throw new InvalidDataException("Corrupt ORC stream: decimal varint too long");
            }
        }

        var half = big >> 1;
        return big.IsEven ? half : -half - 1;
    }
}

internal static class Zigzag
{
    public static long Decode(ulong n) => (long)(n >> 1) ^ -(long)(n & 1);

    public static ulong Encode(long n) => (ulong)((n << 1) ^ (n >> 63));
}

/// <summary>Byte run-length decoding (byte columns, boolean bits, PRESENT streams).</summary>
internal sealed class ByteRleReader
{
    private readonly ByteInput _input;
    private int _remaining;
    private bool _repeat;
    private byte _value;

    public ByteRleReader(ByteInput input)
    {
        _input = input;
    }

    public void Seek(PositionCursor positions)
    {
        _input.Seek(positions);
        _remaining = 0;
        for (var skip = positions.Next(); skip > 0; skip--)
        {
            Next();
        }
    }

    public byte Next()
    {
        if (_remaining == 0)
        {
            int control = _input.ReadByte();
            if (control < 0x80)
            {
                _repeat = true;
                _remaining = control + 3;
                _value = _input.ReadByte();
            }
            else
            {
                _repeat = false;
                _remaining = 0x100 - control;
            }
        }

        _remaining--;
        return _repeat ? _value : _input.ReadByte();
    }
}

/// <summary>Boolean decoding: byte RLE of bit-packed bytes, most significant bit first.</summary>
internal sealed class BooleanReader
{
    private readonly ByteRleReader _bytes;
    private int _bitsLeft;
    private int _current;

    public BooleanReader(ByteInput input)
    {
        _bytes = new ByteRleReader(input);
    }

    public void Seek(PositionCursor positions)
    {
        _bytes.Seek(positions);
        var consumed = positions.Next();
        if (consumed is < 0 or > 8)
        {
            throw new InvalidDataException($"Corrupt ORC row index: bit offset {consumed}");
        }

        _bitsLeft = 0;
        if (consumed > 0)
        {
            _current = _bytes.Next();
            _bitsLeft = 8 - (int)consumed;
        }
    }

    public bool Next()
    {
        if (_bitsLeft == 0)
        {
            _current = _bytes.Next();
            _bitsLeft = 8;
        }

        _bitsLeft--;
        return ((_current >> _bitsLeft) & 1) == 1;
    }
}

/// <summary>Integer stream decoder (RLE v1 or v2).</summary>
internal interface IIntReader
{
    long Next();

    /// <summary>Moves to a row index position: the stream position, then the values to skip in the run there.</summary>
    void Seek(PositionCursor positions);
}

internal static class IntReaders
{
    public static IIntReader Create(ByteInput input, bool signed, bool v2) =>
        v2 ? new RleV2Reader(input, signed) : new RleV1Reader(input, signed);
}

/// <summary>Integer run-length encoding version 1.</summary>
internal sealed class RleV1Reader : IIntReader
{
    private readonly ByteInput _input;
    private readonly bool _signed;
    private int _remaining;
    private bool _run;
    private long _value;
    private int _delta;

    public RleV1Reader(ByteInput input, bool signed)
    {
        _input = input;
        _signed = signed;
    }

    public void Seek(PositionCursor positions)
    {
        _input.Seek(positions);
        _remaining = 0;
        for (var skip = positions.Next(); skip > 0; skip--)
        {
            Next();
        }
    }

    public long Next()
    {
        if (_remaining == 0)
        {
            int control = _input.ReadByte();
            if (control < 0x80)
            {
                _run = true;
                _remaining = control + 3;
                _delta = (sbyte)_input.ReadByte();
                _value = ReadValue();
            }
            else
            {
                _run = false;
                _remaining = 0x100 - control;
            }
        }

        _remaining--;
        if (!_run)
        {
            return ReadValue();
        }

        var v = _value;
        _value = unchecked(_value + _delta);
        return v;
    }

    private long ReadValue() => _signed ? _input.ReadSignedVarint() : (long)_input.ReadVarint();
}

/// <summary>Integer run-length encoding version 2 (SHORT_REPEAT, DIRECT, PATCHED_BASE, DELTA).</summary>
internal sealed class RleV2Reader : IIntReader
{
    private readonly ByteInput _input;
    private readonly bool _signed;
    private readonly long[] _literals = new long[512];
    private int _count;
    private int _used;

    public RleV2Reader(ByteInput input, bool signed)
    {
        _input = input;
        _signed = signed;
    }

    public void Seek(PositionCursor positions)
    {
        _input.Seek(positions);
        _count = 0;
        _used = 0;
        for (var skip = positions.Next(); skip > 0; skip--)
        {
            Next();
        }
    }

    public long Next()
    {
        if (_used == _count)
        {
            ReadRun();
        }

        return _literals[_used++];
    }

    private void ReadRun()
    {
        _used = 0;
        _count = 0;
        int first = _input.ReadByte();
        switch ((first >> 6) & 3)
        {
            case 0: ReadShortRepeat(first); break;
            case 1: ReadDirect(first); break;
            case 2: ReadPatchedBase(first); break;
            default: ReadDelta(first); break;
        }
    }

    private void ReadShortRepeat(int first)
    {
        var width = ((first >> 3) & 7) + 1;
        var repeat = (first & 7) + 3;
        long value = 0;
        for (var i = 0; i < width; i++)
        {
            value = (value << 8) | _input.ReadByte();
        }

        if (_signed)
        {
            value = Zigzag.Decode((ulong)value);
        }

        for (var i = 0; i < repeat; i++)
        {
            _literals[_count++] = value;
        }
    }

    private void ReadDirect(int first)
    {
        var width = BitWidth.Decode((first >> 1) & 0x1F);
        var length = (((first & 1) << 8) | _input.ReadByte()) + 1;
        BitUnpacker.Read(_input, _literals, 0, length, width);
        if (_signed)
        {
            for (var i = 0; i < length; i++)
            {
                _literals[i] = Zigzag.Decode((ulong)_literals[i]);
            }
        }

        _count = length;
    }

    private void ReadPatchedBase(int first)
    {
        var width = BitWidth.Decode((first >> 1) & 0x1F);
        var length = (((first & 1) << 8) | _input.ReadByte()) + 1;
        int third = _input.ReadByte();
        var baseWidth = ((third >> 5) & 7) + 1;
        var patchWidth = BitWidth.Decode(third & 0x1F);
        int fourth = _input.ReadByte();
        var patchGapWidth = ((fourth >> 5) & 7) + 1;
        var patchListLength = fourth & 0x1F;

        long baseValue = 0;
        for (var i = 0; i < baseWidth; i++)
        {
            baseValue = (baseValue << 8) | _input.ReadByte();
        }

        var signMask = 1L << ((baseWidth * 8) - 1);
        if ((baseValue & signMask) != 0)
        {
            baseValue &= ~signMask;
            baseValue = -baseValue;
        }

        BitUnpacker.Read(_input, _literals, 0, length, width);
        if (patchWidth + patchGapWidth > 64)
        {
            throw new InvalidDataException("Corrupt ORC stream: patched base patch entry wider than 64 bits");
        }

        var patches = new long[patchListLength];
        BitUnpacker.Read(_input, patches, 0, patchListLength, BitWidth.ClosestFixedBits(patchWidth + patchGapWidth));

        var patchMask = patchWidth == 64 ? -1L : (1L << patchWidth) - 1;
        long position = 0;
        for (var p = 0; p < patchListLength; p++)
        {
            var gap = (long)((ulong)patches[p] >> patchWidth);
            var patch = patches[p] & patchMask;
            position += gap;
            if (gap == 255 && patch == 0)
            {
                continue;
            }

            if (position >= length)
            {
                throw new InvalidDataException("Corrupt ORC stream: patch position beyond run");
            }

            _literals[position] |= patch << width;
        }

        for (var i = 0; i < length; i++)
        {
            _literals[i] = unchecked(baseValue + _literals[i]);
        }

        _count = length;
    }

    private void ReadDelta(int first)
    {
        var code = (first >> 1) & 0x1F;
        var width = code == 0 ? 0 : BitWidth.Decode(code);
        var length = (((first & 1) << 8) | _input.ReadByte()) + 1;
        var firstValue = _signed ? _input.ReadSignedVarint() : (long)_input.ReadVarint();
        var deltaBase = _input.ReadSignedVarint();
        _literals[_count++] = firstValue;
        if (width == 0)
        {
            for (var i = 1; i < length; i++)
            {
                _literals[_count] = unchecked(_literals[_count - 1] + deltaBase);
                _count++;
            }

            return;
        }

        if (length < 2)
        {
            return;
        }

        _literals[_count++] = unchecked(firstValue + deltaBase);
        var remaining = length - 2;
        BitUnpacker.Read(_input, _literals, _count, remaining, width);
        for (var i = 0; i < remaining; i++)
        {
            var prev = _literals[_count - 1];
            _literals[_count] = deltaBase < 0 ? unchecked(prev - _literals[_count]) : unchecked(prev + _literals[_count]);
            _count++;
        }
    }
}

internal static class BitWidth
{
    /// <summary>Decodes RLE v2's 5-bit width code.</summary>
    public static int Decode(int code) => code switch
    {
        <= 23 => code + 1,
        24 => 26,
        25 => 28,
        26 => 30,
        27 => 32,
        28 => 40,
        29 => 48,
        30 => 56,
        _ => 64,
    };

    public static int Encode(int width) => width switch
    {
        <= 0 => 0,
        <= 24 => width - 1,
        26 => 24,
        28 => 25,
        30 => 26,
        32 => 27,
        40 => 28,
        48 => 29,
        56 => 30,
        64 => 31,
        _ => throw new ArgumentOutOfRangeException(nameof(width), $"Not an RLE v2 fixed width: {width}"),
    };

    public static int ClosestFixedBits(int n) => n switch
    {
        0 => 1,
        <= 24 => n,
        <= 26 => 26,
        <= 28 => 28,
        <= 30 => 30,
        <= 32 => 32,
        <= 40 => 40,
        <= 48 => 48,
        <= 56 => 56,
        _ => 64,
    };

    /// <summary>Number of bits needed to represent an unsigned value (at least 1).</summary>
    public static int BitsRequired(ulong value) => value == 0 ? 1 : 64 - BitOperations.LeadingZeroCount(value);
}

/// <summary>Big-endian, most-significant-bit-first bit unpacking used by RLE v2.</summary>
internal static class BitUnpacker
{
    public static void Read(ByteInput input, long[] dest, int offset, int count, int width)
    {
        if (count == 0)
        {
            return;
        }

        if (width % 8 == 0)
        {
            var bytes = width / 8;
            var span = input.ReadSpan(bytes * count);
            for (var i = 0; i < count; i++)
            {
                long v = 0;
                var s = span.Slice(i * bytes, bytes);
                if (bytes == 8)
                {
                    v = BinaryPrimitives.ReadInt64BigEndian(s);
                }
                else
                {
                    foreach (var b in s)
                    {
                        v = (v << 8) | b;
                    }
                }

                dest[offset + i] = v;
            }

            return;
        }

        var bitsLeft = 0;
        var current = 0;
        for (var i = 0; i < count; i++)
        {
            long result = 0;
            var toRead = width;
            while (toRead > bitsLeft)
            {
                result = (result << bitsLeft) | (long)(current & ((1 << bitsLeft) - 1));
                toRead -= bitsLeft;
                current = input.ReadByte();
                bitsLeft = 8;
            }

            if (toRead > 0)
            {
                bitsLeft -= toRead;
                result = (result << toRead) | (long)((current >> bitsLeft) & ((1 << toRead) - 1));
            }

            dest[offset + i] = result;
        }
    }
}
