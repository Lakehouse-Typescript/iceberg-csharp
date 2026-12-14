using System.Numerics;

namespace Iceberg.Orc.Encodings;

/// <summary>A growable byte buffer for building ORC streams.</summary>
internal sealed class ByteBuffer
{
    private byte[] _data;

    public ByteBuffer(int capacity = 256)
    {
        _data = new byte[Math.Max(16, capacity)];
    }

    public int Length { get; private set; }

    public ReadOnlySpan<byte> Span => _data.AsSpan(0, Length);

    public void Clear() => Length = 0;

    public void Add(byte b)
    {
        Ensure(1);
        _data[Length++] = b;
    }

    public void Add(ReadOnlySpan<byte> bytes)
    {
        Ensure(bytes.Length);
        bytes.CopyTo(_data.AsSpan(Length));
        Length += bytes.Length;
    }

    public void AddVarint(ulong value)
    {
        Ensure(10);
        while (value >= 0x80)
        {
            _data[Length++] = (byte)(value | 0x80);
            value >>= 7;
        }

        _data[Length++] = (byte)value;
    }

    public void AddSignedVarint(long value) => AddVarint(Zigzag.Encode(value));

    /// <summary>Unbounded zigzag varint of an arbitrary-precision integer (decimal DATA stream).</summary>
    public void AddBigSignedVarint(BigInteger value)
    {
        if (value >= long.MinValue && value <= long.MaxValue)
        {
            AddSignedVarint((long)value);
            return;
        }

        var zz = value.Sign >= 0 ? value << 1 : (-value << 1) - 1;
        while (zz >= 0x80)
        {
            Add((byte)((int)(zz & 0x7F) | 0x80));
            zz >>= 7;
        }

        Add((byte)(int)zz);
    }

    private void Ensure(int extra)
    {
        if ((long)Length + extra > _data.Length)
        {
            var needed = (long)Length + extra;
            if (needed > Array.MaxLength)
            {
                throw new InvalidOperationException($"ORC stream buffer would exceed {Array.MaxLength} bytes");
            }

            Array.Resize(ref _data, (int)Math.Min(Array.MaxLength, Math.Max(needed, (long)_data.Length * 2)));
        }
    }
}

/// <summary>A growable list of longs (values buffered until a stripe is flushed).</summary>
internal sealed class LongBuffer
{
    private long[] _data = new long[64];

    public int Count { get; private set; }

    public ReadOnlySpan<long> Span => _data.AsSpan(0, Count);

    public void Add(long value)
    {
        if (Count == _data.Length)
        {
            Array.Resize(ref _data, _data.Length * 2);
        }

        _data[Count++] = value;
    }

    public void Clear() => Count = 0;
}

/// <summary>A growable bit list (booleans and PRESENT streams).</summary>
internal sealed class BitBuffer
{
    private byte[] _data = new byte[64];

    public int Count { get; private set; }

    public void Add(bool value)
    {
        var index = Count >> 3;
        if (index == _data.Length)
        {
            Array.Resize(ref _data, _data.Length * 2);
        }

        if ((Count & 7) == 0)
        {
            _data[index] = 0;
        }

        if (value)
        {
            _data[index] |= (byte)(0x80 >> (Count & 7));
        }

        Count++;
    }

    public void Clear() => Count = 0;

    /// <summary>Bytes of the bit-packed values, MSB first, final byte zero-padded.</summary>
    public ReadOnlySpan<byte> Bytes => _data.AsSpan(0, (Count + 7) >> 3);
}

internal static class ByteRleEncoder
{
    public static void Encode(ReadOnlySpan<byte> values, ByteBuffer output)
    {
        var i = 0;
        while (i < values.Length)
        {
            var run = 1;
            while (i + run < values.Length && run < 130 && values[i + run] == values[i])
            {
                run++;
            }

            if (run >= 3)
            {
                output.Add((byte)(run - 3));
                output.Add(values[i]);
                i += run;
                continue;
            }

            var start = i;
            while (i < values.Length && i - start < 128)
            {
                if (i + 2 < values.Length && values[i] == values[i + 1] && values[i] == values[i + 2])
                {
                    break;
                }

                i++;
            }

            var count = i - start;
            output.Add((byte)(0x100 - count));
            output.Add(values.Slice(start, count));
        }
    }

    public static void EncodeBits(BitBuffer bits, ByteBuffer output) => Encode(bits.Bytes, output);
}

/// <summary>
/// Integer run-length encoding version 2. Emits SHORT_REPEAT for short runs of equal values, DELTA
/// (fixed delta) for longer runs and arithmetic sequences, and DIRECT for everything else.
/// </summary>
internal static class RleV2Encoder
{
    private const int MaxRun = 512;

    public static void Encode(ReadOnlySpan<long> values, bool signed, ByteBuffer output)
    {
        var i = 0;
        while (i < values.Length)
        {
            var repeat = RepeatLength(values, i);
            if (repeat >= 3)
            {
                if (repeat <= 10)
                {
                    WriteShortRepeat(values[i], repeat, signed, output);
                }
                else
                {
                    WriteFixedDelta(values[i], 0, repeat, signed, output);
                }

                i += repeat;
                continue;
            }

            var (deltaLength, delta) = FixedDeltaLength(values, i);
            if (deltaLength >= 4)
            {
                WriteFixedDelta(values[i], delta, deltaLength, signed, output);
                i += deltaLength;
                continue;
            }

            var start = i;
            while (i < values.Length && i - start < MaxRun)
            {
                if (i + 2 < values.Length && values[i] == values[i + 1] && values[i] == values[i + 2])
                {
                    break;
                }

                if (i + 3 < values.Length && StartsFixedDelta(values, i))
                {
                    break;
                }

                i++;
            }

            WriteDirect(values.Slice(start, i - start), signed, output);
        }
    }

    private static int RepeatLength(ReadOnlySpan<long> values, int start)
    {
        var run = 1;
        while (start + run < values.Length && run < MaxRun && values[start + run] == values[start])
        {
            run++;
        }

        return run;
    }

    private static bool TryDelta(long a, long b, out long delta)
    {
        delta = unchecked(b - a);
        // b - a overflows only when the operands' signs differ and the result's sign differs from b's.
        return ((a ^ b) & (b ^ delta)) >= 0;
    }

    private static bool StartsFixedDelta(ReadOnlySpan<long> v, int i) =>
        TryDelta(v[i], v[i + 1], out var d1) && d1 != 0
        && TryDelta(v[i + 1], v[i + 2], out var d2) && d2 == d1
        && TryDelta(v[i + 2], v[i + 3], out var d3) && d3 == d1;

    private static (int Length, long Delta) FixedDeltaLength(ReadOnlySpan<long> values, int start)
    {
        if (start + 1 >= values.Length || !TryDelta(values[start], values[start + 1], out var delta) || delta == 0)
        {
            return (1, 0);
        }

        var length = 2;
        while (start + length < values.Length && length < MaxRun
               && TryDelta(values[start + length - 1], values[start + length], out var d) && d == delta)
        {
            length++;
        }

        return (length, delta);
    }

    private static ulong Prepare(long value, bool signed) => signed ? Zigzag.Encode(value) : (ulong)value;

    private static void WriteShortRepeat(long value, int count, bool signed, ByteBuffer output)
    {
        var u = Prepare(value, signed);
        var bytes = Math.Max(1, (BitWidth.BitsRequired(u) + 7) / 8);
        output.Add((byte)(((bytes - 1) << 3) | (count - 3)));
        for (var b = bytes - 1; b >= 0; b--)
        {
            output.Add((byte)(u >> (b * 8)));
        }
    }

    private static void WriteFixedDelta(long first, long delta, int count, bool signed, ByteBuffer output)
    {
        var lengthCode = count - 1;
        output.Add((byte)((3 << 6) | ((lengthCode >> 8) & 1)));
        output.Add((byte)lengthCode);
        if (signed)
        {
            output.AddSignedVarint(first);
        }
        else
        {
            output.AddVarint((ulong)first);
        }

        output.AddSignedVarint(delta);
    }

    private static void WriteDirect(ReadOnlySpan<long> values, bool signed, ByteBuffer output)
    {
        var bits = 1;
        foreach (var v in values)
        {
            bits = Math.Max(bits, BitWidth.BitsRequired(Prepare(v, signed)));
        }

        var width = BitWidth.ClosestFixedBits(bits);
        var lengthCode = values.Length - 1;
        output.Add((byte)((1 << 6) | (BitWidth.Encode(width) << 1) | ((lengthCode >> 8) & 1)));
        output.Add((byte)lengthCode);

        ulong acc = 0;
        var accBits = 0;
        foreach (var v in values)
        {
            var u = Prepare(v, signed);
            var remaining = width;
            while (remaining > 0)
            {
                var take = Math.Min(remaining, 8 - accBits);
                var shift = remaining - take;
                var chunk = (u >> shift) & ((1UL << take) - 1);
                acc = (acc << take) | chunk;
                accBits += take;
                remaining -= take;
                if (accBits == 8)
                {
                    output.Add((byte)acc);
                    acc = 0;
                    accBits = 0;
                }
            }
        }

        if (accBits > 0)
        {
            output.Add((byte)(acc << (8 - accBits)));
        }
    }
}
