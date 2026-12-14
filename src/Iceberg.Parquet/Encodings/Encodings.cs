using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Iceberg.Parquet.Encodings;

/// <summary>A growable byte buffer used by the writer.</summary>
internal sealed class ByteBuffer
{
    private byte[] _data;

    public ByteBuffer(int capacity = 256)
    {
        _data = new byte[Math.Max(16, capacity)];
    }

    public int Length { get; private set; }

    public ReadOnlySpan<byte> Span => _data.AsSpan(0, Length);

    /// <summary>The written bytes, valid until the buffer is written to again.</summary>
    public ReadOnlyMemory<byte> Memory => _data.AsMemory(0, Length);

    public void Clear() => Length = 0;

    public byte[] ToArray() => _data.AsSpan(0, Length).ToArray();

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteByte(byte b)
    {
        if (Length == _data.Length)
        {
            Grow(1);
        }

        _data[Length++] = b;
    }

    public void Write(ReadOnlySpan<byte> bytes)
    {
        if (Length + bytes.Length > _data.Length)
        {
            Grow(bytes.Length);
        }

        bytes.CopyTo(_data.AsSpan(Length));
        Length += bytes.Length;
    }

    public Span<byte> Reserve(int length)
    {
        if (Length + length > _data.Length)
        {
            Grow(length);
        }

        var span = _data.AsSpan(Length, length);
        Length += length;
        return span;
    }

    public void PatchInt32(int position, int v) => BinaryPrimitives.WriteInt32LittleEndian(_data.AsSpan(position, 4), v);

    public void WriteInt32(int v) => BinaryPrimitives.WriteInt32LittleEndian(Reserve(4), v);
    public void WriteInt64(long v) => BinaryPrimitives.WriteInt64LittleEndian(Reserve(8), v);
    public void WriteFloat(float v) => BinaryPrimitives.WriteSingleLittleEndian(Reserve(4), v);
    public void WriteDouble(double v) => BinaryPrimitives.WriteDoubleLittleEndian(Reserve(8), v);

    public void WriteUleb128(ulong v)
    {
        while (v >= 0x80)
        {
            WriteByte((byte)(v | 0x80));
            v >>= 7;
        }

        WriteByte((byte)v);
    }

    private void Grow(int extra)
    {
        var needed = (long)Length + extra;
        if (needed > Array.MaxLength)
        {
            throw new ParquetException($"A buffer of {needed} bytes exceeds the largest .NET array");
        }

        var size = (int)Math.Min(Math.Max((long)_data.Length * 2, needed), Array.MaxLength);
        Array.Resize(ref _data, size);
    }
}

/// <summary>The RLE / bit-packing hybrid encoding (levels, dictionary indices, booleans).</summary>
internal static class RleBitPacked
{
    public static int BitWidth(long maxValue) => maxValue <= 0 ? 0 : 64 - BitOperations.LeadingZeroCount((ulong)maxValue);

    /// <summary>
    /// Decodes exactly <c>output.Length</c> values and returns the number of bytes consumed. Input that ends
    /// before all values are decoded is rejected (with <paramref name="what"/> in the message); with bit width 0
    /// every value is 0 whatever the input holds.
    /// </summary>
    public static int Decode(ReadOnlySpan<byte> data, int bitWidth, Span<int> output, string what = "RLE/bit-packed data")
    {
        if (bitWidth is < 0 or > 32)
        {
            throw new ParquetException($"Invalid bit width {bitWidth} of {what}");
        }

        if (bitWidth == 0)
        {
            output.Clear();
            return 0;
        }

        var pos = 0;
        var produced = 0;
        var byteWidth = (bitWidth + 7) / 8;
        while (produced < output.Length)
        {
            if (pos >= data.Length)
            {
                throw Truncated(what, produced, output.Length);
            }

            ulong header;
            try
            {
                header = ReadUleb128(data, ref pos);
            }
            catch (ParquetException)
            {
                throw Truncated(what, produced, output.Length);
            }

            if ((header & 1) == 1)
            {
                var groups = (long)(header >> 1);
                var take = (int)Math.Min(groups * 8, output.Length - produced);
                var needed = (int)(((long)take * bitWidth + 7) / 8);
                if (needed > data.Length - pos)
                {
                    throw Truncated(what, produced, output.Length);
                }

                // The final run's padding may be missing; only the bytes of the values used are required.
                var available = (int)Math.Min(groups * bitWidth, data.Length - pos);
                UnpackLsb(data.Slice(pos, available), bitWidth, output.Slice(produced, take));
                produced += take;
                pos += available;
            }
            else
            {
                if (pos + byteWidth > data.Length)
                {
                    throw Truncated(what, produced, output.Length);
                }

                var value = 0;
                for (var i = 0; i < byteWidth; i++)
                {
                    value |= data[pos++] << (8 * i);
                }

                if (bitWidth < 32 && (uint)value >> bitWidth != 0)
                {
                    throw new ParquetException($"RLE run value {value} of {what} does not fit bit width {bitWidth}");
                }

                var take = (int)Math.Min((long)(header >> 1), output.Length - produced);
                output.Slice(produced, take).Fill(value);
                produced += take;
            }
        }

        return pos;
    }

    private static ParquetException Truncated(string what, int produced, int expected) =>
        new($"Truncated {what}: the data ends after {produced} of {expected} values");

    /// <summary>Unpacks little-endian bit-packed values (the bit-packed runs of the hybrid encoding).</summary>
    public static void UnpackLsb(ReadOnlySpan<byte> data, int bitWidth, Span<int> output)
    {
        if (bitWidth == 0)
        {
            output.Clear();
            return;
        }

        var mask = bitWidth == 32 ? ulong.MaxValue >> 32 : (1UL << bitWidth) - 1;
        ulong buffer = 0;
        var bits = 0;
        var pos = 0;
        for (var i = 0; i < output.Length; i++)
        {
            while (bits < bitWidth)
            {
                buffer |= (ulong)(pos < data.Length ? data[pos] : 0) << bits;
                pos++;
                bits += 8;
            }

            output[i] = (int)(uint)(buffer & mask);
            buffer >>= bitWidth;
            bits -= bitWidth;
        }
    }

    /// <summary>Decodes the deprecated BIT_PACKED level encoding (most significant bit first).</summary>
    public static void DecodeBitPackedMsb(ReadOnlySpan<byte> data, int bitWidth, Span<int> output)
    {
        long bit = 0;
        for (var i = 0; i < output.Length; i++)
        {
            var v = 0;
            for (var b = 0; b < bitWidth; b++, bit++)
            {
                var index = (int)(bit >> 3);
                var set = index < data.Length && ((data[index] >> (7 - (int)(bit & 7))) & 1) != 0;
                v = (v << 1) | (set ? 1 : 0);
            }

            output[i] = v;
        }
    }

    public static int BitPackedMsbLength(int count, int bitWidth) => (int)(((long)count * bitWidth + 7) / 8);

    /// <summary>Encodes values with the hybrid encoding: runs of 8+ equal values as RLE, the rest bit-packed.</summary>
    public static void Encode(ReadOnlySpan<int> values, int bitWidth, ByteBuffer output)
    {
        var n = values.Length;
        var byteWidth = (bitWidth + 7) / 8;
        var i = 0;
        while (i < n)
        {
            var run = RunLength(values, i);
            if (run >= 8 || bitWidth == 0)
            {
                output.WriteUleb128((ulong)run << 1);
                var v = values[i];
                for (var b = 0; b < byteWidth; b++)
                {
                    output.WriteByte((byte)(v >> (8 * b)));
                }

                i += run;
                continue;
            }

            // Bit-pack groups of 8 until a long run starts on a group boundary (or the input ends).
            var start = i;
            var end = i;
            while (end < n)
            {
                end = Math.Min(end + 8, n);
                if (end < n && RunLength(values, end) >= 8)
                {
                    break;
                }
            }

            var count = end - start;
            var groups = (count + 7) / 8;
            output.WriteUleb128(((ulong)groups << 1) | 1);
            PackLsb(values.Slice(start, count), bitWidth, groups * 8, output);
            i = end;
        }
    }

    private static int RunLength(ReadOnlySpan<int> values, int start)
    {
        var v = values[start];
        var j = start + 1;
        while (j < values.Length && values[j] == v)
        {
            j++;
        }

        return j - start;
    }

    /// <summary>Bit-packs values (LSB first), padding with zeros up to <paramref name="paddedCount"/> values.</summary>
    public static void PackLsb(ReadOnlySpan<int> values, int bitWidth, int paddedCount, ByteBuffer output)
    {
        var totalBytes = (int)(((long)paddedCount * bitWidth + 7) / 8);
        var span = output.Reserve(totalBytes);
        span.Clear();
        ulong buffer = 0;
        var bits = 0;
        var pos = 0;
        for (var i = 0; i < paddedCount; i++)
        {
            var v = i < values.Length ? (ulong)(uint)values[i] : 0;
            buffer |= v << bits;
            bits += bitWidth;
            while (bits >= 8)
            {
                span[pos++] = (byte)buffer;
                buffer >>= 8;
                bits -= 8;
            }
        }

        if (bits > 0)
        {
            span[pos] = (byte)buffer;
        }
    }

    public static ulong ReadUleb128(ReadOnlySpan<byte> data, ref int pos)
    {
        ulong result = 0;
        var shift = 0;
        while (true)
        {
            if (pos >= data.Length)
            {
                throw new ParquetException("Truncated ULEB128 value");
            }

            var b = data[pos++];
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                return result;
            }

            shift += 7;
            if (shift > 63)
            {
                throw new ParquetException("Invalid ULEB128 value");
            }
        }
    }
}

/// <summary>DELTA_BINARY_PACKED decoding (INT32 and INT64).</summary>
internal static class DeltaBinaryPacked
{
    /// <summary>Decodes all values of one encoded run; <paramref name="consumed"/> is the encoded length.</summary>
    public static long[] Decode(ReadOnlySpan<byte> data, out int consumed)
    {
        var pos = 0;
        var blockSize = (int)RleBitPacked.ReadUleb128(data, ref pos);
        var miniBlocks = (int)RleBitPacked.ReadUleb128(data, ref pos);
        var total = checked((int)RleBitPacked.ReadUleb128(data, ref pos));
        var first = ZigZag(RleBitPacked.ReadUleb128(data, ref pos));
        if (blockSize <= 0 || miniBlocks <= 0 || blockSize % 128 != 0 || blockSize % miniBlocks != 0 || (blockSize / miniBlocks) % 32 != 0)
        {
            throw new ParquetException($"Invalid DELTA_BINARY_PACKED header: block {blockSize}, miniblocks {miniBlocks}");
        }

        var result = new long[total];
        if (total == 0)
        {
            consumed = pos;
            return result;
        }

        result[0] = first;
        var produced = 1;
        var perMini = blockSize / miniBlocks;
        var last = first;
        Span<byte> widths = miniBlocks <= 256 ? stackalloc byte[miniBlocks] : new byte[miniBlocks];
        var deltas = new long[perMini];
        while (produced < total)
        {
            var minDelta = ZigZag(RleBitPacked.ReadUleb128(data, ref pos));
            if (pos + miniBlocks > data.Length)
            {
                throw new ParquetException("Truncated DELTA_BINARY_PACKED block");
            }

            data.Slice(pos, miniBlocks).CopyTo(widths);
            pos += miniBlocks;
            for (var m = 0; m < miniBlocks && produced < total; m++)
            {
                int width = widths[m];
                if (width > 64)
                {
                    throw new ParquetException($"Invalid DELTA_BINARY_PACKED bit width {width}");
                }

                var bytes = perMini * width / 8;
                var available = Math.Min(bytes, data.Length - pos);
                UnpackLong(data.Slice(pos, available), width, deltas);
                pos += available;
                var take = Math.Min(perMini, total - produced);
                for (var k = 0; k < take; k++)
                {
                    unchecked
                    {
                        last = last + minDelta + deltas[k];
                    }

                    result[produced++] = last;
                }
            }
        }

        consumed = pos;
        return result;
    }

    private static void UnpackLong(ReadOnlySpan<byte> data, int width, Span<long> output)
    {
        if (width == 0)
        {
            output.Clear();
            return;
        }

        long bit = 0;
        for (var i = 0; i < output.Length; i++)
        {
            ulong v = 0;
            var got = 0;
            while (got < width)
            {
                var index = (int)(bit >> 3);
                var offset = (int)(bit & 7);
                var take = Math.Min(8 - offset, width - got);
                ulong b = index < data.Length ? data[index] : (byte)0;
                v |= ((b >> offset) & ((1UL << take) - 1)) << got;
                got += take;
                bit += take;
            }

            output[i] = (long)v;
        }
    }

    private static long ZigZag(ulong v) => (long)(v >> 1) ^ -(long)(v & 1);
}

/// <summary>DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY decoding.</summary>
internal static class DeltaByteArrays
{
    public static byte[][] DecodeLengthByteArray(ReadOnlySpan<byte> data, int count, out int consumed)
    {
        var lengths = DeltaBinaryPacked.Decode(data, out var pos);
        var n = Math.Min(count, lengths.Length);
        var result = new byte[n][];
        for (var i = 0; i < n; i++)
        {
            var length = checked((int)lengths[i]);
            if (length < 0 || pos + length > data.Length)
            {
                throw new ParquetException("Corrupt DELTA_LENGTH_BYTE_ARRAY data");
            }

            result[i] = data.Slice(pos, length).ToArray();
            pos += length;
        }

        consumed = pos;
        return result;
    }

    public static byte[][] DecodeByteArray(ReadOnlySpan<byte> data, int count)
    {
        var prefixes = DeltaBinaryPacked.Decode(data, out var pos);
        var suffixes = DecodeLengthByteArray(data[pos..], prefixes.Length, out _);
        var n = Math.Min(count, Math.Min(prefixes.Length, suffixes.Length));
        var result = new byte[n][];
        byte[] previous = [];
        for (var i = 0; i < n; i++)
        {
            var prefix = checked((int)prefixes[i]);
            if (prefix < 0 || prefix > previous.Length)
            {
                throw new ParquetException("Corrupt DELTA_BYTE_ARRAY prefix length");
            }

            var value = new byte[prefix + suffixes[i].Length];
            previous.AsSpan(0, prefix).CopyTo(value);
            suffixes[i].CopyTo(value.AsSpan(prefix));
            result[i] = value;
            previous = value;
        }

        return result;
    }
}

internal static class ByteStreamSplit
{
    /// <summary>Re-interleaves <paramref name="count"/> values of <paramref name="width"/> bytes into PLAIN order.</summary>
    public static byte[] Decode(ReadOnlySpan<byte> data, int count, int width)
    {
        if ((long)count * width > data.Length)
        {
            throw new ParquetException("Truncated BYTE_STREAM_SPLIT data");
        }

        var result = new byte[count * width];
        for (var b = 0; b < width; b++)
        {
            var stream = data.Slice(b * count, count);
            for (var i = 0; i < count; i++)
            {
                result[(i * width) + b] = stream[i];
            }
        }

        return result;
    }
}
