using System.Buffers.Binary;

namespace Iceberg.IO;

/// <summary>
/// Raw LZO1X blocks (no framing), compatible with liblzo2's <c>lzo1x_decompress_safe</c> and the encoders used by
/// ORC (aircompressor) and Hadoop/Parquet LZO. Each block ends with the M4 end-of-stream marker.
/// </summary>
public static class Lzo
{
    private const int M2MaxOffset = 0x0800;
    private const int M3MaxOffset = 0x4000;
    private const int M4MaxOffset = 0xBFFF;

    /// <param name="maxOutput">Upper bound on the decompressed size (exact size if known).</param>
    public static byte[] Decompress(ReadOnlySpan<byte> input, int maxOutput)
    {
        var output = new byte[maxOutput];
        var length = Decompress(input, output);
        return length == output.Length ? output : output[..length];
    }

    /// <summary>Decompresses into <paramref name="output"/>; returns the number of bytes written.</summary>
    public static int Decompress(ReadOnlySpan<byte> input, Span<byte> output)
    {
        var ip = 0;
        var op = 0;
        int t;

        // 0: next instruction is a literal run or a match; 1: after a literal run of >= 4 bytes (M1 = 3-byte match);
        // 2: after 1..3 trailing literals (M1 = 2-byte match).
        var state = 0;
        if (input.Length > 0 && input[0] > 17)
        {
            t = Next(input, ref ip) - 17;
            CopyLiterals(input, output, ref ip, ref op, t);
            state = t < 4 ? 2 : 1;
        }

        while (true)
        {
            t = Next(input, ref ip);
            if (state == 0 && t < 16)
            {
                var count = t == 0 ? Extend(input, ref ip, 15) + 3 : t + 3;
                CopyLiterals(input, output, ref ip, ref op, count);
                state = 1;
                continue;
            }

            int distance, matchLength;
            if (t >= 64)
            {
                // M2: 3..8 bytes, distance up to 2048.
                distance = 1 + ((t >> 2) & 7) + (Next(input, ref ip) << 3);
                matchLength = (t >> 5) + 1;
            }
            else if (t >= 32)
            {
                matchLength = (t & 31) == 0 ? Extend(input, ref ip, 31) + 2 : (t & 31) + 2;
                var b0 = Next(input, ref ip);
                var b1 = Next(input, ref ip);
                distance = 1 + (b0 >> 2) + (b1 << 6);
            }
            else if (t >= 16)
            {
                var high = (t & 8) << 11;
                matchLength = (t & 7) == 0 ? Extend(input, ref ip, 7) + 2 : (t & 7) + 2;
                var b0 = Next(input, ref ip);
                var b1 = Next(input, ref ip);
                distance = high + (b0 >> 2) + (b1 << 6);
                if (distance == 0)
                {
                    return op; // end-of-stream marker
                }

                distance += 0x4000;
            }
            else if (state == 1)
            {
                // M1 right after a literal run of >= 4 bytes: 3 bytes from 2049..3072 back.
                distance = 1 + M2MaxOffset + (t >> 2) + (Next(input, ref ip) << 2);
                matchLength = 3;
            }
            else
            {
                // M1 after a match or a short literal run: 2 bytes, distance up to 1024.
                distance = 1 + (t >> 2) + (Next(input, ref ip) << 2);
                matchLength = 2;
            }

            CopyMatch(output, ref op, distance, matchLength);

            // The low two bits of the byte before the last consumed one give 0..3 literals that follow.
            var trailing = input[ip - 2] & 3;
            if (trailing == 0)
            {
                state = 0;
            }
            else
            {
                CopyLiterals(input, output, ref ip, ref op, trailing);
                state = 2;
            }
        }
    }

    private static int Next(ReadOnlySpan<byte> input, ref int ip) =>
        ip < input.Length ? input[ip++] : throw new IcebergException("Corrupt LZO data: input overrun");

    /// <summary>Extended length: each zero byte adds 255, then a final non-zero byte.</summary>
    private static int Extend(ReadOnlySpan<byte> input, ref int ip, int baseValue)
    {
        var value = 0;
        int b;
        while ((b = Next(input, ref ip)) == 0)
        {
            value += 255;
        }

        return value + baseValue + b;
    }

    private static void CopyLiterals(ReadOnlySpan<byte> input, Span<byte> output, ref int ip, ref int op, int count)
    {
        if (ip + count > input.Length || op + count > output.Length)
        {
            throw new IcebergException("Corrupt LZO data: literal overrun");
        }

        input.Slice(ip, count).CopyTo(output[op..]);
        ip += count;
        op += count;
    }

    private static void CopyMatch(Span<byte> output, ref int op, int distance, int count)
    {
        var from = op - distance;
        if (from < 0 || op + count > output.Length)
        {
            throw new IcebergException("Corrupt LZO data: match out of range");
        }

        // Matches may overlap their own output, so copy byte by byte.
        for (var k = 0; k < count; k++)
        {
            output[op++] = output[from + k];
        }
    }

    /// <summary>Compresses with a greedy hash matcher, emitting M2/M3/M4 matches and the end marker.</summary>
    public static byte[] Compress(ReadOnlySpan<byte> input)
    {
        var output = new List<byte>(input.Length + (input.Length / 16) + 64);
        var table = new int[1 << 14];
        Array.Fill(table, -1);
        var literalStart = 0;
        var stateIndex = -1; // index of the byte whose low 2 bits hold the trailing-literal count
        var i = 0;

        void EmitLiterals(ReadOnlySpan<byte> src, int from, int to)
        {
            var count = to - from;
            if (count == 0)
            {
                return;
            }

            if (output.Count == 0)
            {
                if (count <= 238)
                {
                    output.Add((byte)(17 + count));
                }
                else
                {
                    output.Add(0);
                    AddExtended(output, count - 3 - 15);
                }
            }
            else if (count <= 3 && stateIndex >= 0)
            {
                output[stateIndex] |= (byte)count;
            }
            else if (count <= 18)
            {
                output.Add((byte)(count - 3));
            }
            else
            {
                output.Add(0);
                AddExtended(output, count - 3 - 15);
            }

            for (var k = from; k < to; k++)
            {
                output.Add(src[k]);
            }
        }

        while (i + 4 <= input.Length)
        {
            var key = BinaryPrimitives.ReadUInt32LittleEndian(input[i..]);
            var h = (int)((key * 0x1e35a7bdu) >> 18);
            var candidate = table[h];
            table[h] = i;
            var distance = i - candidate;
            if (candidate < 0 || distance > M4MaxOffset || BinaryPrimitives.ReadUInt32LittleEndian(input[candidate..]) != key)
            {
                i++;
                continue;
            }

            var length = 4;
            while (i + length < input.Length && input[candidate + length] == input[i + length])
            {
                length++;
            }

            EmitLiterals(input, literalStart, i);
            if (distance <= M2MaxOffset && length <= 8)
            {
                var d = distance - 1;
                output.Add((byte)(((length - 1) << 5) | ((d & 7) << 2)));
                output.Add((byte)(d >> 3));
                stateIndex = output.Count - 2;
            }
            else if (distance <= M3MaxOffset)
            {
                var d = distance - 1;
                if (length - 2 <= 31)
                {
                    output.Add((byte)(32 | (length - 2)));
                }
                else
                {
                    output.Add(32);
                    AddExtended(output, length - 2 - 31);
                }

                output.Add((byte)((d & 63) << 2));
                output.Add((byte)(d >> 6));
                stateIndex = output.Count - 2;
            }
            else
            {
                var d = distance - 0x4000;
                var high = (d >> 11) & 8;
                if (length - 2 <= 7)
                {
                    output.Add((byte)(16 | high | (length - 2)));
                }
                else
                {
                    output.Add((byte)(16 | high));
                    AddExtended(output, length - 2 - 7);
                }

                output.Add((byte)((d & 63) << 2));
                output.Add((byte)((d >> 6) & 0xFF));
                stateIndex = output.Count - 2;
            }

            i += length;
            literalStart = i;
        }

        EmitLiterals(input, literalStart, input.Length);
        output.Add(0x11);
        output.Add(0);
        output.Add(0);
        return [.. output];
    }

    /// <summary>Extended length: zero bytes count 255 each, then a final non-zero byte.</summary>
    private static void AddExtended(List<byte> output, int remainder)
    {
        while (remainder > 255)
        {
            output.Add(0);
            remainder -= 255;
        }

        output.Add((byte)remainder);
    }
}
