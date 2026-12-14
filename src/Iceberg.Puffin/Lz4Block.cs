using System.Buffers.Binary;

namespace Iceberg.Puffin;

/// <summary>
/// LZ4 block format codec (lz4_Block_format.md) with history: matches may reach into previous blocks (linked
/// frames) or an external dictionary, which the core raw LZ4 codec does not support.
/// </summary>
internal static class Lz4Block
{
    private const int MinMatch = 4;
    private const int LastLiterals = 5; // the last 5 bytes of a block are always literals
    private const int MatchFindLimit = 12; // the last match must start at least 12 bytes before the end
    private const int MaxOffset = 65535;
    private const int HashLog = 16;

    /// <summary>
    /// Compresses <c>buffer[blockStart..blockEnd)</c>; bytes in <c>buffer[historyStart..blockStart)</c> (at most 64 KiB
    /// back) may be referenced. <paramref name="table"/> holds the last position of each 4-byte hash and persists
    /// between linked blocks; pass a fresh table (see <see cref="NewTable"/>) for independent blocks.
    /// </summary>
    public static int Compress(ReadOnlySpan<byte> buffer, int historyStart, int blockStart, int blockEnd, int[] table, Span<byte> output)
    {
        var anchor = blockStart;
        var op = 0;
        var length = blockEnd - blockStart;
        if (length >= MatchFindLimit + 1)
        {
            var matchLimit = blockEnd - LastLiterals;
            var searchLimit = blockEnd - MatchFindLimit;
            var ip = blockStart;
            while (ip <= searchLimit)
            {
                var sequence = BinaryPrimitives.ReadUInt32LittleEndian(buffer[ip..]);
                var h = Hash(sequence);
                var candidate = table[h];
                table[h] = ip;
                if (candidate < historyStart || candidate >= ip || ip - candidate > MaxOffset
                    || BinaryPrimitives.ReadUInt32LittleEndian(buffer[candidate..]) != sequence)
                {
                    ip++;
                    continue;
                }

                // Extend backwards into pending literals, then forwards.
                while (ip > anchor && candidate > historyStart && buffer[ip - 1] == buffer[candidate - 1])
                {
                    ip--;
                    candidate--;
                }

                var matchLength = MinMatch;
                while (ip + matchLength < matchLimit && buffer[ip + matchLength] == buffer[candidate + matchLength])
                {
                    matchLength++;
                }

                op = WriteSequence(buffer[anchor..ip], ip - candidate, matchLength, output, op);
                for (var p = Math.Max(ip + 1, blockStart); p < ip + matchLength && p <= searchLimit; p += 2)
                {
                    table[Hash(BinaryPrimitives.ReadUInt32LittleEndian(buffer[p..]))] = p;
                }

                ip += matchLength;
                anchor = ip;
            }
        }

        return WriteLastLiterals(buffer[anchor..blockEnd], output, op);
    }

    /// <summary>A hash table with no positions.</summary>
    public static int[] NewTable()
    {
        var table = new int[1 << HashLog];
        Array.Fill(table, -1);
        return table;
    }

    /// <summary>Records the positions of <c>buffer[from..to)</c> so later blocks can match them (dictionary priming).</summary>
    public static void Prime(ReadOnlySpan<byte> buffer, int from, int to, int[] table)
    {
        for (var p = from; p + 4 <= to; p++)
        {
            table[Hash(BinaryPrimitives.ReadUInt32LittleEndian(buffer[p..]))] = p;
        }
    }

    /// <summary>Worst-case compressed size of <paramref name="length"/> bytes.</summary>
    public static int MaxCompressedLength(int length) => length + (length / 255) + 16;

    /// <summary>
    /// Decodes one block into <paramref name="dst"/> at <paramref name="dstPos"/> (output limited to
    /// <paramref name="dstLimit"/>). Matches may reach back to <paramref name="historyStart"/> in <paramref name="dst"/>
    /// and, before that, into the tail of <paramref name="dictionary"/>.
    /// </summary>
    public static int Decompress(ReadOnlySpan<byte> src, byte[] dst, int dstPos, int dstLimit, int historyStart, ReadOnlySpan<byte> dictionary)
    {
        var ip = 0;
        var op = dstPos;
        while (true)
        {
            if (ip >= src.Length)
            {
                throw Corrupt("truncated LZ4 sequence");
            }

            int token = src[ip++];
            var literalLength = ReadLength(src, ref ip, token >> 4);
            if (literalLength > src.Length - ip || literalLength > dstLimit - op)
            {
                throw Corrupt("LZ4 literals exceed the block or the output size");
            }

            src.Slice(ip, literalLength).CopyTo(dst.AsSpan(op));
            ip += literalLength;
            op += literalLength;
            if (ip == src.Length)
            {
                return op - dstPos; // the last sequence has literals only
            }

            if (src.Length - ip < 2)
            {
                throw Corrupt("truncated LZ4 match offset");
            }

            var offset = src[ip] | (src[ip + 1] << 8);
            ip += 2;
            var matchLength = ReadLength(src, ref ip, token & 0x0F) + MinMatch;
            if (matchLength > dstLimit - op)
            {
                throw Corrupt("LZ4 match exceeds the output size");
            }

            var from = op - offset;
            if (offset == 0 || from < historyStart - dictionary.Length)
            {
                throw Corrupt("invalid LZ4 match offset");
            }

            if (from >= historyStart && offset >= matchLength)
            {
                dst.AsSpan(from, matchLength).CopyTo(dst.AsSpan(op));
                op += matchLength;
                continue;
            }

            for (var i = 0; i < matchLength; i++, from++)
            {
                dst[op++] = from >= historyStart ? dst[from] : dictionary[dictionary.Length - (historyStart - from)];
            }
        }
    }

    private static int Hash(uint sequence) => (int)((sequence * 2654435761U) >> (32 - HashLog));

    private static int WriteSequence(ReadOnlySpan<byte> literals, int offset, int matchLength, Span<byte> output, int op)
    {
        var token = op++;
        var lit = literals.Length;
        var ml = matchLength - MinMatch;
        output[token] = (byte)((Math.Min(lit, 15) << 4) | Math.Min(ml, 15));
        op = WriteExtraLength(lit, output, op);
        literals.CopyTo(output[op..]);
        op += lit;
        output[op++] = (byte)offset;
        output[op++] = (byte)(offset >> 8);
        return WriteExtraLength(ml, output, op);
    }

    private static int WriteLastLiterals(ReadOnlySpan<byte> literals, Span<byte> output, int op)
    {
        output[op++] = (byte)(Math.Min(literals.Length, 15) << 4);
        op = WriteExtraLength(literals.Length, output, op);
        literals.CopyTo(output[op..]);
        return op + literals.Length;
    }

    private static int WriteExtraLength(int length, Span<byte> output, int op)
    {
        if (length < 15)
        {
            return op;
        }

        length -= 15;
        while (length >= 255)
        {
            output[op++] = 255;
            length -= 255;
        }

        output[op++] = (byte)length;
        return op;
    }

    private static int ReadLength(ReadOnlySpan<byte> src, ref int ip, int length)
    {
        if (length != 15)
        {
            return length;
        }

        int b;
        do
        {
            if (ip >= src.Length || length > Array.MaxLength)
            {
                throw Corrupt("truncated LZ4 length");
            }

            b = src[ip++];
            length += b;
        }
        while (b == 255);

        return length;
    }

    internal static IcebergException Corrupt(string message) => new("Corrupt LZ4 data: " + message);
}
