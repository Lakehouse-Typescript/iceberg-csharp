using System.Buffers.Binary;

namespace Iceberg.IO;

/// <summary>Raw Snappy block compression (no framing), used by Avro, Parquet, and ORC.</summary>
public static class Snappy
{
    private const int HashBits = 14;
    private const int MaxOffset = 65535;

    public static byte[] Decompress(ReadOnlySpan<byte> input)
    {
        var pos = 0;
        var length = checked((int)ReadVarint(input, ref pos));
        var output = new byte[length];
        var outPos = 0;

        while (pos < input.Length)
        {
            var tag = input[pos++];
            int copyLength, offset;
            switch (tag & 3)
            {
                case 0: // literal
                {
                    var literalLength = tag >> 2;
                    if (literalLength >= 60)
                    {
                        var extraBytes = literalLength - 59;
                        literalLength = 0;
                        for (var i = 0; i < extraBytes; i++)
                        {
                            literalLength |= input[pos++] << (8 * i);
                        }
                    }

                    literalLength += 1;
                    if (literalLength <= 0 || pos + literalLength > input.Length || outPos + literalLength > output.Length)
                    {
                        throw new IcebergException("Corrupt snappy data: literal overruns buffer");
                    }

                    input.Slice(pos, literalLength).CopyTo(output.AsSpan(outPos));
                    pos += literalLength;
                    outPos += literalLength;
                    continue;
                }

                case 1:
                    copyLength = ((tag >> 2) & 0x7) + 4;
                    offset = ((tag >> 5) << 8) | input[pos++];
                    break;
                case 2:
                    copyLength = (tag >> 2) + 1;
                    offset = input[pos] | (input[pos + 1] << 8);
                    pos += 2;
                    break;
                default:
                    copyLength = (tag >> 2) + 1;
                    offset = input[pos] | (input[pos + 1] << 8) | (input[pos + 2] << 16) | (input[pos + 3] << 24);
                    pos += 4;
                    break;
            }

            if (offset <= 0 || offset > outPos || outPos + copyLength > output.Length)
            {
                throw new IcebergException("Corrupt snappy data: invalid back-reference");
            }

            // Copies may overlap their own output (run-length style), so go byte by byte.
            for (var i = 0; i < copyLength; i++)
            {
                output[outPos] = output[outPos - offset];
                outPos++;
            }
        }

        if (outPos != length)
        {
            throw new IcebergException($"Corrupt snappy data: expected {length} bytes, got {outPos}");
        }

        return output;
    }

    /// <summary>Compresses with a greedy single-hash-table matcher (format-compatible with the reference encoder).</summary>
    public static byte[] Compress(ReadOnlySpan<byte> input)
    {
        var output = new MemoryStream(input.Length / 2 + 16);
        WriteVarint(output, (uint)input.Length);
        var table = new int[1 << HashBits];
        Array.Fill(table, -1);

        var literalStart = 0;
        var i = 0;
        while (i + 4 <= input.Length)
        {
            var key = BinaryPrimitives.ReadUInt32LittleEndian(input[i..]);
            var h = (int)((key * 0x1e35a7bdu) >> (32 - HashBits));
            var candidate = table[h];
            table[h] = i;
            if (candidate >= 0 && i - candidate <= MaxOffset && BinaryPrimitives.ReadUInt32LittleEndian(input[candidate..]) == key)
            {
                EmitLiteral(output, input[literalStart..i]);
                var matchLength = 4;
                while (i + matchLength < input.Length && input[candidate + matchLength] == input[i + matchLength])
                {
                    matchLength++;
                }

                EmitCopy(output, i - candidate, matchLength);
                i += matchLength;
                literalStart = i;
            }
            else
            {
                i++;
            }
        }

        EmitLiteral(output, input[literalStart..]);
        return output.ToArray();
    }

    private static void EmitLiteral(Stream output, ReadOnlySpan<byte> literal)
    {
        if (literal.IsEmpty)
        {
            return;
        }

        var n = literal.Length - 1;
        if (n < 60)
        {
            output.WriteByte((byte)(n << 2));
        }
        else
        {
            var bytes = n < 1 << 8 ? 1 : n < 1 << 16 ? 2 : n < 1 << 24 ? 3 : 4;
            output.WriteByte((byte)((59 + bytes) << 2));
            for (var b = 0; b < bytes; b++)
            {
                output.WriteByte((byte)(n >> (8 * b)));
            }
        }

        output.Write(literal);
    }

    private static void EmitCopy(Stream output, int offset, int length)
    {
        while (length > 0)
        {
            // Leave at least 4 bytes for a final chunk; copy-2 encodes lengths 1..64.
            var chunk = length > 64 ? (length - 64 < 4 ? 60 : 64) : length;
            output.WriteByte((byte)(((chunk - 1) << 2) | 2));
            output.WriteByte((byte)offset);
            output.WriteByte((byte)(offset >> 8));
            length -= chunk;
        }
    }

    private static ulong ReadVarint(ReadOnlySpan<byte> input, ref int pos)
    {
        ulong result = 0;
        for (var shift = 0; shift < 64; shift += 7)
        {
            var b = input[pos++];
            result |= (ulong)(b & 0x7f) << shift;
            if ((b & 0x80) == 0)
            {
                return result;
            }
        }

        throw new IcebergException("Corrupt snappy data: bad length varint");
    }

    private static void WriteVarint(Stream output, uint value)
    {
        while (value >= 0x80)
        {
            output.WriteByte((byte)(value | 0x80));
            value >>= 7;
        }

        output.WriteByte((byte)value);
    }
}

/// <summary>CRC-32 (IEEE 802.3, the zlib/PNG polynomial).</summary>
public static class Crc32
{
    private static readonly uint[] Table = BuildTable();

    private static uint[] BuildTable()
    {
        var table = new uint[256];
        for (uint n = 0; n < 256; n++)
        {
            var c = n;
            for (var k = 0; k < 8; k++)
            {
                c = (c & 1) != 0 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            }

            table[n] = c;
        }

        return table;
    }

    public static uint Compute(ReadOnlySpan<byte> data) => Append(0, data);

    public static uint Append(uint crc, ReadOnlySpan<byte> data)
    {
        var c = crc ^ 0xFFFFFFFFu;
        foreach (var b in data)
        {
            c = Table[(c ^ b) & 0xFF] ^ (c >> 8);
        }

        return c ^ 0xFFFFFFFFu;
    }
}
