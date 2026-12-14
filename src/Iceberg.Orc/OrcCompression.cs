using Iceberg.IO;
using Iceberg.Orc.Proto;

namespace Iceberg.Orc;

/// <summary>
/// ORC's compression framing: a compressed stream is a sequence of chunks, each prefixed by a 3-byte
/// little-endian header <c>(chunkLength &lt;&lt; 1) | isOriginal</c>; original chunks are stored uncompressed.
/// </summary>
internal static class OrcCompression
{
    public const int DefaultBlockSize = 256 * 1024;

    public static OrcCompressionKind ParseProperty(string name) => name.Trim().ToLowerInvariant() switch
    {
        "none" or "uncompressed" => OrcCompressionKind.None,
        "zlib" or "deflate" => OrcCompressionKind.Zlib,
        "snappy" => OrcCompressionKind.Snappy,
        "lz4" => OrcCompressionKind.Lz4,
        "lzo" => OrcCompressionKind.Lzo,
        "zstd" or "zstandard" => OrcCompressionKind.Zstd,
        "brotli" => OrcCompressionKind.Brotli,
        var other => throw new NotSupportedException($"Unsupported ORC compression codec: {other}"),
    };

    public static void EnsureSupported(OrcCompressionKind kind)
    {
        if (kind is < OrcCompressionKind.None or > OrcCompressionKind.Brotli)
        {
            throw new NotSupportedException($"Unknown ORC compression kind {(int)kind}");
        }
    }

    /// <summary>Removes the chunk framing and decompresses a whole stream.</summary>
    /// <param name="chunkMap">When given, receives (compressed offset of each chunk header, decompressed offset of its data).</param>
    public static byte[] Decompress(OrcCompressionKind kind, int blockSize, ReadOnlySpan<byte> data, List<(long Compressed, long Decompressed)>? chunkMap = null)
    {
        if (kind == OrcCompressionKind.None)
        {
            return data.ToArray();
        }

        using var output = new MemoryStream(Math.Max(data.Length * 2, 64));
        var pos = 0;
        while (pos < data.Length)
        {
            if (pos + 3 > data.Length)
            {
                throw new InvalidDataException("Corrupt ORC stream: truncated compression chunk header");
            }

            chunkMap?.Add((pos, output.Length));
            var header = data[pos] | (data[pos + 1] << 8) | (data[pos + 2] << 16);
            pos += 3;
            var isOriginal = (header & 1) == 1;
            var length = header >> 1;
            if (pos + length > data.Length)
            {
                throw new InvalidDataException("Corrupt ORC stream: compression chunk exceeds stream");
            }

            var chunk = data.Slice(pos, length);
            pos += length;
            if (isOriginal)
            {
                output.Write(chunk);
            }
            else
            {
                output.Write(DecompressChunk(kind, blockSize, chunk));
            }
        }

        chunkMap?.Add((pos, output.Length));
        return output.ToArray();
    }

    private static byte[] DecompressChunk(OrcCompressionKind kind, int blockSize, ReadOnlySpan<byte> chunk)
    {
        switch (kind)
        {
            case OrcCompressionKind.Zlib:
                return Compression.Decompress(CompressionCodec.Deflate, chunk, blockSize);
            case OrcCompressionKind.Snappy:
                return Compression.Decompress(CompressionCodec.Snappy, chunk);
            case OrcCompressionKind.Lz4:
                return Compression.Decompress(CompressionCodec.Lz4Raw, chunk, blockSize);
            case OrcCompressionKind.Lzo:
                return Compression.Decompress(CompressionCodec.Lzo, chunk, blockSize);
            case OrcCompressionKind.Brotli:
                return Compression.Decompress(CompressionCodec.Brotli, chunk, blockSize);
            case OrcCompressionKind.Zstd:
            {
                // Frames may omit the content size, so decompress into a block-sized buffer.
                var target = new byte[blockSize];
                using var decompressor = new ZstdSharp.Decompressor();
                return decompressor.TryUnwrap(chunk, target.AsSpan(), out var written)
                    ? target[..written]
                    : Compression.Decompress(CompressionCodec.Zstd, chunk);
            }

            default:
                EnsureSupported(kind);
                throw new NotSupportedException($"Unsupported ORC compression kind {kind}");
        }
    }

    /// <summary>Frames (and compresses) a stream for writing.</summary>
    public static byte[] Compress(OrcCompressionKind kind, int blockSize, ReadOnlySpan<byte> data) =>
        Compress(kind, blockSize, data, out _);

    /// <param name="chunkStarts">Compressed offset of each chunk; chunk i holds uncompressed bytes [i*blockSize, (i+1)*blockSize).</param>
    public static byte[] Compress(OrcCompressionKind kind, int blockSize, ReadOnlySpan<byte> data, out long[] chunkStarts)
    {
        if (kind == OrcCompressionKind.None)
        {
            chunkStarts = [];
            return data.ToArray();
        }

        var starts = new List<long>();
        using var output = new MemoryStream(data.Length / 2 + 16);
        for (var pos = 0; pos < data.Length; pos += blockSize)
        {
            starts.Add(output.Length);
            var chunk = data.Slice(pos, Math.Min(blockSize, data.Length - pos));
            var compressed = CompressChunk(kind, chunk);
            if (compressed.Length >= chunk.Length)
            {
                WriteHeader(output, chunk.Length, original: true);
                output.Write(chunk);
            }
            else
            {
                WriteHeader(output, compressed.Length, original: false);
                output.Write(compressed);
            }
        }

        starts.Add(output.Length);
        chunkStarts = [.. starts];
        return output.ToArray();
    }

    /// <summary>ORC index positions of an uncompressed stream offset: [offset] or [chunk start, offset within chunk].</summary>
    public static void AddPositions(List<ulong> positions, OrcCompressionKind kind, int blockSize, long[] chunkStarts, long offset)
    {
        if (kind == OrcCompressionKind.None)
        {
            positions.Add((ulong)offset);
            return;
        }

        var chunk = (int)(offset / blockSize);
        if (chunk >= chunkStarts.Length - 1)
        {
            // At (or past) the end: point at the end of the last chunk when it is full, else into it.
            var last = Math.Max(0, chunkStarts.Length - 2);
            var within = offset - ((long)last * blockSize);
            if (chunkStarts.Length >= 2 && within < blockSize)
            {
                positions.Add((ulong)chunkStarts[last]);
                positions.Add((ulong)within);
            }
            else
            {
                positions.Add((ulong)chunkStarts[^1]);
                positions.Add(0);
            }

            return;
        }

        positions.Add((ulong)chunkStarts[chunk]);
        positions.Add((ulong)(offset % blockSize));
    }

    private static void WriteHeader(Stream output, int length, bool original)
    {
        var header = (length << 1) | (original ? 1 : 0);
        output.WriteByte((byte)header);
        output.WriteByte((byte)(header >> 8));
        output.WriteByte((byte)(header >> 16));
    }

    private static byte[] CompressChunk(OrcCompressionKind kind, ReadOnlySpan<byte> chunk) => kind switch
    {
        OrcCompressionKind.Zlib => Compression.Compress(CompressionCodec.Deflate, chunk),
        OrcCompressionKind.Snappy => Compression.Compress(CompressionCodec.Snappy, chunk),
        OrcCompressionKind.Lz4 => Compression.Compress(CompressionCodec.Lz4Raw, chunk),
        OrcCompressionKind.Lzo => Compression.Compress(CompressionCodec.Lzo, chunk),
        OrcCompressionKind.Zstd => Compression.Compress(CompressionCodec.Zstd, chunk),
        OrcCompressionKind.Brotli => Compression.Compress(CompressionCodec.Brotli, chunk),
        _ => throw new NotSupportedException($"Unsupported ORC compression kind {kind}"),
    };
}
