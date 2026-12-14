using System.Buffers.Binary;
using System.IO.Compression;
using Iceberg.IO;

namespace Iceberg.Parquet.Format;

/// <summary>Maps Parquet compression codecs onto <see cref="Compression"/>.</summary>
internal static class Codecs
{
    /// <summary>Uncompressed size of Hadoop LZO/LZ4 blocks written by this library (Hadoop's default buffer).</summary>
    private const int HadoopBlockSize = 256 * 1024;

    /// <summary>Pages larger than this are decoded straight into their final buffer.</summary>
    private const int LargePage = 32 * 1024 * 1024;

    public static byte[] Decompress(CompressionCodecKind codec, ReadOnlySpan<byte> data, int uncompressedSize)
    {
        if (uncompressedSize == 0)
        {
            return [];
        }

        if (uncompressedSize < 0)
        {
            throw new ParquetException($"Invalid uncompressed page size {uncompressedSize}");
        }

        try
        {
            var result = codec switch
            {
                CompressionCodecKind.Uncompressed => data.ToArray(),
                CompressionCodecKind.Snappy => Compression.Decompress(CompressionCodec.Snappy, data, uncompressedSize),
                CompressionCodecKind.Gzip when uncompressedSize >= LargePage => DecodeStream(new GZipStream(new MemoryStream(data.ToArray()), CompressionMode.Decompress), uncompressedSize),
                CompressionCodecKind.Gzip => Compression.Decompress(CompressionCodec.Gzip, data, uncompressedSize),
                CompressionCodecKind.Brotli when uncompressedSize >= LargePage => DecodeBrotli(data, uncompressedSize),
                CompressionCodecKind.Brotli => Compression.Decompress(CompressionCodec.Brotli, data, uncompressedSize),
                CompressionCodecKind.Zstd => DecompressZstd(data, uncompressedSize),
                CompressionCodecKind.Lz4Raw => Compression.Decompress(CompressionCodec.Lz4Raw, data, uncompressedSize),
                CompressionCodecKind.Lz4 => DecompressHadoop(CompressionCodec.Lz4Raw, data, uncompressedSize),
                CompressionCodecKind.Lzo => DecompressHadoop(CompressionCodec.Lzo, data, uncompressedSize),
                _ => throw new ParquetException($"Unsupported Parquet compression codec {codec}"),
            };
            if (result.Length != uncompressedSize)
            {
                throw new ParquetException($"{codec} page decompressed to {result.Length} bytes, expected {uncompressedSize}");
            }

            return result;
        }
        catch (Exception e) when (e is not ParquetException and not OutOfMemoryException)
        {
            throw new ParquetException($"Failed to decompress {codec} page: {e.Message}", e);
        }
    }

    private static byte[] DecodeStream(Stream decoder, int size)
    {
        using (decoder)
        {
            var output = new byte[size];
            decoder.ReadExactly(output);
            return output;
        }
    }

    private static byte[] DecodeBrotli(ReadOnlySpan<byte> data, int size)
    {
        var output = new byte[size];
        if (BrotliDecoder.TryDecompress(data, output, out var written) && written == size)
        {
            return output;
        }

        throw new ParquetException("Corrupt BROTLI page");
    }

    private static byte[] DecompressZstd(ReadOnlySpan<byte> data, int uncompressedSize)
    {
        try
        {
            return Compression.Decompress(CompressionCodec.Zstd, data, uncompressedSize);
        }
        catch (Exception) when (uncompressedSize > 0)
        {
            // Frames written without a content size (e.g. by streaming writers) need an explicit target.
            using var decompressor = new ZstdSharp.Decompressor();
            var target = new byte[uncompressedSize];
            var written = decompressor.Unwrap(data, target);
            return written == uncompressedSize ? target : target[..written];
        }
    }

    /// <summary>
    /// Hadoop block framing, used by the Parquet LZ4 (deprecated) and LZO codecs: each block is the big-endian
    /// uncompressed length followed by one or more (big-endian compressed length, compressed chunk) pairs.
    /// Falls back to a single raw block, as written by some non-Hadoop writers.
    /// </summary>
    private static byte[] DecompressHadoop(CompressionCodec codec, ReadOnlySpan<byte> data, int uncompressedSize)
    {
        if (TryHadoop(codec, data, uncompressedSize) is { } result)
        {
            return result;
        }

        return Compression.Decompress(codec, data, uncompressedSize);
    }

    private static byte[]? TryHadoop(CompressionCodec codec, ReadOnlySpan<byte> data, int uncompressedSize)
    {
        var output = new byte[uncompressedSize];
        var outPos = 0;
        var pos = 0;
        try
        {
            while (pos < data.Length)
            {
                if (data.Length - pos < 8)
                {
                    return null;
                }

                var blockUncompressed = BinaryPrimitives.ReadInt32BigEndian(data[pos..]);
                pos += 4;
                var blockEnd = outPos + blockUncompressed;
                if (blockUncompressed < 0 || blockEnd > uncompressedSize)
                {
                    return null;
                }

                while (outPos < blockEnd)
                {
                    if (data.Length - pos < 4)
                    {
                        return null;
                    }

                    var compressed = BinaryPrimitives.ReadInt32BigEndian(data[pos..]);
                    pos += 4;
                    if (compressed <= 0 || compressed > data.Length - pos)
                    {
                        return null;
                    }

                    var chunk = Compression.Decompress(codec, data.Slice(pos, compressed), blockEnd - outPos);
                    if (chunk.Length == 0)
                    {
                        return null;
                    }

                    chunk.CopyTo(output, outPos);
                    pos += compressed;
                    outPos += chunk.Length;
                }
            }

            return outPos == uncompressedSize ? output : null;
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>Hadoop block framing of <paramref name="data"/> (one compressed chunk per 256 KiB block).</summary>
    public static byte[] CompressHadoop(CompressionCodec codec, ReadOnlySpan<byte> data)
    {
        using var output = new MemoryStream(data.Length / 2 + 16);
        Span<byte> header = stackalloc byte[4];
        for (var offset = 0; offset < data.Length; offset += HadoopBlockSize)
        {
            var block = data.Slice(offset, Math.Min(HadoopBlockSize, data.Length - offset));
            var compressed = Compression.Compress(codec, block);
            BinaryPrimitives.WriteInt32BigEndian(header, block.Length);
            output.Write(header);
            BinaryPrimitives.WriteInt32BigEndian(header, compressed.Length);
            output.Write(header);
            output.Write(compressed);
        }

        return output.ToArray();
    }

    public static CompressionCodecKind FromName(string name) => name.Trim().ToLowerInvariant() switch
    {
        "uncompressed" or "none" => CompressionCodecKind.Uncompressed,
        "snappy" => CompressionCodecKind.Snappy,
        "gzip" => CompressionCodecKind.Gzip,
        "zstd" or "zstandard" => CompressionCodecKind.Zstd,
        "brotli" => CompressionCodecKind.Brotli,
        "lz4" or "lz4_raw" => CompressionCodecKind.Lz4Raw,
        "lzo" => CompressionCodecKind.Lzo,
        var other => throw new NotSupportedException($"Unsupported Parquet compression codec: {other}"),
    };

    public static byte[] Compress(CompressionCodecKind codec, ReadOnlySpan<byte> data, int level) => codec switch
    {
        CompressionCodecKind.Uncompressed => data.ToArray(),
        CompressionCodecKind.Snappy => Compression.Compress(CompressionCodec.Snappy, data, level),
        CompressionCodecKind.Gzip => Compression.Compress(CompressionCodec.Gzip, data, level),
        CompressionCodecKind.Brotli => Compression.Compress(CompressionCodec.Brotli, data, level),
        CompressionCodecKind.Zstd => Compression.Compress(CompressionCodec.Zstd, data, level),
        CompressionCodecKind.Lz4Raw => Compression.Compress(CompressionCodec.Lz4Raw, data, level),
        CompressionCodecKind.Lzo => CompressHadoop(CompressionCodec.Lzo, data),
        CompressionCodecKind.Lz4 => CompressHadoop(CompressionCodec.Lz4Raw, data),
        _ => throw new NotSupportedException($"Cannot write Parquet codec {codec}"),
    };
}
