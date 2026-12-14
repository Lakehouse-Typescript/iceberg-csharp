using System.Buffers;
using System.IO.Compression;
using K4os.Compression.LZ4;

namespace Iceberg.IO;

/// <summary>Block compression codecs shared by the Avro, Parquet, ORC, and metadata code paths.</summary>
public enum CompressionCodec
{
    None,
    Snappy,
    Gzip,
    Deflate,
    Zlib,
    Zstd,
    Brotli,

    /// <summary>LZ4 block format without framing (Parquet LZ4_RAW, ORC LZ4).</summary>
    Lz4Raw,

    /// <summary>Raw LZO1X blocks (ORC LZO; Parquet LZO adds Hadoop block framing).</summary>
    Lzo,
}

public static class Compression
{
    // Zstandard contexts are costly to set up (their tables are allocated and cleared), so each thread keeps one
    // of each. A context starts every frame from a clean state: output does not depend on what it handled before.
    [ThreadStatic]
    private static ZstdSharp.Compressor? t_compressor;

    [ThreadStatic]
    private static ZstdSharp.Decompressor? t_decompressor;

    /// <summary>Parses codec names as used in table properties (case-insensitive; "uncompressed"/"none" → None).</summary>
    public static CompressionCodec Parse(string name) => name.Trim().ToLowerInvariant() switch
    {
        "none" or "uncompressed" or "null" => CompressionCodec.None,
        "snappy" => CompressionCodec.Snappy,
        "gzip" => CompressionCodec.Gzip,
        "deflate" => CompressionCodec.Deflate,
        "zlib" => CompressionCodec.Zlib,
        "zstd" or "zstandard" => CompressionCodec.Zstd,
        "brotli" => CompressionCodec.Brotli,
        "lz4" or "lz4_raw" => CompressionCodec.Lz4Raw,
        "lzo" => CompressionCodec.Lzo,
        var other => throw new NotSupportedException($"Unsupported compression codec: {other}"),
    };

    public static byte[] Compress(CompressionCodec codec, ReadOnlySpan<byte> data, int level = -1)
    {
        switch (codec)
        {
            case CompressionCodec.None:
                return data.ToArray();
            case CompressionCodec.Snappy:
                return Snappy.Compress(data);
            case CompressionCodec.Zstd:
            {
                var zstdLevel = level < 0 ? 3 : level;
                var compressor = t_compressor;
                if (compressor is null)
                {
                    t_compressor = compressor = new ZstdSharp.Compressor(zstdLevel);
                }
                else if (compressor.Level != zstdLevel)
                {
                    compressor.Level = zstdLevel;
                }

                var scratch = ArrayPool<byte>.Shared.Rent(ZstdSharp.Compressor.GetCompressBound(data.Length));
                try
                {
                    return scratch.AsSpan(0, compressor.Wrap(data, scratch)).ToArray();
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(scratch);
                }
            }

            case CompressionCodec.Lzo:
                return Lzo.Compress(data);
            case CompressionCodec.Lz4Raw:
            {
                var target = new byte[LZ4Codec.MaximumOutputSize(data.Length)];
                var written = LZ4Codec.Encode(data, target);
                return target[..written];
            }

            default:
            {
                using var output = new MemoryStream();
                using (var stream = OpenCompressor(codec, output, level))
                {
                    stream.Write(data);
                }

                return output.ToArray();
            }
        }
    }

    /// <param name="uncompressedLength">Exact output size when known (required for LZ4 raw blocks).</param>
    public static byte[] Decompress(CompressionCodec codec, ReadOnlySpan<byte> data, int uncompressedLength = -1)
    {
        switch (codec)
        {
            case CompressionCodec.None:
                return data.ToArray();
            case CompressionCodec.Snappy:
                return Snappy.Decompress(data);
            case CompressionCodec.Zstd:
            {
                var decompressor = t_decompressor ??= new ZstdSharp.Decompressor();
                // The frame header states the content size (frames without one are rejected here, as before).
                var size = ZstdSharp.Decompressor.GetDecompressedSize(data);
                if (size > (ulong)Array.MaxLength)
                {
                    return decompressor.Unwrap(data).ToArray();
                }

                var target = new byte[(int)size];
                var written = decompressor.Unwrap(data, target);
                return written == target.Length ? target : target[..written];
            }

            case CompressionCodec.Lzo:
                if (uncompressedLength < 0)
                {
                    throw new ArgumentException("LZO blocks need the (maximum) uncompressed length", nameof(uncompressedLength));
                }

                return Lzo.Decompress(data, uncompressedLength);
            case CompressionCodec.Lz4Raw:
            {
                if (uncompressedLength < 0)
                {
                    throw new ArgumentException("LZ4 raw blocks need the uncompressed length", nameof(uncompressedLength));
                }

                var target = new byte[uncompressedLength];
                var decoded = LZ4Codec.Decode(data, target);
                if (decoded < 0)
                {
                    throw new IcebergException("Corrupt LZ4 block");
                }

                return decoded == uncompressedLength ? target : target[..decoded];
            }

            default:
            {
                using var input = OpenDecompressor(codec, new MemoryStream(data.ToArray()));
                using var output = new MemoryStream(uncompressedLength > 0 ? uncompressedLength : data.Length * 3);
                input.CopyTo(output);
                return output.ToArray();
            }
        }
    }

    private static Stream OpenCompressor(CompressionCodec codec, Stream output, int level)
    {
        var compressionLevel = level switch
        {
            < 0 => CompressionLevel.Optimal,
            0 => CompressionLevel.NoCompression,
            <= 3 => CompressionLevel.Fastest,
            >= 9 => CompressionLevel.SmallestSize,
            _ => CompressionLevel.Optimal,
        };
        return codec switch
        {
            CompressionCodec.Gzip => new GZipStream(output, compressionLevel, leaveOpen: true),
            CompressionCodec.Deflate => new DeflateStream(output, compressionLevel, leaveOpen: true),
            CompressionCodec.Zlib => new ZLibStream(output, compressionLevel, leaveOpen: true),
            CompressionCodec.Brotli => new BrotliStream(output, compressionLevel, leaveOpen: true),
            _ => throw new NotSupportedException($"No stream compressor for {codec}"),
        };
    }

    private static Stream OpenDecompressor(CompressionCodec codec, Stream input) => codec switch
    {
        CompressionCodec.Gzip => new GZipStream(input, CompressionMode.Decompress),
        CompressionCodec.Deflate => new DeflateStream(input, CompressionMode.Decompress),
        CompressionCodec.Zlib => new ZLibStream(input, CompressionMode.Decompress),
        CompressionCodec.Brotli => new BrotliStream(input, CompressionMode.Decompress),
        _ => throw new NotSupportedException($"No stream decompressor for {codec}"),
    };
}
