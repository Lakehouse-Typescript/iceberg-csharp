using System.Reflection;
using Iceberg.IO;

namespace Iceberg.Puffin;

/// <summary>
/// Constants of the Puffin file format (<c>Magic Blob₁ … Blobₙ Footer</c>, footer =
/// <c>Magic FooterPayload FooterPayloadSize Flags Magic</c>).
/// </summary>
public static class PuffinFormat
{
    /// <summary>The 4-byte magic <c>PFA1</c> that starts the file and opens and closes the footer.</summary>
    public static ReadOnlySpan<byte> Magic => "PFA1"u8;

    /// <summary>Length of <see cref="Magic"/>.</summary>
    public const int MagicLength = 4;

    /// <summary>Length of the fixed footer tail: payload size (4) + flags (4) + magic (4).</summary>
    public const int FooterStructLength = 12;

    /// <summary>Footer bytes that are not payload: leading magic plus <see cref="FooterStructLength"/>.</summary>
    public const int FooterOverheadLength = MagicLength + FooterStructLength;

    /// <summary>Bit 0 of flags byte 0: the footer payload is LZ4-compressed.</summary>
    internal const byte FooterPayloadCompressedFlag = 0x01;

    /// <summary>File property recommended by the spec: the writing application and version.</summary>
    public const string CreatedByProperty = "created-by";

    /// <summary>The <c>created-by</c> value this library writes by default.</summary>
    public static string DefaultCreatedBy { get; } =
        "iceberg-csharp " + (typeof(PuffinFormat).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
                             ?? typeof(PuffinFormat).Assembly.GetName().Version?.ToString() ?? "unknown");
}

/// <summary>Blob type names and blob property keys defined by the Puffin spec.</summary>
public static class StandardBlobTypes
{
    /// <summary>A serialized compact Apache DataSketches theta sketch (NDV statistics).</summary>
    public const string ApacheDataSketchesThetaV1 = "apache-datasketches-theta-v1";

    /// <summary>A serialized deletion vector (64-bit Roaring position bitmap).</summary>
    public const string DeletionVectorV1 = "deletion-vector-v1";

    /// <summary>Theta-sketch blob property: the rounded NDV estimate in decimal digits.</summary>
    public const string NdvProperty = "ndv";

    /// <summary>Deletion-vector blob property: location of the data file the vector applies to.</summary>
    public const string ReferencedDataFileProperty = "referenced-data-file";

    /// <summary>Deletion-vector blob property: number of deleted positions.</summary>
    public const string CardinalityProperty = "cardinality";
}

/// <summary>Compression codecs allowed for Puffin blobs (and, for <see cref="Lz4"/>, the footer).</summary>
public enum PuffinCompressionCodec
{
    /// <summary>Uncompressed; the blob metadata omits <c>compression-codec</c>.</summary>
    None,

    /// <summary>A single LZ4 frame with the content size present (<c>lz4</c>).</summary>
    Lz4,

    /// <summary>A single Zstandard frame with the content size present (<c>zstd</c>).</summary>
    Zstd,
}

/// <summary>Compression and decompression with the Puffin codecs.</summary>
public static class PuffinCompression
{
    /// <summary>The <c>compression-codec</c> name for a codec, or null for <see cref="PuffinCompressionCodec.None"/>.</summary>
    public static string? ToName(PuffinCompressionCodec codec) => codec switch
    {
        PuffinCompressionCodec.None => null,
        PuffinCompressionCodec.Lz4 => "lz4",
        PuffinCompressionCodec.Zstd => "zstd",
        _ => throw new ArgumentOutOfRangeException(nameof(codec), codec, "Unknown Puffin compression codec"),
    };

    /// <summary>Parses a <c>compression-codec</c> value; null means uncompressed.</summary>
    /// <exception cref="NotSupportedException">The codec is not one of the codecs the spec allows.</exception>
    public static PuffinCompressionCodec FromName(string? name) => name switch
    {
        null => PuffinCompressionCodec.None,
        _ when string.Equals(name, "lz4", StringComparison.OrdinalIgnoreCase) => PuffinCompressionCodec.Lz4,
        _ when string.Equals(name, "zstd", StringComparison.OrdinalIgnoreCase) => PuffinCompressionCodec.Zstd,
        _ => throw new NotSupportedException($"Unsupported Puffin compression codec: {name}"),
    };

    /// <summary>Compresses <paramref name="data"/> as a single frame with the content size present.</summary>
    public static byte[] Compress(PuffinCompressionCodec codec, ReadOnlySpan<byte> data) => codec switch
    {
        PuffinCompressionCodec.None => data.ToArray(),
        PuffinCompressionCodec.Lz4 => Lz4Frame.Compress(data),
        PuffinCompressionCodec.Zstd => Compression.Compress(CompressionCodec.Zstd, data),
        _ => throw new ArgumentOutOfRangeException(nameof(codec), codec, "Unknown Puffin compression codec"),
    };

    /// <summary>Decompresses a single LZ4 or Zstandard frame.</summary>
    /// <param name="codec">The codec.</param>
    /// <param name="data">The compressed bytes.</param>
    /// <param name="lz4Dictionaries">Dictionaries for LZ4 frames compressed with one (by dictionary ID, or the default).</param>
    public static byte[] Decompress(PuffinCompressionCodec codec, ReadOnlySpan<byte> data, Lz4DecompressOptions? lz4Dictionaries = null)
    {
        switch (codec)
        {
            case PuffinCompressionCodec.None:
                return data.ToArray();
            case PuffinCompressionCodec.Lz4:
                return Lz4Frame.Decompress(data, new Lz4DecompressOptions
                {
                    SingleFrame = true,
                    Dictionaries = lz4Dictionaries?.Dictionaries,
                    Dictionary = lz4Dictionaries?.Dictionary,
                });
            case PuffinCompressionCodec.Zstd:
                try
                {
                    return Compression.Decompress(CompressionCodec.Zstd, data);
                }
                catch (Exception e) when (e is not IcebergException)
                {
                    throw new IcebergException("Corrupt Zstandard frame in Puffin file: " + e.Message, e);
                }

            default:
                throw new ArgumentOutOfRangeException(nameof(codec), codec, "Unknown Puffin compression codec");
        }
    }
}
