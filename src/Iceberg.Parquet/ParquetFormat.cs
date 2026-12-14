using System.Runtime.CompilerServices;
using Iceberg.Data;
using Iceberg.Parquet.Reading;
using Iceberg.Parquet.Schemas;
using Iceberg.Parquet.Writing;

namespace Iceberg.Parquet;

/// <summary>
/// The Parquet data file format (Appendix A of the Iceberg table spec, format versions 1–3).
/// <para>
/// Reading supports all physical types, the PLAIN, dictionary, RLE/bit-packed, DELTA_* and
/// BYTE_STREAM_SPLIT encodings, data pages v1 and v2, the UNCOMPRESSED, SNAPPY, GZIP, ZSTD, BROTLI,
/// LZ4_RAW and legacy (Hadoop) LZ4 codecs, nested structs/lists/maps (including legacy 2-level
/// lists), unshredded and shredded variants, and geometry/geography columns.
/// </para>
/// <para>
/// Writing produces data page v1 files with field ids on every field, dictionary encoding where it
/// helps, column statistics, and the <c>iceberg.schema</c> key-value metadata.
/// </para>
/// </summary>
public sealed class ParquetFormat : IFileFormat
{
    /// <summary>Table property: the compression codec (default <c>zstd</c>).</summary>
    public const string CompressionCodecProperty = "write.parquet.compression-codec";

    /// <summary>Table property: the codec-specific compression level.</summary>
    public const string CompressionLevelProperty = "write.parquet.compression-level";

    /// <summary>Table property: the target row group size in bytes (default 128 MiB).</summary>
    public const string RowGroupSizeProperty = "write.parquet.row-group-size-bytes";

    /// <summary>Table property: the target page size in bytes (default 1 MiB).</summary>
    public const string PageSizeProperty = "write.parquet.page-size-bytes";

    /// <summary>Table property: the maximum dictionary size per column chunk in bytes (default 2 MiB).</summary>
    public const string DictSizeProperty = "write.parquet.dict-size-bytes";

    /// <summary>Table property: the maximum number of rows per page (default 20000).</summary>
    public const string PageRowLimitProperty = "write.parquet.page-row-limit";

    /// <summary>Table property: write ColumnIndex/OffsetIndex page indexes (default true).</summary>
    public const string PageIndexEnabledProperty = "write.parquet.page-index-enabled";

    /// <summary>Table property prefix: <c>write.parquet.bloom-filter-enabled.column.&lt;col&gt;</c> = true.</summary>
    public const string BloomFilterEnabledPrefix = "write.parquet.bloom-filter-enabled.column.";

    /// <summary>Table property prefix: <c>write.parquet.bloom-filter-fpp.column.&lt;col&gt;</c> (default 0.01).</summary>
    public const string BloomFilterFppPrefix = "write.parquet.bloom-filter-fpp.column.";

    /// <summary>Table property: maximum bloom filter size in bytes (default 1 MiB).</summary>
    public const string BloomFilterMaxBytesProperty = "write.parquet.bloom-filter-max-bytes";

    /// <summary>
    /// Table property (as in Iceberg Java): shred top-level variant columns, with a shredding schema inferred
    /// from the first <see cref="VariantInferenceBufferSizeProperty"/> rows of each file (default false).
    /// </summary>
    public const string ShredVariantsProperty = "write.parquet.shred-variants";

    /// <summary>Table property: rows buffered to infer the variant shredding schema (default 100).</summary>
    public const string VariantInferenceBufferSizeProperty = "write.parquet.variant-inference-buffer-size";

    /// <summary>
    /// Table property: the encoding of FLOAT and DOUBLE columns, <c>alp</c> for ALP (Adaptive Lossless
    /// floating-Point, a preview encoding older readers cannot read) or the default dictionary/PLAIN encoding.
    /// <c>write.parquet.float-encoding.column.&lt;col&gt;</c> overrides it for one column.
    /// </summary>
    public const string FloatEncodingProperty = "write.parquet.float-encoding";

    /// <summary>Table property: values per ALP vector, a power of two from 8 to 32768 (default 1024).</summary>
    public const string AlpVectorSizeProperty = "write.parquet.alp-vector-size";

    /// <summary>Key-value metadata key holding the Iceberg schema JSON.</summary>
    public const string IcebergSchemaKey = "iceberg.schema";

    private ParquetFormat() { }

    public static ParquetFormat Instance { get; } = new();

    public string Name => "PARQUET";

    public bool ReturnsIndependentRecords => true;

    /// <summary>Registers this format with <see cref="FileFormats"/>.</summary>
    public static void Register() => FileFormats.Register(Instance);

#pragma warning disable CA2255 // The module initializer registers the format as soon as the assembly loads.
    [ModuleInitializer]
    internal static void Initialize() => Register();
#pragma warning restore CA2255

    /// <summary>Parquet modular encryption: <see cref="WriteOptions.Encryption"/> and <see cref="ReadOptions.Encryption"/> are honoured.</summary>
    public bool SupportsNativeEncryption => true;

    public IEnumerable<(long Position, Record Row)> Read(Stream input, Schema projection, ReadOptions options) =>
        Read(input, projection, options ?? ReadOptions.Default, Decryption(options));

    /// <summary>Reads an encrypted file with explicit keys or a key retriever (e.g. files with column keys).</summary>
    public IEnumerable<(long Position, Record Row)> Read(Stream input, Schema projection, ReadOptions options, ParquetDecryptionProperties? decryption)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(projection);
        var file = ParquetFileReader.Open(input, decryption);
        return file.Read(projection, options ?? ReadOptions.Default);
    }

    public IFileAppender CreateAppender(Stream output, Schema schema, WriteOptions options) =>
        CreateAppender(output, schema, options ?? new WriteOptions(),
            options?.Encryption is { } key ? ParquetEncryptionProperties.Uniform(key) : null);

    /// <summary>Creates an appender that encrypts the file with the given properties (column keys, plaintext footer, CTR…).</summary>
    public IFileAppender CreateAppender(Stream output, Schema schema, WriteOptions options, ParquetEncryptionProperties? encryption)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(schema);
        return new ParquetAppender(output, schema, options ?? new WriteOptions(), encryption);
    }

    private static ParquetDecryptionProperties? Decryption(ReadOptions? options) =>
        options?.Encryption is { } key ? ParquetDecryptionProperties.FromKey(key) : null;

    Schema IFileFormat.ReadFileSchema(Stream input, ReadOptions options)
    {
        var file = ParquetFileReader.Open(input, Decryption(options));
        TypeMapping.AssignIds(file.Schema, options.NameMapping, new Schema());
        return TypeMapping.InferSchema(file.Schema, preserveUnassignedIds: true);
    }

    /// <summary>
    /// Infers the Iceberg schema of a Parquet file. Field ids stored in the file are kept; columns without
    /// ids get fresh ids. When the file was written by Iceberg, prefer <see cref="ReadIcebergSchema"/>.
    /// </summary>
    public static Schema InferSchema(Stream input, ParquetDecryptionProperties? decryption = null) =>
        TypeMapping.InferSchema(ParquetFileReader.Open(input, decryption).Schema);

    /// <summary>The Iceberg schema stored in the file's <c>iceberg.schema</c> key-value metadata, if any.</summary>
    public static Schema? ReadIcebergSchema(Stream input, ParquetDecryptionProperties? decryption = null) =>
        ParquetFileReader.Open(input, decryption).Metadata.GetKeyValue(IcebergSchemaKey) is { } json ? Schema.FromJson(json) : null;

    /// <summary>Number of rows in the file, from its footer.</summary>
    public static long RowCount(Stream input, ParquetDecryptionProperties? decryption = null) =>
        ParquetFileReader.Open(input, decryption).Metadata.NumRows;

    /// <summary>Start offsets of the file's row groups (its split offsets).</summary>
    public static IReadOnlyList<long> SplitOffsets(Stream input, ParquetDecryptionProperties? decryption = null)
    {
        var file = ParquetFileReader.Open(input, decryption);
        return Enumerable.Range(0, file.Metadata.RowGroups.Count).Select(file.RowGroupStart).ToList();
    }
}
