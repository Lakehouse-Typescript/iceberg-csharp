using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Iceberg.Expressions;
using Iceberg.Mapping;

namespace Iceberg.Data;

/// <summary>
/// A per-file data encryption key and AAD prefix (from the file's <c>key_metadata</c>), for formats with native
/// encryption (Parquet modular encryption, ORC column encryption).
/// </summary>
public sealed record FileEncryptionKey(byte[] Key, byte[] AadPrefix);

/// <summary>Options for reading a data or delete file.</summary>
public sealed class ReadOptions
{
    /// <summary>Key for natively encrypted files (see <see cref="IFileFormat.SupportsNativeEncryption"/>).</summary>
    public FileEncryptionKey? Encryption { get; init; }

    /// <summary>
    /// Opens a file referenced from inside the file being read (e.g. Parquet external column chunks), given the
    /// path as stored in the file; relative paths are relative to the file's directory. Null when unavailable.
    /// </summary>
    public Func<string, Stream>? OpenRelatedFile { get; init; }

    public static ReadOptions Default { get; } = new();

    /// <summary>Assigns field ids to file columns that have none (files written by non-Iceberg tools).</summary>
    public NameMapping? NameMapping { get; init; }

    /// <summary>
    /// Optional row filter bound to the projection schema. Readers MAY use it to skip row groups/stripes,
    /// but MUST still return correct positions for the rows they do return; rows are not filtered.
    /// </summary>
    public Expression? Filter { get; init; }

    /// <summary>Byte range of the file to read (for split planning); readers return rows of the row groups/stripes/blocks that start in it.</summary>
    public long SplitStart { get; init; }

    public long? SplitLength { get; init; }
}

/// <summary>Options for writing a data or delete file.</summary>
public sealed class WriteOptions
{
    /// <summary>When set, the format encrypts the file natively with this key (formats that support it).</summary>
    public FileEncryptionKey? Encryption { get; init; }

    public MetricsConfig Metrics { get; init; } = MetricsConfig.Default;

    /// <summary>
    /// Table properties; formats read their own keys, e.g. <c>write.parquet.compression-codec</c>,
    /// <c>write.parquet.row-group-size-bytes</c>, <c>write.parquet.page-size-bytes</c>,
    /// <c>write.orc.compression-codec</c>, <c>write.orc.stripe-size-bytes</c>, <c>write.avro.compression-codec</c>.
    /// </summary>
    public IReadOnlyDictionary<string, string> Properties { get; init; } = new Dictionary<string, string>();
}

/// <summary>Writes rows to one file; produces the file's metrics when closed.</summary>
public interface IFileAppender : IDisposable
{
    void Add(Record row);

    /// <summary>Bytes written so far (an estimate before close; exact after).</summary>
    long Length { get; }

    /// <summary>Finishes the file. Further calls to Add are invalid.</summary>
    void Close();

    /// <summary>Metrics of the written file; valid after <see cref="Close"/>.</summary>
    Metrics Metrics { get; }

    /// <summary>Offsets of row groups/stripes/blocks for split planning, if the format has them.</summary>
    IReadOnlyList<long>? SplitOffsets { get; }
}

/// <summary>
/// A data file format (Avro, Parquet, ORC).
/// <para>
/// Read contract: rows come back shaped as <c>projection.AsStruct</c>. File columns are matched to
/// projected fields by field id (or via <see cref="ReadOptions.NameMapping"/> when the file has no ids).
/// A projected field missing from the file yields its <c>initial-default</c> (see
/// <see cref="SingleValueJson"/>) or null. Values of promoted types are converted
/// (int→long, float→double, decimal widening, date→timestamp/timestamp_ns). Reserved metadata
/// columns (e.g. <c>_row_id</c>) are read like any other field when physically present. Each row is
/// returned with its 0-based ordinal position in the file.
/// </para>
/// </summary>
public interface IFileFormat
{
    /// <summary>Upper-case name used in manifests: AVRO, PARQUET, ORC.</summary>
    string Name { get; }

    /// <summary>
    /// True when the format encrypts files itself given <see cref="WriteOptions.Encryption"/> and decrypts with
    /// <see cref="ReadOptions.Encryption"/>. Encrypted tables use it instead of wrapping whole files in AGS1 streams.
    /// </summary>
    bool SupportsNativeEncryption => false;

    /// <summary>True when every returned record has independent field storage that survives reader advancement.</summary>
    bool ReturnsIndependentRecords => false;

    /// <summary>
    /// Reads the file's physical schema for field-ID lookup. Implementations may use negative IDs for fields
    /// without a stored or mapped ID. Returns null when physical schema lookup is unavailable.
    /// </summary>
    Schema? ReadFileSchema(Stream input, ReadOptions options) => null;

    IEnumerable<(long Position, Record Row)> Read(Stream input, Schema projection, ReadOptions options);

    /// <param name="schema">The write schema; field ids must be stored in the file.</param>
    IFileAppender CreateAppender(Stream output, Schema schema, WriteOptions options);
}

/// <summary>A registered file format and the assembly that provides its implementation.</summary>
public sealed record FileFormatRegistration(string Name, string? AssemblyName);

/// <summary>Registry of available file formats.</summary>
public static class FileFormats
{
    private static readonly ConcurrentDictionary<string, IFileFormat> Formats = new(StringComparer.OrdinalIgnoreCase)
    {
        ["AVRO"] = Avro.AvroFormat.Instance,
    };

    public static void Register(IFileFormat format) => Formats[format.Name] = format;

    public static IFileFormat Get(string name)
    {
        if (Formats.TryGetValue(name, out var f))
        {
            return f;
        }

        Modules.EnsureLoaded();
        return Formats.TryGetValue(name, out f) ? f : throw new NotSupportedException($"File format {name} is not registered; reference the Iceberg.{name[..1]}{name[1..].ToLowerInvariant()} module");
    }

    public static bool TryGet(string name, [NotNullWhen(true)] out IFileFormat? format) => Formats.TryGetValue(name, out format);

    /// <summary>A sorted snapshot of formats and their provider assemblies after loading available modules.</summary>
    public static IReadOnlyList<FileFormatRegistration> Registrations
    {
        get
        {
            Modules.EnsureLoaded();
            return Array.AsReadOnly(Formats.ToArray()
                .OrderBy(entry => entry.Key, StringComparer.OrdinalIgnoreCase)
                .Select(entry => new FileFormatRegistration(entry.Key, entry.Value.GetType().Assembly.GetName().Name))
                .ToArray());
        }
    }

    /// <summary>A sorted snapshot of registered format names after loading available modules.</summary>
    public static IReadOnlyCollection<string> Registered
    {
        get
        {
            Modules.EnsureLoaded();
            return Array.AsReadOnly(Formats.Keys.Order(StringComparer.OrdinalIgnoreCase).ToArray());
        }
    }

    /// <summary>Infers the format from a file name extension.</summary>
    public static string FromPath(string path) => Path.GetExtension(path).ToLowerInvariant() switch
    {
        ".parquet" => "PARQUET",
        ".avro" => "AVRO",
        ".orc" => "ORC",
        ".puffin" => "PUFFIN",
        var ext => throw new NotSupportedException($"Cannot infer file format from extension '{ext}'"),
    };
}

/// <summary>Helpers formats share for projection: defaults and promotions.</summary>
public static class Projections
{
    /// <summary>The value a reader must produce for a projected field missing from a file.</summary>
    public static object? MissingValue(Types.NestedField field) =>
        field.InitialDefault is null ? null : SingleValueJson.FromJson(field.Type, field.InitialDefault);

    /// <summary>Converts a value read with <paramref name="fileType"/> to the projected type (allowed promotions only).</summary>
    public static object? Promote(Types.IcebergType fileType, Types.IcebergType readType, object? value)
    {
        if (value is null || fileType.TypeId == readType.TypeId && fileType is not Types.DecimalType)
        {
            return value;
        }

        return (fileType.TypeId, readType.TypeId) switch
        {
            (Types.TypeId.Int, Types.TypeId.Long) => Convert.ToInt64(value, System.Globalization.CultureInfo.InvariantCulture),
            (Types.TypeId.Float, Types.TypeId.Double) => Convert.ToDouble(value, System.Globalization.CultureInfo.InvariantCulture),
            (Types.TypeId.Decimal, Types.TypeId.Decimal) => ((IcebergDecimal)value).Rescale(((Types.DecimalType)readType).Scale),
            (Types.TypeId.Date, Types.TypeId.Timestamp) => checked((long)(int)value * Values.MicrosPerDay),
            (Types.TypeId.Date, Types.TypeId.TimestampNs) => checked((long)(int)value * Values.MicrosPerDay * 1000),
            (Types.TypeId.Unknown, _) => null,
            // Formats without a spatial type (Avro) store WKB as plain binary.
            (Types.TypeId.Binary, Types.TypeId.Geometry or Types.TypeId.Geography) => value,
            _ => throw new ValidationException($"Cannot read {fileType} as {readType}"),
        };
    }
}
