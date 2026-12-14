using System.Runtime.CompilerServices;
using System.Text;
using Iceberg.Data;
using Iceberg.Mapping;
using Iceberg.Orc.Proto;

namespace Iceberg.Orc;

/// <summary>
/// The ORC data file format (spec Appendix A): reads ORC files written by any writer (Java, C++, Go, …)
/// with projection by Iceberg field id or name mapping, and writes Iceberg-attributed ORC files.
/// </summary>
public sealed class OrcFormat : IFileFormat
{
    public static OrcFormat Instance { get; } = new();

    public string Name => "ORC";

    public bool ReturnsIndependentRecords => true;

    public static void Register() => FileFormats.Register(Instance);

#pragma warning disable CA2255 // Registering the format when the assembly loads is the intended use.
    [ModuleInitializer]
    internal static void Initialize() => Register();
#pragma warning restore CA2255

    /// <summary>ORC column encryption: files are encrypted with the <see cref="WriteOptions.Encryption"/> key.</summary>
    public bool SupportsNativeEncryption => true;

    public IEnumerable<(long Position, Record Row)> Read(Stream input, Schema projection, ReadOptions options) =>
        Read(input, projection, options, masterKeys: null);

    /// <summary>
    /// Reads with additional ORC master keys by key name (<c>name</c> or <c>name@version</c>), for column-encrypted files
    /// written by other ORC writers. Columns whose key is unavailable return their masked (unencrypted) values.
    /// </summary>
    public IEnumerable<(long Position, Record Row)> Read(Stream input, Schema projection, ReadOptions options,
        IReadOnlyDictionary<string, byte[]>? masterKeys) =>
        ReadCore(input, projection, options ?? ReadOptions.Default, new OrcReadSettings { MasterKeys = masterKeys });

    internal IEnumerable<(long Position, Record Row)> ReadCore(Stream input, Schema projection, ReadOptions options, OrcReadSettings settings)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(projection);

        var file = OrcFileReader.Open(input, new OrcKeyring(options.Encryption?.Key, settings.MasterKeys));
        if (file.Schema.Kind != OrcTypeKind.Struct)
        {
            throw new NotSupportedException($"ORC files whose root type is not a struct ({file.Schema}) cannot be read as Iceberg rows");
        }

        // Files without Iceberg ids are matched by name: the table's mapping, else the projection's own names.
        var mapping = OrcSchemaConversion.HasIds(file.Schema) ? null : options.NameMapping ?? NameMapping.FromSchema(projection);
        var fieldIds = OrcSchemaConversion.ColumnIds(file.Schema, mapping);
        var root = new ReadPlanner(fieldIds).PlanStruct(file.Schema, projection.AsStruct, "");

        var splitEnd = options.SplitLength is { } length ? options.SplitStart + length : long.MaxValue;
        var stripes = new List<(int Index, long FirstRow)>();
        long firstRow = 0;
        for (var i = 0; i < file.Footer.Stripes.Count; i++)
        {
            var stripe = file.Footer.Stripes[i];
            var offset = (long)stripe.Offset;
            if (offset >= options.SplitStart && offset < splitEnd)
            {
                if (options.Filter is null || StripeFilter.MightMatch(options.Filter, projection, file, fieldIds, i))
                {
                    stripes.Add((i, firstRow));
                }
                else
                {
                    settings.Trace?.SkippedStripes.Add(i);
                }
            }

            firstRow += (long)stripe.NumberOfRows;
        }

        return ReadStripes(file, root, projection, stripes, options, settings, fieldIds);
    }

    private static IEnumerable<(long Position, Record Row)> ReadStripes(OrcFileReader file, ReaderFactory root, Schema projection,
        List<(int Index, long FirstRow)> stripes, ReadOptions options, OrcReadSettings settings, IReadOnlyDictionary<int, int> fieldIds)
    {
        foreach (var (index, firstRow) in stripes)
        {
            var stripe = file.OpenStripe(index);
            var rows = (long)stripe.Info.NumberOfRows;
            var stride = stripe.RowIndexStride;
            bool[]? selected = null;
            if (stride > 0 && (options.Filter is not null || settings.RowGroupSelector is not null))
            {
                selected = options.Filter is not null
                    ? StripeFilter.SelectRowGroups(options.Filter, projection, file, stripe, fieldIds)
                    : Enumerable.Repeat(true, (int)((rows + stride - 1) / stride)).ToArray();
                for (var g = 0; g < selected.Length; g++)
                {
                    selected[g] &= settings.RowGroupSelector?.Invoke(index, g) ?? true;
                }

                if (selected.All(s => s))
                {
                    selected = null;
                }
            }

            if (selected is not null && !selected.Any(s => s))
            {
                settings.Trace?.SkippedRowGroups.AddRange(Enumerable.Range(0, selected.Length).Select(g => (index, g)));
                continue;
            }

            var reader = root(stripe);
            if (selected is null)
            {
                for (long r = 0; r < rows; r++)
                {
                    yield return (firstRow + r, reader.Read() as Record ?? new Record(projection.AsStruct));
                }

                continue;
            }

            // Read only the selected row groups, seeking with the row index when every column has one.
            var canSeek = reader.CanSeek(selected.Length);
            long next = 0;
            for (var g = 0; g < selected.Length; g++)
            {
                if (!selected[g])
                {
                    settings.Trace?.SkippedRowGroups.Add((index, g));
                    continue;
                }

                var start = (long)g * stride;
                var end = Math.Min(rows, start + stride);
                if (next != start)
                {
                    if (canSeek)
                    {
                        reader.Seek(g);
                        settings.Trace?.Seeks.Add((index, g));
                    }
                    else
                    {
                        for (; next < start; next++)
                        {
                            reader.Read();
                        }
                    }
                }

                for (var r = start; r < end; r++)
                {
                    yield return (firstRow + r, reader.Read() as Record ?? new Record(projection.AsStruct));
                }

                next = end;
            }
        }
    }

    public IFileAppender CreateAppender(Stream output, Schema schema, WriteOptions options)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(schema);
        return new OrcAppender(output, schema, options ?? new WriteOptions());
    }

    /// <summary>
    /// The Iceberg schema of an ORC file: from <c>iceberg.id</c> attributes when present; otherwise ids are
    /// assigned in column order (1..n) and all fields are optional.
    /// </summary>
    public static Schema ReadSchema(Stream input) => OrcSchemaConversion.ToIcebergSchema(OrcFileReader.Open(input).Schema);

    Schema IFileFormat.ReadFileSchema(Stream input, ReadOptions options)
    {
        var schema = OrcFileReader.Open(input, new OrcKeyring(options.Encryption?.Key, named: null)).Schema;
        return OrcSchemaConversion.ToIcebergSchema(schema, skipUnsupported: true,
            identifiedIds: OrcSchemaConversion.ColumnIds(schema, options.NameMapping));
    }

    /// <summary>Row count, stripe offsets, and user metadata (as UTF-8 strings) of an ORC file.</summary>
    public static OrcFileInfo ReadInfo(Stream input)
    {
        var file = OrcFileReader.Open(input);
        return new OrcFileInfo(
            (long)file.Footer.NumberOfRows,
            file.Footer.Stripes.Select(s => (long)s.Offset).ToList(),
            file.UserMetadata.ToDictionary(kv => kv.Key, kv => Encoding.UTF8.GetString(kv.Value), StringComparer.Ordinal),
            file.Compression.ToString().ToUpperInvariant(),
            OrcFileReader.DescribeVersion(file.PostScript));
    }
}

/// <summary>Internal read settings: extra master keys and test hooks.</summary>
internal sealed class OrcReadSettings
{
    public IReadOnlyDictionary<string, byte[]>? MasterKeys { get; init; }

    /// <summary>Additionally restricts the row groups read: (stripe, row group) → read it.</summary>
    public Func<int, int, bool>? RowGroupSelector { get; init; }

    public OrcReadTrace? Trace { get; init; }
}

/// <summary>What a read skipped (for tests).</summary>
internal sealed class OrcReadTrace
{
    public List<int> SkippedStripes { get; } = [];
    public List<(int Stripe, int RowGroup)> SkippedRowGroups { get; } = [];
    public List<(int Stripe, int RowGroup)> Seeks { get; } = [];
}

/// <summary>Summary of an ORC file's footer.</summary>
public sealed record OrcFileInfo(
    long RowCount,
    IReadOnlyList<long> StripeOffsets,
    IReadOnlyDictionary<string, string> UserMetadata,
    string Compression,
    string FormatVersion);
