using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Iceberg.Data;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Orc.Tests;

internal static class Fixtures
{
    public static string Root => Path.Combine(AppContext.BaseDirectory, "Fixtures");

    public static string Corpus => Path.Combine(Root, "corpus");

    public static string CSharpWritten => Path.Combine(Root, "csharp-written");

    public static string CorpusFile(string name) => Path.Combine(Corpus, name);
}

/// <summary>
/// Canonical text of Iceberg values; identical to tools/orc/orc_canonical.py so C# reads can be compared
/// with pyarrow reads.
/// </summary>
internal static class Canonical
{
    public static string Row(StructType type, Record row) => Value(type, row);

    public static string Value(IcebergType type, object? value)
    {
        if (value is null)
        {
            return "null";
        }

        switch (type)
        {
            case StructType s:
            {
                var record = (Record)value;
                return "(" + string.Join(",", s.Fields.Select((f, i) => Value(f.Type, record[i]))) + ")";
            }

            case ListType l:
                return "[" + string.Join(",", DataValues.ListElements(value).Select(e => Value(l.ElementType, e))) + "]";
            case MapType m:
                return "{" + string.Join(",", DataValues.MapEntries(value).Select(e => Value(m.KeyType, e.Key) + "=" + Value(m.ValueType, e.Value))) + "}";
        }

        return type.TypeId switch
        {
            TypeId.Boolean => (bool)value ? "true" : "false",
            TypeId.Int or TypeId.Date => ((int)value).ToString(CultureInfo.InvariantCulture),
            TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs =>
                ((long)value).ToString(CultureInfo.InvariantCulture),
            TypeId.Float => float.IsNaN((float)value) ? "f:NaN" : "f:" + BitConverter.SingleToUInt32Bits((float)value).ToString("x8", CultureInfo.InvariantCulture),
            TypeId.Double => double.IsNaN((double)value) ? "d:NaN" : "d:" + BitConverter.DoubleToUInt64Bits((double)value).ToString("x16", CultureInfo.InvariantCulture),
            TypeId.String => "s:" + Convert.ToHexStringLower(Utf8String.GetBytes(value)),
            TypeId.Binary or TypeId.Fixed or TypeId.Geometry or TypeId.Geography => "b:" + Convert.ToHexStringLower((byte[])value),
            TypeId.Uuid => "u:" + ((Guid)value).ToString("D"),
            TypeId.Decimal => $"n:{((IcebergDecimal)value).Unscaled.ToString(CultureInfo.InvariantCulture)}/{((IcebergDecimal)value).Scale}",
            TypeId.Variant => $"v:{Convert.ToHexStringLower(((Variant)value).Metadata)}:{Convert.ToHexStringLower(((Variant)value).Value)}",
            _ => throw new NotSupportedException($"No canonical form for {type}"),
        };
    }

    public static string Digest(IEnumerable<string> lines)
    {
        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        foreach (var line in lines)
        {
            sha.AppendData(Encoding.UTF8.GetBytes(line));
            sha.AppendData("\n"u8);
        }

        return Convert.ToHexStringLower(sha.GetHashAndReset());
    }
}

/// <summary>A pyarrow reading of an ORC file produced by tools/orc/generate_expected.py.</summary>
internal sealed class ExpectedFile
{
    public long Rows { get; private init; }
    public string Sha256 { get; private init; } = "";
    public IReadOnlyList<string> Skipped { get; private init; } = [];
    public IReadOnlyDictionary<string, string> Attributes { get; private init; } = new Dictionary<string, string>();
    public IReadOnlyList<string> Lines { get; private init; } = [];

    public static ExpectedFile Load(string path)
    {
        long rows = 0;
        var sha = "";
        List<string> skipped = [];
        var attributes = new Dictionary<string, string>();
        var lines = new List<string>();
        foreach (var line in File.ReadAllLines(path))
        {
            if (line.StartsWith("# rows=", StringComparison.Ordinal))
            {
                rows = long.Parse(line[7..], CultureInfo.InvariantCulture);
            }
            else if (line.StartsWith("# sha256=", StringComparison.Ordinal))
            {
                sha = line[9..];
            }
            else if (line.StartsWith("# skipped=", StringComparison.Ordinal))
            {
                skipped = [.. line[10..].Split(',')];
            }
            else if (line.StartsWith("# attr ", StringComparison.Ordinal))
            {
                var colon = line.IndexOf(": ", StringComparison.Ordinal);
                attributes[line[7..colon]] = line[(colon + 2)..];
            }
            else if (line.Length > 0)
            {
                lines.Add(line);
            }
        }

        return new ExpectedFile { Rows = rows, Sha256 = sha, Skipped = skipped, Attributes = attributes, Lines = lines };
    }

    /// <summary>Asserts that canonical lines match this pyarrow reading (line by line when available).</summary>
    public void AssertMatches(IReadOnlyList<string> actual, string context)
    {
        Assert.True(Rows == actual.Count, $"{context}: expected {Rows} rows, read {actual.Count}");
        if (Lines.Count > 0)
        {
            for (var i = 0; i < Lines.Count; i++)
            {
                Assert.True(Lines[i] == actual[i], $"{context}: row {i} differs\n expected: {Trim(Lines[i])}\n actual:   {Trim(actual[i])}");
            }
        }

        Assert.True(Sha256 == Canonical.Digest(actual), $"{context}: canonical digest differs (first row: {(actual.Count > 0 ? Trim(actual[0]) : "-")})");
    }

    private static string Trim(string s) => s.Length > 400 ? s[..400] + "…" : s;
}

internal static class OrcTestUtil
{
    public static List<(long Position, Record Row)> ReadAll(string path, Schema projection, ReadOptions? options = null)
    {
        using var stream = File.OpenRead(path);
        return OrcFormat.Instance.Read(stream, projection, options ?? ReadOptions.Default).ToList();
    }

    public static List<(long Position, Record Row)> ReadAll(byte[] file, Schema projection, ReadOptions? options = null) =>
        OrcFormat.Instance.Read(new MemoryStream(file), projection, options ?? ReadOptions.Default).ToList();

    public static (byte[] Bytes, Metrics Metrics, IReadOnlyList<long>? Splits) Write(Schema schema, IEnumerable<Record> rows,
        IReadOnlyDictionary<string, string>? properties = null, MetricsConfig? metrics = null)
    {
        using var output = new MemoryStream();
        var appender = OrcFormat.Instance.CreateAppender(output, schema, new WriteOptions
        {
            Properties = properties ?? new Dictionary<string, string>(),
            Metrics = metrics ?? MetricsConfig.Default,
        });
        foreach (var row in rows)
        {
            appender.Add(row);
        }

        appender.Close();
        Assert.Equal(output.Length, appender.Length);
        return (output.ToArray(), appender.Metrics, appender.SplitOffsets);
    }
}
