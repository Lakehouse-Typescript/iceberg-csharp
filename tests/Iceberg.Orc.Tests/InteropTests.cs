using System.Globalization;
using System.Numerics;
using System.Text.Json;
using Iceberg.Data;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>
/// Files written by this library and read by pyarrow (Apache ORC C++) and Apache ORC Java 2.3.1.
/// tools/orc/regenerate_fixtures.sh runs <see cref="WriteInteropFixtures"/> to produce
/// Fixtures/csharp-written/*.orc, records pyarrow's reading of each as <c>.pyarrow.expected</c>, and (with
/// ORC_TOOLS_JAR) ORC Java's readings and search-argument results as <c>.java.*</c> files. These tests check
/// that the other readers saw exactly the values that were written, and that this library still reads the files.
/// </summary>
public class InteropTests
{
    /// <summary>Master key of the encrypted fixture (ORC Java reads it through an InMemoryKeystore).</summary>
    internal static readonly byte[] EncryptionKey = Enumerable.Range(0x40, 16).Select(i => (byte)i).ToArray();

    private sealed record Case(string Name, Schema Schema, Func<List<Record>> Rows, Dictionary<string, string> Properties, bool Encrypted = false);

    private static Case[] Cases =>
    [
        new("all-types-zlib", PyArrowReadable, () => AllTypesForPyArrow(300), new() { ["write.orc.compression-codec"] = "zlib" }),
        new("all-types-none", PyArrowReadable, () => AllTypesForPyArrow(300), new() { ["write.orc.compression-codec"] = "none" }),
        new("all-types-snappy", PyArrowReadable, () => AllTypesForPyArrow(300), new() { ["write.orc.compression-codec"] = "snappy" }),
        new("all-types-zstd", PyArrowReadable, () => AllTypesForPyArrow(300), new() { ["write.orc.compression-codec"] = "zstd" }),
        new("all-types-lz4", PyArrowReadable, () => AllTypesForPyArrow(300), new() { ["write.orc.compression-codec"] = "lz4" }),
        new("all-types-lzo", PyArrowReadable, () => AllTypesForPyArrow(300), new() { ["write.orc.compression-codec"] = "lzo" }),
        new("all-types-stripes", PyArrowReadable, () => AllTypesForPyArrow(1200), new() { ["write.orc.stripe-size-bytes"] = "40000", ["write.orc.row-index-stride"] = "100" }),
        new("v3-types", SampleData.V3Types, () => SampleData.V3Rows(100), new()),
        new("all-null-optional", PyArrowReadable, () => AllNullOptional(40), new()),
        new("dictionary-strings", DictionarySchema, () => DictionaryRows(3000), new() { ["write.orc.stripe-size-bytes"] = "40000", ["write.orc.row-index-stride"] = "500" }),
        new("indexed-bloom", BloomSchema, () => BloomFilterTests.BloomRows(3000), BloomFilterTests.BloomProperties),
        new("encrypted", EncryptedSchema, () => EncryptedRows(1500), new() { ["write.orc.stripe-size-bytes"] = "30000", ["write.orc.row-index-stride"] = "200", ["write.orc.bloom.filter.columns"] = "secret" }, Encrypted: true),
    ];

    /// <summary>Optional columns that are null in every row: their DATA/LENGTH streams are empty.</summary>
    private static List<Record> AllNullOptional(int count) =>
        AllTypesForPyArrow(count).Select(r => new Record(PyArrowReadable,
            PyArrowReadable.Columns.Select((f, i) => f.IsRequired ? r[i] : null).ToArray())).ToList();

    /// <summary>Every column of the sample schema except the omitted <c>unknown</c> one.</summary>
    private static Schema PyArrowReadable => SampleData.AllTypes;

    private static List<Record> AllTypesForPyArrow(int count) => SampleData.AllTypesRows(count, seed: 2024, nanosecondRange: true);

    private static readonly Schema DictionarySchema = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "category", IcebergTypes.String),
        NestedField.Optional(3, "city", IcebergTypes.String),
        NestedField.Optional(4, "tags", new ListType(5, IcebergTypes.String, false)));

    private static List<Record> DictionaryRows(int count) => Enumerable.Range(0, count).Select(i => new Record(DictionarySchema,
        i,
        i % 9 == 0 ? null : $"cat-{i % 7}",
        i < count / 2 ? $"city-{i % 40} ✓" : $"unique-{i}",
        new List<object?> { $"t{i % 3}", i % 5 == 0 ? null : "zz" })).ToList();

    private static Schema BloomSchema => BloomFilterTests.BloomFilterSchema;

    private static readonly Schema EncryptedSchema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "secret", IcebergTypes.String),
        NestedField.Optional(3, "amount", IcebergTypes.Decimal(10, 2)),
        NestedField.Optional(4, "tags", new ListType(5, IcebergTypes.String, false)),
        NestedField.Optional(6, "point", new StructType(
            NestedField.Required(7, "x", IcebergTypes.Int),
            NestedField.Optional(8, "y", IcebergTypes.Double))));

    private static List<Record> EncryptedRows(int count)
    {
        var point = (StructType)EncryptedSchema.Columns[4].Type;
        return Enumerable.Range(0, count).Select(i => new Record(EncryptedSchema,
            (long)i,
            i % 10 == 0 ? null : $"secret-{(i * 37) % count}",
            new IcebergDecimal((i * 113) % 1_000_000, 2),
            new List<object?> { $"tag-{i % 4}", $"n{i}" },
            i % 7 == 0 ? null : new Record(point, i, i % 3 == 0 ? null : i * 0.5))).ToList();
    }

    public static TheoryData<string> CaseNames() => [.. Cases.Select(c => c.Name)];

    /// <summary>Redact masks checked against ORC Java's RedactMaskFactory (tools/orc/OrcJavaCheck.java applymask).</summary>
    internal static readonly string[] RedactMasks =
    [
        "redact",
        "redact,`Zz7#!-Ωm5?`",
        "redact,`Xx9`,`2000 6 15 12 30 45`",
        "redact,`Xx3`,`_ 3 _ 5 _ _`,`0:1,-2:-1`",
        "redact,`Xx_`",
        "redact,`Xx0`,`_ _ _ _ _ _`",
    ];

    internal static readonly Schema RedactSchema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "i", IcebergTypes.Int),
        NestedField.Optional(3, "f", IcebergTypes.Float),
        NestedField.Optional(4, "d", IcebergTypes.Double),
        NestedField.Optional(5, "dec", IcebergTypes.Decimal(12, 3)),
        NestedField.Optional(6, "day", IcebergTypes.Date),
        NestedField.Optional(7, "ts", IcebergTypes.Timestamp),
        NestedField.Optional(8, "tstz", IcebergTypes.TimestampTz),
        NestedField.Optional(9, "t", IcebergTypes.Time),
        NestedField.Optional(10, "flag", IcebergTypes.Boolean),
        NestedField.Optional(11, "s", IcebergTypes.String),
        NestedField.Optional(12, "b", IcebergTypes.Binary),
        NestedField.Optional(13, "u", IcebergTypes.Uuid),
        NestedField.Optional(14, "tags", new ListType(15, IcebergTypes.String, false)),
        NestedField.Optional(16, "attrs", new MapType(17, IcebergTypes.String, 18, IcebergTypes.Int, false)),
        NestedField.Optional(19, "pt", new StructType(NestedField.Optional(20, "x", IcebergTypes.Int), NestedField.Optional(21, "label", IcebergTypes.String))));

    private static readonly string[] RedactStrings =
    [
        "Hello, World! 123", "Ünïcödé ŧëxt", "日本語テキスト", "ǅungla titlecase", "a\u0301 combining", "٣ arabic-indic digit",
        "Ⅻ roman ½", "€ $ ¥ + = ^ © ✓", "«guillemets» “quotes” ‘single’", "tab\tcontrol\u0001", "emoji 😀 🎉", "line\u2028sep",
        "", "-_ connectors (a)[b]{c} @#%&*", "ʰmodifier ˆ", "\u00ADsoft hyphen", "\uE000 private",
    ];

    internal static List<Record> RedactRows()
    {
        var pt = (StructType)RedactSchema.Columns[15].Type;
        long[] longs = [0, 7, -42, 99, 123_456_789_012, long.MaxValue, long.MinValue, -1, 999_999_999_999_999_999, 1_000_000_000_000_000_000];
        int[] ints = [0, 5, -12, 100, int.MaxValue, int.MinValue, 999_999_999, 1_000_000_000, -2_000_000_000, 31];
        double[] doubles = [0.0, -0.0, 0.5, -3.75, 1e-320, 1e300, -1e-5, 123456.789, double.NaN, double.PositiveInfinity, double.NegativeInfinity, 2.5e15, 7.0];
        string[] dates = ["1970-01-01", "2024-02-29", "1900-03-15", "1600-07-04", "1999-12-31", "2038-01-19", "1969-12-31", "1583-01-01", "1500-03-01", "1200-02-29", "1582-10-20"];
        return Enumerable.Range(0, 60).Select(r => new Record(RedactSchema,
            longs[r % longs.Length] + (r / longs.Length),
            r % 11 == 10 ? null : ints[r % ints.Length],
            r % 13 == 12 ? null : (float)doubles[r % doubles.Length],
            r % 7 == 6 ? null : doubles[(r + 3) % doubles.Length],
            r % 9 == 8 ? null : new IcebergDecimal(new BigInteger((r * 1_234_567L) - 30_000_000L) * (r % 2 == 0 ? 1 : 100), 3),
            r % 10 == 9 ? null : Values.DaysFromDate(DateOnly.Parse(dates[r % dates.Length], CultureInfo.InvariantCulture)) + r,
            r % 8 == 7 ? null : (r % 5 == 2 ? -15_000_000_000_000_000L : -2_208_988_800_000_000L) + (r * 98_765_432_123_457L) + ((r % 3) * 1_500_000L),
            r % 6 == 5 ? null : 1_700_000_000_000_000L - (r * 86_400_123_456L),
            (long)r * 1_234_567_891L % 86_400_000_000L,
            r % 5 == 4 ? null : r % 3 == 0,
            r % 19 == 18 ? null : RedactStrings[r % RedactStrings.Length],
            r % 4 == 3 ? null : Enumerable.Range(0, r % 5).Select(b => (byte)(b * 37 + r)).ToArray(),
            r % 4 == 1 ? null : new Guid(Enumerable.Range(0, 16).Select(b => (byte)(b + r)).ToArray(), bigEndian: true),
            r % 6 == 2 ? null : new List<object?> { RedactStrings[(r + 2) % RedactStrings.Length], r % 2 == 0 ? null : $"T{r}" },
            r % 5 == 1 ? null : new List<KeyValuePair<object?, object?>> { new($"key-{r}", r * 1000), new($"Ż{r}", r % 3 == 0 ? null : -r) },
            new Record(pt, r % 4 == 0 ? null : r * 77, r % 3 == 0 ? null : RedactStrings[(r + 5) % RedactStrings.Length]))).ToList();
    }

    private static WriteOptions OptionsFor(Case c) => new()
    {
        Properties = c.Properties,
        Encryption = c.Encrypted ? new FileEncryptionKey(EncryptionKey, []) : null,
    };

    [Fact]
    public void WriteInteropFixtures()
    {
        var target = Environment.GetEnvironmentVariable("ORC_WRITE_FIXTURES");
        if (string.IsNullOrEmpty(target))
        {
            return; // only runs when regenerating fixtures (tools/orc/regenerate_fixtures.sh)
        }

        Directory.CreateDirectory(target);
        foreach (var c in Cases)
        {
            using var output = new MemoryStream();
            using (var appender = OrcFormat.Instance.CreateAppender(output, c.Schema, OptionsFor(c)))
            {
                foreach (var row in c.Rows())
                {
                    appender.Add(row);
                }
            }

            File.WriteAllBytes(Path.Combine(target, c.Name + ".orc"), output.ToArray());
        }

        // Redaction: the plain source for ORC Java's RedactMaskFactory, and our encrypted files with each mask.
        File.WriteAllBytes(Path.Combine(target, "redact-source.orc"), OrcTestUtil.Write(RedactSchema, RedactRows()).Bytes);
        for (var k = 0; k < RedactMasks.Length; k++)
        {
            using var output = new MemoryStream();
            using (var appender = OrcFormat.Instance.CreateAppender(output, RedactSchema, new WriteOptions
            {
                Encryption = new FileEncryptionKey(EncryptionKey, []),
                Properties = new Dictionary<string, string> { ["write.orc.encryption.mask"] = RedactMasks[k] },
            }))
            {
                foreach (var row in RedactRows())
                {
                    appender.Add(row);
                }
            }

            File.WriteAllBytes(Path.Combine(target, $"redact-{k}.orc"), output.ToArray());
        }

        // Timestamps around the ORC (-1 s, 0) quirk for ORC Java to read back.
        var ts = new Schema(NestedField.Optional(1, "ts", IcebergTypes.Timestamp));
        var (bytes, _, _) = OrcTestUtil.Write(ts, TimestampQuirkMicros.Select(m => new Record(ts, m)));
        File.WriteAllBytes(Path.Combine(target, "timestamp-quirk.orc"), bytes);
    }

    internal static readonly long[] TimestampQuirkMicros = [-500_000, -1, -999_999, -1_000_500, -1_500_000, 0, 1, 1_700_000_000_123_456];

    [Theory]
    [MemberData(nameof(CaseNames))]
    public void PyArrowReadsWhatWasWritten(string name)
    {
        var c = Cases.Single(x => x.Name == name);
        var path = Path.Combine(Fixtures.CSharpWritten, name + ".orc");
        var expected = ExpectedFile.Load(Path.Combine(Fixtures.CSharpWritten, name + ".pyarrow.expected"));

        // pyarrow's reading equals the canonical form of the rows the writer was given (pyarrow has no keys,
        // so encrypted columns read their "nullify" mask).
        var readable = new Schema(0, c.Schema.Columns.Where(f => f.Type.TypeId != TypeId.Unknown));
        var source = c.Rows().Select(r => Canonical.Row(readable.AsStruct, c.Encrypted ? new Record(readable.AsStruct) : Project(readable, c.Schema, r))).ToList();
        expected.AssertMatches(source, name + " (pyarrow vs. written rows)");

        // pyarrow sees the Iceberg type attributes on every column.
        foreach (var field in readable.Columns)
        {
            Assert.Equal(field.Id.ToString(CultureInfo.InvariantCulture), Attribute(expected, field.Name, "iceberg.id"));
            Assert.Equal(field.IsRequired ? "true" : "false", Attribute(expected, field.Name, "iceberg.required"));
        }

        // This library reads the committed file back to the same rows (with the key for the encrypted one).
        var options = c.Encrypted ? new ReadOptions { Encryption = new FileEncryptionKey(EncryptionKey, []) } : ReadOptions.Default;
        var read = OrcTestUtil.ReadAll(path, readable, options);
        Assert.Equal(c.Rows().Select(r => Canonical.Row(readable.AsStruct, Project(readable, c.Schema, r))),
            read.Select(r => Canonical.Row(readable.AsStruct, r.Row)));
    }

    [Fact]
    public void PyArrowSeesNestedAttributes()
    {
        var expected = ExpectedFile.Load(Path.Combine(Fixtures.CSharpWritten, "all-types-zlib.pyarrow.expected"));
        Assert.Equal("32", Attribute(expected, "ints.element", "iceberg.id"));
        Assert.Equal("33", Attribute(expected, "props.key", "iceberg.id"));
        Assert.Equal("35", Attribute(expected, "props.value.weight", "iceberg.id"));
        Assert.Equal("TIME", Attribute(expected, "time", "iceberg.long-type"));
        Assert.Equal("NANOS", Attribute(expected, "ts_ns", "iceberg.timestamp-unit"));
        Assert.Equal("UUID", Attribute(expected, "u", "iceberg.binary-type"));
        Assert.Equal("4", Attribute(expected, "fx", "iceberg.length"));

        var v3 = ExpectedFile.Load(Path.Combine(Fixtures.CSharpWritten, "v3-types.pyarrow.expected"));
        Assert.Equal("VARIANT", Attribute(v3, "v", "iceberg.struct-type"));
        Assert.Equal("GEOGRAPHY", Attribute(v3, "geog", "iceberg.binary-type"));
    }

    [Fact]
    public void OrcJavaDecryptsTheEncryptedFile()
    {
        // tools/orc/OrcJavaCheck.java "data" with an InMemoryKeystore holding iceberg-file-key@0, and without keys.
        var rows = EncryptedRows(1500);
        var withKey = File.ReadAllLines(Path.Combine(Fixtures.CSharpWritten, "encrypted.java-with-key.jsonl"))
            .Where(l => l.StartsWith('{')).Select(l => JsonDocument.Parse(l).RootElement).ToList();
        Assert.Equal(rows.Count, withKey.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            var json = withKey[i];
            Assert.Equal((long)rows[i][0]!, json.GetProperty("id").GetInt64());
            Assert.Equal((string?)rows[i][1], json.GetProperty("secret").ValueKind == JsonValueKind.Null ? null : json.GetProperty("secret").GetString());
            Assert.Equal((IcebergDecimal)rows[i][2]!, SingleValueJson.ParseDecimal(json.GetProperty("amount").GetString()!, IcebergTypes.Decimal(10, 2)));
            Assert.Equal(((List<object?>)rows[i][3]!).Cast<string>(), json.GetProperty("tags").EnumerateArray().Select(e => e.GetString()!));
            var point = (Record?)rows[i][4];
            if (point is null)
            {
                Assert.Equal(JsonValueKind.Null, json.GetProperty("point").ValueKind);
            }
            else
            {
                Assert.Equal((int)point[0]!, json.GetProperty("point").GetProperty("x").GetInt32());
                Assert.Equal((double?)point[1], json.GetProperty("point").GetProperty("y") is { ValueKind: JsonValueKind.Number } y ? y.GetDouble() : null);
            }
        }

        var withoutKey = File.ReadAllLines(Path.Combine(Fixtures.CSharpWritten, "encrypted.java-without-key.jsonl"))
            .Where(l => l.StartsWith('{')).Select(l => JsonDocument.Parse(l).RootElement).ToList();
        Assert.Equal(rows.Count, withoutKey.Count);
        Assert.All(withoutKey, json => Assert.All(json.EnumerateObject(), p => Assert.Equal(JsonValueKind.Null, p.Value.ValueKind)));
    }

    [Fact]
    public void OrcJavaUsesTheRowIndexesAndBloomFilters()
    {
        // tools/orc/OrcJavaCheck.java "sarg": ORC Java evaluates equality search arguments with our row index
        // statistics and bloom filters. It must keep every matching row while skipping most row groups.
        var rows = BloomFilterTests.BloomRows(3000);
        var lines = File.ReadAllLines(Path.Combine(Fixtures.CSharpWritten, "indexed-bloom.java-sarg.txt")).Where(l => l.Contains("rows=", StringComparison.Ordinal)).ToList();
        Assert.True(lines.Count >= 6);
        foreach (var line in lines)
        {
            // <column> <type> <value> rows=<read> matches=<matching> of <total>
            var parts = line.Split(' ');
            var (column, value) = (parts[0], parts[2]);
            var read = long.Parse(parts[3]["rows=".Length..], CultureInfo.InvariantCulture);
            var matches = long.Parse(parts[4]["matches=".Length..], CultureInfo.InvariantCulture);
            var position = BloomSchema.Columns.ToList().FindIndex(c => c.Name == column);
            var expected = rows.Count(r => r[position] is { } v && Canonical.Value(BloomSchema.Columns[position].Type, v) == Canonical.Value(BloomSchema.Columns[position].Type, Parse(BloomSchema.Columns[position].Type, value)));
            Assert.True(expected == matches, $"{line}: expected {expected} matching rows");
            Assert.True(read < 3000 && read >= matches, $"{line}: ORC Java should skip row groups");
        }
    }

    private static object Parse(IcebergType type, string value) => type.TypeId switch
    {
        TypeId.Long or TypeId.Timestamp => long.Parse(value, CultureInfo.InvariantCulture),
        TypeId.Double => double.Parse(value, CultureInfo.InvariantCulture),
        TypeId.Decimal => SingleValueJson.ParseDecimal(value, (DecimalType)type),
        _ => value,
    };

    public static TheoryData<int> RedactMaskIndexes() => [.. Enumerable.Range(0, RedactMasks.Length)];

    [Theory]
    [MemberData(nameof(RedactMaskIndexes))]
    public void RedactMasksMatchOrcJava(int k)
    {
        // java-redact-K.jsonl: ORC Java 2.3.1's RedactMaskFactory applied to redact-source.orc, written by ORC Java
        // and printed by orc-tools. redact-K.java.jsonl: orc-tools printing our encrypted redact-K.orc without the key.
        var java = File.ReadAllLines(Path.Combine(Fixtures.CSharpWritten, $"java-redact-{k}.jsonl")).Where(l => l.StartsWith('{')).ToList();
        var ours = File.ReadAllLines(Path.Combine(Fixtures.CSharpWritten, $"redact-{k}.java.jsonl")).Where(l => l.StartsWith('{')).ToList();
        Assert.Equal(RedactRows().Count, java.Count);
        Assert.Equal(java, ours);

        var path = Path.Combine(Fixtures.CSharpWritten, $"redact-{k}.orc");
        var file = OrcFileReader.Open(File.OpenRead(path));
        var description = MaskDescription.Parse(RedactMasks[k]);
        var mask = Assert.Single(file.Footer.Encryption!.Masks);
        Assert.Equal("redact", mask.Name);
        Assert.Equal(description.Parameters, mask.Parameters);

        // This library reads the masked values without the key and the real ones with it.
        var masked = OrcTestUtil.ReadAll(path, RedactSchema).Select(r => Canonical.Row(RedactSchema.AsStruct, r.Row)).ToList();
        var expected = new List<string>();
        var valueMask = ValueMask.Create(description);
        using (var buffer = new MemoryStream())
        {
            // Round-trip the mask's output through an unencrypted file to get the reader's representation.
            var maskedRows = RedactRows().Select(r => new Record(RedactSchema, RedactSchema.Columns.Select((c, i) => valueMask.Apply(c.Type, r[i])).ToArray()));
            var noMetrics = MetricsConfig.FromProperties(new Dictionary<string, string> { [MetricsConfig.DefaultModeProperty] = "none" }, RedactSchema);
            using (var appender = new OrcAppender(buffer, RedactSchema, new WriteOptions { Metrics = noMetrics }, masked: true))
            {
                foreach (var row in maskedRows)
                {
                    appender.Add(row);
                }
            }

            expected.AddRange(OrcTestUtil.ReadAll(buffer.ToArray(), RedactSchema).Select(r => Canonical.Row(RedactSchema.AsStruct, r.Row)));
        }

        Assert.Equal(expected, masked);
        var real = OrcTestUtil.ReadAll(path, RedactSchema, new ReadOptions { Encryption = new FileEncryptionKey(EncryptionKey, []) });
        Assert.Equal(RedactRows().Select(r => Canonical.Row(RedactSchema.AsStruct, r)), real.Select(r => Canonical.Row(RedactSchema.AsStruct, r.Row)));
    }

    [Fact]
    public void OrcJavaShowsTheSameTimestampQuirk()
    {
        // ORC Java 2.3.1 writing these microseconds (as Iceberg Java's writer does) and reading them back, then
        // reading the file this library wrote: both give the values this library returns. Values in (-0.999 s, 0)
        // come back one second late because ORC truncates seconds toward zero when writing and subtracts a
        // second for negative seconds with more than 999,999 nanoseconds when reading
        // (TimestampTreeWriter / TimestampTreeReader).
        var lines = File.ReadAllLines(Path.Combine(Fixtures.CSharpWritten, "timestamp-quirk.java.txt"));
        var javaWritten = Section(lines, "# ORC Java wrote and read");
        var javaReadOurs = Section(lines, "# ORC Java read timestamp-quirk.orc");
        var ts = new Schema(NestedField.Optional(1, "ts", IcebergTypes.Timestamp));
        var ours = OrcTestUtil.ReadAll(Path.Combine(Fixtures.CSharpWritten, "timestamp-quirk.orc"), ts).Select(r => (long)r.Row[0]!).ToList();
        Assert.Equal([500_000L, 999_999L, -999_999L, -1_000_500L, -1_500_000L, 0L, 1L, 1_700_000_000_123_456L], ours);
        Assert.Equal(ours, javaWritten);
        Assert.Equal(ours, javaReadOurs);

        // pyarrow (Apache ORC C++) reads the same values from our file.
        var cpp = ExpectedFile.Load(Path.Combine(Fixtures.CSharpWritten, "timestamp-quirk.pyarrow.expected"));
        cpp.AssertMatches(ours.Select(m => $"({m.ToString(CultureInfo.InvariantCulture)})").ToList(), "timestamp-quirk (pyarrow)");
    }

    private static List<long> Section(string[] lines, string header) =>
        lines.SkipWhile(l => l != header).Skip(1).TakeWhile(l => !l.StartsWith('#'))
            .Where(l => l.Length > 0).Select(l => long.Parse(l, CultureInfo.InvariantCulture)).ToList();

    private static string? Attribute(ExpectedFile expected, string path, string key)
    {
        if (!expected.Attributes.TryGetValue(path, out var all))
        {
            return null;
        }

        return all.Split(';').Select(p => p.Split('=', 2)).FirstOrDefault(p => p[0] == key)?[1];
    }

    private static Record Project(Schema target, Schema source, Record row) =>
        new(target, target.Columns.Select(f => row[source.Columns.ToList().FindIndex(c => c.Id == f.Id)]).ToArray());
}
