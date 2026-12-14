using System.Globalization;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Parquet.Encodings;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;
using Iceberg.Types;

namespace Iceberg.Parquet.Tests;

/// <summary>
/// The ALP encoding (Adaptive Lossless floating-Point, <c>ALP = 10</c>) of FLOAT and DOUBLE columns: the
/// parquet-testing reference file, files written by arrow-go, files written here and read by arrow-go
/// (tools/parquet/alp_arrow_go.sh), round trips of edge values and rejection of corrupt pages.
/// </summary>
public class AlpTests
{
    private static string Hex(float v) => BitConverter.SingleToUInt32Bits(v).ToString("x8", CultureInfo.InvariantCulture);

    private static string Hex(double v) => BitConverter.DoubleToUInt64Bits(v).ToString("x16", CultureInfo.InvariantCulture);

    private static string? Hex(object? v) => v switch
    {
        null => null,
        float f => Hex(f),
        double d => Hex(d),
        _ => throw new InvalidOperationException(v.GetType().Name),
    };

    private static FileMetaData Footer(byte[] file)
    {
        using var s = new MemoryStream(file);
        return ParquetFileReader.Open(s).Metadata;
    }

    private static List<Record> ReadAll(byte[] file, out Schema schema)
    {
        using var s = new MemoryStream(file);
        schema = ParquetFormat.InferSchema(s);
        s.Position = 0;
        return ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).Select(r => r.Row).ToList();
    }

    // ---------------------------------------------------------------- parquet-testing alp_extended.zstd.parquet

    [Fact]
    public void ReadsAlpExtendedBitForBit()
    {
        var file = File.ReadAllBytes(Fixtures.Path("corpus", "alp_extended.zstd.parquet"));
        var meta = Footer(file);
        Assert.Equal(5, meta.RowGroups.Count);
        foreach (var column in meta.RowGroups.SelectMany(g => g.Columns))
        {
            var name = column.MetaData!.PathInSchema[0];
            Assert.Equal(name.Contains("_alp_", StringComparison.Ordinal), column.MetaData.Encodings.Contains(ParquetEncoding.Alp));
        }

        var rows = ReadAll(file, out var schema);
        Assert.Equal(9032, rows.Count);
        Assert.Equal(TypeId.Float, schema.FindField("float_alp_1024")!.Type.TypeId);
        Assert.Equal(TypeId.Double, schema.FindField("double_alp_1024")!.Type.TypeId);

        string? Bits(int row, string column) => Hex(rows[row][schema.Columns.ToList().FindIndex(c => c.Name == column)]);

        foreach (var size in new[] { "1024", "4096", "32" })
        {
            for (var i = 0; i < rows.Count; i++)
            {
                Assert.True(Bits(i, "float_plain") == Bits(i, $"float_alp_{size}"), $"float_alp_{size} row {i}");
                Assert.True(Bits(i, "double_plain") == Bits(i, $"double_alp_{size}"), $"double_alp_{size} row {i}");
            }
        }

        // The documented contents (README "ALP encoding").
        Assert.Equal(["7fc00000", "7fc0dead", "ffc00001"], new[] { 1024, 1500, 2047 }.Select(r => Bits(r, "float_alp_1024")));
        Assert.Equal(["7ff8000000000000", "7ff800deadbeef00", "fff8000000000001"], new[] { 1024, 1500, 2047 }.Select(r => Bits(r, "double_alp_32")));
        Assert.Equal(double.PositiveInfinity, rows[2000][3]);
        Assert.Equal(double.NegativeInfinity, rows[2001][3]);
        Assert.Equal(Hex(-0.0), Bits(2002, "double_alp_1024"));
        Assert.Equal(Hex(-0.0f), Bits(2002, "float_alp_4096"));
        Assert.Equal(5e-324, rows[2003][3]);
        Assert.Equal(1e-45f, rows[2003][2]);
        Assert.Equal(3.141592653589793, rows[2500][5]);
        Assert.Equal(44974934523.343, rows[3100][7]);
        Assert.Equal(-1243432432.3432, rows[3711][7]);
        Assert.All(Enumerable.Range(7168, 1024), r => Assert.Equal(7.77, rows[r][3]));
        Assert.All(Enumerable.Range(7168, 1024), r => Assert.Equal(7.77f, rows[r][2]));
        var nulls = Enumerable.Range(0, rows.Count).Where(r => rows[r][3] is null).ToList();
        Assert.Equal(Enumerable.Range(82, 8).Select(k => k * 100), nulls);
        Assert.All(nulls, r => Assert.All(Enumerable.Range(0, 8), c => Assert.Null(rows[r][c])));
        Assert.Equal(-8e18, rows[9000][3]);
        Assert.Equal(8e18, rows[9001][5]);
        Assert.Equal(-8e18f, rows[9000][2]);
    }

    // ---------------------------------------------------------------- arrow-go interop

    public static TheoryData<string> ArrowGoFiles() => ["arrow_go_alp_1024", "arrow_go_alp_64_small_pages"];

    /// <summary>
    /// Compares a column with the JSON of tools/parquet/alp_arrow_go: the SHA-256 of its values (0x00 for a null,
    /// else 0x01 and the little-endian bits) and, when listed, each value's bits.
    /// </summary>
    private static void AssertColumn(JsonNode column, IReadOnlyList<Record> rows, int index, string what)
    {
        using var sha = System.Security.Cryptography.IncrementalHash.CreateHash(System.Security.Cryptography.HashAlgorithmName.SHA256);
        foreach (var row in rows)
        {
            switch (row[index])
            {
                case null: sha.AppendData([0]); break;
                case float f: sha.AppendData([1, .. BitConverter.GetBytes(f)]); break;
                case double d: sha.AppendData([1, .. BitConverter.GetBytes(d)]); break;
            }
        }

        if (column["bits"] is JsonArray bits)
        {
            Assert.Equal(rows.Count, bits.Count);
            for (var i = 0; i < rows.Count; i++)
            {
                var want = bits[i]?.GetValue<string>();
                var got = Hex(rows[i][index]);
                Assert.True(want == got, $"{what} row {i}: expected {want ?? "null"}, got {got ?? "null"}");
            }
        }

        Assert.Equal(column["sha256"]!.GetValue<string>(), Convert.ToHexStringLower(sha.GetHashAndReset()));
    }

    private static void AssertBits(JsonNode expected, IReadOnlyList<Record> rows, Schema schema, string file)
    {
        Assert.Equal(expected["rows"]!.GetValue<long>(), rows.Count);
        foreach (var (name, column) in expected["columns"]!.AsObject())
        {
            var index = schema.Columns.ToList().FindIndex(c => c.Name == name);
            Assert.True(index >= 0, $"{file}: no column {name}");
            AssertColumn(column!, rows, index, $"{file} {name}");
        }
    }

    /// <summary>Files written by arrow-go's ALP writer (vector sizes 1024 and 64, many pages) read bit for bit.</summary>
    [Theory]
    [MemberData(nameof(ArrowGoFiles))]
    public void ReadsFilesArrowGoWrote(string name)
    {
        var file = File.ReadAllBytes(Fixtures.Path("alp", name + ".parquet"));
        Assert.All(Footer(file).RowGroups.SelectMany(g => g.Columns), c => Assert.Contains(ParquetEncoding.Alp, c.MetaData!.Encodings));
        var rows = ReadAll(file, out var schema);
        AssertBits(JsonNode.Parse(File.ReadAllText(Fixtures.Path("alp", name + ".parquet.expected.json")))!, rows, schema, name);
    }

    private static readonly Schema AlpSchema = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "f", IcebergTypes.Float),
        NestedField.Optional(3, "d", IcebergTypes.Double),
        NestedField.Required(4, "r", IcebergTypes.Double));

    /// <summary>Deterministic SplitMix64 doubles in [0, 1).</summary>
    internal sealed class Rng(ulong seed)
    {
        private ulong _state = seed;

        public double Next()
        {
            var z = _state += 0x9E3779B97F4A7C15UL;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
            return ((z ^ (z >> 31)) >> 11) * (1.0 / (1UL << 53));
        }
    }

    /// <summary>A value covering one of ALP's cases, chosen by the row number.</summary>
    internal static double Sample(Rng rng, int i) => (i % 1000) switch
    {
        1 => BitConverter.UInt64BitsToDouble(0x7FF800DEADBEEF00),
        2 => BitConverter.UInt64BitsToDouble(0xFFF8000000000001),
        3 => double.PositiveInfinity,
        4 => double.NegativeInfinity,
        5 => -0.0,
        6 => double.Epsilon,
        7 => double.MaxValue,
        8 => -double.MaxValue,
        9 => 0.0,
        _ => (i / 300 % 7) switch
        {
            1 => rng.Next() * 1000,                                         // full mantissa: exceptions
            2 => Math.Round((rng.Next() * 16e18) - 8e18),                    // 64-bit frame of reference
            3 => 7.77,                                                      // constant: bit width 0
            4 => Math.Round((rng.Next() * 20) - 10, 4),                     // other exponent/factor
            5 => Math.Round(rng.Next() * 1e6) / 1e6 * 1e-3,                 // small magnitudes
            6 => Math.Round((rng.Next() * 2e9) - 1e9, 1),                   // large magnitudes
            _ => Math.Round((rng.Next() * 20) - 10, 2),                     // two decimal digits
        },
    };

    private static float FloatSample(Rng rng, int i) => (i % 1000) switch
    {
        1 => BitConverter.Int32BitsToSingle(0x7FC0DEAD),
        2 => BitConverter.Int32BitsToSingle(unchecked((int)0xFFC00001)),
        6 => float.Epsilon,
        7 => float.MaxValue,
        _ => (float)Sample(rng, i),
    };

    internal static List<Record> AlpRows(int count, ulong seed = 7)
    {
        var rng = new Rng(seed);
        return Enumerable.Range(0, count).Select(i => new Record(AlpSchema,
            i,
            i % 97 == 0 ? null : FloatSample(rng, i),
            i % 89 == 0 ? null : Sample(rng, i),
            Sample(rng, i + 13))).ToList();
    }

    private static readonly Dictionary<string, (int Rows, Dictionary<string, string> Properties)> CSharpFiles = new()
    {
        ["csharp_alp_1024"] = (6000, new()
        {
            [ParquetFormat.FloatEncodingProperty] = "alp",
        }),
        ["csharp_alp_32_pages_zstd"] = (6000, new()
        {
            [ParquetFormat.FloatEncodingProperty] = "alp",
            [ParquetFormat.AlpVectorSizeProperty] = "32",
            [ParquetFormat.PageRowLimitProperty] = "700",
            [ParquetFormat.CompressionCodecProperty] = "zstd",
        }),
        ["csharp_alp_32768_row_groups"] = (34000, new()
        {
            [ParquetFormat.FloatEncodingProperty] = "alp",
            [ParquetFormat.AlpVectorSizeProperty] = "32768",
            [ParquetFormat.PageSizeProperty] = "1000000",
            [ParquetFormat.RowGroupSizeProperty] = "300000",
            [ParquetFormat.CompressionCodecProperty] = "zstd",
        }),
    };

    public static TheoryData<string> CSharpFileNames() => [.. CSharpFiles.Keys];

    /// <summary>
    /// The committed file is exactly what the writer produces today (ICEBERG_PARQUET_REGENERATE=1 rewrites it;
    /// then run tools/parquet/alp_arrow_go.sh), and arrow-go's ALP reader decoded every value bit for bit.
    /// </summary>
    [Theory]
    [MemberData(nameof(CSharpFileNames))]
    public void ArrowGoReadsFilesWrittenHere(string name)
    {
        var (count, properties) = CSharpFiles[name];
        var rows = AlpRows(count);
        var bytes = TestIO.Write(AlpSchema, rows, properties).Bytes;
        if (Environment.GetEnvironmentVariable("ICEBERG_PARQUET_REGENERATE") == "1")
        {
            Directory.CreateDirectory(Path.Combine(Fixtures.SourceRoot, "alp"));
            File.WriteAllBytes(Path.Combine(Fixtures.SourceRoot, "alp", name + ".parquet"), bytes);
            return;
        }

        Assert.Equal(File.ReadAllBytes(Fixtures.Path("alp", name + ".parquet")), bytes);
        var arrowGo = JsonNode.Parse(File.ReadAllText(Fixtures.Path("alp", name + ".parquet.arrow-go.json")))!;
        Assert.Equal(count, arrowGo["rows"]!.GetValue<long>());
        Assert.Equal(["d", "f", "r"], arrowGo["columns"]!.AsObject().Select(kv => kv.Key).Order());
        foreach (var (column, data) in arrowGo["columns"]!.AsObject())
        {
            Assert.Contains("ALP", data!["encodings"]!.AsArray().Select(e => e!.GetValue<string>()));
            AssertColumn(data, rows, AlpSchema.Columns.ToList().FindIndex(c => c.Name == column), $"{name} {column}");
        }

        if (name.Contains("row_groups", StringComparison.Ordinal))
        {
            Assert.True(Footer(bytes).RowGroups.Count > 1);
        }
    }

    // ---------------------------------------------------------------- round trips

    [Theory]
    [InlineData(8)]
    [InlineData(32)]
    [InlineData(1024)]
    [InlineData(4096)]
    [InlineData(32768)]
    public void RoundTripsBitForBit(int vectorSize)
    {
        var rows = AlpRows(12_000, (ulong)vectorSize);
        var file = TestIO.Write(AlpSchema, rows, new Dictionary<string, string>
        {
            [ParquetFormat.FloatEncodingProperty] = "alp",
            [ParquetFormat.AlpVectorSizeProperty] = vectorSize.ToString(CultureInfo.InvariantCulture),
        });
        foreach (var column in Footer(file.Bytes).RowGroups.SelectMany(g => g.Columns))
        {
            var isFloat = column.MetaData!.Type is PhysicalType.Float or PhysicalType.Double;
            Assert.Equal(isFloat, column.MetaData.Encodings.Contains(ParquetEncoding.Alp));
            if (isFloat)
            {
                Assert.Null(column.MetaData.DictionaryPageOffset);
            }
        }

        var read = TestIO.Read(file.Bytes, AlpSchema).Select(r => r.Row).ToList();
        Assert.Equal(rows.Count, read.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            for (var c = 1; c < 4; c++)
            {
                Assert.True(Hex(rows[i][c]) == Hex(read[i][c]), $"row {i} column {c}");
            }
        }
    }

    [Fact]
    public void EncodesDecimalDataCompactly()
    {
        var schema = new Schema(NestedField.Required(1, "d", IcebergTypes.Double));
        var rows = Enumerable.Range(0, 20_000).Select(i => new Record(schema, Math.Round(Math.Sin(i) * 1000, 2))).ToList();
        var plain = TestIO.Write(schema, rows, new Dictionary<string, string> { [ParquetFormat.CompressionCodecProperty] = "uncompressed" }).Bytes;
        var alp = TestIO.Write(schema, rows, new Dictionary<string, string>
        {
            [ParquetFormat.CompressionCodecProperty] = "uncompressed",
            [ParquetFormat.FloatEncodingProperty] = "alp",
        }).Bytes;
        Assert.True(alp.Length * 3 < plain.Length, $"ALP {alp.Length} bytes, PLAIN/dictionary {plain.Length} bytes");
        Assert.Equal(rows.Select(r => r[0]), TestIO.Read(alp, schema).Select(r => r.Row[0]));
    }

    [Fact]
    public void WritesAllNullPagesAndFilters()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Optional(2, "x", IcebergTypes.Double));
        var rows = Enumerable.Range(0, 5000).Select(i => new Record(schema, (long)i, i is >= 1000 and < 2000 ? null : i / 10.0)).ToList();
        var file = TestIO.Write(schema, rows, new Dictionary<string, string>
        {
            [ParquetFormat.FloatEncodingProperty] = "alp",
            [ParquetFormat.PageRowLimitProperty] = "250",
        }).Bytes;
        Assert.Equal(rows.Select(r => r[1]), TestIO.Read(file, schema).Select(r => r.Row[1]));

        var filtered = TestIO.Read(file, schema, new ReadOptions { Filter = Binder.Bind(schema, Expr.GreaterThanOrEqual("x", 450.0)) });
        Assert.Equal(Enumerable.Range(4500, 500).Select(i => (long)i), filtered.Where(r => r.Row[1] is double d && d >= 450).Select(r => (long)r.Row[0]!));
        Assert.True(filtered.Count < 1000, $"{filtered.Count} rows read: the page index should skip most pages");
    }

    [Fact]
    public void PerColumnPropertySelectsColumns()
    {
        var file = TestIO.Write(AlpSchema, AlpRows(3000), new Dictionary<string, string>
        {
            [ParquetFormat.FloatEncodingProperty] = "alp",
            [ParquetFormat.FloatEncodingProperty + ".column.f"] = "plain",
        }).Bytes;
        var encodings = Footer(file).RowGroups[0].Columns.ToDictionary(c => c.MetaData!.PathInSchema[0], c => c.MetaData!.Encodings);
        Assert.DoesNotContain(ParquetEncoding.Alp, encodings["f"]);
        Assert.Contains(ParquetEncoding.Alp, encodings["d"]);
        Assert.Contains(ParquetEncoding.Alp, encodings["r"]);
    }

    [Theory]
    [InlineData(ParquetFormat.AlpVectorSizeProperty, "1000")]
    [InlineData(ParquetFormat.AlpVectorSizeProperty, "4")]
    [InlineData(ParquetFormat.AlpVectorSizeProperty, "65536")]
    [InlineData(ParquetFormat.FloatEncodingProperty, "gorilla")]
    public void RejectsInvalidProperties(string key, string value)
    {
        var properties = new Dictionary<string, string> { [ParquetFormat.FloatEncodingProperty] = "alp", [key] = value };
        Assert.Throws<ValidationException>(() => TestIO.Write(AlpSchema, AlpRows(10), properties));
    }

    // ---------------------------------------------------------------- corrupt pages

    private static byte[] ValidPage(int count = 20) =>
        new AlpEncoder(isFloat: false, logVectorSize: 3).EncodePage(Enumerable.Range(0, count).Select(i => i == 5 ? Math.PI : i * 1.25).ToArray());

    public static TheoryData<string, string> CorruptPages() => new()
    {
        { "header", "too short" },
        { "mode", "compression mode" },
        { "integer-encoding", "integer encoding" },
        { "log-vector-size", "log vector size" },
        { "count", "holds 21 values" },
        { "first-offset", "vector 0 starts" },
        { "offset-order", "does not follow" },
        { "exponent", "exponent" },
        { "exceptions", "exceptions in" },
        { "bit-width", "bit width" },
        { "truncated", "runs past the end" },
        { "exception-position", "exception position" },
    };

    [Theory]
    [MemberData(nameof(CorruptPages))]
    public void RejectsCorruptPages(string corruption, string message)
    {
        var page = ValidPage();
        Assert.Equal(Enumerable.Range(0, 20).Select(i => i == 5 ? Math.PI : i * 1.25), Alp.DecodeDoubles(page, 20, "c"));
        const int offsets = Alp.HeaderSize;          // 3 vectors of 8: offsets at 7, 11, 15; vector 0 at 19
        const int vector0 = Alp.HeaderSize + 12;
        switch (corruption)
        {
            case "header": page = page[..5]; break;
            case "mode": page[0] = 1; break;
            case "integer-encoding": page[1] = 1; break;
            case "log-vector-size": page[2] = 16; break;
            case "count": page[3] = 21; break;
            case "first-offset": page[offsets] = 8; break;
            case "offset-order": page[offsets + 8] = page[offsets + 4]; break;
            case "exponent": page[vector0] = 19; break;
            case "exceptions": page[vector0 + 2] = 9; break;
            case "bit-width": page[vector0 + 12] = 65; break;
            case "truncated": page = page[..^3]; break;
            case "exception-position":
                // Vector 0 has one exception (pi at position 5); its position follows the packed deltas.
                Assert.Equal(1, page[vector0 + 2]);
                var packed = ((8 * page[vector0 + 12]) + 7) / 8;
                page[vector0 + 13 + packed] = 8;
                break;
        }

        var e = Assert.Throws<ParquetException>(() => Alp.DecodeDoubles(page, 20, "c"));
        Assert.Contains(message, e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void EmptyPagesDecode()
    {
        var page = new AlpEncoder(isFloat: true).EncodePage(ReadOnlySpan<float>.Empty);
        Assert.Equal(Alp.HeaderSize, page.Length);
        Assert.Empty(Alp.DecodeFloats(page, 0, "c"));
        Assert.Empty(Alp.DecodeFloats([], 0, "c"));
    }
}
