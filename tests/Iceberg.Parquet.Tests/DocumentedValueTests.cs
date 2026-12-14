using System.Globalization;
using System.Text;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Types;

namespace Iceberg.Parquet.Tests;

/// <summary>
/// parquet-testing files checked against the values their documentation gives, beyond (or instead of, where
/// pyarrow cannot read them) the comparison with pyarrow in <see cref="CorpusTests"/>.
/// </summary>
public class DocumentedValueTests
{
    private static (Schema Schema, List<Record> Rows) ReadCorpus(string file)
    {
        using var s = File.OpenRead(Fixtures.Path("corpus", file));
        var schema = ParquetFormat.InferSchema(s);
        s.Position = 0;
        return (schema, ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).Select(r => r.Row).ToList());
    }

    /// <summary>Every corpus file without a pyarrow expectation has a documented-value test here.</summary>
    [Fact]
    public void EveryFilePyArrowCannotReadIsCovered()
    {
        var manifest = JsonNode.Parse(File.ReadAllText(Fixtures.Path("corpus", "manifest.json")))!.AsArray();
        var unread = manifest.Where(e => e!["expected"] is null).Select(e => e!["file"]!.GetValue<string>()).Order();
        Assert.Equal(["alp_extended.zstd.parquet", "flba12_timestamp.parquet", "incorrect_map_schema.parquet"], unread);
    }

    // ---------------------------------------------------------------- flba12_timestamp.parquet

    private static readonly long[] Flba12Micros =
        [0, 1_000_000, -1_000_000, 9_223_372_036_000_000, 253_402_300_799_000_000, -62_135_596_800_000_000];

    /// <summary>
    /// flba12_timestamp.md: FIXED_LEN_BYTE_ARRAY(12) TIMESTAMP columns (little-endian two's complement) in
    /// millis, micros and nanos, two of whose nanosecond values exceed int64; all are read at microseconds.
    /// </summary>
    [Fact]
    public void ReadsTwelveByteTimestamps()
    {
        var (schema, rows) = ReadCorpus("flba12_timestamp.parquet");
        Assert.Equal(["timestamp_millis", "timestamp_micros", "timestamp_nanos"], schema.Columns.Select(c => c.Name));
        Assert.All(schema.Columns, c => Assert.Equal(TypeId.TimestampTz, c.Type.TypeId));
        Assert.Equal(6, rows.Count);
        for (var c = 0; c < 3; c++)
        {
            Assert.Equal(Flba12Micros.Cast<object>(), rows.Select(r => r[c]));
        }
    }

    [Fact]
    public void ReadsTwelveByteTimestampsAsNanosWhenTheyFit()
    {
        var path = Fixtures.Path("corpus", "flba12_timestamp.parquet");
        Schema inferred;
        using (var s = File.OpenRead(path))
        {
            inferred = ParquetFormat.InferSchema(s);
        }

        var nanos = new Schema(inferred.Columns.Select(c => NestedField.Optional(c.Id, c.Name, IcebergTypes.TimestampTzNs)).ToArray());
        using var input = File.OpenRead(path);
        var rows = ParquetFormat.Instance.Read(input, nanos, ReadOptions.Default).GetEnumerator();
        for (var r = 0; r < 4; r++)
        {
            Assert.True(rows.MoveNext());
            for (var c = 0; c < 3; c++)
            {
                Assert.Equal(Flba12Micros[r] * 1000, rows.Current.Row[c]);
            }
        }

        // 9999-12-31 does not fit int64 nanoseconds.
        var e = Assert.Throws<ParquetException>(() => rows.MoveNext());
        Assert.Contains("outside the 64-bit range", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(">", 253_402_300_799_000_000L, 0)]
    [InlineData("<", -62_135_596_800_000_000L, 0)]
    [InlineData(">", 253_402_300_798_000_000L, 6)]
    [InlineData("=", 0L, 6)]
    public void FiltersTwelveByteTimestampsWithStatistics(string op, long micros, int expectedRows)
    {
        var (schema, _) = ReadCorpus("flba12_timestamp.parquet");
        var predicate = op switch
        {
            ">" => Expr.GreaterThan("timestamp_nanos", micros),
            "<" => Expr.LessThan("timestamp_millis", micros),
            _ => Expr.Equal("timestamp_micros", micros),
        };
        using var s = File.OpenRead(Fixtures.Path("corpus", "flba12_timestamp.parquet"));
        var rows = ParquetFormat.Instance.Read(s, schema, new ReadOptions { Filter = Binder.Bind(schema, predicate) }).Count();
        Assert.Equal(expectedRows, rows);
    }

    // ---------------------------------------------------------------- incorrect_map_schema.parquet

    /// <summary>README "Incorrect Map Schema": a Presto map with optional keys, MAP('name' → 'report', 'parent' → 'another').</summary>
    [Fact]
    public void ReadsMapWithOptionalKeys()
    {
        var (schema, rows) = ReadCorpus("incorrect_map_schema.parquet");
        var map = Assert.IsType<MapType>(Assert.Single(schema.Columns).Type);
        Assert.Equal(TypeId.String, map.KeyType.TypeId);
        Assert.Equal(TypeId.String, map.ValueType.TypeId);
        var row = Assert.Single(rows);
        // Presto stored the entries in hash order (parent first); map order carries no meaning.
        Assert.Equal(
            [new KeyValuePair<object?, object?>("name", "report"), new KeyValuePair<object?, object?>("parent", "another")],
            Assert.IsType<List<KeyValuePair<object?, object?>>>(row[0]).OrderBy(kv => (string)kv.Key!, StringComparer.Ordinal));
    }

    // ---------------------------------------------------------------- json.parquet, bson.parquet

    [Fact]
    public void ReadsJsonDocuments()
    {
        var (schema, rows) = ReadCorpus("json.parquet");
        Assert.Equal(TypeId.String, Assert.Single(schema.Columns).Type.TypeId);
        Assert.Equal(["{\"a\":1}", "{\"a\":1,\"b\":null}", "[1,null,3]", null], rows.Select(r => (string?)r[0]));
    }

    [Fact]
    public void ReadsBsonDocuments()
    {
        var (schema, rows) = ReadCorpus("bson.parquet");
        Assert.Equal(TypeId.Binary, Assert.Single(schema.Columns).Type.TypeId);
        Assert.Equal(
            ["0C0000001061000100000000", "0F000000106100010000000A620000", null],
            rows.Select(r => r[0] is byte[] b ? Convert.ToHexString(b) : null));
    }

    // ---------------------------------------------------------------- DELTA_* files and their *_expect.csv

    /// <summary>Parses the expected-value CSVs: quoted or bare fields, an empty bare field is null.</summary>
    internal static List<List<string?>> ParseCsv(string path)
    {
        var rows = new List<List<string?>>();
        foreach (var line in File.ReadLines(path).Where(l => l.Length > 0))
        {
            var fields = new List<string?>();
            var i = 0;
            while (true)
            {
                if (i < line.Length && line[i] == '"')
                {
                    var sb = new StringBuilder();
                    i++;
                    while (true)
                    {
                        if (line[i] == '"' && (i + 1 >= line.Length || line[i + 1] != '"'))
                        {
                            i++;
                            break;
                        }

                        if (line[i] == '"')
                        {
                            i++;
                        }

                        sb.Append(line[i++]);
                    }

                    fields.Add(sb.ToString());
                }
                else
                {
                    var end = line.IndexOf(',', i);
                    var bare = end < 0 ? line[i..] : line[i..end];
                    fields.Add(bare.Length == 0 ? null : bare);
                    i = end < 0 ? line.Length : end;
                }

                if (i >= line.Length)
                {
                    break;
                }

                Assert.Equal(',', line[i++]);
                if (i == line.Length)
                {
                    fields.Add(null);
                    break;
                }
            }

            rows.Add(fields);
        }

        return rows;
    }

    [Theory]
    [InlineData("delta_binary_packed.parquet", "delta_binary_packed_expect.csv", 200)]
    [InlineData("delta_byte_array.parquet", "delta_byte_array_expect.csv", 1000)]
    [InlineData("delta_encoding_optional_column.parquet", "delta_encoding_optional_column_expect.csv", 100)]
    [InlineData("delta_encoding_required_column.parquet", "delta_encoding_required_column_expect.csv", 100)]
    public void ReadsDeltaFilesLikeTheirCsv(string file, string csv, int count)
    {
        var (schema, rows) = ReadCorpus(file);
        var expected = ParseCsv(Fixtures.Path("corpus", csv));
        var header = expected[0];
        Assert.Equal(header.Count, schema.Columns.Count);
        for (var c = 0; c < header.Count; c++)
        {
            // The CSV headers differ in decoration only (" c_customer_id"; "c_customer_sk:" in the file).
            Assert.Equal(header[c]!.Trim(), schema.Columns[c].Name.TrimEnd(':'));
        }

        Assert.Equal(count, rows.Count);
        Assert.Equal(count, expected.Count - 1);
        for (var r = 0; r < count; r++)
        {
            var want = expected[r + 1];
            Assert.Equal(header.Count, want.Count);
            for (var c = 0; c < header.Count; c++)
            {
                var got = rows[r][c] switch
                {
                    null => null,
                    IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
                    var v => v.ToString(),
                };
                Assert.True(want[c] == got, $"{file} row {r} column {header[c]}: expected {want[c] ?? "null"}, got {got ?? "null"}");
            }
        }
    }
}
