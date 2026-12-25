using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Mapping;
using Iceberg.Types;

namespace Iceberg.Parquet.Tests;

/// <summary>Interoperability with files written by PyIceberg/pyarrow, and pyarrow reading files written here.</summary>
public class InteropTests
{
    private static void AssertMatches(string path, Schema schema, JsonArray expected, NameMapping? mapping = null)
    {
        using var input = File.OpenRead(path);
        var rows = ParquetFormat.Instance.Read(input, schema, new ReadOptions { NameMapping = mapping }).ToList();
        Assert.Equal(expected.Count, rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.Equal(i, rows[i].Position);
            var diff = Canonical.Diff(expected[i], Canonical.Row(rows[i].Row), $"row[{i}]");
            Assert.True(diff is null, $"{Path.GetFileName(path)}: {diff}");
        }
    }

    public static TheoryData<string> PyIcebergFiles()
    {
        var data = new TheoryData<string>();
        foreach (var f in Directory.EnumerateFiles(Fixtures.Path("pyiceberg"), "*.parquet", SearchOption.AllDirectories).Order())
        {
            data.Add(Path.GetRelativePath(Fixtures.Path("pyiceberg"), f));
        }

        return data;
    }

    /// <summary>Data files written by PyIceberg (zstd, field ids) read with the table's current schema.</summary>
    [Theory]
    [MemberData(nameof(PyIcebergFiles))]
    public void ReadsPyIcebergDataFiles(string file)
    {
        var path = Fixtures.Path("pyiceberg", file);
        var expected = JsonNode.Parse(File.ReadAllText(Path.ChangeExtension(path, ".expected.json")))!;
        var schema = Schema.FromJson(expected["schema"]);
        AssertMatches(path, schema, expected["rows"]!.AsArray());
    }

    public static TheoryData<string> PyArrowFiles()
    {
        var data = new TheoryData<string>();
        foreach (var e in JsonNode.Parse(File.ReadAllText(Fixtures.Path("pyarrow", "manifest.json")))!.AsArray())
        {
            data.Add(e!["file"]!.GetValue<string>());
        }

        return data;
    }

    /// <summary>pyarrow-written files: data page v1/v2, every codec, DELTA_* and BYTE_STREAM_SPLIT, non-Iceberg logical types.</summary>
    [Theory]
    [MemberData(nameof(PyArrowFiles))]
    public void ReadsPyArrowFiles(string file)
    {
        var entry = JsonNode.Parse(File.ReadAllText(Fixtures.Path("pyarrow", "manifest.json")))!.AsArray()
            .First(e => e!["file"]!.GetValue<string>() == file)!;
        var expected = JsonNode.Parse(File.ReadAllText(Fixtures.Path("pyarrow", entry["expected"]!.GetValue<string>())))!;
        var mapping = entry["name_mapping"] is { } m ? NameMapping.FromJson(m) : null;
        AssertMatches(Fixtures.Path("pyarrow", file), Schema.FromJson(expected["schema"]), expected["rows"]!.AsArray(), mapping);
    }

    // ---------------------------------------------------------------- files written here, read by pyarrow

    private static readonly Dictionary<string, (Schema Schema, Func<List<Record>> Rows, Dictionary<string, string> Properties)> CSharpFiles = new()
    {
        ["all_types"] = (SampleData.AllTypes, () => SampleData.Rows(), new Dictionary<string, string>()),
        ["all_types_small_groups"] = (SampleData.AllTypes, () => SampleData.Rows(300), new Dictionary<string, string>
        {
            [ParquetFormat.CompressionCodecProperty] = "snappy",
            [ParquetFormat.RowGroupSizeProperty] = "16384",
            [ParquetFormat.PageSizeProperty] = "700",
            [ParquetFormat.DictSizeProperty] = "300",
        }),
        ["all_types_gzip"] = (SampleData.AllTypes, () => SampleData.Rows(30), new Dictionary<string, string> { [ParquetFormat.CompressionCodecProperty] = "gzip" }),
        ["all_types_brotli"] = (SampleData.AllTypes, () => SampleData.Rows(30), new Dictionary<string, string> { [ParquetFormat.CompressionCodecProperty] = "brotli" }),
        ["all_types_lz4"] = (SampleData.AllTypes, () => SampleData.Rows(30), new Dictionary<string, string> { [ParquetFormat.CompressionCodecProperty] = "lz4" }),
        ["all_types_uncompressed"] = (SampleData.AllTypes, () => SampleData.Rows(30), new Dictionary<string, string> { [ParquetFormat.CompressionCodecProperty] = "uncompressed" }),
    };

    public static TheoryData<string> CSharpFileNames() => [.. CSharpFiles.Keys];

    /// <summary>
    /// The committed file is exactly what the writer produces today (set ICEBERG_PARQUET_REGENERATE=1 to
    /// rewrite it, then run tools/parquet/verify_csharp_written.py), and pyarrow's reading of it — values,
    /// PARQUET:field_id on every field, logical types and statistics — matches what was written.
    /// </summary>
    [Theory]
    [MemberData(nameof(CSharpFileNames))]
    public void PyArrowReadsFilesWrittenHere(string name)
    {
        var (schema, rowsFactory, properties) = CSharpFiles[name];
        var rows = rowsFactory();
        var bytes = TestIO.Write(schema, rows, properties).Bytes;
        if (Environment.GetEnvironmentVariable("ICEBERG_PARQUET_REGENERATE") == "1")
        {
            Directory.CreateDirectory(Path.Combine(Fixtures.SourceRoot, "csharp"));
            File.WriteAllBytes(Path.Combine(Fixtures.SourceRoot, "csharp", name + ".parquet"), bytes);
            return;
        }

        var expected = File.ReadAllBytes(Fixtures.Path("csharp", name + ".parquet"));
        if (name == "all_types_gzip" && (OperatingSystem.IsWindows() || OperatingSystem.IsMacOS()))
        {
            // zlib records the writer OS in each gzip header (Unix 3, Windows 10, macOS 19).
            byte writerOs = OperatingSystem.IsWindows() ? (byte)10 : (byte)19;
            ReadOnlySpan<byte> header = [0x1f, 0x8b, 8, 0, 0, 0, 0, 0];
            for (var offset = 0; offset <= expected.Length - 10; offset++)
            {
                if (expected[offset + 9] == 3 && expected.AsSpan(offset, 8).SequenceEqual(header))
                    expected[offset + 9] = writerOs;
            }
        }

        Assert.Equal(expected, bytes);

        var pyarrow = JsonNode.Parse(File.ReadAllText(Fixtures.Path("csharp", name + ".pyarrow.json")))!;
        var read = pyarrow["rows"]!.AsArray();
        Assert.Equal(rows.Count, read.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            var diff = Canonical.Diff(Canonical.Row(rows[i], pyArrowView: true), read[i], $"row[{i}]");
            Assert.True(diff is null, $"{name}: {diff}");
        }

        var expectedIds = new SortedDictionary<string, int>(StringComparer.Ordinal);
        CollectIds(schema.AsStruct, "", expectedIds);
        var actualIds = new SortedDictionary<string, int>(pyarrow["field_ids"]!.AsObject().ToDictionary(kv => kv.Key, kv => kv.Value!.GetValue<int>()), StringComparer.Ordinal);
        Assert.Equal(expectedIds, actualIds);

        // pyarrow sees an offset index on every column chunk and a column index where statistics exist.
        var pageIndex = pyarrow["page_index"]!.AsObject();
        Assert.All(pageIndex, kv => Assert.True(kv.Value![1]!.GetValue<bool>(), kv.Key));
        Assert.True(pageIndex["id"]![0]!.GetValue<bool>());
        Assert.True(pageIndex["s"]![0]!.GetValue<bool>());
        Assert.False(pageIndex["geom"]![0]!.GetValue<bool>());

        var logical = pyarrow["logical_types"]!.AsObject();
        Assert.Equal("Geography(crs=srid:4326, algorithm=spherical)", logical["geog"]!.GetValue<string>());
        Assert.StartsWith("Geometry(crs=", logical["geom"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal("Timestamp(isAdjustedToUTC=false, timeUnit=nanoseconds, is_from_converted_type=false, force_set_converted_type=false)", logical["tsns"]!.GetValue<string>());
        Assert.Equal("UUID", logical["u"]!.GetValue<string>());
        Assert.Equal("Decimal(precision=38, scale=10)", logical["dec38"]!.GetValue<string>());

        var stats = pyarrow["statistics"]!.AsObject();
        Assert.Equal(0, stats["id"]!["min"]!.GetValue<int>());
        Assert.Equal(0, stats["id"]!["null_count"]!.GetValue<int>());
        var firstGroupRows = pyarrow["row_groups"]!.GetValue<int>() == 1 ? rows : null;
        if (firstGroupRows is not null)
        {
            Assert.Equal(rows.Count - 1, stats["id"]!["max"]!.GetValue<int>());
            var strings = rows.Select(r => (string?)r["s"]).OfType<string>().ToList();
            Assert.Equal(strings.Min(StringComparer.Ordinal), stats["s"]!["min"]!.GetValue<string>());
            Assert.Equal(rows.Count(r => r["s"] is null), stats["s"]!["null_count"]!.GetValue<int>());
        }
    }

    private static void CollectIds(IcebergType type, string prefix, IDictionary<string, int> ids)
    {
        string P(string name) => prefix.Length == 0 ? name : $"{prefix}.{name}";
        switch (type)
        {
            case StructType s:
                foreach (var f in s.Fields.Where(f => f.Type.TypeId != TypeId.Unknown))
                {
                    ids[P(f.Name)] = f.Id;
                    CollectIds(f.Type, P(f.Name), ids);
                }

                break;
            case ListType l:
                ids[P("element")] = l.ElementId;
                CollectIds(l.ElementType, P("element"), ids);
                break;
            case MapType m:
                ids[P("key")] = m.KeyId;
                ids[P("value")] = m.ValueId;
                CollectIds(m.KeyType, P("key"), ids);
                CollectIds(m.ValueType, P("value"), ids);
                break;
        }
    }
}
