using System.Text;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;
using Iceberg.Parquet.Schemas;
using Iceberg.Parquet.Thrift;
using Iceberg.Types;

namespace Iceberg.Parquet.Tests;

/// <summary>Page indexes, bloom filters, external column chunks, legacy statistics and very large files.</summary>
public class FeatureTests
{
    private static string Feature(params string[] parts) => Fixtures.Path(["features", .. parts]);

    private static readonly Schema Sorted = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "name", IcebergTypes.String),
        NestedField.Optional(3, "score", IcebergTypes.Double),
        NestedField.Optional(4, "code", IcebergTypes.Fixed(4)),
        NestedField.Optional(5, "nested", new StructType(NestedField.Optional(6, "a", IcebergTypes.Int))),
        NestedField.Optional(7, "maybe", IcebergTypes.Int),
        NestedField.Optional(8, "uuid", IcebergTypes.Uuid));

    private static List<Record> SortedRows(int n) => Enumerable.Range(0, n).Select(i => new Record(Sorted,
        (long)i,
        i % 50 == 7 ? null : $"name-{i:D6}-{new string('x', i % 3 == 0 ? 80 : 3)}é",
        i * 0.25,
        BitConverter.GetBytes(i).Reverse().ToArray(),
        new Record((StructType)Sorted.Columns[4].Type, i % 1000),
        i is >= 1000 and < 1400 ? null : i,
        new Guid(i, 0, 0, new byte[8]))).ToList();

    private static List<(long Position, Record Row)> Filter(byte[] file, Schema schema, Expression e) =>
        TestIO.Read(file, schema, new ReadOptions { Filter = Binder.Bind(schema, e) });

    // ---------------------------------------------------------------- page index

    [Fact]
    public void WritesValidPageIndexes()
    {
        var rows = SortedRows(3000);
        var file = TestIO.Write(Sorted, rows, new Dictionary<string, string> { [ParquetFormat.PageRowLimitProperty] = "100" });
        using var s = new MemoryStream(file.Bytes);
        var reader = ParquetFileReader.Open(s);
        using var files = new FileSources(reader, null);
        for (var c = 0; c < reader.Schema.Leaves.Count; c++)
        {
            var leaf = reader.Schema.Leaves[c];
            var offsets = reader.ReadOffsetIndex(0, c, files)!;
            Assert.Equal(30, offsets.PageLocations.Count);
            Assert.Equal(Enumerable.Range(0, 30).Select(p => p * 100L), offsets.PageLocations.Select(p => p.FirstRowIndex));

            // Every location points at a data page header whose page ends where the location says.
            foreach (var location in offsets.PageLocations)
            {
                var bytes = StreamUtil.ReadAt(s, location.Offset, location.CompressedPageSize);
                var r = new CompactReader(bytes);
                var header = PageHeader.Read(r);
                Assert.Equal(PageType.DataPage, header.Type);
                Assert.Equal(location.CompressedPageSize, r.Position + header.CompressedPageSize);
            }

            var index = reader.ReadColumnIndex(0, c, files)!;
            Assert.Equal(30, index.NullPages.Count);
            switch (leaf.DottedPath)
            {
                case "id":
                    Assert.Equal(BoundaryOrder.Ascending, index.BoundaryOrder);
                    Assert.Equal(BitConverter.GetBytes(1200L), index.MinValues[12]);
                    Assert.Equal(BitConverter.GetBytes(1299L), index.MaxValues[12]);
                    Assert.All(index.NullCounts!, n => Assert.Equal(0, n));
                    break;
                case "name":
                    // Long strings are truncated to 64 bytes (never inside a UTF-8 sequence), the max rounded up.
                    Assert.All(index.MinValues, v => Assert.True(v.Length <= 64));
                    Assert.All(index.MaxValues, v => Assert.True(v.Length <= 64));
                    Assert.Equal(2, index.NullCounts![0]);
                    Assert.True(Values.CompareStrings(Encoding.UTF8.GetString(index.MaxValues[0]), (string)rows[99]["name"]!) >= 0);
                    break;
                case "maybe":
                    Assert.Equal([false, false, false, false, false, false, false, false, false, false, true, true, true, true, false],
                        index.NullPages.Take(15));
                    Assert.Empty(index.MinValues[10]);
                    break;
            }
        }
    }

    [Fact]
    public void PageIndexSkipsPagesAndKeepsPositions()
    {
        var rows = SortedRows(5000);
        var file = TestIO.Write(Sorted, rows, new Dictionary<string, string> { [ParquetFormat.PageRowLimitProperty] = "100" });

        var range = Filter(file.Bytes, Sorted, Expr.And(Expr.GreaterThanOrEqual("id", 1234L), Expr.LessThan("id", 1310L)));
        Assert.Equal(Enumerable.Range(1200, 200).Select(i => (long)i), range.Select(r => r.Position));
        Assert.All(range, r => Assert.Equal(rows[(int)r.Position], r.Row));

        var or = Filter(file.Bytes, Sorted, Expr.Or(Expr.LessThan("id", 50L), Expr.GreaterThan("score", 1240.0)));
        Assert.Equal(Enumerable.Range(0, 100).Concat(Enumerable.Range(4900, 100)).Select(i => (long)i), or.Select(r => r.Position));

        // Null pages: IsNull only needs the pages of rows 1000..1399; NotNull skips them.
        Assert.Equal(Enumerable.Range(1000, 400).Select(i => (long)i), Filter(file.Bytes, Sorted, Expr.IsNull("maybe")).Select(r => r.Position));
        Assert.Equal(4600, Filter(file.Bytes, Sorted, Expr.NotNull("maybe")).Count);

        // Nested fields and strings.
        var nested = Filter(file.Bytes, Sorted, Expr.Equal("nested.a", 3));
        Assert.Equal([3L, 1003, 2003, 3003, 4003], nested.Where(r => ((Record)r.Row["nested"]!)["a"] is 3).Select(r => r.Position));
        Assert.True(nested.Count <= 500);
        Assert.All(nested, r => Assert.Equal(rows[(int)r.Position], r.Row));
        Assert.Contains(Filter(file.Bytes, Sorted, Expr.StartsWith("name", "name-004321")), r => r.Position == 4321);
        Assert.True(Filter(file.Bytes, Sorted, Expr.StartsWith("name", "name-004321")).Count <= 100);

        // Disabling the page index still filters row groups only.
        var noIndex = TestIO.Write(Sorted, rows, new Dictionary<string, string>
        {
            [ParquetFormat.PageRowLimitProperty] = "100",
            [ParquetFormat.PageIndexEnabledProperty] = "false",
        });
        Assert.Equal(5000, Filter(noIndex.Bytes, Sorted, Expr.Equal("id", 4L)).Count);
    }

    [Fact]
    public void ReadsPyArrowPageIndexes()
    {
        var path = Feature("page_index.parquet");
        var expected = JsonNode.Parse(File.ReadAllText(path + ".expected.json"))!;
        var schema = Schema.FromJson(expected["schema"]);
        var rows = expected["rows"]!.AsArray();
        var bytes = File.ReadAllBytes(path);
        foreach (var e in new[]
        {
            Expr.Equal("id", 2345L),
            Expr.GreaterThanOrEqual("id", 4950L),
            Expr.And(Expr.GreaterThan("score", 100.0), Expr.LessThan("score", 120.0)),
            Expr.Equal("name", "name-00777"),
            Expr.Equal("nested.a", 5),
        })
        {
            var read = Filter(bytes, schema, e);
            Assert.True(read.Count < 5000, e.ToString());
            foreach (var (position, row) in read)
            {
                var diff = Canonical.Diff(rows[(int)position], Canonical.Row(row));
                Assert.True(diff is null, $"{e}: {diff}");
            }
        }

        Assert.Contains(Filter(bytes, schema, Expr.Equal("id", 2345L)), r => r.Position == 2345);
    }

    // ---------------------------------------------------------------- bloom filters

    [Fact]
    public void BloomFilterTestVectors()
    {
        string[] inserted = ["hello", "parquet", "bloom", "filter"];
        var data = File.ReadAllBytes(Feature("bloom_filter.xxhash.bin"));
        var r = new CompactReader(data);
        var header = BloomFilterHeader.Read(r);
        Assert.True(header.IsSplitBlock && header.IsXxHash && header.IsUncompressed);
        Assert.Equal(1024, header.NumBytes);
        var filter = SplitBlockBloomFilter.FromBitset(data.AsSpan(r.Position, header.NumBytes));
        Assert.All(inserted, v => Assert.True(filter.MightContain(Encoding.UTF8.GetBytes(v))));
        Assert.True(Enumerable.Range(0, 1000).Count(i => filter.MightContain(Encoding.UTF8.GetBytes($"absent-{i}"))) < 10);

        // Rebuilding the same filter reproduces parquet-mr's bitset bit for bit.
        var rebuilt = new SplitBlockBloomFilter(1024);
        foreach (var v in inserted)
        {
            rebuilt.Insert(XxHash64.Hash(Encoding.UTF8.GetBytes(v)));
        }

        Assert.Equal(data.AsSpan(r.Position, 1024).ToArray(), rebuilt.ToBitset());
    }

    /// <summary>
    /// bloom_filter.bin: the pre-release format (parquet-format 54839ad) parquet-mr wrote for the same four strings,
    /// with a 12-byte binary header, MurmurHash3 x64_128 (h1) seeded with parquet-mr's 1361930890, the block chosen
    /// by masking the high 32 bits and the key in the low 32 bits.
    /// </summary>
    [Fact]
    public void ReadsPreReleaseMurmur3BloomFilter()
    {
        string[] inserted = ["hello", "parquet", "bloom", "filter"];
        var data = File.ReadAllBytes(Feature("bloom_filter.bin"));
        Assert.Equal(1024, SplitBlockBloomFilter.LegacyBitsetLength(data));
        var filter = SplitBlockBloomFilter.FromLegacy(data);
        Assert.True(filter.IsLegacy);
        Assert.All(inserted, v => Assert.True(filter.MightContain(Encoding.UTF8.GetBytes(v)), v));
        Assert.All(["Hello", "parquet-mr", "", "blooms", "filters", "world"], v => Assert.False(filter.MightContain(Encoding.UTF8.GetBytes(v)), v));
        Assert.Equal(0, Enumerable.Range(0, 1000).Count(i => filter.MightContain(Encoding.UTF8.GetBytes($"absent-{i}"))));

        // Each value lands in the block parquet-cpp's CompatibilityTest expects, and rebuilding reproduces the bitset.
        var rebuilt = SplitBlockBloomFilter.FromLegacy([.. data.AsSpan(0, 12), .. new byte[1024]]);
        foreach (var v in inserted)
        {
            rebuilt.Insert(rebuilt.Hash(Encoding.UTF8.GetBytes(v)));
        }

        Assert.Equal(data.AsSpan(12).ToArray(), rebuilt.ToBitset());
        Assert.Equal([26, 9, 12, 28], inserted.Select(v => (int)((Murmur3.Hash64(Encoding.UTF8.GetBytes(v), Murmur3.LegacyBloomSeed) >> 32) & 31)));

        // A filter in the current format is not mistaken for the legacy one and vice versa.
        Assert.Null(SplitBlockBloomFilter.LegacyBitsetLength(File.ReadAllBytes(Feature("bloom_filter.xxhash.bin"))));
    }

    [Fact]
    public void Murmur3KnownValues()
    {
        // MurmurHash3_x64_128 with seed 0, first half (h1), as smhasher / mmh3 compute it.
        Assert.Equal(0UL, Murmur3.Hash64([], 0));
        Assert.Equal(0xCBD8A7B341BD9B02UL, Murmur3.Hash64("hello"u8, 0));
        Assert.Equal(0xE34BBC7BBC071B6CUL, Murmur3.Hash64("The quick brown fox jumps over the lazy dog"u8, 0));
    }

    /// <summary>
    /// Column chunks whose bloom filter is in the pre-release format skip row groups for Equal and In: the file's
    /// bloom filters are replaced by Murmur3 filters of the same values (as a pre-release writer stored them).
    /// </summary>
    [Fact]
    public void PreReleaseBloomFiltersSkipRowGroups()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Required(2, "s", IcebergTypes.String));
        var rows = Enumerable.Range(0, 3000).Select(i => (long)((i * 7919) % 3000)).Select(v => new Record(schema, v, $"v{v:D4}")).ToList();
        var written = TestIO.Write(schema, rows, new Dictionary<string, string>
        {
            [ParquetFormat.BloomFilterEnabledPrefix + "id"] = "true",
            [ParquetFormat.BloomFilterEnabledPrefix + "s"] = "true",
            [ParquetFormat.RowGroupSizeProperty] = "16000",
            [ParquetFormat.PageIndexEnabledProperty] = "false",
        }).Bytes;
        var file = WithLegacyBloomFilters(written, out var groupOf);
        Assert.True(groupOf.Values.Distinct().Count() >= 3, "the file needs several row groups");

        using (var s = new MemoryStream(file))
        {
            var reader = ParquetFileReader.Open(s);
            using var files = new FileSources(reader, null);
            Assert.True(reader.ReadBloomFilter(0, 1, files)!.IsLegacy);
        }

        // Statistics cannot help: every row group spans (almost) the whole range of values.
        foreach (var v in new long[] { 0, 1234, 2999 })
        {
            var byString = Filter(file, schema, Expr.Equal("s", $"v{v:D4}"));
            Assert.Contains(byString, r => (long)r.Row[0]! == v);
            Assert.All(byString, r => Assert.Equal(groupOf[v], groupOf[(long)r.Row[0]!]));
            var byId = Filter(file, schema, Expr.Equal("id", v));
            Assert.All(byId, r => Assert.Equal(groupOf[v], groupOf[(long)r.Row[0]!]));
        }

        Assert.Empty(Filter(file, schema, Expr.Equal("s", "v1234x")));
        Assert.Empty(Filter(file, schema, Expr.In("s", "v0001a", "v0002a")));
        var both = Filter(file, schema, Expr.In("id", 7L, 2998L));
        Assert.Equal(new[] { groupOf[7], groupOf[2998] }.Distinct().Order(), both.Select(r => groupOf[(long)r.Row[0]!]).Distinct().Order());
    }

    private const int LegacyBytes = 16384;

    /// <summary>Replaces every bloom filter of a file with a pre-release Murmur3 filter of the chunk's values.</summary>
    private static byte[] WithLegacyBloomFilters(byte[] file, out Dictionary<long, int> groupOf)
    {
        FileMetaData meta;
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Required(2, "s", IcebergTypes.String));
        var values = TestIO.Read(file, schema);
        groupOf = [];
        var footerLength = BitConverter.ToInt32(file, file.Length - 8);
        var footerStart = file.Length - 8 - footerLength;
        meta = FileMetaData.Read(new CompactReader(file, footerStart, footerLength));
        var body = new List<byte>(file.AsSpan(0, footerStart).ToArray());
        long first = 0;
        for (var g = 0; g < meta.RowGroups.Count; g++)
        {
            var group = meta.RowGroups[g];
            var rows = values.Skip((int)first).Take((int)group.NumRows).Select(r => r.Row).ToList();
            first += group.NumRows;
            foreach (var row in rows)
            {
                groupOf[(long)row[0]!] = g;
            }

            for (var c = 0; c < 2; c++)
            {
                // 16 KiB, a power of two as parquet-mr allocated, keeps false positives negligible for these values.
                var filter = SplitBlockBloomFilter.FromLegacy([.. BitConverter.GetBytes(LegacyBytes), .. new byte[8], .. new byte[LegacyBytes]]);
                foreach (var row in rows)
                {
                    filter.Insert(filter.Hash(c == 0 ? BitConverter.GetBytes((long)row[0]!) : Encoding.UTF8.GetBytes((string)row[1]!)));
                }

                var column = group.Columns[c].MetaData!;
                Assert.NotNull(column.BloomFilterOffset);
                column.BloomFilterOffset = body.Count;
                byte[] legacy = [.. BitConverter.GetBytes(LegacyBytes), .. new byte[8], .. filter.ToBitset()];
                column.BloomFilterLength = legacy.Length;
                body.AddRange(legacy);
            }
        }

        var footer = meta.Serialize();
        return [.. body, .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8];
    }

    [Fact]
    public void LongValuesHashLikeArrow()
    {
        // Arrow hashed these 33..230-byte strings; our xxHash64 must find every one in its filter.
        var path = Feature("bloom_long_strings.parquet");
        var expected = JsonNode.Parse(File.ReadAllText(path + ".expected.json"))!;
        var values = expected["rows"]!.AsArray().Select(r => r!["long_text"]!.GetValue<string>()).ToList();
        using var s = File.OpenRead(path);
        var reader = ParquetFileReader.Open(s);
        using var files = new FileSources(reader, null);
        var bloom = reader.ReadBloomFilter(0, 0, files)!;
        Assert.All(values, v => Assert.True(bloom.MightContain(Encoding.UTF8.GetBytes(v))));
        Assert.True(values.Count(v => bloom.MightContain(Encoding.UTF8.GetBytes(v + "?"))) < 100);
    }

    [Fact]
    public void XxHash64KnownValues()
    {
        Assert.Equal(0xEF46DB3751D8E999UL, XxHash64.Hash([]));
        Assert.Equal(0x44BC2CF5AD770999UL, XxHash64.Hash("abc"u8));
    }

    [Theory]
    [InlineData("data_index_bloom_encoding_stats.parquet")]
    [InlineData("data_index_bloom_encoding_with_length.parquet")]
    public void ReadsParquetMrBloomFilters(string file)
    {
        var bytes = File.ReadAllBytes(Fixtures.Path("corpus", file));
        using var s = new MemoryStream(bytes);
        var schema = ParquetFormat.InferSchema(s);
        var column = schema.Columns[0].Name;
        var values = TestIO.Read(bytes, schema).Select(r => (string?)r.Row[0]).OfType<string>().ToList();
        Assert.NotEmpty(values);

        s.Position = 0;
        var reader = ParquetFileReader.Open(s);
        TypeMapping.AssignIds(reader.Schema, null, schema);
        using var files = new FileSources(reader, null);
        var bloom = reader.ReadBloomFilter(0, 0, files)!;
        Assert.All(values, v => Assert.True(bloom.MightContain(Encoding.UTF8.GetBytes(v))));

        // An absent value inside the min/max range is ruled out by the bloom filter alone.
        var absent = values.Min(StringComparer.Ordinal) + "zz-not-there";
        Assert.Empty(Filter(bytes, schema, Expr.Equal(column, absent)));
        Assert.Contains(Filter(bytes, schema, Expr.Equal(column, values[0])), r => (string?)r.Row[0] == values[0]);
        Assert.NotEmpty(Filter(bytes, schema, Expr.In(column, absent, values[^1])));
    }

    [Fact]
    public void ReadsPyArrowBloomFiltersAndMatchesTheirBitsets()
    {
        var path = Feature("bloom.parquet");
        var expected = JsonNode.Parse(File.ReadAllText(path + ".expected.json"))!;
        var schema = Schema.FromJson(expected["schema"]);
        var bytes = File.ReadAllBytes(path);
        Assert.Empty(Filter(bytes, schema, Expr.Equal("id", 123_456L)));
        Assert.Empty(Filter(bytes, schema, Expr.Equal("name", "name-0042x")));
        Assert.Empty(Filter(bytes, schema, Expr.Equal("score", 0.3)));
        Assert.Empty(Filter(bytes, schema, Expr.Equal("code", new byte[] { 9, 9, 9, 9 })));
        Assert.Empty(Filter(bytes, schema, Expr.Equal("nested.a", 4242)));
        Assert.Equal(2500, Filter(bytes, schema, Expr.Equal("id", 4321L)).Count);
        Assert.Equal(2500, Filter(bytes, schema, Expr.Equal("score", 0.5)).Count);
        Assert.Equal(5000, Filter(bytes, schema, Expr.Equal("nested.a", 42)).Count);

        // Same values, same NDV and FPP: our bitset is byte-identical to Arrow's.
        var idSchema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long));
        var ours = TestIO.Write(idSchema, Enumerable.Range(0, 2500).Select(i => new Record(idSchema, (long)i)), new Dictionary<string, string>
        {
            [ParquetFormat.BloomFilterEnabledPrefix + "id"] = "true",
            [ParquetFormat.BloomFilterFppPrefix + "id"] = "0.01",
            // Arrow sizes the filter for min(NDV, rows in the row group) = 2500 values.
            ["write.parquet.bloom-filter-ndv.column.id"] = "2500",
        });
        Assert.Equal(BloomBitset(bytes, 0, 0), BloomBitset(ours.Bytes, 0, 0));
    }

    private static byte[] BloomBitset(byte[] file, int rowGroup, int column)
    {
        using var s = new MemoryStream(file);
        var reader = ParquetFileReader.Open(s);
        using var files = new FileSources(reader, null);
        return reader.ReadBloomFilter(rowGroup, column, files)!.ToBitset();
    }

    [Fact]
    public void WritesBloomFiltersPerTableProperties()
    {
        var rows = SortedRows(4000);
        var file = TestIO.Write(Sorted, rows, new Dictionary<string, string>
        {
            [ParquetFormat.BloomFilterEnabledPrefix + "id"] = "true",
            [ParquetFormat.BloomFilterEnabledPrefix + "name"] = "true",
            [ParquetFormat.BloomFilterFppPrefix + "name"] = "0.001",
            [ParquetFormat.BloomFilterEnabledPrefix + "nested.a"] = "true",
            [ParquetFormat.BloomFilterEnabledPrefix + "uuid"] = "true",
            [ParquetFormat.BloomFilterEnabledPrefix + "code"] = "true",
        });
        using (var s = new MemoryStream(file.Bytes))
        {
            var reader = ParquetFileReader.Open(s);
            var metas = Enumerable.Range(0, reader.Schema.Leaves.Count).Select(c => reader.GetColumnMeta(0, c)).ToList();
            Assert.NotNull(metas[0].BloomFilterOffset);
            Assert.NotNull(metas[0].BloomFilterLength);
            Assert.Null(metas[2].BloomFilterOffset);
            using var files = new FileSources(reader, null);
            Assert.Equal(SplitBlockBloomFilter.OptimalBytes(4000, 0.01, 1 << 20), reader.ReadBloomFilter(0, 0, files)!.NumBytes);
            Assert.Equal(SplitBlockBloomFilter.OptimalBytes(3920, 0.001, 1 << 20), reader.ReadBloomFilter(0, 1, files)!.NumBytes);
        }

        // write.parquet.bloom-filter-max-bytes caps the size.
        var capped = TestIO.Write(Sorted, rows, new Dictionary<string, string>
        {
            [ParquetFormat.BloomFilterEnabledPrefix + "id"] = "true",
            [ParquetFormat.BloomFilterMaxBytesProperty] = "2048",
        });
        using (var s = new MemoryStream(capped.Bytes))
        {
            var reader = ParquetFileReader.Open(s);
            using var files = new FileSources(reader, null);
            Assert.Equal(2048, reader.ReadBloomFilter(0, 0, files)!.NumBytes);
        }

        // Inside min/max but absent: only the bloom filters can skip.
        Assert.Empty(Filter(file.Bytes, Sorted, Expr.Equal("name", "name-000001-xxé")));
        Assert.Empty(Filter(file.Bytes, Sorted, Expr.In("id", 4001L, -1L)));
        Assert.Empty(Filter(file.Bytes, Sorted, Expr.Equal("nested.a", 1001)));
        Assert.Empty(Filter(file.Bytes, Sorted, Expr.Equal("uuid", new Guid(77777, 0, 0, new byte[8]))));
        Assert.Empty(Filter(file.Bytes, Sorted, Expr.Equal("code", new byte[] { 0, 0, 0xFF, 0xFF })));
        Assert.Contains(Filter(file.Bytes, Sorted, Expr.Equal("name", (string)rows[2345]["name"]!)), r => r.Position == 2345);
        Assert.Contains(Filter(file.Bytes, Sorted, Expr.Equal("uuid", new Guid(77, 0, 0, new byte[8]))), r => r.Position == 77);

        // A promoted projection (int column read as long) converts literals before probing.
        var promoted = new Schema(NestedField.Optional(5, "nested", new StructType(NestedField.Optional(6, "a", IcebergTypes.Long))));
        Assert.Empty(Filter(file.Bytes, promoted, Expr.Equal("nested.a", 5_000_000_000L)));
        Assert.Empty(Filter(file.Bytes, promoted, Expr.Equal("nested.a", 1001L)));
        Assert.NotEmpty(Filter(file.Bytes, promoted, Expr.Equal("nested.a", 999L)));
    }

    // ---------------------------------------------------------------- external column chunks

    [Fact]
    public void ReadsColumnChunksFromRelatedFiles()
    {
        var dir = Feature("external");
        var expected = JsonNode.Parse(File.ReadAllText(Path.Combine(dir, "_metadata.expected.json")))!;
        var schema = Schema.FromJson(expected["schema"]);
        var opened = new List<string>();
        using var input = File.OpenRead(Path.Combine(dir, "_metadata"));
        var rows = ParquetFormat.Instance.Read(input, schema, new ReadOptions
        {
            OpenRelatedFile = p =>
            {
                opened.Add(p);
                return File.OpenRead(Path.Combine(dir, p));
            },
        }).ToList();
        var expectedRows = expected["rows"]!.AsArray();
        Assert.Equal(expectedRows.Count, rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.Equal(i, rows[i].Position);
            Assert.True(Canonical.Diff(expectedRows[i], Canonical.Row(rows[i].Row)) is null);
        }

        Assert.Equal(["part-0.parquet", "part-1.parquet"], opened);

        using var again = File.OpenRead(Path.Combine(dir, "_metadata"));
        var e = Assert.Throws<ParquetException>(() => ParquetFormat.Instance.Read(again, schema, ReadOptions.Default).ToList());
        Assert.Contains("OpenRelatedFile", e.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- legacy (deprecated) statistics

    private static SchemaNode Leaf(PhysicalType type, LogicalType? logical = null, ConvertedType? converted = null, int length = 0)
    {
        var root = new SchemaNode(new SchemaElement { Name = "root", NumChildren = 1 }, null, false);
        return new SchemaNode(new SchemaElement
        {
            Name = "c", Type = type, RepetitionType = Repetition.Optional, LogicalType = logical, ConvertedType = converted,
            TypeLength = length > 0 ? length : null, Precision = converted == ConvertedType.Decimal ? 9 : null, Scale = converted == ConvertedType.Decimal ? 2 : null,
        }, root, true);
    }

    [Theory]
    [InlineData(null, 6, true)]
    [InlineData("parquet-mr version 1.7.0 (build abc)", 6, true)]
    [InlineData("parquet-mr version 1.8.0 (build abc)", 6, false)]
    [InlineData("parquet-mr version 1.12.3 (build abc)", 7, false)]
    [InlineData("parquet-mr version", 6, true)]
    [InlineData("parquet-cpp version 1.5.1-SNAPSHOT", 6, false)]
    [InlineData("impala version 1.3.0-INTERNAL (build 8a48ddb1eff84592b3fc06bc6f51ec120e1fffc9)", 6, false)]
    [InlineData("parquet-mr version 1.2.3", 1, false)]
    public void Parquet251Rule(string? createdBy, int physicalType, bool ignored) =>
        Assert.Equal(ignored, RowGroupFilter.ShouldIgnoreLegacyStatistics(createdBy, (PhysicalType)physicalType));

    [Fact]
    public void LegacyStatisticsFollowParquetMr()
    {
        const string mr = "parquet-mr version 1.10.1 (build x)";
        (byte[] Lo, byte[] Hi)? Bounds(SchemaNode leaf, IcebergType type, byte[] min, byte[] max, string? createdBy = mr) =>
            RowGroupFilter.StatisticsBounds(leaf, type, new Statistics { Min = min, Max = max }, createdBy);

        // Doubles: signed order, so the deprecated fields are usable; NaN disables them; zeros widen.
        var dbl = Leaf(PhysicalType.Double);
        Assert.Equal(-1.5, Conversions.FromBytes(IcebergTypes.Double, Bounds(dbl, IcebergTypes.Double, BitConverter.GetBytes(-1.5), BitConverter.GetBytes(3.0))!.Value.Lo));
        Assert.Null(Bounds(dbl, IcebergTypes.Double, BitConverter.GetBytes(double.NaN), BitConverter.GetBytes(3.0)));
        Assert.Null(Bounds(dbl, IcebergTypes.Double, BitConverter.GetBytes(1.0), BitConverter.GetBytes(double.NaN)));
        var zeros = Bounds(dbl, IcebergTypes.Double, BitConverter.GetBytes(0.0), BitConverter.GetBytes(-0.0))!.Value;
        Assert.True(double.IsNegative((double)Conversions.FromBytes(IcebergTypes.Double, zeros.Lo)));
        Assert.False(double.IsNegative((double)Conversions.FromBytes(IcebergTypes.Double, zeros.Hi)));
        var flt = Leaf(PhysicalType.Float);
        Assert.Null(Bounds(flt, IcebergTypes.Float, BitConverter.GetBytes(float.NaN), BitConverter.GetBytes(1f)));
        Assert.NotNull(Bounds(flt, IcebergTypes.Float, BitConverter.GetBytes(-1f), BitConverter.GetBytes(1f)));

        // Strings sort unsigned: deprecated stats only when min == max (and not from a PARQUET-251 writer).
        var str = Leaf(PhysicalType.ByteArray, new LogicalType(LogicalKind.String));
        Assert.Null(Bounds(str, IcebergTypes.String, "a"u8.ToArray(), "b"u8.ToArray()));
        Assert.NotNull(Bounds(str, IcebergTypes.String, "a"u8.ToArray(), "a"u8.ToArray()));
        Assert.Null(Bounds(str, IcebergTypes.String, "a"u8.ToArray(), "a"u8.ToArray(), "parquet-mr version 1.6.0"));

        // Decimals sort signed.
        var dec = Leaf(PhysicalType.Int32, converted: ConvertedType.Decimal);
        Assert.NotNull(Bounds(dec, IcebergTypes.Decimal(9, 2), BitConverter.GetBytes(-5), BitConverter.GetBytes(5)));

        // Unsigned integers sort unsigned.
        var u32 = Leaf(PhysicalType.Int32, new LogicalType(LogicalKind.Integer) { BitWidth = 32, IsSigned = false });
        Assert.Null(Bounds(u32, IcebergTypes.Long, BitConverter.GetBytes(1), BitConverter.GetBytes(-1)));

        // min_value/max_value follow the column order and are used as they are.
        Assert.NotNull(RowGroupFilter.StatisticsBounds(str, IcebergTypes.String, new Statistics { MinValue = "a"u8.ToArray(), MaxValue = "b"u8.ToArray() }, null));
        Assert.Null(RowGroupFilter.StatisticsBounds(Leaf(PhysicalType.Int96), IcebergTypes.TimestampTz, new Statistics { MinValue = new byte[12], MaxValue = new byte[12] }, null));
    }

    [Fact]
    public void LegacyFloatStatisticsSkipRowGroups()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Int), NestedField.Optional(2, "d", IcebergTypes.Double));
        var rows = Enumerable.Range(0, 1000).Select(i => new Record(schema, i, i < 500 ? i * 1.0 : (double?)(i == 700 ? double.NaN : i * 1.0))).ToList();
        var file = TestIO.Write(schema, rows, new Dictionary<string, string> { [ParquetFormat.RowGroupSizeProperty] = "2000", [ParquetFormat.PageIndexEnabledProperty] = "false" });

        // Rewrite the footer as an old writer would have: deprecated min/max only.
        byte[] Legacy(Func<double, double, (double, double)> bounds)
        {
            using var s = new MemoryStream(file.Bytes);
            var reader = ParquetFileReader.Open(s);
            var meta = reader.Metadata;
            meta.CreatedBy = "parquet-mr version 1.10.0 (build x)";
            foreach (var group in meta.RowGroups)
            {
                var stats = group.Columns[1].MetaData!.Statistics!;
                var (lo, hi) = bounds(BitConverter.ToDouble(stats.MinValue), BitConverter.ToDouble(stats.MaxValue));
                stats.Min = BitConverter.GetBytes(lo);
                stats.Max = BitConverter.GetBytes(hi);
                stats.MinValue = stats.MaxValue = null;
            }

            return RewriteFooter(file.Bytes, meta);
        }

        var legacy = Legacy((lo, hi) => (lo, hi));
        Assert.True(Filter(legacy, schema, Expr.LessThan("d", 10.0)).Count < 1000);
        Assert.All(Filter(legacy, schema, Expr.LessThan("d", 10.0)), r => Assert.Equal(r.Position, (int)r.Row["id"]!));

        // NaN in the deprecated bounds (old writers): unusable.
        var nan = Legacy((lo, hi) => (lo, double.NaN));
        Assert.Equal(1000, Filter(nan, schema, Expr.LessThan("d", 10.0)).Count);
    }

    internal static byte[] RewriteFooter(byte[] file, FileMetaData metadata)
    {
        var footerLength = BitConverter.ToInt32(file, file.Length - 8);
        var body = file[..(file.Length - 8 - footerLength)];
        var footer = metadata.Serialize();
        return [.. body, .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8.ToArray()];
    }

    // ---------------------------------------------------------------- large files

    /// <summary>
    /// parquet-testing's large_string_map.brotli.parquet holds 2 GiB of column data: two rows of
    /// MAP(STRING, INT32), each one entry ("a" * 2^30 → 1), per the README's generating code. Keys of 2^30 bytes are
    /// longer than .NET's maximum string length (1,073,741,791 chars), so they read as <see cref="Utf8String"/>.
    /// </summary>
    [Fact]
    public void ReadsTwoGigabyteColumnData()
    {
        var path = Feature("large_string_map.brotli.parquet");
        using (var s = File.OpenRead(path))
        {
            var schema = ParquetFormat.InferSchema(s);
            var map = Assert.IsType<MapType>(Assert.Single(schema.Columns).Type);
            Assert.Equal(TypeId.String, map.KeyType.TypeId);
            s.Position = 0;
            var rows = ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).ToList();
            Assert.Equal([0L, 1L], rows.Select(r => r.Position));
            foreach (var (_, row) in rows)
            {
                AssertHugeKey(Assert.Single((List<KeyValuePair<object?, object?>>)row[0]!));
            }
        }

        GC.Collect();

        // Projected as binary, the same keys come back as bytes.
        var binaryKeys = new Schema(NestedField.Optional(1, "arr", new MapType(2, IcebergTypes.Binary, 3, IcebergTypes.Int, false)));
        var mapping = Mapping.NameMapping.Parse("""[{"field-id": 1, "names": ["arr"], "fields": [{"field-id": 2, "names": ["key"]}, {"field-id": 3, "names": ["value"]}]}]""");
        using (var s = File.OpenRead(path))
        {
            var rows = ParquetFormat.Instance.Read(s, binaryKeys, new ReadOptions { NameMapping = mapping }).ToList();
            Assert.Equal(2, rows.Count);
            foreach (var (_, row) in rows)
            {
                var entry = Assert.Single((List<KeyValuePair<object?, object?>>)row["arr"]!);
                var key = (byte[])entry.Key!;
                Assert.Equal(1 << 30, key.Length);
                Assert.True(key.AsSpan().IndexOfAnyExcept((byte)'a') < 0);
                Assert.Equal(1, entry.Value);
            }
        }

        GC.Collect();
    }

    private static void AssertHugeKey(KeyValuePair<object?, object?> entry)
    {
        var key = Assert.IsType<Utf8String>(entry.Key);
        Assert.Equal(1 << 30, key.ByteLength);
        Assert.Equal(new string('a', 64), key.Prefix(64));
        Assert.True(key.StartsWith("aaaa"));
        Assert.True(key.Bytes.AsSpan().IndexOfAnyExcept((byte)'a') < 0);
        Assert.Equal(1, entry.Value);
    }

    /// <summary>A string longer than .NET allows, given as a Utf8String, survives a write and a read byte for byte.</summary>
    [Fact]
    public void WritesHugeStrings()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Int), NestedField.Optional(2, "s", IcebergTypes.String));
        var tail = Encoding.UTF8.GetBytes("…the end é");
        var bytes = new byte[(1 << 30) + tail.Length];
        bytes.AsSpan(0, 1 << 30).Fill((byte)'a');
        tail.CopyTo(bytes, 1 << 30);
        var temp = Path.Combine(Path.GetTempPath(), $"iceberg-parquet-huge-{Guid.NewGuid():N}.parquet");
        try
        {
            Metrics metrics;
            using (var output = File.Create(temp))
            {
                var appender = ParquetFormat.Instance.CreateAppender(output, schema, new WriteOptions());
                appender.Add(new Record(schema, 1, new Utf8String(bytes)));
                appender.Add(new Record(schema, 2, "small"));
                appender.Close();
                metrics = appender.Metrics;
            }

            // Iceberg bounds are truncated to 16 characters; Parquet statistics over 4 KiB are left out.
            Assert.Equal(Encoding.UTF8.GetBytes(new string('a', 16)), metrics.LowerBounds![2]);
            bytes = [];
            GC.Collect();

            using var input = File.OpenRead(temp);
            var read = ParquetFormat.Instance.Read(input, schema, ReadOptions.Default).Select(r => r.Row).ToList();
            Assert.Equal(2, read.Count);
            var huge = Assert.IsType<Utf8String>(read[0][1]);
            Assert.Equal((1 << 30) + tail.Length, huge.ByteLength);
            Assert.True(huge.Bytes.AsSpan(0, 1 << 30).IndexOfAnyExcept((byte)'a') < 0);
            Assert.Equal(tail, huge.Bytes.AsSpan(1 << 30).ToArray());
            Assert.Equal("small", read[1][1]);
        }
        finally
        {
            File.Delete(temp);
            GC.Collect();
        }
    }

    /// <summary>Small Utf8String values are accepted wherever strings are, and read back as strings.</summary>
    [Fact]
    public void WritesUtf8StringValues()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Int), NestedField.Optional(2, "s", IcebergTypes.String));
        string[] texts = ["héllo wörld", "zebra", "apple", "日本語"];
        var rows = texts.Select((t, i) => new Record(schema, i, i % 2 == 0 ? new Utf8String(Encoding.UTF8.GetBytes(t)) : t)).ToList();
        var file = TestIO.Write(schema, rows, new Dictionary<string, string> { [ParquetFormat.BloomFilterEnabledPrefix + "s"] = "true" });
        Assert.Equal(texts, TestIO.Read(file.Bytes, schema).Select(r => (string)r.Row[1]!));
        Assert.Equal(Encoding.UTF8.GetBytes("apple"), file.Metrics.LowerBounds![2]);
        Assert.Equal(Encoding.UTF8.GetBytes("日本語"), file.Metrics.UpperBounds![2]);

        using (var s = new MemoryStream(file.Bytes))
        {
            var stats = ParquetFileReader.Open(s).Metadata.RowGroups[0].Columns[1].MetaData!.Statistics!;
            Assert.Equal(Encoding.UTF8.GetBytes("apple"), stats.MinValue);
            Assert.Equal(Encoding.UTF8.GetBytes("日本語"), stats.MaxValue);
        }

        // One row group: present values keep it, an absent one inside the statistics range is ruled out by the bloom filter.
        Assert.Equal(4, Filter(file.Bytes, schema, Expr.Equal("s", "héllo wörld")).Count);
        Assert.Equal(4, Filter(file.Bytes, schema, Expr.Equal("s", new Utf8String(Encoding.UTF8.GetBytes("zebra")))).Count);
        Assert.Empty(Filter(file.Bytes, schema, Expr.Equal("s", "héllo world")));
        Assert.Empty(Filter(file.Bytes, schema, Expr.Equal("s", new Utf8String(Encoding.UTF8.GetBytes("héllo world")))));
    }

    /// <summary>A file whose column data starts beyond 3 GiB, served by a stream that never stores the gap.</summary>
    [Fact]
    public void ReadsFilesLargerThanTwoGigabytesFromSeekableStreams()
    {
        var rows = SampleData.Rows(200);
        var original = TestIO.Write(SampleData.AllTypes, rows, new Dictionary<string, string>
        {
            [ParquetFormat.RowGroupSizeProperty] = "20000",
            [ParquetFormat.PageIndexEnabledProperty] = "false",
        }).Bytes;
        const long shift = 3L * 1024 * 1024 * 1024;
        FileMetaData meta;
        using (var s = new MemoryStream(original))
        {
            meta = ParquetFileReader.Open(s).Metadata;
        }

        foreach (var group in meta.RowGroups)
        {
            group.FileOffset += shift;
            foreach (var chunk in group.Columns)
            {
                chunk.FileOffset += shift;
                chunk.MetaData!.DataPageOffset += shift;
                chunk.MetaData.DictionaryPageOffset += shift;
            }
        }

        var footerLength = BitConverter.ToInt32(original, original.Length - 8);
        var body = original[4..(original.Length - 8 - footerLength)];
        var footer = meta.Serialize();
        using var stream = new GapStream("PAR1"u8.ToArray(), shift, [.. body, .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8.ToArray()]);
        Assert.True(stream.Length > shift);
        var read = ParquetFormat.Instance.Read(stream, SampleData.AllTypes, ReadOptions.Default).Select(r => r.Row).ToList();
        Assert.Equal(rows, read);
        Assert.True(stream.BytesRead < 4 * original.Length, $"read {stream.BytesRead} bytes of a {original.Length}-byte payload");
        Assert.Equal(meta.RowGroups.Select(g => g.Columns[0].MetaData!.StartOffset), ParquetFormat.SplitOffsets(stream));
    }

    /// <summary>A read-only stream: a prefix, then <c>gap</c> zero bytes that are never stored, then the payload.</summary>
    private sealed class GapStream(byte[] prefix, long gap, byte[] payload) : Stream
    {
        private long _position;

        public long BytesRead { get; private set; }
        public override bool CanRead => true;
        public override bool CanSeek => true;
        public override bool CanWrite => false;
        public override long Length => prefix.Length + gap + payload.Length;

        public override long Position
        {
            get => _position;
            set => _position = value;
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var n = (int)Math.Min(count, Math.Max(0, Length - _position));
            for (var i = 0; i < n; i++)
            {
                var p = _position + i;
                buffer[offset + i] = p < prefix.Length ? prefix[p] : p < prefix.Length + gap ? (byte)0 : payload[p - prefix.Length - gap];
            }

            _position += n;
            BytesRead += n;
            return n;
        }

        public override long Seek(long offset, SeekOrigin origin) => _position = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => _position + offset,
            _ => Length + offset,
        };

        public override void Flush() { }
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
