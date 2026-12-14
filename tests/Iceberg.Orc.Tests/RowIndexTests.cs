using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>Row indexes: written positions and statistics, seeking to row groups, and row-group skipping.</summary>
public class RowIndexTests
{
    private static List<(long Position, Record Row)> ReadWith(byte[] file, Schema schema, OrcReadSettings settings, ReadOptions? options = null) =>
        OrcFormat.Instance.ReadCore(new MemoryStream(file), schema, options ?? ReadOptions.Default, settings).ToList();

    private static void AssertSubset(Schema schema, List<(long Position, Record Row)> all, List<(long Position, Record Row)> subset)
    {
        var byPosition = all.ToDictionary(r => r.Position, r => Canonical.Row(schema.AsStruct, r.Row));
        foreach (var (position, row) in subset)
        {
            Assert.True(byPosition.TryGetValue(position, out var expected), $"unexpected position {position}");
            Assert.Equal(expected, Canonical.Row(schema.AsStruct, row));
        }
    }

    public static TheoryData<string, int> Layouts() => new()
    {
        { "none", 262144 },
        { "zlib", 262144 },
        { "zstd", 777 }, // tiny compression blocks: row groups start inside compression chunks
        { "snappy", 4096 },
    };

    [Theory]
    [MemberData(nameof(Layouts))]
    public void SeekingToRowGroupsReturnsTheSameRows(string codec, int blockSize)
    {
        var rows = SampleData.AllTypesRows(2300, seed: 11);
        var props = new Dictionary<string, string>
        {
            ["write.orc.compression-codec"] = codec,
            ["write.orc.compression-block-size"] = blockSize.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["write.orc.row-index-stride"] = "100",
            ["write.orc.stripe-size-bytes"] = "300000",
        };
        var (bytes, _, splits) = OrcTestUtil.Write(SampleData.AllTypes, rows, props);
        Assert.True(splits!.Count > 1);
        var all = OrcTestUtil.ReadAll(bytes, SampleData.AllTypes);

        foreach (var pattern in new Func<int, int, bool>[] { (_, g) => g % 2 == 1, (_, g) => g % 5 == 3, (s, g) => s == 1 && g > 2 })
        {
            var trace = new OrcReadTrace();
            var subset = ReadWith(bytes, SampleData.AllTypes, new OrcReadSettings { RowGroupSelector = pattern, Trace = trace });
            Assert.NotEmpty(trace.Seeks);
            Assert.NotEmpty(subset);
            AssertSubset(SampleData.AllTypes, all, subset);
            var file = OrcFileReader.Open(new MemoryStream(bytes));
            var expectedCount = 0L;
            for (var s = 0; s < file.Footer.Stripes.Count; s++)
            {
                var stripeRows = (long)file.Footer.Stripes[s].NumberOfRows;
                for (var g = 0; g * 100L < stripeRows; g++)
                {
                    if (pattern(s, g))
                    {
                        expectedCount += Math.Min(100, stripeRows - (g * 100L));
                    }
                }
            }

            Assert.Equal(expectedCount, subset.Count);
        }
    }

    [Fact]
    public void WrittenIndexHasOneEntryPerRowGroupWithStatistics()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Optional(2, "s", IcebergTypes.String));
        var rows = Enumerable.Range(0, 1050).Select(i => new Record(schema, (long)i, i % 10 == 0 ? null : $"v{i % 7}")).ToList();
        var bytes = OrcTestUtil.Write(schema, rows, new Dictionary<string, string> { ["write.orc.row-index-stride"] = "100" }).Bytes;
        var file = OrcFileReader.Open(new MemoryStream(bytes));
        Assert.Equal(100u, file.Footer.RowIndexStride);
        var stripe = file.OpenStripe(0);
        var root = stripe.RowIndex(0)!;
        var ids = stripe.RowIndex(1)!;
        var strings = stripe.RowIndex(2)!;
        Assert.Equal(11, ids.Count);
        Assert.Equal(11, root.Count);
        Assert.Equal(50UL, root[^1].Statistics!.NumberOfValues);
        Assert.Equal((300L, 399L), (ids[3].Statistics!.Int!.Minimum!.Value, ids[3].Statistics!.Int!.Maximum!.Value));
        Assert.True(strings[0].Statistics!.HasNull);
        Assert.Equal(90UL, strings[0].Statistics!.NumberOfValues);
        Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(2).Kind);
    }

    [Fact]
    public void FilterSkipsRowGroupsInsideStripes()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Optional(2, "ts", IcebergTypes.TimestampTz));
        var rows = Enumerable.Range(0, 5000).Select(i => new Record(schema, (long)i, 1_700_000_000_000_000L + (i * 1_000_000L))).ToList();
        var bytes = OrcTestUtil.Write(schema, rows, new Dictionary<string, string> { ["write.orc.row-index-stride"] = "500" }).Bytes;
        Assert.Single(OrcFileReader.Open(new MemoryStream(bytes)).Footer.Stripes);

        var trace = new OrcReadTrace();
        var filter = Binder.Bind(schema, Expr.And(Expr.GreaterThanOrEqual("id", 1200L), Expr.LessThan("id", 1300L)));
        var read = ReadWith(bytes, schema, new OrcReadSettings { Trace = trace }, new ReadOptions { Filter = filter });
        Assert.Equal(500, read.Count);
        Assert.All(read, r => Assert.Equal(r.Position, (long)r.Row[0]!));
        Assert.Equal(1000, read[0].Position);
        Assert.Equal(9, trace.SkippedRowGroups.Count);

        // Timestamp statistics (minimumUtc/maximumUtc) prune too.
        var tsFilter = Binder.Bind(schema, Expr.GreaterThan("ts", "2023-11-14T23:28:20+00:00")); // row 4500
        var late = ReadWith(bytes, schema, new OrcReadSettings(), new ReadOptions { Filter = tsFilter });
        Assert.Equal(Enumerable.Range(4500, 500).Select(i => (long)i), late.Select(r => r.Position));
    }

    public static TheoryData<string> IndexedCorpusFiles()
    {
        var data = new TheoryData<string>();
        foreach (var path in Directory.GetFiles(Fixtures.Corpus, "*.orc").Order(StringComparer.Ordinal))
        {
            try
            {
                using var stream = File.OpenRead(path);
                var file = OrcFileReader.Open(stream);
                if (file.Footer.RowIndexStride > 0 && file.Schema.Kind == OrcTypeKind.Struct
                    && file.Footer.Stripes.Any(s => s.NumberOfRows > file.Footer.RowIndexStride)
                    && File.Exists(Path.ChangeExtension(path, ".expected")))
                {
                    data.Add(Path.GetFileName(path));
                }
            }
            catch (NotSupportedException)
            {
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(IndexedCorpusFiles))]
    public void SeeksWithOtherWritersRowIndexes(string name)
    {
        // Java, C++ and Go writers' positions must land on the same values as a sequential read.
        var path = Fixtures.CorpusFile(name);
        var expected = ExpectedFile.Load(Path.ChangeExtension(path, ".expected"));
        Schema schema;
        using (var stream = File.OpenRead(path))
        {
            var inferred = OrcSchemaConversion.ToIcebergSchema(OrcFileReader.Open(stream).Schema, skipUnsupported: true);
            schema = new Schema(0, inferred.Columns.Where(c => !expected.Skipped.Contains(c.Name)));
        }

        var bytes = File.ReadAllBytes(path);
        var all = OrcTestUtil.ReadAll(bytes, schema);
        var trace = new OrcReadTrace();
        var subset = ReadWith(bytes, schema, new OrcReadSettings { RowGroupSelector = (s, g) => g % 2 == 1, Trace = trace });
        Assert.NotEmpty(trace.Seeks);
        AssertSubset(schema, all, subset);
    }
}
