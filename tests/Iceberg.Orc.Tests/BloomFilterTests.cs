using System.Text;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>Bloom filters: ORC Java-compatible hashing, other writers' filters, writing, and row-group skipping.</summary>
public class BloomFilterTests
{
    [Theory]
    // Reference values from ORC Java 2.3.1 (org.apache.orc.util.Murmur3.hash64).
    [InlineData("", 8404154273843829576L)]
    [InlineData("a", -2460741455279943289L)]
    [InlineData("hello", 4118559451821261121L)]
    [InlineData("abcdefgh", 729624805048849005L)]
    [InlineData("abcdefghi", 3101789324417447593L)]
    [InlineData("héllo wörld ✓", -1540559341319788545L)]
    [InlineData("0123456789abcdefXYZ", -8747431409471075530L)]
    public void Murmur3MatchesOrcJava(string text, long expected) =>
        Assert.Equal(expected, OrcBloomFilter.Murmur3Hash64(Encoding.UTF8.GetBytes(text)));

    [Theory]
    // Reference values from ORC Java 2.3.1 (BloomFilter.getLongHash).
    [InlineData(0L, 0L)]
    [InlineData(1L, 6614235796240398542L)]
    [InlineData(-1L, 6614246905173314819L)]
    [InlineData(42L, 1098236396662648698L)]
    [InlineData(long.MaxValue, -9102528624353286089L)]
    [InlineData(long.MinValue, 4316648529147585864L)]
    [InlineData(1700000000123L, -780439430849039776L)]
    public void LongHashMatchesOrcJava(long value, long expected) => Assert.Equal(expected, OrcBloomFilter.LongHash(value));

    [Fact]
    public void SizingAndBitsMatchOrcJava()
    {
        var bf = new OrcBloomFilter(10_000, 0.05);
        Assert.Equal(4, bf.NumHashFunctions);
        bf.AddLong(42);
        bf.AddBytes("hello"u8);
        bf.AddDouble(1.5);
        var bits = bf.ToProto().Utf8Bitset!;
        Assert.Equal(62400 / 8, bits.Length);
        long digest = 0;
        for (var i = 0; i < bits.Length; i += 8)
        {
            digest = unchecked((digest * 31) + System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(bits.AsSpan(i)));
        }

        Assert.Equal(6166007184355129790L, digest); // same bit set as ORC Java's BloomFilterUtf8
        Assert.Equal(7, new OrcBloomFilter(100, 0.01).NumHashFunctions);
        Assert.True(bf.TestLong(42) && bf.TestBytes("hello"u8) && bf.TestDouble(1.5));
        Assert.False(bf.TestLong(43) && bf.TestBytes("world"u8) && bf.TestDouble(2.5));
    }

    public static TheoryData<string> BloomCorpusFiles()
    {
        var data = new TheoryData<string>();
        foreach (var path in Directory.GetFiles(Fixtures.Corpus, "*.orc").Order(StringComparer.Ordinal))
        {
            try
            {
                using var stream = File.OpenRead(path);
                var file = OrcFileReader.Open(stream);
                if (file.Footer.Stripes.Count > 0 && file.OpenStripe(0).Footer.Streams.Any(s => s.Kind is OrcStreamKind.BloomFilter or OrcStreamKind.BloomFilterUtf8))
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
    [MemberData(nameof(BloomCorpusFiles))]
    public void EveryValueIsInItsRowGroupsBloomFilter(string name)
    {
        // Validates hashing against the Java, C++ and Go writers' filters: no value may be reported absent.
        var path = Fixtures.CorpusFile(name);
        var bytes = File.ReadAllBytes(path);
        var file = OrcFileReader.Open(new MemoryStream(bytes));
        if (name.Contains("bad_bloom", StringComparison.Ordinal))
        {
            Assert.True(file.HasBadBloomFilters); // C++ 1.6.0 wrote filters ORC Java ignores
            return;
        }

        Assert.False(file.HasBadBloomFilters);
        var schema = OrcSchemaConversion.ToIcebergSchema(file.Schema, skipUnsupported: true);
        var rows = OrcTestUtil.ReadAll(bytes, schema);
        var stride = (int)file.Footer.RowIndexStride;
        var checkedValues = 0;
        var legacy = false;
        long stripeStart = 0;
        for (var s = 0; s < file.Footer.Stripes.Count; s++)
        {
            var stripe = file.OpenStripe(s);
            for (var f = 0; f < file.Schema.Children.Count; f++)
            {
                var column = file.Schema.Children[f];
                var field = schema.AsStruct.Fields.FirstOrDefault(x => x.Name == file.Schema.FieldNames[f]);
                if (field is null || !field.Type.IsPrimitive || stripe.BloomFilters(column.Id) is not { } blooms)
                {
                    continue;
                }

                var position = schema.AsStruct.Fields.ToList().IndexOf(field);
                var decimal64 = column.Kind == OrcTypeKind.Decimal && !stripe.Has(column.Id, OrcStreamKind.Secondary);
                for (var r = 0L; r < (long)stripe.Info.NumberOfRows; r++)
                {
                    var value = rows[(int)(stripeStart + r)].Row[position];
                    if (value is null || value is double d && double.IsNaN(d) || value is float x && float.IsNaN(x))
                    {
                        continue;
                    }

                    if (OrcBloomFilter.FromProto(blooms.Filters[(int)(r / stride)]) is not { } bloom)
                    {
                        legacy = true; // pre-release Hive layout, ignored by the reader
                        continue;
                    }

                    Assert.True(StripeFilter.MightContain(bloom, column, field.Type, value, decimal64),
                        $"{name}: stripe {s} row {r} column {field.Name} value {value} missing from its bloom filter ({blooms.Kind})");
                    checkedValues++;
                }
            }

            stripeStart += (long)stripe.Info.NumberOfRows;
        }

        Assert.True(checkedValues > 0 || legacy);
    }

    internal static readonly Schema BloomFilterSchema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "name", IcebergTypes.String),
        NestedField.Optional(3, "amount", IcebergTypes.Decimal(10, 2)),
        NestedField.Optional(4, "score", IcebergTypes.Double),
        NestedField.Optional(5, "ts", IcebergTypes.Timestamp),
        NestedField.Optional(6, "day", IcebergTypes.Date),
        NestedField.Optional(7, "uid", IcebergTypes.Uuid),
        NestedField.Optional(8, "plain", IcebergTypes.String));

    internal static List<Record> BloomRows(int count) => Enumerable.Range(0, count).Select(i => new Record(BloomFilterSchema,
        (long)i,
        i % 13 == 0 ? null : $"name-{(i * 7919) % count}",
        new IcebergDecimal((i * 37) % 100_000, 2),
        (i % 97) + 0.5,
        1_600_000_000_000_000L + ((i * 7919L) % count * 1_000_000L),
        18_000 + ((i * 31) % 3000),
        new Guid([.. BitConverter.GetBytes(i * 7919L), .. "uuid-tag"u8], bigEndian: true),
        $"plain-{(i * 7919) % count}")).ToList();

    internal static Dictionary<string, string> BloomProperties => new()
    {
        ["write.orc.row-index-stride"] = "250",
        ["write.orc.bloom.filter.columns"] = "id, name, amount, score, ts, day, uid",
        ["write.orc.bloom.filter.fpp"] = "0.01",
    };

    [Fact]
    public void WriterCreatesUtf8BloomFiltersForTheConfiguredColumns()
    {
        var rows = BloomRows(3000);
        var bytes = OrcTestUtil.Write(BloomFilterSchema, rows, BloomProperties).Bytes;
        var file = OrcFileReader.Open(new MemoryStream(bytes));
        var stripe = file.OpenStripe(0);
        for (var column = 1; column <= 7; column++)
        {
            var blooms = stripe.BloomFilters(column);
            Assert.NotNull(blooms);
            Assert.Equal(OrcStreamKind.BloomFilterUtf8, blooms!.Value.Kind);
            Assert.Equal(12, blooms.Value.Filters.Count);
            Assert.Equal(1u, stripe.Encoding(column).BloomEncoding);
        }

        Assert.Null(stripe.BloomFilters(8));

        // Every value tests positive in its own row group's filter.
        for (var r = 0; r < rows.Count; r++)
        {
            for (var f = 0; f < 7; f++)
            {
                if (rows[r][f] is not { } value)
                {
                    continue;
                }

                var bloom = OrcBloomFilter.FromProto(stripe.BloomFilters(f + 1)!.Value.Filters[r / 250])!;
                Assert.True(StripeFilter.MightContain(bloom, file.Schema.Children[f], BloomFilterSchema.Columns[f].Type, value, false));
            }
        }
    }

    [Fact]
    public void EqualAndInPredicatesSkipRowGroupsByBloomFilter()
    {
        var rows = BloomRows(3000);
        var bytes = OrcTestUtil.Write(BloomFilterSchema, rows, BloomProperties).Bytes;

        List<(long Position, Record Row)> Query(Expression expr, out OrcReadTrace trace)
        {
            var t = new OrcReadTrace();
            trace = t;
            return OrcFormat.Instance.ReadCore(new MemoryStream(bytes), BloomFilterSchema, new ReadOptions { Filter = Binder.Bind(BloomFilterSchema, expr) },
                new OrcReadSettings { Trace = t }).ToList();
        }

        // name values are scattered, so min/max cannot prune; bloom filters can.
        var target = (string)rows[1234][1]!;
        var hits = Query(Expr.Equal("name", target), out var trace);
        Assert.Contains(hits, h => h.Position == 1234);
        Assert.True(trace.SkippedRowGroups.Count >= 9, $"skipped {trace.SkippedRowGroups.Count} of 12 row groups");

        // The same on the un-filtered column reads everything.
        var plain = Query(Expr.Equal("plain", (string)rows[1234][7]!), out var plainTrace);
        Assert.Equal(3000, plain.Count);
        Assert.Empty(plainTrace.SkippedRowGroups);

        // Absent values inside the min/max range: In over several columns' types.
        Assert.Empty(Query(Expr.Equal("name", "name-absent"), out _));
        Assert.Empty(Query(Expr.In("score", 10.25, 20.75), out _));
        Assert.Empty(Query(Expr.Equal("amount", new IcebergDecimal(1, 2)), out _)); // 0.01: inside min/max, never written
        var tsHit = Query(Expr.Equal("ts", (long)rows[42][4]!), out var tsTrace);
        Assert.Contains(tsHit, h => h.Position == 42);
        Assert.True(tsTrace.SkippedRowGroups.Count >= 9);
        var uuidHit = Query(Expr.Equal("uid", rows[2999][6]!), out var uuidTrace);
        Assert.Contains(uuidHit, h => h.Position == 2999);
        Assert.Equal(11, uuidTrace.SkippedRowGroups.Count);
        var dayHit = Query(Expr.In("day", rows[5][5]!, rows[2500][5]!), out _);
        Assert.Contains(dayHit, h => h.Position == 5);
        Assert.Contains(dayHit, h => h.Position == 2500);
    }

    [Fact]
    public void DecimalKeysUseHiveDecimalStrings()
    {
        Assert.Equal("1.5", OrcBloomFilter.DecimalKey(new IcebergDecimal(150, 2)));
        Assert.Equal("0", OrcBloomFilter.DecimalKey(new IcebergDecimal(0, 3)));
        Assert.Equal("-12", OrcBloomFilter.DecimalKey(new IcebergDecimal(-1200, 2)));
        Assert.Equal("100", OrcBloomFilter.DecimalKey(new IcebergDecimal(100, 0)));
        Assert.Equal("0.05", OrcBloomFilter.DecimalKey(new IcebergDecimal(5, 2)));
    }
}
