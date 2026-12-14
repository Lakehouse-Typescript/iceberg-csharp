using System.Text;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

public class RoundTripTests
{
    private static void AssertRowsEqual(Schema schema, IReadOnlyList<Record> expected, IReadOnlyList<(long Position, Record Row)> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.Equal(i, actual[i].Position);
            var want = Canonical.Row(schema.AsStruct, expected[i]);
            var got = Canonical.Row(schema.AsStruct, actual[i].Row);
            Assert.True(want == got, $"row {i}\n expected: {want}\n actual:   {got}");
            Assert.True(expected[i].Equals(actual[i].Row), $"row {i} not equal by Record.Equals");
        }
    }

    [Theory]
    [InlineData("zlib")]
    [InlineData("none")]
    [InlineData("snappy")]
    [InlineData("zstd")]
    [InlineData("lz4")]
    [InlineData("lzo")]
    [InlineData("brotli")]
    public void AllTypesRoundTrip(string codec)
    {
        var rows = SampleData.AllTypesRows(1500);
        var (bytes, metrics, _) = OrcTestUtil.Write(SampleData.AllTypes, rows,
            new Dictionary<string, string> { ["write.orc.compression-codec"] = codec });
        Assert.Equal(1500, metrics.RecordCount);
        AssertRowsEqual(SampleData.AllTypes, rows, OrcTestUtil.ReadAll(bytes, SampleData.AllTypes));

        var info = OrcFormat.ReadInfo(new MemoryStream(bytes));
        Assert.Equal(codec == "none" ? "NONE" : codec.ToUpperInvariant(), info.Compression);
        Assert.Equal(1500, info.RowCount);
    }

    [Fact]
    public void DefaultCodecIsZlib()
    {
        var (bytes, _, _) = OrcTestUtil.Write(SampleData.AllTypes, SampleData.AllTypesRows(10));
        Assert.Equal("ZLIB", OrcFormat.ReadInfo(new MemoryStream(bytes)).Compression);
    }

    [Fact]
    public void V3TypesRoundTrip()
    {
        var rows = SampleData.V3Rows(200);
        var (bytes, _, _) = OrcTestUtil.Write(SampleData.V3Types, rows);
        AssertRowsEqual(SampleData.V3Types, rows, OrcTestUtil.ReadAll(bytes, SampleData.V3Types));
    }

    [Fact]
    public void WritesIcebergAttributesAndSchemaMetadata()
    {
        var (bytes, _, _) = OrcTestUtil.Write(SampleData.AllTypes, SampleData.AllTypesRows(3));
        var file = OrcFileReader.Open(new MemoryStream(bytes));
        string? Attr(string path, string key)
        {
            var t = file.Schema;
            foreach (var part in path.Split('.'))
            {
                t = part switch
                {
                    "element" when t.Kind == OrcTypeKind.List => t.Children[0],
                    "key" when t.Kind == OrcTypeKind.Map => t.Children[0],
                    "value" when t.Kind == OrcTypeKind.Map => t.Children[1],
                    _ => t.Children[t.FieldNames.ToList().IndexOf(part)],
                };
            }

            return t.Attribute(key);
        }

        Assert.Equal(("1", "true"), (Attr("id", OrcAttributes.Id), Attr("id", OrcAttributes.Required)));
        Assert.Equal(("3", "false"), (Attr("i", OrcAttributes.Id), Attr("i", OrcAttributes.Required)));
        Assert.Equal("TIME", Attr("time", OrcAttributes.LongType));
        Assert.Equal("LONG", Attr("id", OrcAttributes.LongType));
        Assert.Equal("MICROS", Attr("ts", OrcAttributes.TimestampUnit));
        Assert.Equal("NANOS", Attr("tstz_ns", OrcAttributes.TimestampUnit));
        Assert.Equal("UUID", Attr("u", OrcAttributes.BinaryType));
        Assert.Equal(("FIXED", "4"), (Attr("fx", OrcAttributes.BinaryType), Attr("fx", OrcAttributes.Length)));
        Assert.Equal("32", Attr("ints.element", OrcAttributes.Id));
        Assert.Equal(("33", "true"), (Attr("props.key", OrcAttributes.Id), Attr("props.key", OrcAttributes.Required)));
        Assert.Equal("35", Attr("props.value.weight", OrcAttributes.Id));
        Assert.Equal("37", Attr("matrix.element.element", OrcAttributes.Id));
        Assert.DoesNotContain("nothing", file.Schema.FieldNames); // unknown columns are omitted

        var kinds = file.Schema.Children.Select(c => c.Kind).ToList();
        Assert.Contains(OrcTypeKind.TimestampInstant, kinds);
        Assert.Equal(OrcTypeKind.Timestamp, file.Schema.Children[file.Schema.FieldNames.ToList().IndexOf("ts")].Kind);

        var schemaJson = Encoding.UTF8.GetString(file.UserMetadata[OrcAttributes.SchemaMetadataKey]);
        Assert.True(Schema.FromJson(schemaJson).SameSchema(SampleData.AllTypes));
        Assert.Equal("UTC", file.OpenStripe(0).Footer.WriterTimezone);
        Assert.Equal([0u, 12u], file.PostScript.Version);

        var v3 = OrcFileReader.Open(new MemoryStream(OrcTestUtil.Write(SampleData.V3Types, SampleData.V3Rows(2)).Bytes));
        var variant = v3.Schema.Children[1];
        Assert.Equal(("VARIANT", null), (variant.Attribute(OrcAttributes.StructType), variant.Children[0].Attribute(OrcAttributes.Id)));
        Assert.Equal(["metadata", "value"], variant.FieldNames);
        Assert.Equal("GEOMETRY", v3.Schema.Children[2].Attribute(OrcAttributes.BinaryType));
        Assert.Equal("GEOGRAPHY", v3.Schema.Children[3].Attribute(OrcAttributes.BinaryType));
    }

    [Fact]
    public void InferredSchemaMatchesWrittenSchema()
    {
        var (bytes, _, _) = OrcTestUtil.Write(SampleData.AllTypes, SampleData.AllTypesRows(3));
        var inferred = OrcFormat.ReadSchema(new MemoryStream(bytes));
        var expected = new Schema(0, SampleData.AllTypes.Columns.Where(c => c.Type.TypeId != TypeId.Unknown));
        Assert.Equal(expected.AsStruct, inferred.AsStruct);
    }

    [Fact]
    public void FooterStatisticsDescribeColumns()
    {
        var schema = new Schema(
            NestedField.Optional(1, "n", IcebergTypes.Long),
            NestedField.Optional(2, "s", IcebergTypes.String),
            NestedField.Optional(3, "b", IcebergTypes.Boolean),
            NestedField.Optional(4, "d", IcebergTypes.Date),
            NestedField.Optional(5, "x", IcebergTypes.Double),
            NestedField.Optional(6, "m", IcebergTypes.Decimal(10, 2)));
        var rows = new[]
        {
            new Record(schema, 5L, "b", true, 10, 1.5, new IcebergDecimal(150, 2)),
            new Record(schema, -3L, null, false, -20, double.NaN, new IcebergDecimal(-5, 2)),
            new Record(schema, null, "a", true, null, 2.5, null),
        };
        var file = OrcFileReader.Open(new MemoryStream(OrcTestUtil.Write(schema, rows).Bytes));
        var stats = file.Footer.Statistics;
        Assert.Equal(3UL, stats[0].NumberOfValues);
        Assert.Equal((2UL, true), (stats[1].NumberOfValues!.Value, stats[1].HasNull!.Value));
        Assert.Equal((-3L, 5L, 2L), (stats[1].Int!.Minimum!.Value, stats[1].Int!.Maximum!.Value, stats[1].Int!.Sum!.Value));
        Assert.Equal(("a", "b", 2L), (stats[2].String!.Minimum, stats[2].String!.Maximum, stats[2].String!.Sum!.Value));
        Assert.Equal([2UL], stats[3].BucketCounts!);
        Assert.Equal((-20, 10), (stats[4].Date!.Minimum!.Value, stats[4].Date!.Maximum!.Value));
        Assert.Null(stats[5].Double); // NaN present: no double min/max
        Assert.Equal(("-0.05", "1.50"), (stats[6].Decimal!.Minimum, stats[6].Decimal!.Maximum));
        Assert.All(stats, s => Assert.NotNull(s.BytesOnDisk));

        var stripeStats = Assert.Single(file.StripeStatistics!);
        Assert.Equal(stats.Count, stripeStats.Count);
        Assert.Equal(stats[1].Int!.Minimum, stripeStats[1].Int!.Minimum);
    }

    [Fact]
    public void MultipleStripesAndSplits()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Optional(2, "s", IcebergTypes.String));
        var rows = Enumerable.Range(0, 5000).Select(i => new Record(schema, (long)i, i % 3 == 0 ? null : "value " + i)).ToList();
        var (bytes, _, splits) = OrcTestUtil.Write(schema, rows, new Dictionary<string, string> { ["write.orc.stripe-size-bytes"] = "8000" });
        Assert.NotNull(splits);
        Assert.True(splits!.Count > 3, $"expected several stripes, got {splits.Count}");
        Assert.Equal(3, splits[0]);
        Assert.Equal(splits, OrcFormat.ReadInfo(new MemoryStream(bytes)).StripeOffsets);

        AssertRowsEqual(schema, rows, OrcTestUtil.ReadAll(bytes, schema));

        // Splits at stripe boundaries partition the rows, keeping file positions.
        var collected = new List<(long Position, Record Row)>();
        for (var i = 0; i < splits.Count; i++)
        {
            var start = splits[i];
            var end = i + 1 < splits.Count ? splits[i + 1] : bytes.Length;
            var part = OrcTestUtil.ReadAll(bytes, schema, new ReadOptions { SplitStart = start, SplitLength = end - start });
            Assert.NotEmpty(part);
            collected.AddRange(part);
        }

        AssertRowsEqual(schema, rows, collected);

        // A split covering no stripe start returns nothing.
        Assert.Empty(OrcTestUtil.ReadAll(bytes, schema, new ReadOptions { SplitStart = splits[1] + 1, SplitLength = 2 }));
    }

    [Fact]
    public void FilterSkipsStripesButKeepsPositions()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Optional(2, "name", IcebergTypes.String));
        var rows = Enumerable.Range(0, 4000).Select(i => new Record(schema, (long)i, $"n{i:D5}")).ToList();
        var (bytes, _, splits) = OrcTestUtil.Write(schema, rows, new Dictionary<string, string> { ["write.orc.stripe-size-bytes"] = "16000" });
        Assert.True(splits!.Count > 2);

        var filter = Binder.Bind(schema, Expr.GreaterThanOrEqual("id", 3500L));
        var read = OrcTestUtil.ReadAll(bytes, schema, new ReadOptions { Filter = filter });
        Assert.True(read.Count < rows.Count, "stripes before id 3500 should be skipped");
        Assert.Contains(read, r => (long)r.Row[0]! == 3999);
        Assert.All(read, r => Assert.Equal(r.Position, (long)r.Row[0]!));

        var none = OrcTestUtil.ReadAll(bytes, schema, new ReadOptions { Filter = Binder.Bind(schema, Expr.Equal("name", "zzz")) });
        Assert.Empty(none);

        var nulls = OrcTestUtil.ReadAll(bytes, schema, new ReadOptions { Filter = Binder.Bind(schema, Expr.IsNull("id")) });
        Assert.Empty(nulls);
    }

    [Fact]
    public void TimestampEncodingMatchesOrcConventions()
    {
        Assert.Equal(0L, TimestampWriter.EncodeNanos(0));
        Assert.Equal((1000L / 1000 << 3) | 2, TimestampWriter.EncodeNanos(1000));
        Assert.Equal(0x0cL, TimestampWriter.EncodeNanos(100_000));
        Assert.Equal(123L << 3, TimestampWriter.EncodeNanos(123));
        foreach (var n in new long[] { 0, 1, 10, 100, 1000, 999_999_999, 500_000_000, 123_456_700, 100_000_000 })
        {
            Assert.Equal(n, TimestampColumnReader.DecodeNanos(TimestampWriter.EncodeNanos(n)));
        }
    }

    [Fact]
    public void TimestampsBetweenMinusOneSecondAndEpochHitOrcLimitation()
    {
        // ORC stores whole seconds truncated toward zero and readers (Java, C++) subtract a second when the
        // seconds are negative and the nanos exceed 999,999. Values in (-0.999 s, 0) therefore read back one
        // second late in every ORC implementation; like the Java and C++ writers we store them the same way.
        // ORC Java 2.3.1 writing and reading these values, and reading our file, gives the same results
        // (InteropTests.OrcJavaShowsTheSameTimestampQuirk; pyarrow's ORC C++ reader agrees).
        var schema = new Schema(NestedField.Optional(1, "ts", IcebergTypes.Timestamp));
        var rows = new[] { new Record(schema, -500_000L), new Record(schema, -1L), new Record(schema, -999_999L), new Record(schema, -1_000_500L) };
        var read = OrcTestUtil.ReadAll(OrcTestUtil.Write(schema, rows).Bytes, schema).Select(r => (long?)r.Row[0]).ToList();
        Assert.Equal([500_000L, 999_999L, -999_999L, -1_000_500L], read);
    }

    [Fact]
    public void RequiredFieldsRejectNulls()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long));
        using var output = new MemoryStream();
        using var appender = OrcFormat.Instance.CreateAppender(output, schema, new WriteOptions());
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, [null])));
    }

    [Fact]
    public void FixedLengthAndDecimalPrecisionAreValidated()
    {
        var schema = new Schema(NestedField.Optional(1, "fx", IcebergTypes.Fixed(3)), NestedField.Optional(2, "d", IcebergTypes.Decimal(3, 1)));
        using var output = new MemoryStream();
        using var appender = OrcFormat.Instance.CreateAppender(output, schema, new WriteOptions());
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, new byte[2], null)));
        var appender2 = OrcFormat.Instance.CreateAppender(new MemoryStream(), schema, new WriteOptions());
        Assert.Throws<ValidationException>(() => appender2.Add(new Record(schema, null, new IcebergDecimal(1000, 1))));
    }

    [Fact]
    public void EmptyFileHasNoStripes()
    {
        var (bytes, metrics, splits) = OrcTestUtil.Write(SampleData.AllTypes, []);
        Assert.Empty(splits!);
        Assert.Equal(0, metrics.RecordCount);
        Assert.Empty(OrcTestUtil.ReadAll(bytes, SampleData.AllTypes));
    }

    [Fact]
    public void FormatIsRegistered()
    {
        Assert.Same(OrcFormat.Instance, FileFormats.Get("ORC"));
        Assert.Equal("ORC", FileFormats.FromPath("x.orc"));
    }

    [Fact]
    public void RejectsNonOrcInput()
    {
        Assert.Throws<InvalidDataException>(() => OrcFormat.Instance.Read(new MemoryStream("PAR1 not orc at all PAR1"u8.ToArray()), new Schema(), ReadOptions.Default));
        Assert.Throws<InvalidDataException>(() => OrcFormat.Instance.Read(new MemoryStream([]), new Schema(), ReadOptions.Default));
    }

    [Fact]
    public void ReadsFromNonSeekableStreams()
    {
        var rows = SampleData.AllTypesRows(20);
        var bytes = OrcTestUtil.Write(SampleData.AllTypes, rows).Bytes;
        var read = OrcFormat.Instance.Read(new ForwardOnlyStream(bytes), SampleData.AllTypes, ReadOptions.Default).ToList();
        AssertRowsEqual(SampleData.AllTypes, rows, read);
    }

    [Fact]
    public void InitialDefaultsFillMissingNestedFields()
    {
        var (bytes, _, _) = OrcTestUtil.Write(SampleData.AllTypes, SampleData.AllTypesRows(5));
        var projection = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            new NestedField(18, "point", new StructType(
                NestedField.Required(30, "x", IcebergTypes.Int),
                new NestedField(90, "z", IcebergTypes.Int, false, initialDefault: JsonValue.Create(7))), false));
        var rows = OrcTestUtil.ReadAll(bytes, projection);
        Assert.All(rows.Where(r => r.Row[1] is not null), r => Assert.Equal(7, ((Record)r.Row[1]!)[1]));
    }

    private sealed class ForwardOnlyStream(byte[] data) : MemoryStream(data)
    {
        public override bool CanSeek => false;
    }
}
