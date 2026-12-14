using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Tests;

public class RoundTripTests
{
    private static void AssertRowsEqual(IReadOnlyList<Record> expected, IReadOnlyList<Record> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            var diff = Canonical.Diff(Canonical.Row(expected[i]), Canonical.Row(actual[i]), $"row[{i}]");
            Assert.True(diff is null, diff);
            Assert.Equal(expected[i], actual[i]);
        }
    }

    [Fact]
    public void AllTypesRoundTrip()
    {
        var rows = SampleData.Rows();
        var read = TestIO.RoundTrip(SampleData.AllTypes, rows);
        AssertRowsEqual(rows, read);
    }

    public static TheoryData<string> CodecNames() => ["uncompressed", "snappy", "gzip", "zstd", "brotli", "lz4"];

    [Theory]
    [MemberData(nameof(CodecNames))]
    public void EveryCodecRoundTrips(string codec)
    {
        var rows = SampleData.Rows(40);
        var file = TestIO.Write(SampleData.AllTypes, rows, new Dictionary<string, string>
        {
            [ParquetFormat.CompressionCodecProperty] = codec,
            [ParquetFormat.CompressionLevelProperty] = "1",
        });
        using var s = new MemoryStream(file.Bytes);
        var meta = ParquetFileReader.Open(s).Metadata;
        var expected = codec switch
        {
            "uncompressed" => CompressionCodecKind.Uncompressed,
            "snappy" => CompressionCodecKind.Snappy,
            "gzip" => CompressionCodecKind.Gzip,
            "zstd" => CompressionCodecKind.Zstd,
            "brotli" => CompressionCodecKind.Brotli,
            _ => CompressionCodecKind.Lz4Raw,
        };
        Assert.All(meta.RowGroups.SelectMany(g => g.Columns), c => Assert.Equal(expected, c.MetaData!.Codec));
        AssertRowsEqual(rows, TestIO.Read(file.Bytes, SampleData.AllTypes).Select(r => r.Row).ToList());
    }

    [Fact]
    public void DefaultCodecIsZstd()
    {
        var file = TestIO.Write(SampleData.AllTypes, SampleData.Rows(3));
        using var s = new MemoryStream(file.Bytes);
        Assert.All(ParquetFileReader.Open(s).Metadata.RowGroups[0].Columns, c => Assert.Equal(CompressionCodecKind.Zstd, c.MetaData!.Codec));
    }

    [Fact]
    public void SmallRowGroupsAndPagesKeepPositions()
    {
        var rows = SampleData.Rows(500);
        var file = TestIO.Write(SampleData.AllTypes, rows, new Dictionary<string, string>
        {
            [ParquetFormat.RowGroupSizeProperty] = "8192",
            [ParquetFormat.PageSizeProperty] = "512",
            [ParquetFormat.CompressionCodecProperty] = "snappy",
        });
        using (var s = new MemoryStream(file.Bytes))
        {
            var meta = ParquetFileReader.Open(s).Metadata;
            Assert.True(meta.RowGroups.Count > 3, $"expected several row groups, got {meta.RowGroups.Count}");
            Assert.Equal(meta.RowGroups.Select(g => g.StartOffset), file.SplitOffsets!);
            Assert.Equal(500, meta.RowGroups.Sum(g => g.NumRows));
        }

        var read = TestIO.Read(file.Bytes, SampleData.AllTypes);
        Assert.Equal(Enumerable.Range(0, 500).Select(i => (long)i), read.Select(r => r.Position));
        AssertRowsEqual(rows, read.Select(r => r.Row).ToList());
        Assert.Equal(file.Bytes.Length, file.ReportedLength);
    }

    [Fact]
    public void SplitsReturnRowGroupsStartingInRange()
    {
        var rows = SampleData.Rows(400);
        var file = TestIO.Write(SampleData.AllTypes, rows, new Dictionary<string, string> { [ParquetFormat.RowGroupSizeProperty] = "16384" });
        var offsets = file.SplitOffsets!;
        Assert.True(offsets.Count >= 3);

        var all = new List<(long Position, Record Row)>();
        for (var i = 0; i < offsets.Count; i++)
        {
            var start = offsets[i];
            var end = i + 1 < offsets.Count ? offsets[i + 1] : file.Bytes.Length;
            var part = TestIO.Read(file.Bytes, SampleData.AllTypes, new ReadOptions { SplitStart = start, SplitLength = end - start });
            Assert.NotEmpty(part);
            all.AddRange(part);
        }

        Assert.Equal(Enumerable.Range(0, 400).Select(i => (long)i), all.Select(r => r.Position));
        Assert.All(all, r => Assert.Equal((int)r.Position, r.Row["id"]));

        // A split covering no row group start returns nothing.
        Assert.Empty(TestIO.Read(file.Bytes, SampleData.AllTypes, new ReadOptions { SplitStart = offsets[0] + 1, SplitLength = 1 }));
    }

    [Fact]
    public void DictionaryFallbackAndLargeValues()
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "s", IcebergTypes.String),
            NestedField.Optional(3, "repeated", IcebergTypes.String),
            NestedField.Optional(4, "big", IcebergTypes.Binary));
        var rows = Enumerable.Range(0, 3000).Select(i => new Record(schema, (long)i, $"unique-{i}-{Guid.NewGuid()}", $"r{i % 3}",
            i % 100 == 0 ? new byte[10_000 + i] : null)).ToList();
        var file = TestIO.Write(schema, rows, new Dictionary<string, string>
        {
            [ParquetFormat.DictSizeProperty] = "4096",
            [ParquetFormat.PageSizeProperty] = "2048",
        });
        using (var s = new MemoryStream(file.Bytes))
        {
            var chunks = ParquetFileReader.Open(s).Metadata.RowGroups[0].Columns;
            Assert.Contains(ParquetEncoding.Plain, chunks[1].MetaData!.Encodings);
            Assert.Contains(ParquetEncoding.RleDictionary, chunks[2].MetaData!.Encodings);
            Assert.NotNull(chunks[2].MetaData!.DictionaryPageOffset);
        }

        AssertRowsEqual(rows, TestIO.Read(file.Bytes, schema).Select(r => r.Row).ToList());
    }

    [Fact]
    public void EmptyFileHasNoRowGroups()
    {
        var file = TestIO.Write(SampleData.AllTypes, []);
        Assert.Empty(TestIO.Read(file.Bytes, SampleData.AllTypes));
        Assert.Equal(0, file.Metrics.RecordCount);
        Assert.Empty(file.SplitOffsets!);
    }

    [Fact]
    public void WritesIcebergSchemaAndFieldIds()
    {
        var file = TestIO.Write(SampleData.AllTypes, SampleData.Rows(2));
        using var s = new MemoryStream(file.Bytes);
        var stored = ParquetFormat.ReadIcebergSchema(s);
        Assert.NotNull(stored);
        Assert.True(stored!.SameSchema(SampleData.AllTypes));

        s.Position = 0;
        var reader = ParquetFileReader.Open(s);
        var nodes = Schemas.ParquetSchema.AllNodes(reader.Schema.Root).Skip(1).ToList();
        // Every node but the list/map repeated groups and variant sub-fields carries a field id.
        foreach (var n in nodes)
        {
            var structural = n.Name is "list" or "key_value" || n.Parent!.IsVariantAnnotated;
            Assert.True(structural ? n.Element.FieldId is null : n.Element.FieldId is not null, n.DottedPath);
        }

        // unknown columns are omitted; all ids of the other leaves are present.
        Assert.DoesNotContain(nodes, n => n.Name == "unk");
        s.Position = 0;
        var inferred = ParquetFormat.InferSchema(s);
        Assert.Equal(SampleData.AllTypes.Columns.Count - 1, inferred.Columns.Count);
        foreach (var f in inferred.Columns)
        {
            var original = SampleData.AllTypes.FindField(f.Id)!;
            Assert.Equal(original.Type, f.Type);
            Assert.Equal(original.Name, f.Name);
        }
    }

    [Fact]
    public void LogicalTypesMatchAppendixA()
    {
        var file = TestIO.Write(SampleData.AllTypes, SampleData.Rows(1));
        using var s = new MemoryStream(file.Bytes);
        var schema = ParquetFileReader.Open(s).Schema;
        Schemas.SchemaNode Node(string path) => Schemas.ParquetSchema.AllNodes(schema.Root).Single(n => n.DottedPath == path);

        Assert.Equal(PhysicalType.Int32, Node("dec9").PhysicalType);
        Assert.Equal(PhysicalType.Int64, Node("dec18").PhysicalType);
        Assert.Equal(PhysicalType.FixedLenByteArray, Node("dec38").PhysicalType);
        Assert.Equal(16, Node("dec38").TypeLength);
        Assert.Equal(9, Node("dec19").TypeLength);
        Assert.Equal(PhysicalType.Int32, Node("dec1").PhysicalType);
        Assert.Equal(new LogicalType(LogicalKind.Decimal) { Precision = 38, Scale = 10 }, Node("dec38").Logical);
        Assert.Equal(new LogicalType(LogicalKind.Time) { Unit = TimeUnit.Micros, IsAdjustedToUtc = false }, Node("tm").Logical);
        Assert.Equal(new LogicalType(LogicalKind.Timestamp) { Unit = TimeUnit.Micros, IsAdjustedToUtc = false }, Node("ts").Logical);
        Assert.Equal(new LogicalType(LogicalKind.Timestamp) { Unit = TimeUnit.Micros, IsAdjustedToUtc = true }, Node("tstz").Logical);
        Assert.Equal(new LogicalType(LogicalKind.Timestamp) { Unit = TimeUnit.Nanos, IsAdjustedToUtc = false }, Node("tsns").Logical);
        Assert.Equal(new LogicalType(LogicalKind.Timestamp) { Unit = TimeUnit.Nanos, IsAdjustedToUtc = true }, Node("tstzns").Logical);
        Assert.Equal(LogicalKind.Uuid, Node("u").Logical!.Kind);
        Assert.Equal(16, Node("u").TypeLength);
        Assert.Equal(3, Node("fx").TypeLength);
        Assert.Equal(LogicalKind.String, Node("s").Logical!.Kind);
        Assert.Equal(LogicalKind.Date, Node("dt").Logical!.Kind);
        Assert.Equal(LogicalKind.Variant, Node("v").Logical!.Kind);
        Assert.Equal(["metadata", "value"], Node("v").Children.Select(c => c.Name));
        Assert.All(Node("v").Children, c => Assert.Equal(Repetition.Required, c.Repetition));
        Assert.Equal(new LogicalType(LogicalKind.Geometry), Node("geom").Logical);
        Assert.Equal(new LogicalType(LogicalKind.Geography) { Crs = "srid:4326", Algorithm = EdgeAlgorithm.Spherical }, Node("geog").Logical);
        Assert.Equal(LogicalKind.List, Node("li").Logical!.Kind);
        Assert.Equal(Repetition.Repeated, Node("li.list").Repetition);
        Assert.Equal(26, Node("li.list.element").Element.FieldId);
        Assert.Equal(LogicalKind.Map, Node("m").Logical!.Kind);
        Assert.Equal(33, Node("m.key_value.key").Element.FieldId);
        Assert.Equal(Repetition.Required, Node("m.key_value.key").Repetition);
        Assert.Equal(34, Node("m.key_value.value").Element.FieldId);
        Assert.Equal(Repetition.Required, Node("req_s").Repetition);
    }

    [Fact]
    public void RequiredFieldRejectsNull()
    {
        var schema = new Schema(NestedField.Required(1, "a", IcebergTypes.String));
        using var output = new MemoryStream();
        using var appender = ParquetFormat.Instance.CreateAppender(output, schema, new WriteOptions());
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, [null])));
    }

    [Fact]
    public void RejectedRowsLeaveTheFileConsistent()
    {
        var schema = new Schema(
            NestedField.Required(1, "a", IcebergTypes.Int),
            NestedField.Optional(2, "s", new StructType(NestedField.Required(3, "x", IcebergTypes.String))),
            NestedField.Optional(4, "l", new ListType(5, IcebergTypes.Fixed(2), true)));
        var s = (StructType)schema.Columns[1].Type;
        using var output = new MemoryStream();
        var appender = ParquetFormat.Instance.CreateAppender(output, schema, new WriteOptions());
        appender.Add(new Record(schema, 1, new Record(s, "ok"), new List<object?> { new byte[2] }));
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, 2, new Record(s, [null]), null)));
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, 3, null, new List<object?> { new byte[2], null })));
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, 4, null, new List<object?> { new byte[3] })));
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, "five", null, null)));
        appender.Add(new Record(schema, 6, null, new List<object?>()));
        appender.Close();
        Assert.Equal(2, appender.Metrics.RecordCount);
        var rows = TestIO.Read(output.ToArray(), schema).Select(r => r.Row).ToList();
        Assert.Equal([1, 6], rows.Select(r => (int)r["a"]!));
    }

    [Fact]
    public void DecimalOutOfPrecisionIsRejected()
    {
        var schema = new Schema(NestedField.Optional(1, "d", IcebergTypes.Decimal(4, 2)));
        using var output = new MemoryStream();
        using var appender = ParquetFormat.Instance.CreateAppender(output, schema, new WriteOptions());
        Assert.Throws<ValidationException>(() => appender.Add(new Record(schema, new IcebergDecimal(12345, 2))));
    }

    [Fact]
    public void ClrValuesAreNormalized()
    {
        var schema = new Schema(
            NestedField.Optional(1, "d", IcebergTypes.Date),
            NestedField.Optional(2, "ts", IcebergTypes.TimestampTz),
            NestedField.Optional(3, "dec", IcebergTypes.Decimal(10, 3)),
            NestedField.Optional(4, "u", IcebergTypes.Uuid),
            NestedField.Optional(5, "v", IcebergTypes.Variant),
            NestedField.Optional(6, "g", new GeoType(TypeId.Geometry, null, null)));
        var guid = Guid.NewGuid();
        var row = new Record(schema, new DateOnly(2024, 2, 29), new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero), 12.5m, guid.ToString(),
            new Dictionary<string, object?> { ["a"] = 1L }, "POINT (1 2)");
        var read = TestIO.RoundTrip(schema, [row]).Single();
        Assert.Equal(Values.DaysFromDate(new DateOnly(2024, 2, 29)), read[0]);
        Assert.Equal(1_704_067_200_000_000L, read[1]);
        Assert.Equal(new IcebergDecimal(12500, 3), read[2]);
        Assert.Equal(guid, read[3]);
        Assert.Equal("{\"a\":1}", ((Variant)read[4]!).ToJson());
        Assert.Equal("POINT (1 2)", Geo.Wkt.FromWkb((byte[])read[5]!));
    }

    [Fact]
    public void DeeplyNestedStructuresRoundTrip()
    {
        var leaf = new StructType(NestedField.Optional(7, "v", IcebergTypes.String));
        var schema = new Schema(
            NestedField.Optional(1, "outer", new MapType(2, IcebergTypes.String, 3,
                new ListType(4, new StructType(NestedField.Optional(5, "inner", new ListType(6, leaf, false))), false), false)));
        var rows = new List<Record>
        {
            new(schema, [null]),
            new(schema, new List<KeyValuePair<object?, object?>>()),
            new(schema, new List<KeyValuePair<object?, object?>> { new("a", null), new("b", new List<object?>()) }),
            new(schema, new List<KeyValuePair<object?, object?>>
            {
                new("c", new List<object?>
                {
                    null,
                    new Record((StructType)((ListType)((MapType)schema.Columns[0].Type).ValueType).ElementType, [null]),
                    new Record((StructType)((ListType)((MapType)schema.Columns[0].Type).ValueType).ElementType,
                        new List<object?> { null, new Record(leaf, [null]), new Record(leaf, "x") }),
                }),
            }),
        };
        AssertRowsEqual(rows, TestIO.RoundTrip(schema, rows));
    }

    [Fact]
    public void UnknownElementsAndValuesReadAsNull()
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Int),
            NestedField.Optional(2, "lu", new ListType(3, IcebergTypes.Unknown, false)),
            NestedField.Optional(4, "mu", new MapType(5, IcebergTypes.String, 6, IcebergTypes.Unknown, false)),
            NestedField.Optional(7, "su", new StructType(NestedField.Optional(8, "u", IcebergTypes.Unknown), NestedField.Optional(9, "x", IcebergTypes.Int))));
        var su = (StructType)schema.Columns[3].Type;
        var rows = new List<Record>
        {
            new(schema, 1, new List<object?> { null, null }, new List<KeyValuePair<object?, object?>> { new("a", null) }, new Record(su, null, 5)),
            new(schema, 2, null, null, null),
            new(schema, 3, new List<object?>(), new List<KeyValuePair<object?, object?>>(), new Record(su, null, null)),
        };
        AssertRowsEqual(rows, TestIO.RoundTrip(schema, rows));
    }

    [Fact]
    public void ManyColumnsAndRowsStayAligned()
    {
        var fields = Enumerable.Range(1, 120).Select(i => NestedField.Optional(i, $"c{i}", i % 3 == 0 ? IcebergTypes.String : IcebergTypes.Long)).ToArray();
        var schema = new Schema(fields);
        var rows = Enumerable.Range(0, 2000).Select(r => new Record(schema, fields.Select(f =>
            (r + f.Id) % 11 == 0 ? null : f.Type == IcebergTypes.String ? (object)$"v{r % 50}-{f.Id}" : (long)r * f.Id).ToArray())).ToList();
        var read = TestIO.RoundTrip(schema, rows, new Dictionary<string, string> { [ParquetFormat.PageSizeProperty] = "1000" });
        Assert.Equal(rows, read);
    }

    [Fact]
    public void ToleratesNonSeekableInput()
    {
        var rows = SampleData.Rows(10);
        var file = TestIO.Write(SampleData.AllTypes, rows);
        using var stream = new NonSeekableStream(file.Bytes);
        var read = ParquetFormat.Instance.Read(stream, SampleData.AllTypes, ReadOptions.Default).Select(r => r.Row).ToList();
        AssertRowsEqual(rows, read);
    }

    private sealed class NonSeekableStream(byte[] data) : MemoryStream(data)
    {
        public override bool CanSeek => false;
    }

    [Fact]
    public void FormatIsRegistered()
    {
        ParquetFormat.Register();
        Assert.Same(ParquetFormat.Instance, FileFormats.Get("parquet"));
        Assert.Equal("PARQUET", ParquetFormat.Instance.Name);
    }

    [Fact]
    public void CanonicalRenderingCoversVariants()
    {
        var node = Canonical.Value(IcebergTypes.Variant, Variant.FromJson("{\"a\":[1,2]}"));
        Assert.Equal(JsonNode.Parse("{\"a\":[1,2]}")!.ToJsonString(), node!.ToJsonString());
    }
}
