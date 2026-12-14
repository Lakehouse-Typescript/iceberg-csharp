using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Parquet.Reading;
using Iceberg.Parquet.Schemas;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Tests;

/// <summary>Writing shredded variants (write.parquet.shred-variants) and reading them back identically.</summary>
public class ShreddingTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "v", IcebergTypes.Variant),
        NestedField.Optional(3, "w", IcebergTypes.Variant),
        NestedField.Optional(4, "arr", IcebergTypes.Variant),
        NestedField.Optional(5, "plain", IcebergTypes.String),
        NestedField.Optional(6, "x", IcebergTypes.Variant));

    /// <summary>A non-canonical object: 2-byte offsets where 1 byte would do (must be stored unshredded).</summary>
    private static Variant NonCanonical() =>
        new(VariantMetadata.Encode(["a"], true), [0x06, 0x01, 0x00, 0x00, 0x00, 0x02, 0x00, 0x05, 0x78]);

    /// <summary>A short string in the long string encoding.</summary>
    private static Variant LongFormShortString() =>
        new(VariantMetadata.Encode([], true), [16 << 2, 2, 0, 0, 0, (byte)'h', (byte)'i']);

    internal static List<Record> Rows(int count = 300)
    {
        var rows = new List<Record>();
        for (var i = 0; i < count; i++)
        {
            // Columns mixing type families (e.g. objects and strings) are not shredded at all, as in Iceberg Java,
            // so each column keeps one family and exercises the residual paths within it.
            object? v = (i % 50) switch
            {
                5 => Variant.Of(null),
                6 => null,
                8 => NonCanonical(),
                _ => Variant.Of(Object(i)),
            };
            object? w = (i % 11) switch
            {
                0 => Variant.Of((long)i),                              // narrower ints: residual
                2 => null,
                _ => Variant.Of(10_000_000_000L + i),                 // Int64: shredded
            };
            object? arr = (i % 7) switch
            {
                0 => Variant.Of(new List<object?>()),
                1 => Variant.Of(new List<object?> { null, new Dictionary<string, object?> { ["k"] = (long)i, ["s"] = "a" } }),
                _ => Variant.Of(Enumerable.Range(0, i % 4 + 1).Select(k => (object?)new Dictionary<string, object?>
                {
                    ["k"] = (long)(k * 1000 + i),
                    ["s"] = $"s{k}",
                    ["opt"] = k % 2 == 0 ? null : 1.5,
                }).ToList()),
            };
            object? x = (i % 9) switch
            {
                4 => LongFormShortString(),                            // non-canonical string: residual
                5 => Variant.Of(new string('L', 70 + i % 5)),         // long strings use the long form
                _ => Variant.Of($"str-{i}"),
            };
            rows.Add(new Record(Schema, i, v, w, arr, i % 3 == 0 ? null : $"p{i}", x));
        }

        return rows;
    }

    private static Dictionary<string, object?> Object(int i)
    {
        var o = new Dictionary<string, object?>
        {
            ["id"] = (long)i,                                          // Int8 or Int16 by magnitude
            ["name"] = $"name-{i}",
            ["score"] = i * 0.5,
            ["tags"] = Enumerable.Range(0, i % 3).Select(k => (object?)$"t{k}").ToList(),
            ["loc"] = new Dictionary<string, object?> { ["lat"] = 47.1 + i, ["lon"] = -122.3 },
            ["price"] = new VariantPrimitive(VariantType.Decimal4, new IcebergDecimal(i * 101, i % 17 == 0 ? 3 : 2)),
            ["when"] = new VariantPrimitive(VariantType.TimestampTz, 1_700_000_000_000_000L + i),
            ["ntz"] = new VariantPrimitive(VariantType.TimestampNtzNanos, 1_700_000_000_000_000_123L + i),
            ["day"] = new VariantPrimitive(VariantType.Date, 19_000 + i),
            ["t"] = new VariantPrimitive(VariantType.Time, 3_600_000_000L + i),
            ["uid"] = new Guid(i, 1, 2, new byte[8]),
            ["blob"] = new byte[] { 1, 2, (byte)i },
            ["flag"] = i % 2 == 0,
            ["f"] = i * 0.25f,
            ["mixed"] = i % 4 == 0 ? i : $"m{i}",                      // two families: never shredded
            ["big"] = new IcebergDecimal(new System.Numerics.BigInteger(i) * 1_000_000_000_000_000_000L, 5),
        };
        if (i % 13 == 0)
        {
            o["rare"] = "only sometimes";                              // below 10% frequency: residual
        }

        if (i % 10 == 3)
        {
            o.Remove("name");                                         // missing shredded field
        }

        return o;
    }

    private static readonly Dictionary<string, string> Shred = new()
    {
        [ParquetFormat.ShredVariantsProperty] = "true",
        [ParquetFormat.RowGroupSizeProperty] = "16384",
        [ParquetFormat.PageRowLimitProperty] = "40",
    };

    [Fact]
    public void ShreddedVariantsReadBackIdentically()
    {
        var rows = Rows();
        var file = TestIO.Write(Schema, rows, Shred);
        var read = TestIO.Read(file.Bytes, Schema).Select(r => r.Row).ToList();
        Assert.Equal(rows.Count, read.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            foreach (var column in new[] { "v", "w", "arr", "x" })
            {
                // Variant equality is byte equality of metadata and value.
                Assert.True(Equals(rows[i][column], read[i][column]), $"row {i} {column}: {rows[i][column]} vs {read[i][column]}");
            }

            Assert.Equal(rows[i]["plain"], read[i]["plain"]);
        }

        Assert.Equal(TestIO.Write(Schema, rows).Metrics.ValueCounts, file.Metrics.ValueCounts);
    }

    [Fact]
    public void InfersTheShreddingSchemaLikeIcebergJava()
    {
        var file = TestIO.Write(Schema, Rows(), Shred);
        using var s = new MemoryStream(file.Bytes);
        var schema = ParquetFileReader.Open(s).Schema;
        SchemaNode Node(string path) => ParquetSchema.AllNodes(schema.Root).Single(n => n.DottedPath == path);

        var v = Node("v");
        Assert.Equal(["metadata", "value", "typed_value"], v.Children.Select(c => c.Name));
        Assert.Equal(Format.Repetition.Optional, v.Child("value")!.Repetition);
        var fields = Node("v.typed_value").Children.Select(c => c.Name).ToList();
        Assert.Equal(["big", "blob", "day", "f", "flag", "id", "loc", "name", "ntz", "price", "score", "t", "tags", "uid", "when"], fields);
        Assert.DoesNotContain("mixed", fields);
        Assert.DoesNotContain("rare", fields);
        // Only the first 100 rows (the inference buffer) are analyzed: their ids all fit Int8.
        Assert.Equal(new Format.LogicalType(Format.LogicalKind.Integer) { BitWidth = 8, IsSigned = true }, Node("v.typed_value.id.typed_value").Logical);
        Assert.Equal(new Format.LogicalType(Format.LogicalKind.Decimal) { Precision = 9, Scale = 3 }, Node("v.typed_value.price.typed_value").Logical);
        Assert.Equal(Format.PhysicalType.FixedLenByteArray, Node("v.typed_value.big.typed_value").PhysicalType);
        Assert.Equal(["lat", "lon"], Node("v.typed_value.loc.typed_value").Children.Select(c => c.Name));
        Assert.True(Node("v.typed_value.tags.typed_value").IsListAnnotated);
        Assert.Equal(Format.LogicalKind.Uuid, Node("v.typed_value.uid.typed_value").Logical!.Kind);
        Assert.Equal(new Format.LogicalType(Format.LogicalKind.Timestamp) { IsAdjustedToUtc = false, Unit = Format.TimeUnit.Nanos }, Node("v.typed_value.ntz.typed_value").Logical);

        // w: integers widen to Int64; arr: arrays of objects.
        Assert.Equal(Format.PhysicalType.Int64, Node("w.typed_value").PhysicalType);
        Assert.Equal(["k", "opt", "s"], Node("arr.typed_value.list.element.typed_value").Children.Select(c => c.Name));
        Assert.Equal(Format.LogicalKind.String, Node("x.typed_value").Logical!.Kind);

        // The file still reads as an Iceberg variant column.
        s.Position = 0;
        Assert.Equal(TypeId.Variant, ParquetFormat.InferSchema(s).FindField("v")!.Type.TypeId);
    }

    [Fact]
    public void InferenceUsesTheBufferedRows()
    {
        // With a 10-row buffer the shape comes from the first rows only; later shapes go to the value column.
        var rows = Enumerable.Range(0, 60).Select(i => new Record(Schema, i,
            i < 10 ? Variant.Of((long)i * 1_000_000_000_000 + 1_000_000_000_000) : Variant.Of(new Dictionary<string, object?> { ["late"] = i }),
            null, null, null, null)).ToList();
        var file = TestIO.Write(Schema, rows, new Dictionary<string, string>
        {
            [ParquetFormat.ShredVariantsProperty] = "true",
            [ParquetFormat.VariantInferenceBufferSizeProperty] = "10",
        });
        using (var s = new MemoryStream(file.Bytes))
        {
            var schema = ParquetFileReader.Open(s).Schema;
            var typed = ParquetSchema.AllNodes(schema.Root).Single(n => n.DottedPath == "v.typed_value");
            Assert.Equal(Format.PhysicalType.Int64, typed.PhysicalType);
            Assert.DoesNotContain(schema.Leaves, l => l.Path[0] == "w" && l.Name == "typed_value");
        }

        Assert.Equal(rows, TestIO.Read(file.Bytes, Schema).Select(r => r.Row));

        // Fewer rows than the buffer: inference happens at close.
        var few = Rows(7);
        Assert.Equal(few, TestIO.RoundTrip(Schema, few, Shred));

        // No rows at all.
        Assert.Empty(TestIO.RoundTrip(Schema, [], Shred));
    }

    [Fact]
    public void ShreddingIsOffByDefault()
    {
        var file = TestIO.Write(Schema, Rows(20));
        using var s = new MemoryStream(file.Bytes);
        Assert.DoesNotContain(ParquetFileReader.Open(s).Schema.Leaves, l => l.Name == "typed_value");
    }

    [Fact]
    public void AnalyzerRules()
    {
        Variant V(object? o) => Variant.Of(o);
        Assert.Null(Writing.VariantShreddingAnalyzer.Analyze([]));
        Assert.Null(Writing.VariantShreddingAnalyzer.Analyze([V(null).Root, V(null).Root]));
        Assert.Null(Writing.VariantShreddingAnalyzer.Analyze(new[] { V(1L), V("x") }.Select(x => x.Root)));
        Assert.Equal(new Writing.ShredPrimitive(VariantType.Int32), Writing.VariantShreddingAnalyzer.Analyze(new[] { V(1L), V(70_000L), V(300L) }.Select(x => x.Root)));
        Assert.Equal(new Writing.ShredPrimitive(VariantType.BooleanTrue), Writing.VariantShreddingAnalyzer.Analyze(new[] { V(true), V(false) }.Select(x => x.Root)));
        var nested = Writing.VariantShreddingAnalyzer.Analyze(Enumerable.Range(0, 20).Select(i => V(new Dictionary<string, object?>
        {
            ["a"] = new List<object?> { (long)i },
            ["b"] = i == 0 ? "rare" : null,
        }).Root));
        var o = Assert.IsType<Writing.ShredObject>(nested);
        Assert.Equal(["a"], o.Fields.Select(f => f.Name));
        Assert.Equal(new Writing.ShredArray(new Writing.ShredPrimitive(VariantType.Int8)), o.Fields[0].Type);
    }

    /// <summary>
    /// pyarrow reads the committed C#-written shredded file and tools/parquet/unshred.py — an independent
    /// implementation of the shredding spec over pyarrow's view — reassembles the exact variant bytes.
    /// </summary>
    [Fact]
    public void PyArrowReadsShreddedFilesWrittenHere()
    {
        var rows = Rows(120);
        var bytes = TestIO.Write(Schema, rows, Shred).Bytes;
        if (Environment.GetEnvironmentVariable("ICEBERG_PARQUET_REGENERATE") == "1")
        {
            Directory.CreateDirectory(Path.Combine(Fixtures.SourceRoot, "csharp"));
            File.WriteAllBytes(Path.Combine(Fixtures.SourceRoot, "csharp", "shredded_variants.parquet"), bytes);
            return;
        }

        Assert.Equal(File.ReadAllBytes(Fixtures.Path("csharp", "shredded_variants.parquet")), bytes);
        var pyarrow = JsonNode.Parse(File.ReadAllText(Fixtures.Path("csharp", "shredded_variants.pyarrow.json")))!;
        Assert.Equal(rows.Count, pyarrow["rows"]!.AsArray().Count);
        foreach (var column in new[] { "v", "w", "arr", "x" })
        {
            var variants = pyarrow["variants"]![column]!.AsArray();
            for (var i = 0; i < rows.Count; i++)
            {
                if (rows[i][column] is not Variant expected)
                {
                    Assert.Null(variants[i]);
                    continue;
                }

                Assert.Equal(Convert.ToHexString(expected.Metadata), variants[i]![0]!.GetValue<string>());
                Assert.Equal(Convert.ToHexString(expected.Value), variants[i]![1]!.GetValue<string>());
            }
        }
    }
}
