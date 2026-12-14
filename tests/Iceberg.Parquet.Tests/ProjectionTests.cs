using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Mapping;
using Iceberg.Types;

namespace Iceberg.Parquet.Tests;

public class ProjectionTests
{
    private static readonly List<Record> Rows = SampleData.Rows(50);
    private static readonly byte[] File = TestIO.Write(SampleData.AllTypes, Rows).Bytes;

    private static List<Record> Read(Schema projection, ReadOptions? options = null) =>
        TestIO.Read(File, projection, options).Select(r => r.Row).ToList();

    [Fact]
    public void SelectsAndReordersColumnsById()
    {
        var projection = new Schema(
            NestedField.Optional(16, "s_renamed", IcebergTypes.String),
            NestedField.Required(1, "id", IcebergTypes.Int),
            NestedField.Optional(32, "m", SampleData.AllTypes.FindField(32)!.Type));
        var read = Read(projection);
        for (var i = 0; i < Rows.Count; i++)
        {
            Assert.Equal(Rows[i]["s"], read[i]["s_renamed"]);
            Assert.Equal(i, read[i]["id"]);
            Assert.True(DataValues.DeepEquals(Rows[i]["m"], read[i]["m"]));
        }
    }

    [Fact]
    public void ProjectsNestedStructSubset()
    {
        var projection = new Schema(
            NestedField.Optional(20, "st", new StructType(NestedField.Optional(23, "inner", SampleData.Inner))),
            NestedField.Optional(27, "items", new ListType(28, new StructType(NestedField.Optional(30, "tags", new ListType(31, IcebergTypes.String, true))), true)));
        var read = Read(projection);
        for (var i = 0; i < Rows.Count; i++)
        {
            var st = (Record?)Rows[i]["st"];
            var got = (Record?)read[i]["st"];
            Assert.Equal(st is null, got is null);
            if (st is not null)
            {
                Assert.Equal(st["inner"], got!["inner"]);
            }

            var items = (List<object?>?)Rows[i]["items"];
            var gotItems = (List<object?>?)read[i]["items"];
            Assert.Equal(items?.Count, gotItems?.Count);
            for (var k = 0; k < (items?.Count ?? 0); k++)
            {
                Assert.True(DataValues.DeepEquals(((Record)items![k]!)["tags"], ((Record)gotItems![k]!)["tags"]));
            }
        }
    }

    [Fact]
    public void StructWithOnlyMissingFieldsKeepsNullness()
    {
        var projection = new Schema(
            NestedField.Optional(20, "st", new StructType(NestedField.Optional(999, "added", IcebergTypes.String))),
            NestedField.Required(1, "id", IcebergTypes.Int));
        var read = Read(projection);
        for (var i = 0; i < Rows.Count; i++)
        {
            Assert.Equal(Rows[i]["st"] is null, read[i]["st"] is null);
            Assert.Equal(i, read[i]["id"]);
        }
    }

    [Fact]
    public void MissingFieldsUseInitialDefault()
    {
        var projection = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Int),
            new NestedField(100, "with_default", IcebergTypes.Int, true, initialDefault: JsonValue.Create(42)),
            new NestedField(101, "str_default", IcebergTypes.String, false, initialDefault: JsonValue.Create("x")),
            NestedField.Optional(102, "no_default", IcebergTypes.Long),
            NestedField.Optional(43, "unk", IcebergTypes.Unknown));
        foreach (var r in Read(projection))
        {
            Assert.Equal(42, r["with_default"]);
            Assert.Equal("x", r["str_default"]);
            Assert.Null(r["no_default"]);
            Assert.Null(r["unk"]);
        }
    }

    [Fact]
    public void PromotesTypes()
    {
        var projection = new Schema(
            NestedField.Optional(3, "i", IcebergTypes.Long),
            NestedField.Optional(5, "f", IcebergTypes.Double),
            NestedField.Optional(7, "dec9", IcebergTypes.Decimal(20, 2)),
            NestedField.Optional(8, "dec18", IcebergTypes.Decimal(30, 6)),
            NestedField.Optional(10, "dt", IcebergTypes.Timestamp),
            NestedField.Optional(48, "dec1", IcebergTypes.Decimal(5, 0)));
        var read = Read(projection);
        for (var i = 0; i < Rows.Count; i++)
        {
            Assert.Equal(Rows[i]["i"] is int iv ? (long)iv : null, read[i]["i"]);
            Assert.Equal(Rows[i]["f"] is float fv ? (double)fv : null, read[i]["f"]);
            Assert.Equal(Rows[i]["dec9"], read[i]["dec9"]);
            Assert.Equal(Rows[i]["dec18"], read[i]["dec18"]);
            Assert.Equal(Rows[i]["dt"] is int d ? d * Values.MicrosPerDay : null, read[i]["dt"]);
            Assert.Equal(Rows[i]["dec1"], read[i]["dec1"]);
        }

        var ns = Read(new Schema(NestedField.Optional(10, "dt", IcebergTypes.TimestampNs)));
        Assert.Equal(Rows[1]["dt"] is int d1 ? d1 * Values.MicrosPerDay * 1000 : null, ns[1]["dt"]);
    }

    [Fact]
    public void IncompatibleProjectionFails()
    {
        Assert.Throws<ValidationException>(() => Read(new Schema(NestedField.Optional(16, "s", IcebergTypes.Int))));
        Assert.Throws<ValidationException>(() => Read(new Schema(NestedField.Optional(20, "st", IcebergTypes.String))));
        Assert.Throws<ValidationException>(() => Read(new Schema(NestedField.Optional(25, "li", SampleData.Point))));
    }

    [Fact]
    public void NameMappingAssignsIdsToFilesWithoutIds()
    {
        // alltypes_plain.parquet (Impala) has no field ids.
        var path = Fixtures.Path("corpus", "alltypes_plain.parquet");
        var mapping = NameMapping.Parse("""
            [ {"field-id": 10, "names": ["id"]},
              {"field-id": 11, "names": ["string_col", "str"]},
              {"field-id": 12, "names": ["timestamp_col"]},
              {"field-id": 13, "names": ["not_in_file"]} ]
            """);
        var projection = new Schema(
            NestedField.Optional(11, "text", IcebergTypes.String),
            NestedField.Optional(10, "key", IcebergTypes.Long),
            NestedField.Optional(12, "when", IcebergTypes.TimestampTz),
            NestedField.Optional(13, "missing", IcebergTypes.String),
            NestedField.Optional(14, "unmapped", IcebergTypes.String));
        using var s = System.IO.File.OpenRead(path);
        var rows = ParquetFormat.Instance.Read(s, projection, new ReadOptions { NameMapping = mapping }).Select(r => r.Row).ToList();
        Assert.Equal(8, rows.Count);
        Assert.Equal(4L, rows[0]["key"]);
        Assert.Equal("0", rows[0]["text"]);
        Assert.Equal(1235865600000000L, rows[0]["when"]);
        Assert.All(rows, r => Assert.Null(r["missing"]));
        Assert.All(rows, r => Assert.Null(r["unmapped"]));
    }

    [Fact]
    public void FilesWithoutIdsFallBackToProjectionNames()
    {
        var path = Fixtures.Path("corpus", "nested_lists.snappy.parquet");
        using var s = System.IO.File.OpenRead(path);
        var inferred = ParquetFormat.InferSchema(s);
        s.Position = 0;
        var subset = new Schema(inferred.Columns.Skip(1).ToArray());
        var rows = ParquetFormat.Instance.Read(s, subset, ReadOptions.Default).ToList();
        Assert.Equal(3, rows.Count);
        Assert.Equal(1, rows[0].Row["b"]);
    }

    [Fact]
    public void NameMappingResolvesNestedListsMapsAndStructs()
    {
        // nonnullable.impala.parquet has legacy list/map structures and no ids.
        var path = Fixtures.Path("corpus", "nonnullable.impala.parquet");
        using var s = System.IO.File.OpenRead(path);
        var inferred = ParquetFormat.InferSchema(s);
        var mapping = NameMapping.FromSchema(inferred);
        s.Position = 0;
        var row = ParquetFormat.Instance.Read(s, inferred, new ReadOptions { NameMapping = mapping }).Single().Row;
        Assert.Equal(8L, row["ID"]);
        Assert.Equal([-1], ((List<object?>)row["Int_Array"]!).Cast<int>());
        var map = (List<KeyValuePair<object?, object?>>)row["Int_Map"]!;
        Assert.Equal("k1", map[0].Key);
        Assert.Equal(-1, map[0].Value);
        var nested = (Record)row["nested_Struct"]!;
        Assert.Equal(-1, nested["a"]);
    }

    [Fact]
    public void FilterSkipsRowGroupsButKeepsPositions()
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "name", IcebergTypes.String),
            NestedField.Optional(3, "score", IcebergTypes.Double),
            NestedField.Optional(4, "nested", new StructType(NestedField.Optional(5, "k", IcebergTypes.Int))));
        var rows = Enumerable.Range(0, 2000).Select(i => new Record(schema, (long)i, $"name-{i:D5}", i % 10 == 0 ? double.NaN : i * 0.5,
            new Record((StructType)schema.Columns[3].Type, i / 100))).ToList();
        var file = TestIO.Write(schema, rows, new Dictionary<string, string> { [ParquetFormat.RowGroupSizeProperty] = "4096" });
        Assert.True(file.SplitOffsets!.Count > 4);

        List<(long Position, Record Row)> Filtered(Expression e) =>
            TestIO.Read(file.Bytes, schema, new ReadOptions { Filter = Binder.Bind(schema, e) });

        var gt = Filtered(Expr.GreaterThanOrEqual("id", 1500L));
        Assert.True(gt.Count < 2000 && gt.Count >= 500);
        Assert.All(gt, r => Assert.Equal(r.Position, (long)r.Row["id"]!));
        Assert.Contains(gt, r => (long)r.Row["id"]! == 1999);

        var eq = Filtered(Expr.Equal("name", "name-00042"));
        Assert.Contains(eq, r => (long)r.Row["id"]! == 42);
        Assert.True(eq.Count < 2000);
        Assert.All(eq, r => Assert.Equal(r.Position, (long)r.Row["id"]!));

        var nestedEq = Filtered(Expr.Equal("nested.k", 19));
        Assert.Contains(nestedEq, r => (long)r.Row["id"]! == 1900);
        Assert.True(nestedEq.Count < 2000);

        Assert.Empty(Filtered(Expr.LessThan("id", -1L)));
        Assert.Equal(2000, Filtered(Expr.IsNaN("score")).Count);
        Assert.Equal(2000, Filtered(Expr.NotNull("name")).Count);
        Assert.Empty(Filtered(Expr.IsNull("name")));
    }
}
