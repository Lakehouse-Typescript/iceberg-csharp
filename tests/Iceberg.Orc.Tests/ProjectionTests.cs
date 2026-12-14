using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Mapping;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

public class ProjectionTests
{
    private static readonly Schema WriteSchema = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "f", IcebergTypes.Float),
        NestedField.Optional(3, "amount", IcebergTypes.Decimal(9, 2)),
        NestedField.Optional(4, "day", IcebergTypes.Date),
        NestedField.Optional(5, "name", IcebergTypes.String),
        NestedField.Optional(6, "nested", new StructType(
            NestedField.Optional(7, "a", IcebergTypes.Int),
            NestedField.Optional(8, "b", IcebergTypes.String))));

    private static byte[] File()
    {
        var nested = (StructType)WriteSchema.Columns[5].Type;
        return OrcTestUtil.Write(WriteSchema,
        [
            new Record(WriteSchema, 1, 1.25f, new IcebergDecimal(12345, 2), 10, "x", new Record(nested, 5, "five")),
            new Record(WriteSchema, 2, null, null, -1, null, null),
        ]).Bytes;
    }

    [Fact]
    public void ProjectsByIdWithRenamesReorderingAndPromotion()
    {
        var projection = new Schema(
            NestedField.Optional(6, "renamed", new StructType(NestedField.Optional(8, "bee", IcebergTypes.String))),
            NestedField.Optional(4, "when", IcebergTypes.Timestamp),
            NestedField.Optional(3, "amount", IcebergTypes.Decimal(12, 2)),
            NestedField.Optional(2, "f", IcebergTypes.Double),
            NestedField.Required(1, "id", IcebergTypes.Long));
        var rows = OrcTestUtil.ReadAll(File(), projection);
        var first = rows[0].Row;
        Assert.Equal("five", ((Record)first[0]!)[0]);
        Assert.Equal(10L * Values.MicrosPerDay, first[1]);
        Assert.Equal(new IcebergDecimal(12345, 2), first[2]);
        Assert.Equal(1.25, first[3]);
        Assert.Equal(1L, first[4]);
        Assert.Equal(new object?[] { null, -Values.MicrosPerDay, null, null, 2L }, rows[1].Row.Values);
    }

    [Fact]
    public void DateToNanosecondTimestampPromotion()
    {
        var rows = OrcTestUtil.ReadAll(File(), new Schema(NestedField.Optional(4, "day", IcebergTypes.TimestampNs)));
        Assert.Equal(10L * Values.MicrosPerDay * 1000, rows[0].Row[0]);
    }

    [Fact]
    public void MissingFieldsUseInitialDefaultsOrNull()
    {
        var projection = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Int),
            new NestedField(50, "added", IcebergTypes.String, false, initialDefault: JsonValue.Create("dflt")),
            NestedField.Optional(51, "plain", IcebergTypes.Long),
            NestedField.Optional(52, "unknown", IcebergTypes.Unknown),
            new NestedField(53, "added_struct", new StructType(new NestedField(54, "q", IcebergTypes.Int, false, initialDefault: JsonValue.Create(9))), false,
                initialDefault: new JsonObject()));
        var rows = OrcTestUtil.ReadAll(File(), projection);
        Assert.All(rows, r =>
        {
            Assert.Equal("dflt", r.Row[1]);
            Assert.Null(r.Row[2]);
            Assert.Null(r.Row[3]);
            Assert.Equal(9, ((Record)r.Row[4]!)[0]);
        });
        Assert.NotSame(rows[0].Row[4], rows[1].Row[4]);
    }

    [Fact]
    public void UnknownProjectionIgnoresTheFileColumn()
    {
        var rows = OrcTestUtil.ReadAll(File(), new Schema(NestedField.Optional(5, "name", IcebergTypes.Unknown)));
        Assert.All(rows, r => Assert.Null(r.Row[0]));
    }

    [Fact]
    public void IncompatibleTypesFailAtPlanning()
    {
        var e = Assert.Throws<ValidationException>(() =>
            OrcFormat.Instance.Read(new MemoryStream(File()), new Schema(NestedField.Optional(5, "name", IcebergTypes.Int)), ReadOptions.Default));
        Assert.Contains("name", e.Message, StringComparison.Ordinal);
        Assert.Throws<ValidationException>(() =>
            OrcFormat.Instance.Read(new MemoryStream(File()), new Schema(NestedField.Optional(3, "amount", IcebergTypes.Decimal(9, 1))), ReadOptions.Default));
        Assert.Throws<ValidationException>(() =>
            OrcFormat.Instance.Read(new MemoryStream(File()), new Schema(NestedField.Optional(6, "nested", IcebergTypes.String)), ReadOptions.Default));
    }

    [Fact]
    public void FilesWithoutIdsUseTheNameMapping()
    {
        // go-struct.orc (Go writer, no Iceberg ids): struct<s:struct<x:bigint,n:struct<y:string>,z:struct<q:bigint>>,tail:bigint>
        var path = Fixtures.CorpusFile("go-struct.orc");
        var projection = new Schema(
            NestedField.Optional(100, "last", IcebergTypes.Long),
            NestedField.Optional(101, "outer", new StructType(
                NestedField.Optional(102, "inner", new StructType(NestedField.Optional(103, "why", IcebergTypes.String))),
                NestedField.Optional(104, "ex", IcebergTypes.Long))));
        var mapping = NameMapping.Parse("""
            [
              {"field-id": 100, "names": ["tail"]},
              {"field-id": 101, "names": ["s"], "fields": [
                {"field-id": 104, "names": ["x"]},
                {"field-id": 102, "names": ["n"], "fields": [{"field-id": 103, "names": ["y"]}]}
              ]}
            ]
            """);
        var mapped = OrcTestUtil.ReadAll(path, projection, new ReadOptions { NameMapping = mapping });

        var inferred = OrcTestUtil.ReadAll(path, ReadSchema(path));
        Assert.Equal(inferred.Count, mapped.Count);
        for (var i = 0; i < mapped.Count; i++)
        {
            var source = inferred[i].Row;
            var s = (Record?)source["s"];
            Assert.Equal(source["tail"], mapped[i].Row[0]);
            var outer = (Record?)mapped[i].Row[1];
            Assert.Equal(s is null, outer is null);
            if (s is not null)
            {
                Assert.Equal(s["x"], outer!["ex"]);
                Assert.Equal(((Record?)s["n"])?["y"], ((Record?)outer["inner"])?["why"]);
            }
        }
    }

    [Fact]
    public void FilesWithoutIdsAndNoMappingMatchByProjectionNames()
    {
        var path = Fixtures.CorpusFile("go-integers.orc");
        var projection = new Schema(NestedField.Optional(9, "i", IcebergTypes.Long), NestedField.Optional(8, "b", IcebergTypes.Int));
        var rows = OrcTestUtil.ReadAll(path, projection);
        var inferred = OrcTestUtil.ReadAll(path, ReadSchema(path));
        Assert.Equal(inferred.Select(r => (long?)(int?)r.Row["i"]), rows.Select(r => (long?)r.Row[0]));
        Assert.Equal(inferred.Select(r => r.Row["b"]), rows.Select(r => r.Row[1]));
    }

    [Fact]
    public void IcebergIdsTakePrecedenceOverNames()
    {
        // Field 5 was written as "name"; a projection field called "name" with another id must not match it.
        var rows = OrcTestUtil.ReadAll(File(), new Schema(NestedField.Optional(77, "name", IcebergTypes.String)));
        Assert.All(rows, r => Assert.Null(r.Row[0]));
    }

    private static Schema ReadSchema(string path)
    {
        using var stream = System.IO.File.OpenRead(path);
        return OrcFormat.ReadSchema(stream);
    }
}
