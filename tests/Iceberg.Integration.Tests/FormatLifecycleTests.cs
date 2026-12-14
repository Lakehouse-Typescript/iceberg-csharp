using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Geo;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Transforms;
using Iceberg.Types;
using Iceberg.Variants;
using Record = Iceberg.Data.Record;

namespace Iceberg.Integration.Tests;

/// <summary>Whole-table lifecycles run against every data file format.</summary>
public class FormatLifecycleTests
{
    public static TheoryData<string> Formats => FormatList.All;

    private static Table NewTable(string format, int version, Schema schema, PartitionSpec? spec = null)
    {
        Modules.EnsureLoaded();
        var catalog = new InMemoryCatalog("fmt", new InMemoryFileIO(), "mem://wh");
        catalog.CreateNamespace(["db"]);
        return catalog.CreateTable(TableIdentifier.Of("db", "t"), schema, spec, properties: new Dictionary<string, string>
        {
            ["format-version"] = version.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["write.format.default"] = format,
            ["write.delete.format.default"] = format,
        });
    }

    private static void Append(Table table, IEnumerable<Record> rows)
    {
        using var w = new TableWriter(table);
        w.WriteAll(rows);
        var append = table.NewAppend();
        foreach (var f in w.Complete())
        {
            append.AppendFile(f);
        }

        append.Commit();
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void V2_lifecycle(string format)
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "category", IcebergTypes.String),
            NestedField.Optional(3, "qty", IcebergTypes.Int),
            NestedField.Optional(4, "price", IcebergTypes.Decimal(9, 2)),
            NestedField.Optional(5, "tags", new ListType(6, IcebergTypes.String, false)),
            NestedField.Optional(7, "attrs", new MapType(8, IcebergTypes.String, 9, IcebergTypes.Int, false)),
            NestedField.Optional(10, "loc", new StructType(NestedField.Optional(11, "lat", IcebergTypes.Double))));
        var table = NewTable(format, 2, schema, new PartitionSpec(0, [new PartitionField(2, 1000, "category", Transform.Identity)]));
        Record Row(long id, string cat) => new(table.Schema, id, cat, (int)id * 10, new IcebergDecimal(id * 199, 2),
            new List<object?> { "t" + id }, new List<KeyValuePair<object?, object?>> { new("k", (int)id) }, new Record((StructType)table.Schema.FindField("loc")!.Type, (double)id));

        Append(table, [Row(1, "a"), Row(2, "a"), Row(3, "b")]);
        Append(table, [Row(4, "b")]);
        Assert.Equal(Enumerable.Range(1, 4).Select(i => (long)i), Ids(table));

        var r = table.ReadRows().Single(x => (long)x["id"]! == 2);
        Assert.Equal(20, r["qty"]);
        Assert.Equal("3.98", r["price"]!.ToString());
        Assert.Equal("t2", ((List<object?>)r["tags"]!)[0]);
        Assert.Equal(2, ((List<KeyValuePair<object?, object?>>)r["attrs"]!)[0].Value);
        Assert.Equal(2.0, ((Record)r["loc"]!)[0]);

        // Evolution: promote int → long, rename, add; old files are read by field id.
        table.UpdateSchema().UpdateColumn("qty", IcebergTypes.Long).RenameColumn("price", "cost").AddColumn("note", IcebergTypes.String).Commit();
        Assert.Equal(20L, table.ReadRows().Single(x => (long)x["id"]! == 2)["qty"]);
        Append(table, [new Record(table.Schema, 5L, "a", 50L, new IcebergDecimal(1, 2), null, null, null, "new")]);

        // Position deletes and equality deletes written in this format.
        var fileA = table.NewScan().Where(Expr.Equal("category", "a")).PlanFiles().First(t => t.File.RecordCount == 2).File;
        var pos = new PositionDeleteWriter(table);
        pos.Delete(fileA.FilePath, 0);
        table.NewRowDelta().AddDeletes(pos.Write(table.Spec, fileA.Partition)).Commit();
        var eq = new EqualityDeleteWriter(table, "id");
        eq.Delete(3L);
        table.NewRowDelta().AddDeletes(eq.Write(table.Spec, new PartitionData(fileA.Partition.Type, ["b"]))).Commit();
        Assert.Equal([2L, 4L, 5L], Ids(table));

        // Filters prune by partition and by column metrics, and are applied to rows.
        Assert.Equal([4L], Ids(table, Expr.Equal("category", "b")));
        Assert.Equal([5L], Ids(table, Expr.GreaterThan("qty", 40L)));
        Assert.Equal([5L], Ids(table, Expr.Equal("note", "new")));

        Compaction.RewriteDataFiles(table);
        Assert.Equal([2L, 4L, 5L], Ids(table));
        Assert.All(table.NewScan().PlanFiles(), t => Assert.Equal(format.ToUpperInvariant(), t.File.FileFormat));
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public void V3_types_and_deletion_vectors(string format)
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "ts_ns", IcebergTypes.TimestampTzNs),
            NestedField.Optional(3, "payload", IcebergTypes.Variant),
            NestedField.Optional(4, "shape", new GeoType(TypeId.Geometry, null, null)),
            NestedField.Optional(5, "later", IcebergTypes.Unknown),
            NestedField.Optional(6, "uid", IcebergTypes.Uuid),
            NestedField.Optional(7, "t", IcebergTypes.Time),
            NestedField.Optional(8, "d", IcebergTypes.Date),
            NestedField.Optional(9, "bin", IcebergTypes.Fixed(3)));
        var table = NewTable(format, 3, schema);
        var uid = Guid.Parse("f79c3e09-677c-4bbd-a479-3f349cb785e7");
        Append(table, Enumerable.Range(1, 4).Select(i => new Record(table.Schema, (long)i, 1_700_000_000_000_000_000L + i,
            Variant.FromJson($$"""{"n":{{i}},"s":"v{{i}}"}"""), Wkt.ToWkb($"POINT ({i} {-i})"), null, uid, 3_600_000_000L, 19_000 + i, new byte[] { 1, 2, (byte)i })));

        table.UpdateSchema().AddColumn("score", IcebergTypes.Double, defaultValue: 0.5).Commit();
        var file = table.NewScan().PlanFiles().Single().File;
        table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [file.FilePath] = [1] }).Commit();

        var rows = table.ReadRows(columns: ["id", "ts_ns", "payload", "shape", "later", "uid", "t", "d", "bin", "score", "_row_id"])
            .OrderBy(x => (long)x[0]!).ToList();
        Assert.Equal([1L, 3L, 4L], rows.Select(x => (long)x[0]!));
        var first = rows[0];
        Assert.Equal(1_700_000_000_000_000_001L, first[1]);
        Assert.Equal("""{"n":1,"s":"v1"}""", ((Variant)first[2]!).ToJson());
        Assert.Equal("POINT (1 -1)", Wkt.FromWkb((byte[])first[3]!));
        Assert.Null(first[4]);
        Assert.Equal(uid, first[5]);
        Assert.Equal(3_600_000_000L, first[6]);
        Assert.Equal(19_001, first[7]);
        Assert.Equal(new byte[] { 1, 2, 1 }, first[8]);
        Assert.Equal(0.5, first[9]);
        Assert.Equal(2L, rows[1][10]); // _row_id of id=3 is first_row_id + position 2

        Assert.Equal([4L], Ids(table, Expr.GreaterThan("ts_ns", 1_700_000_000_000_000_003L)));
        Assert.Equal(new Coordinate(1, -4), BoundingBox.DecodePoint(file.LowerBounds![4]));
    }

    private static List<long> Ids(Table table, Expression? filter = null) =>
        table.ReadRows(filter is null ? null : table.NewScan().Where(filter), ["id"]).Select(r => (long)r[0]!).Order().ToList();
}

internal static class FormatList
{
    public static TheoryData<string> All => ["avro", "orc", "parquet"];
}
