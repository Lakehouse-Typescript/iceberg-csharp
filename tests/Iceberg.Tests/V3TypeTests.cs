using System.Text.Json.Nodes;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Geo;
using Iceberg.IO;
using Iceberg.Types;
using Iceberg.Variants;
using Record = Iceberg.Data.Record;

namespace Iceberg.Tests;

public class V3TypeTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "payload", IcebergTypes.Variant),
        NestedField.Optional(3, "location", new GeoType(TypeId.Geometry, null, null)),
        NestedField.Optional(4, "area", new GeoType(TypeId.Geography, "OGC:CRS84", "spherical")),
        NestedField.Optional(5, "event_ns", IcebergTypes.TimestampNs),
        NestedField.Optional(6, "later", IcebergTypes.Unknown),
        new NestedField(7, "status", IcebergTypes.String, true, initialDefault: JsonValue.Create("new"), writeDefault: JsonValue.Create("new")));

    private static Table NewTable()
    {
        var catalog = new InMemoryCatalog("v3", new InMemoryFileIO(), "mem://wh");
        catalog.CreateNamespace(["db"]);
        return catalog.CreateTable(TableIdentifier.Of("db", "t"), Schema, properties: new Dictionary<string, string>
        {
            ["format-version"] = "3",
            ["write.format.default"] = "avro",
        });
    }

    [Fact]
    public void Writes_and_reads_every_v3_type()
    {
        var table = NewTable();
        Assert.Equal("new", table.Schema.FindField("status")!.WriteDefault!.GetValue<string>());

        var ns = 1_700_000_000_123_456_789L;
        var rows = new[]
        {
            new Record(table.Schema, 1L, Variant.FromJson("""{"kind":"click","n":3}"""), Wkt.ToWkb("POINT (1 2)"), Wkt.ToWkb("POINT (10 20)"), ns, null, "new"),
            new Record(table.Schema, 2L, Variant.Of(new List<object?> { 1L, "x" }), Wkt.ToWkb("LINESTRING (3 4, 5 -6)"), null, ns + 1, null, "done"),
        };

        using (var writer = new TableWriter(table))
        {
            writer.WriteAll(rows);
            var defaulted = writer.NewRecord();
            Assert.Equal("new", defaulted["status"]);
            defaulted["id"] = 3L;
            writer.Write(defaulted);
            var append = table.NewAppend();
            foreach (var f in writer.Complete())
            {
                append.AppendFile(f);
            }

            append.Commit();
        }

        var read = table.ReadRows().OrderBy(r => (long)r["id"]!).ToList();
        Assert.Equal(3, read.Count);
        Assert.Equal("""{"kind":"click","n":3}""", ((Variant)read[0]["payload"]!).ToJson());
        Assert.Equal("[1,\"x\"]", ((Variant)read[1]["payload"]!).ToJson());
        Assert.Equal("LINESTRING (3 4, 5 -6)", Wkt.FromWkb((byte[])read[1]["location"]!));
        Assert.Equal(ns, read[0]["event_ns"]);
        Assert.Null(read[0]["later"]);
        Assert.Equal("done", read[1]["status"]);
        Assert.Equal("new", read[2]["status"]);

        // Metrics: geometry bounds are bounding-box corners; no bounds for variant or unknown.
        var file = table.NewScan().PlanFiles().Single().File;
        Assert.Equal(new Coordinate(1, -6), BoundingBox.DecodePoint(file.LowerBounds![3]));
        Assert.Equal(new Coordinate(5, 4), BoundingBox.DecodePoint(file.UpperBounds![3]));
        // Variant bounds: per-path objects; paths with mixed types ($ inside the array of 1 and "x") get none.
        var lowerVariant = Variant.FromConcatenated(file.LowerBounds[2]);
        var upperVariant = Variant.FromConcatenated(file.UpperBounds[2]);
        Assert.Equal("""{"$['kind']":"click","$['n']":3}""", lowerVariant.ToJson());
        Assert.Equal("""{"$['kind']":"click","$['n']":3}""", upperVariant.ToJson());
        Assert.True(lowerVariant.Root.TryGetField("$['n']", out var n));
        Assert.Equal(VariantType.Int64, n.Type);
        Assert.False(file.ValueCounts!.ContainsKey(6));
        Assert.Equal(ns, Conversions.FromBytes(IcebergTypes.TimestampNs, file.LowerBounds[5]));

        // Pruning on nanosecond timestamps.
        Assert.Empty(table.NewScan().Where(Expr.GreaterThan("event_ns", ns + 5)).PlanFiles());
        Assert.Single(table.NewScan().Where(Expr.Equal("event_ns", ns + 1)).PlanFiles());
        Assert.Equal([2L], table.ReadRows(table.NewScan().Where(Expr.Equal("event_ns", ns + 1)), ["id"]).Select(r => (long)r[0]!));
    }

    [Fact]
    public void Unknown_columns_can_be_promoted_and_defaults_fill_old_rows()
    {
        var table = NewTable();
        using (var writer = new TableWriter(table))
        {
            writer.Write(new Record(table.Schema, 1L, null, null, null, null, null, "x"));
            var append = table.NewAppend();
            writer.Complete().ToList().ForEach(f => append.AppendFile(f));
            append.Commit();
        }

        table.UpdateSchema()
            .UpdateColumn("later", IcebergTypes.String)
            .AddColumn("score", IcebergTypes.Double, defaultValue: 1.5)
            .Commit();
        var row = Assert.Single(table.ReadRows());
        Assert.Null(row["later"]);
        Assert.Equal(1.5, row["score"]);
        Assert.Throws<ValidationException>(() => table.UpdateSchema().UpdateColumnDefault("status", null).Commit());
        table.UpdateSchema().UpdateColumnDefault("status", "fresh").Commit();
        Assert.Equal("fresh", table.Schema.FindField("status")!.WriteDefault!.GetValue<string>());
        Assert.Equal("new", table.Schema.FindField("status")!.InitialDefault!.GetValue<string>());
    }
}
