using Iceberg.Data;
using Iceberg.Types;

namespace Iceberg.Parquet.Tests;

/// <summary>GEOMETRY/GEOGRAPHY columns (parquet-testing data/geospatial, also vendored by iceberg-go).</summary>
public class GeoTests
{
    private static Schema Infer(string file)
    {
        using var s = File.OpenRead(Fixtures.Path("corpus", file));
        return ParquetFormat.InferSchema(s);
    }

    private static List<Record> ReadAll(string file, Schema schema)
    {
        using var s = File.OpenRead(Fixtures.Path("corpus", file));
        return ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).Select(r => r.Row).ToList();
    }

    [Theory]
    [InlineData("crs-default.parquet", "geometry", TypeId.Geometry, null, null)]
    [InlineData("crs-srid.parquet", "geometry", TypeId.Geometry, "srid:5070", null)]
    [InlineData("crs-projjson.parquet", "geometry", TypeId.Geometry, "projjson:projjson_epsg_5070", null)]
    // The algorithm is optional in the logical type (absent means the default, spherical).
    [InlineData("crs-geography.parquet", "geography", TypeId.Geography, null, null)]
    [InlineData("geography-points.parquet", "geometry", TypeId.Geography, null, "spherical")]
    public void InfersSpatialTypes(string file, string column, TypeId kind, string? crs, string? algorithm)
    {
        var type = Assert.IsType<GeoType>(Infer(file).FindField(column)!.Type);
        Assert.Equal(kind, type.TypeId);
        Assert.Equal(crs, type.Crs);
        Assert.Equal(algorithm, type.Algorithm);
    }

    [Fact]
    public void ArbitraryCrsIsKept()
    {
        var type = Assert.IsType<GeoType>(Infer("crs-arbitrary-value.parquet").FindField("geometry")!.Type);
        Assert.StartsWith("{\"$schema\":\"https://proj.org/schemas/", type.Crs, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("geospatial.parquet")]
    [InlineData("crs-srid.parquet")]
    [InlineData("crs-geography.parquet")]
    public void WkbMatchesWktColumn(string file)
    {
        var schema = Infer(file);
        var geoColumn = schema.Columns.First(c => c.Type is GeoType).Name;
        var rows = ReadAll(file, schema);
        Assert.NotEmpty(rows);
        var compared = 0;
        foreach (var row in rows)
        {
            if (row["wkt"] is string wkt && row[geoColumn] is byte[] wkb)
            {
                Assert.Equal(Geo.Wkt.Format(Geo.Wkt.Parse(wkt)), Geo.Wkt.FromWkb(wkb));
                compared++;
            }
            else
            {
                Assert.Equal(row["wkt"] is null, row[geoColumn] is null);
            }
        }

        Assert.True(compared > 0);
    }

    [Theory]
    [InlineData("geospatial.parquet")]
    [InlineData("crs-projjson.parquet")]
    [InlineData("geography-polygons.parquet")]
    public void RewritingKeepsTypesAndValues(string file)
    {
        var schema = Infer(file);
        var rows = ReadAll(file, schema);
        var written = TestIO.Write(schema, rows);
        using (var s = new MemoryStream(written.Bytes))
        {
            var reinferred = ParquetFormat.InferSchema(s);
            foreach (var f in schema.Columns)
            {
                Assert.Equal(f.Type, reinferred.FindField(f.Id)!.Type);
            }
        }

        Assert.Equal(rows, TestIO.Read(written.Bytes, schema).Select(r => r.Row));
        // Geometry bounds are bounding boxes; geography bounds only when every value is point-like.
        var geo = schema.Columns.First(c => c.Type is GeoType);
        if (geo.Type.TypeId == TypeId.Geometry && rows.Any(r => r[geo.Name] is not null))
        {
            Assert.True(written.Metrics.LowerBounds!.ContainsKey(geo.Id));
        }
    }
}
