using System.Text;
using Iceberg.Data;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Tests;

public class MetricsTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "f", IcebergTypes.Float),
        NestedField.Optional(3, "d", IcebergTypes.Double),
        NestedField.Optional(4, "s", IcebergTypes.String),
        NestedField.Optional(5, "dec", IcebergTypes.Decimal(20, 3)),
        NestedField.Optional(6, "st", new StructType(NestedField.Optional(7, "x", IcebergTypes.Int))),
        NestedField.Optional(8, "li", new ListType(9, IcebergTypes.Int, false)),
        NestedField.Optional(10, "v", IcebergTypes.Variant),
        NestedField.Optional(11, "g", new GeoType(TypeId.Geometry, null, null)),
        NestedField.Optional(12, "dt", IcebergTypes.Date),
        NestedField.Optional(13, "u", IcebergTypes.Unknown));

    private static List<Record> Rows() =>
    [
        new(Schema, 1L, 1.5f, double.NaN, "banana", new IcebergDecimal(-12345, 3), new Record((StructType)Schema.Columns[5].Type, 10),
            new List<object?> { 1, null, 3 }, Variant.Of(1L), Geo.Wkt.ToWkb("POINT (1 2)"), 100, null),
        new(Schema, 2L, float.NaN, -0.0, "apple", null, new Record((StructType)Schema.Columns[5].Type, [null]),
            new List<object?>(), null, Geo.Wkt.ToWkb("POINT (-3 5)"), -5, null),
        new(Schema, 3L, null, 0.0, null, new IcebergDecimal(999, 3), null, null, Variant.Of("x"), null, null, null),
        new(Schema, 4L, -2.5f, 7.25, "cherry pie with a very long name that exceeds sixteen characters", new IcebergDecimal(5, 3),
            new Record((StructType)Schema.Columns[5].Type, -7), new List<object?> { 7 }, null, null, 365, null),
    ];

    [Fact]
    public void CollectsCountsNaNsAndBounds()
    {
        var file = TestIO.Write(Schema, Rows());
        var m = file.Metrics;
        Assert.Equal(4, m.RecordCount);

        Assert.Equal(4, m.ValueCounts![1]);
        Assert.Equal(0, m.NullValueCounts![1]);
        Assert.Equal(1L, Conversions.FromBytes(IcebergTypes.Long, m.LowerBounds![1]));
        Assert.Equal(4L, Conversions.FromBytes(IcebergTypes.Long, m.UpperBounds![1]));

        Assert.Equal(1, m.NullValueCounts[2]);
        Assert.Equal(1, m.NanValueCounts![2]);
        Assert.Equal(-2.5f, Conversions.FromBytes(IcebergTypes.Float, m.LowerBounds[2]));
        Assert.Equal(1.5f, Conversions.FromBytes(IcebergTypes.Float, m.UpperBounds[2]));

        Assert.Equal(1, m.NanValueCounts[3]);
        Assert.Equal(-0.0, (double)Conversions.FromBytes(IcebergTypes.Double, m.LowerBounds[3]));
        Assert.True(double.IsNegative((double)Conversions.FromBytes(IcebergTypes.Double, m.LowerBounds[3])));
        Assert.Equal(7.25, Conversions.FromBytes(IcebergTypes.Double, m.UpperBounds[3]));

        Assert.Equal("apple", Conversions.FromBytes(IcebergTypes.String, m.LowerBounds[4]));
        // truncate(16): the upper bound is truncated and incremented.
        Assert.Equal("cherry pie with!", Conversions.FromBytes(IcebergTypes.String, m.UpperBounds[4]));

        Assert.Equal(new IcebergDecimal(-12345, 3), Conversions.FromBytes(IcebergTypes.Decimal(20, 3), m.LowerBounds[5]));
        Assert.Equal(new IcebergDecimal(999, 3), Conversions.FromBytes(IcebergTypes.Decimal(20, 3), m.UpperBounds[5]));

        // Nested struct field: nulls include the rows where the struct is null.
        Assert.Equal(4, m.ValueCounts[7]);
        Assert.Equal(2, m.NullValueCounts[7]);
        Assert.Equal(-7, Conversions.FromBytes(IcebergTypes.Int, m.LowerBounds[7]));

        // List elements are counted per element.
        Assert.Equal(4, m.ValueCounts[9]);
        Assert.Equal(1, m.NullValueCounts[9]);

        Assert.Equal(2, m.NullValueCounts[10]);
        Assert.False(m.LowerBounds.ContainsKey(10));

        // Geometry bounds are bounding-box corners.
        Assert.True(m.LowerBounds.ContainsKey(11));
        Assert.Equal(new Geo.Coordinate(-3, 2), Geo.BoundingBox.DecodePoint(m.LowerBounds[11]));
        Assert.Equal(new Geo.Coordinate(1, 5), Geo.BoundingBox.DecodePoint(m.UpperBounds[11]));

        Assert.Equal(-5, Conversions.FromBytes(IcebergTypes.Date, m.LowerBounds[12]));
        Assert.False(m.ValueCounts.ContainsKey(13));
    }

    [Fact]
    public void ColumnSizesAreCompressedChunkSizes()
    {
        var file = TestIO.Write(Schema, Enumerable.Range(0, 300).SelectMany(_ => Rows()),
            new Dictionary<string, string> { [ParquetFormat.RowGroupSizeProperty] = "2000" });
        using var s = new MemoryStream(file.Bytes);
        var reader = ParquetFileReader.Open(s);
        Assert.True(reader.Metadata.RowGroups.Count > 1);
        var expected = new Dictionary<int, long>();
        foreach (var group in reader.Metadata.RowGroups)
        {
            for (var c = 0; c < group.Columns.Count; c++)
            {
                var leaf = reader.Schema.Leaves[c];
                var id = leaf.Element.FieldId ?? leaf.Parent!.Element.FieldId!.Value;
                expected[id] = expected.GetValueOrDefault(id) + group.Columns[c].MetaData!.TotalCompressedSize;
            }
        }

        Assert.Equal(expected.OrderBy(kv => kv.Key), file.Metrics.ColumnSizes!.OrderBy(kv => kv.Key));
        Assert.Equal(1200, file.Metrics.RecordCount);
    }

    [Fact]
    public void MetricsModesAreHonoured()
    {
        var config = MetricsConfig.FromProperties(new Dictionary<string, string>
        {
            [MetricsConfig.DefaultModeProperty] = "counts",
            [MetricsConfig.ColumnModePrefix + "s"] = "full",
            [MetricsConfig.ColumnModePrefix + "id"] = "none",
        }, Schema);
        var file = TestIO.Write(Schema, Rows(), metrics: config);
        var m = file.Metrics;
        Assert.False(m.ValueCounts!.ContainsKey(1));
        Assert.False(m.ColumnSizes!.ContainsKey(1));
        Assert.True(m.ValueCounts.ContainsKey(2));
        Assert.False(m.LowerBounds!.ContainsKey(2));
        Assert.Equal("cherry pie with a very long name that exceeds sixteen characters", Conversions.FromBytes(IcebergTypes.String, m.UpperBounds![4]));
    }

    [Fact]
    public void ParquetStatisticsAreWritten()
    {
        var file = TestIO.Write(Schema, Rows());
        using var s = new MemoryStream(file.Bytes);
        var reader = ParquetFileReader.Open(s);
        var columns = reader.Metadata.RowGroups[0].Columns;
        Statistics? Stats(string path) => columns[reader.Schema.Leaves.Single(l => l.DottedPath == path).ColumnIndex].MetaData!.Statistics;

        Assert.Equal(1L, BitConverter.ToInt64(Stats("id")!.MinValue));
        Assert.Equal(4L, BitConverter.ToInt64(Stats("id")!.MaxValue));
        Assert.Equal(0, Stats("id")!.NullCount);
        Assert.Equal(-2.5f, BitConverter.ToSingle(Stats("f")!.MinValue));
        Assert.Equal(1.5f, BitConverter.ToSingle(Stats("f")!.MaxValue));
        Assert.True(double.IsNegative(BitConverter.ToDouble(Stats("d")!.MinValue)));
        Assert.Equal(7.25, BitConverter.ToDouble(Stats("d")!.MaxValue));
        Assert.Equal("apple", Encoding.UTF8.GetString(Stats("s")!.MinValue!));
        Assert.Equal(1, Stats("s")!.NullCount);
        Assert.Equal(-12345, BitConverter.ToInt32(new byte[4].Concat(Stats("dec")!.MinValue!).TakeLast(4).Reverse().ToArray()));
        Assert.Null(Stats("g")?.MinValue);
        Assert.Null(Stats("v.value")?.MinValue);
        Assert.Equal(reader.Schema.Leaves.Count, reader.Metadata.ColumnOrderCount);
    }
}
