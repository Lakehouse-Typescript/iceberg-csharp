using Iceberg.Data;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

public class MetricsTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "name", IcebergTypes.String),
        NestedField.Optional(3, "score", IcebergTypes.Double),
        NestedField.Optional(4, "ratio", IcebergTypes.Float),
        NestedField.Optional(5, "tags", new ListType(6, IcebergTypes.String, false)),
        NestedField.Optional(7, "loc", new StructType(
            NestedField.Optional(8, "lat", IcebergTypes.Double),
            NestedField.Optional(9, "day", IcebergTypes.Date))),
        NestedField.Optional(10, "amount", IcebergTypes.Decimal(10, 2)),
        NestedField.Optional(11, "ts", IcebergTypes.TimestampTz),
        NestedField.Optional(12, "nothing", IcebergTypes.Unknown));

    private static List<Record> Rows()
    {
        var loc = (StructType)Schema.Columns[5].Type;
        return
        [
            new Record(Schema, 3, "user07", 1.5, 0.5f, new List<object?> { "a", "b" }, new Record(loc, 10.0, 100), new IcebergDecimal(1234, 2), 1_000L, null),
            new Record(Schema, 1, null, double.NaN, float.NaN, null, null, null, null, null),
            new Record(Schema, 7, "user03", -2.25, 2.0f, new List<object?> { null, "zz" }, new Record(loc, null, -5), new IcebergDecimal(-99, 2), -2_000L, null),
            new Record(Schema, 5, "user06", double.NaN, -0.0f, new List<object?>(), new Record(loc, -3.5, null), null, 3_000L, null),
        ];
    }

    [Fact]
    public void AppenderReportsCountsBoundsAndSizes()
    {
        var (bytes, metrics, _) = OrcTestUtil.Write(Schema, Rows());
        Assert.Equal(4, metrics.RecordCount);

        Assert.Equal(4, metrics.ValueCounts![1]);
        Assert.Equal(0, metrics.NullValueCounts![1]);
        Assert.Equal(1, Conversions.FromBytes(IcebergTypes.Int, metrics.LowerBounds![1]));
        Assert.Equal(7, Conversions.FromBytes(IcebergTypes.Int, metrics.UpperBounds![1]));

        Assert.Equal((4L, 1L), (metrics.ValueCounts[2], metrics.NullValueCounts[2]));
        Assert.Equal("user03", Conversions.FromBytes(IcebergTypes.String, metrics.LowerBounds[2]));
        Assert.Equal("user07", Conversions.FromBytes(IcebergTypes.String, metrics.UpperBounds[2]));

        // NaNs are counted separately and never become bounds.
        Assert.Equal(2, metrics.NanValueCounts![3]);
        Assert.Equal(-2.25, Conversions.FromBytes(IcebergTypes.Double, metrics.LowerBounds[3]));
        Assert.Equal(1.5, Conversions.FromBytes(IcebergTypes.Double, metrics.UpperBounds[3]));
        Assert.Equal(1, metrics.NanValueCounts[4]);
        Assert.Equal(-0.0f, (float)Conversions.FromBytes(IcebergTypes.Float, metrics.LowerBounds[4]));
        Assert.True(float.IsNegative((float)Conversions.FromBytes(IcebergTypes.Float, metrics.LowerBounds[4])));
        Assert.Equal(2.0f, Conversions.FromBytes(IcebergTypes.Float, metrics.UpperBounds[4]));

        // List elements: one value per element (5 elements, 1 null).
        Assert.Equal((4L, 1L), (metrics.ValueCounts[6], metrics.NullValueCounts[6]));

        // Struct children count a value per row, null when the parent struct is null.
        Assert.Equal((4L, 2L), (metrics.ValueCounts[8], metrics.NullValueCounts[8]));
        Assert.Equal(-3.5, Conversions.FromBytes(IcebergTypes.Double, metrics.LowerBounds[8]));
        Assert.Equal(-5, Conversions.FromBytes(IcebergTypes.Date, metrics.LowerBounds[9]));
        Assert.Equal(100, Conversions.FromBytes(IcebergTypes.Date, metrics.UpperBounds[9]));

        Assert.Equal(new IcebergDecimal(-99, 2), Conversions.FromBytes(IcebergTypes.Decimal(10, 2), metrics.LowerBounds[10]));
        Assert.Equal(new IcebergDecimal(1234, 2), Conversions.FromBytes(IcebergTypes.Decimal(10, 2), metrics.UpperBounds[10]));
        Assert.Equal(-2_000L, Conversions.FromBytes(IcebergTypes.TimestampTz, metrics.LowerBounds[11]));
        Assert.Equal(3_000L, Conversions.FromBytes(IcebergTypes.TimestampTz, metrics.UpperBounds[11]));

        Assert.False(metrics.ValueCounts.ContainsKey(12)); // unknown columns have no metrics

        // Column sizes: the on-disk stream bytes of every written column, by field id.
        Assert.NotNull(metrics.ColumnSizes);
        foreach (var id in new[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 })
        {
            Assert.True(metrics.ColumnSizes!.TryGetValue(id, out var size) && size > 0, $"missing column size for {id}");
        }

        Assert.True(metrics.ColumnSizes!.Values.Sum() < bytes.Length);
    }

    [Fact]
    public void MetricsModesAreHonoured()
    {
        var props = new Dictionary<string, string>
        {
            ["write.metadata.metrics.default"] = "counts",
            ["write.metadata.metrics.column.name"] = "truncate(2)",
            ["write.metadata.metrics.column.id"] = "none",
        };
        var config = MetricsConfig.FromProperties(props, Schema);
        var (_, metrics, _) = OrcTestUtil.Write(Schema, Rows(), metrics: config);
        Assert.False(metrics.ValueCounts!.ContainsKey(1));
        Assert.False(metrics.ColumnSizes!.ContainsKey(1));
        Assert.False(metrics.LowerBounds!.ContainsKey(3));
        Assert.Equal(4, metrics.ValueCounts[3]);
        Assert.Equal("us", Conversions.FromBytes(IcebergTypes.String, metrics.LowerBounds[2]));
        Assert.Equal("ut", Conversions.FromBytes(IcebergTypes.String, metrics.UpperBounds![2]));
    }

    [Fact]
    public void LengthTracksBytesWritten()
    {
        using var output = new MemoryStream();
        var appender = OrcFormat.Instance.CreateAppender(output, SampleData.AllTypes, new WriteOptions
        {
            Properties = new Dictionary<string, string> { ["write.orc.stripe-size-bytes"] = "20000" },
        });
        var lengths = new List<long>();
        foreach (var row in SampleData.AllTypesRows(400))
        {
            appender.Add(row);
            lengths.Add(appender.Length);
        }

        Assert.True(lengths[^1] > lengths[0]);
        appender.Close();
        Assert.Equal(output.Length, appender.Length);
        Assert.True(appender.SplitOffsets!.Count > 1);
        Assert.Throws<InvalidOperationException>(() => appender.Add(SampleData.AllTypesRows(1)[0]));
    }
}
