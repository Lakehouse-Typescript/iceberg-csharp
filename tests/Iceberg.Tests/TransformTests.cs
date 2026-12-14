using System.Numerics;
using System.Text;
using Iceberg.Transforms;
using Iceberg.Types;

namespace Iceberg.Tests;

public class TransformTests
{
    private static readonly long Ts20171116 = 1510871468000000L; // 2017-11-16T22:31:08 in µs

    // Iceberg spec, Appendix B "32-bit Hash Requirements" (cross-checked against PyIceberg/mmh3).
    public static TheoryData<IcebergType, object, int> SpecHashVectors => new()
    {
        { IcebergTypes.Int, 34, 2017239379 },
        { IcebergTypes.Long, 34L, 2017239379 },
        { IcebergTypes.Decimal(9, 2), new IcebergDecimal(1420, 2), -500754589 },
        { IcebergTypes.Date, 17486, -653330422 },
        { IcebergTypes.Time, 81068000000L, -662762989 },
        { IcebergTypes.Timestamp, Ts20171116, -2047944441 },
        { IcebergTypes.TimestampTz, Ts20171116, -2047944441 },
        { IcebergTypes.TimestampNs, 1510871468000001001L, -1207196810 },
        { IcebergTypes.String, "iceberg", 1210000089 },
        { IcebergTypes.Uuid, Guid.Parse("f79c3e09-677c-4bbd-a479-3f349cb785e7"), 1488055340 },
        { IcebergTypes.Fixed(4), new byte[] { 0, 1, 2, 3 }, -188683207 },
        { IcebergTypes.Binary, new byte[] { 0, 1, 2, 3 }, -188683207 },
        { IcebergTypes.Float, 1.0f, -142385009 },
        { IcebergTypes.Double, 1.0d, -142385009 },
        { IcebergTypes.Double, 0.0d, 1669671676 },
        { IcebergTypes.Double, -0.0d, 1669671676 },
    };

    [Theory]
    [MemberData(nameof(SpecHashVectors))]
    public void Murmur3_matches_spec_vectors(IcebergType type, object value, int expected) =>
        Assert.Equal(expected, Murmur3.HashValue(type, value));

    [Fact]
    public void Murmur3_handles_every_tail_length()
    {
        // Values from mmh3 (reference x86_32, seed 0).
        Assert.Equal(0, Murmur3.Hash([]));
        Assert.Equal(1009084850, Murmur3.Hash("a"u8));
        Assert.Equal(-392455434, Murmur3.Hash("abcde"u8));
        Assert.Equal(1651860712, Murmur3.HashLong(-1));
        Assert.Equal(-608597965, Murmur3.HashValue(IcebergTypes.Decimal(3, 2), new IcebergDecimal(-100, 2)));
    }

    // bucket[16] results computed with PyIceberg's BucketTransform.
    public static TheoryData<IcebergType, object, int> Bucket16Vectors => new()
    {
        { IcebergTypes.Int, 34, 3 },
        { IcebergTypes.Long, 34L, 3 },
        { IcebergTypes.Decimal(9, 2), new IcebergDecimal(1420, 2), 3 },
        { IcebergTypes.Date, 17486, 10 },
        { IcebergTypes.Time, 81068000000L, 3 },
        { IcebergTypes.Timestamp, Ts20171116, 7 },
        { IcebergTypes.TimestampNs, 1510871468000001001L, 6 },
        { IcebergTypes.String, "iceberg", 9 },
        { IcebergTypes.Uuid, Guid.Parse("f79c3e09-677c-4bbd-a479-3f349cb785e7"), 12 },
        { IcebergTypes.Binary, new byte[] { 0, 1, 2, 3 }, 9 },
    };

    [Theory]
    [MemberData(nameof(Bucket16Vectors))]
    public void Bucket_matches_pyiceberg(IcebergType type, object value, int expected)
    {
        var bucket = Transform.Bucket(16);
        Assert.True(bucket.CanTransform(type));
        Assert.Equal(expected, bucket.Apply(type, value));
        Assert.Equal(IcebergTypes.Int, bucket.ResultType(type));
    }

    [Fact]
    public void Bucket_rejects_unsupported_types_and_passes_null()
    {
        var bucket = Transform.Bucket(8);
        Assert.False(bucket.CanTransform(IcebergTypes.Double));
        Assert.False(bucket.CanTransform(IcebergTypes.Boolean));
        Assert.Null(bucket.Apply(IcebergTypes.Int, null));
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(-1, -10)]
    [InlineData(0, 0)]
    [InlineData(10, 10)]
    [InlineData(-10, -10)]
    [InlineData(19, 10)]
    public void Truncate_integers_floor_toward_negative_infinity(int value, int expected)
    {
        Assert.Equal(expected, Transform.Truncate(10).Apply(IcebergTypes.Int, value));
        Assert.Equal((long)expected, Transform.Truncate(10).Apply(IcebergTypes.Long, (long)value));
    }

    [Fact]
    public void Truncate_decimals_strings_and_binary()
    {
        var t10 = Transform.Truncate(10);
        Assert.Equal(new IcebergDecimal(1230, 2), t10.Apply(IcebergTypes.Decimal(9, 2), new IcebergDecimal(1234, 2)));
        Assert.Equal(new IcebergDecimal(-50, 2), Transform.Truncate(50).Apply(IcebergTypes.Decimal(9, 2), new IcebergDecimal(-5, 2)));

        Assert.Equal("ice", Transform.Truncate(3).Apply(IcebergTypes.String, "iceberg"));
        Assert.Equal("ab", Transform.Truncate(3).Apply(IcebergTypes.String, "ab"));
        // Truncation counts code points, never splitting a surrogate pair.
        Assert.Equal("😀a", Transform.Truncate(2).Apply(IcebergTypes.String, "😀abc"));

        Assert.Equal(new byte[] { 1, 2 }, Transform.Truncate(2).Apply(IcebergTypes.Binary, new byte[] { 1, 2, 3 }));
    }

    [Fact]
    public void Time_transforms_on_dates_and_timestamps()
    {
        const int date = 17486; // 2017-11-16
        Assert.Equal(47, Transform.Year.Apply(IcebergTypes.Date, date));
        Assert.Equal((47 * 12) + 10, Transform.Month.Apply(IcebergTypes.Date, date));
        Assert.Equal(17486, Transform.Day.Apply(IcebergTypes.Date, date));

        Assert.Equal(47, Transform.Year.Apply(IcebergTypes.Timestamp, Ts20171116));
        Assert.Equal(574, Transform.Month.Apply(IcebergTypes.TimestampTz, Ts20171116));
        Assert.Equal(17486, Transform.Day.Apply(IcebergTypes.Timestamp, Ts20171116));
        Assert.Equal(419686, Transform.Hour.Apply(IcebergTypes.Timestamp, Ts20171116));
        Assert.Equal(419686, Transform.Hour.Apply(IcebergTypes.TimestampNs, Ts20171116 * 1000));

        Assert.Equal(IcebergTypes.Date, Transform.Day.ResultType(IcebergTypes.Timestamp));
        Assert.Equal(IcebergTypes.Int, Transform.Hour.ResultType(IcebergTypes.Timestamp));
        Assert.False(Transform.Hour.CanTransform(IcebergTypes.Date));
    }

    [Fact]
    public void Time_transforms_floor_pre_epoch_values()
    {
        // One microsecond before the epoch belongs to 1969-12-31T23:00.
        Assert.Equal(-1, Transform.Year.Apply(IcebergTypes.Timestamp, -1L));
        Assert.Equal(-1, Transform.Month.Apply(IcebergTypes.Timestamp, -1L));
        Assert.Equal(-1, Transform.Day.Apply(IcebergTypes.Timestamp, -1L));
        Assert.Equal(-1, Transform.Hour.Apply(IcebergTypes.Timestamp, -1L));
        Assert.Equal(-1, Transform.Day.Apply(IcebergTypes.TimestampNs, -1L));
        Assert.Equal(-12, Transform.Month.Apply(IcebergTypes.Date, Values.DaysFromDate(new DateOnly(1969, 1, 1))));
    }

    [Theory]
    [InlineData("identity")]
    [InlineData("bucket[16]")]
    [InlineData("truncate[4]")]
    [InlineData("year")]
    [InlineData("month")]
    [InlineData("day")]
    [InlineData("hour")]
    [InlineData("void")]
    public void Transforms_round_trip_through_strings(string text)
    {
        var transform = Transform.Parse(text);
        Assert.Equal(text, transform.ToString());
        Assert.Equal(transform, Transform.Parse(transform.ToString()));
    }

    [Fact]
    public void Unknown_transforms_are_preserved_not_rejected()
    {
        var t = Transform.Parse("zorder");
        Assert.IsType<UnknownTransform>(t);
        Assert.Equal("zorder", t.ToString());
        Assert.Throws<NotSupportedException>(() => t.Apply(IcebergTypes.Int, 1));
    }

    [Fact]
    public void Single_value_serialization_round_trips()
    {
        var cases = new (IcebergType Type, object Value, string Hex)[]
        {
            (IcebergTypes.Boolean, true, "01"),
            (IcebergTypes.Int, 34, "22000000"),
            (IcebergTypes.Long, 34L, "2200000000000000"),
            (IcebergTypes.Double, 1.0d, "000000000000F03F"),
            (IcebergTypes.String, "iceberg", Convert.ToHexString(Encoding.UTF8.GetBytes("iceberg"))),
            (IcebergTypes.Uuid, Guid.Parse("f79c3e09-677c-4bbd-a479-3f349cb785e7"), "F79C3E09677C4BBDA4793F349CB785E7"),
            (IcebergTypes.Decimal(9, 2), new IcebergDecimal(1420, 2), "058C"),
            (IcebergTypes.Decimal(9, 2), new IcebergDecimal(-100, 2), "9C"),
        };

        foreach (var (type, value, hex) in cases)
        {
            var bytes = Conversions.ToBytes(type, value);
            Assert.Equal(hex, Convert.ToHexString(bytes));
            Assert.Equal(0, Values.Compare(type, value, Conversions.FromBytes(type, bytes)));
        }

        // Bounds written before an int→long promotion are 4 bytes long.
        Assert.Equal(7L, Conversions.FromBytes(IcebergTypes.Long, Conversions.ToBytes(IcebergTypes.Int, 7)));
    }

    [Fact]
    public void Values_compare_strings_by_code_point()
    {
        // UTF-16 ordinal order puts U+FF5E after U+1F600's high surrogate; code point order does not.
        Assert.True(Values.CompareStrings("～", "😀") < 0);
        Assert.True(string.CompareOrdinal("～", "😀") > 0);
        Assert.Equal("12.30", new IcebergDecimal(1230, 2).ToString());
        Assert.Equal("-0.05", new IcebergDecimal(new BigInteger(-5), 2).ToString());
    }
}
