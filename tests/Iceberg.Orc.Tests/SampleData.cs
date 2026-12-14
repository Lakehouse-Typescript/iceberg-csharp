using System.Numerics;
using System.Text;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Orc.Tests;

/// <summary>Deterministic rows covering every Iceberg type, nulls, and edge values.</summary>
internal static class SampleData
{
    public static readonly Schema AllTypes = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Required(2, "flag", IcebergTypes.Boolean),
        NestedField.Optional(3, "i", IcebergTypes.Int),
        NestedField.Optional(4, "f", IcebergTypes.Float),
        NestedField.Optional(5, "d", IcebergTypes.Double),
        NestedField.Optional(6, "day", IcebergTypes.Date),
        NestedField.Optional(7, "time", IcebergTypes.Time),
        NestedField.Optional(8, "ts", IcebergTypes.Timestamp),
        NestedField.Optional(9, "tstz", IcebergTypes.TimestampTz),
        NestedField.Optional(10, "ts_ns", IcebergTypes.TimestampNs),
        NestedField.Optional(11, "tstz_ns", IcebergTypes.TimestampTzNs),
        NestedField.Optional(12, "s", IcebergTypes.String),
        NestedField.Optional(13, "u", IcebergTypes.Uuid),
        NestedField.Optional(14, "fx", IcebergTypes.Fixed(4)),
        NestedField.Optional(15, "bin", IcebergTypes.Binary),
        NestedField.Optional(16, "dec9", IcebergTypes.Decimal(9, 2)),
        NestedField.Optional(17, "dec38", IcebergTypes.Decimal(38, 10)),
        NestedField.Optional(18, "point", new StructType(
            NestedField.Required(30, "x", IcebergTypes.Int),
            NestedField.Optional(31, "label", IcebergTypes.String))),
        NestedField.Optional(19, "ints", new ListType(32, IcebergTypes.Int, false)),
        NestedField.Optional(20, "props", new MapType(33, IcebergTypes.String, 34, new StructType(
            NestedField.Optional(35, "weight", IcebergTypes.Double)), false)),
        NestedField.Optional(21, "matrix", new ListType(36, new ListType(37, IcebergTypes.Long, true), true)),
        NestedField.Optional(22, "dec18", IcebergTypes.Decimal(18, 0)),
        NestedField.Optional(23, "nothing", IcebergTypes.Unknown),
        NestedField.Required(24, "req_s", IcebergTypes.String));

    /// <summary>v3-only types (variant, geometry, geography); pyarrow reads them as structs/binary.</summary>
    public static readonly Schema V3Types = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "v", IcebergTypes.Variant),
        NestedField.Optional(3, "geom", new GeoType(TypeId.Geometry, null, null)),
        NestedField.Optional(4, "geog", new GeoType(TypeId.Geography, null, "spherical")));

    private static readonly long[] SpecialTimestampsMicros =
    [
        0, 1, -1_000_000, -1_500_000, -86_400_000_001, -62_135_596_800_000_000, 253_402_300_799_999_999,
        1_700_000_000_123_456, -2_208_988_800_000_000, 1_420_070_400_000_000, 1_420_070_399_999_999,
    ];

    private static readonly long[] SpecialTimestampsNanos =
    [
        0, 1, 999_999_999, -1_000_000_000, -1_000_000_001, -2_500_000_000, 1_700_000_000_123_456_789,
        -9_000_000_000_000_000_000, 9_000_000_000_000_000_000,
    ];

    /// <param name="nanosecondRange">Keep timestamps within 1677–2262 (pyarrow reads ORC timestamps as int64 nanoseconds).</param>
    public static List<Record> AllTypesRows(int count, int seed = 42, bool nanosecondRange = false)
    {
        var random = new Random(seed);
        var rows = new List<Record>(count);
        for (var i = 0; i < count; i++)
        {
            var row = AllTypesRow(i, random);
            if (nanosecondRange && row[7] is long ts && (ts < -9_000_000_000_000_000 || ts > 9_000_000_000_000_000))
            {
                row[7] = ts % 1_000_000_000_000_000;
            }

            rows.Add(row);
        }

        return rows;
    }

    private static bool Null(Random r, int i) => i % 7 == 3 || r.Next(10) == 0;

    private static Record AllTypesRow(int i, Random r)
    {
        object? Maybe(Func<object?> value) => Null(r, i) ? null : value();

        var values = new object?[AllTypes.Columns.Count];
        values[0] = (long)i * 1_000_003 - 50_000;
        values[1] = r.Next(3) == 0;
        values[2] = Maybe(() => (i % 11) switch { 0 => int.MinValue, 1 => int.MaxValue, 2 => 0, _ => r.Next(-1000, 1000) });
        values[3] = Maybe(() => (i % 13) switch
        {
            0 => float.NaN,
            1 => float.NegativeInfinity,
            2 => -0.0f,
            3 => float.MaxValue,
            4 => float.Epsilon,
            _ => (float)(r.NextDouble() * 2000 - 1000),
        });
        values[4] = Maybe(() => (i % 17) switch
        {
            0 => double.NaN,
            1 => double.PositiveInfinity,
            2 => -0.0,
            3 => double.MinValue,
            _ => r.NextDouble() * 1e9 - 5e8,
        });
        values[5] = Maybe(() => (i % 5) switch { 0 => -719_162, 1 => 2_932_896, 2 => 0, _ => r.Next(-30_000, 30_000) });
        values[6] = Maybe(() => (long)r.Next(0, 86_400) * 1_000_000 + r.Next(0, 1_000_000));
        values[7] = Maybe(() => i < SpecialTimestampsMicros.Length ? SpecialTimestampsMicros[i] : RandomMicros(r));
        values[8] = Maybe(() => RandomMicros(r));
        values[9] = Maybe(() => i < SpecialTimestampsNanos.Length ? SpecialTimestampsNanos[i] : RandomMicros(r) * 1000 + r.Next(0, 1000));
        values[10] = Maybe(() => RandomMicros(r) * 1000 + r.Next(0, 1000));
        values[11] = Maybe(() => (i % 9) switch
        {
            0 => "",
            1 => "héllo wörld ✓ 𝄞",
            2 => new string('x', 2000),
            _ => "row-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture),
        });
        values[12] = Maybe(() => new Guid(RandomBytes(r, 16), bigEndian: true));
        values[13] = Maybe(() => RandomBytes(r, 4));
        values[14] = Maybe(() => RandomBytes(r, r.Next(0, 40)));
        values[15] = Maybe(() => new IcebergDecimal(r.Next(-999_999_999, 999_999_999), 2));
        values[16] = Maybe(() => (i % 4) switch
        {
            0 => new IcebergDecimal(BigInteger.Pow(10, 38) - 1, 10),
            1 => new IcebergDecimal(-(BigInteger.Pow(10, 38) - 1), 10),
            _ => new IcebergDecimal(new BigInteger(r.NextInt64()) * r.Next(1, 1000), 10),
        });
        values[17] = Maybe(() => new Record((StructType)AllTypes.Columns[17].Type, r.Next(), Null(r, i + 1) ? null : "p" + i));
        values[18] = Maybe(() => Enumerable.Range(0, r.Next(0, 6)).Select(k => k == 2 ? null : (object?)r.Next()).ToList());
        values[19] = Maybe(() => Enumerable.Range(0, r.Next(0, 4)).Select(k => new KeyValuePair<object?, object?>(
            "k" + k, k == 1 ? null : new Record(new StructType(NestedField.Optional(35, "weight", IcebergTypes.Double)), k == 2 ? null : r.NextDouble()))).ToList());
        values[20] = Maybe(() => Enumerable.Range(0, r.Next(0, 3)).Select(_ =>
            (object?)Enumerable.Range(0, r.Next(0, 4)).Select(_ => (object?)r.NextInt64()).ToList()).ToList());
        values[21] = Maybe(() => new IcebergDecimal((i % 3) switch { 0 => 999_999_999_999_999_999, 1 => -999_999_999_999_999_999, _ => r.NextInt64(-1_000_000, 1_000_000) }, 0));
        values[22] = null;
        values[23] = "required-" + i;
        return new Record(AllTypes, values);
    }

    public static List<Record> V3Rows(int count, int seed = 7)
    {
        var random = new Random(seed);
        var rows = new List<Record>();
        for (var i = 0; i < count; i++)
        {
            var variant = (i % 4) switch
            {
                0 => Variant.FromJson($$"""{"id": {{i}}, "name": "n{{i}}", "tags": [1, 2.5, true, null]}"""),
                1 => Variant.Of(i * 3L),
                2 => Variant.Of("text " + i),
                _ => Variant.FromJson("[]"),
            };
            var x = random.Next(-180, 180);
            var y = random.Next(-90, 90);
            rows.Add(new Record(V3Types, i,
                i % 5 == 4 ? null : variant,
                i % 6 == 5 ? null : Geo.Wkt.ToWkb($"POINT ({x} {y})"),
                i % 7 == 6 ? null : Geo.Wkt.ToWkb($"LINESTRING ({x} {y}, {x + 1} {y + 1})")));
        }

        return rows;
    }

    private static long RandomMicros(Random r) => r.NextInt64(-5_000_000_000_000_000, 5_000_000_000_000_000);

    private static byte[] RandomBytes(Random r, int length)
    {
        var bytes = new byte[length];
        r.NextBytes(bytes);
        return bytes;
    }

    public static string Describe(Record row) => new StringBuilder().Append(row).ToString();
}
