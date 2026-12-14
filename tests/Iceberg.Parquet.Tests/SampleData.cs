using System.Numerics;
using System.Text;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Tests;

/// <summary>A schema covering every Iceberg type (v1–v3) and deterministic rows exercising nulls and edge cases.</summary>
internal static class SampleData
{
    public static readonly StructType Inner = new(NestedField.Optional(24, "z", IcebergTypes.Double));

    public static readonly StructType Point = new(
        NestedField.Required(21, "x", IcebergTypes.Int),
        NestedField.Optional(22, "y", IcebergTypes.String),
        NestedField.Optional(23, "inner", Inner));

    public static readonly StructType Item = new(
        NestedField.Optional(29, "a", IcebergTypes.Long),
        NestedField.Optional(30, "tags", new ListType(31, IcebergTypes.String, true)));

    public static readonly MapType InnerMap = new(38, IcebergTypes.String, 39, IcebergTypes.Double, false);

    public static readonly Schema AllTypes = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "b", IcebergTypes.Boolean),
        NestedField.Optional(3, "i", IcebergTypes.Int),
        NestedField.Optional(4, "l", IcebergTypes.Long),
        NestedField.Optional(5, "f", IcebergTypes.Float),
        NestedField.Optional(6, "d", IcebergTypes.Double),
        NestedField.Optional(7, "dec9", IcebergTypes.Decimal(9, 2)),
        NestedField.Optional(8, "dec18", IcebergTypes.Decimal(18, 6)),
        NestedField.Optional(9, "dec38", IcebergTypes.Decimal(38, 10)),
        NestedField.Optional(10, "dt", IcebergTypes.Date),
        NestedField.Optional(11, "tm", IcebergTypes.Time),
        NestedField.Optional(12, "ts", IcebergTypes.Timestamp),
        NestedField.Optional(13, "tstz", IcebergTypes.TimestampTz),
        NestedField.Optional(14, "tsns", IcebergTypes.TimestampNs),
        NestedField.Optional(15, "tstzns", IcebergTypes.TimestampTzNs),
        NestedField.Optional(16, "s", IcebergTypes.String),
        NestedField.Optional(17, "u", IcebergTypes.Uuid),
        NestedField.Optional(18, "fx", IcebergTypes.Fixed(3)),
        NestedField.Optional(19, "bin", IcebergTypes.Binary),
        NestedField.Optional(20, "st", Point),
        NestedField.Optional(25, "li", new ListType(26, IcebergTypes.Int, false)),
        NestedField.Optional(27, "items", new ListType(28, Item, true)),
        NestedField.Optional(32, "m", new MapType(33, IcebergTypes.String, 34, IcebergTypes.Int, false)),
        NestedField.Optional(35, "mm", new MapType(36, IcebergTypes.Int, 37, InnerMap, true)),
        NestedField.Optional(40, "v", IcebergTypes.Variant),
        NestedField.Optional(41, "geom", new GeoType(TypeId.Geometry, null, null)),
        NestedField.Optional(42, "geog", new GeoType(TypeId.Geography, "srid:4326", "spherical")),
        NestedField.Optional(43, "unk", IcebergTypes.Unknown),
        NestedField.Required(44, "req_s", IcebergTypes.String),
        NestedField.Optional(45, "ll", new ListType(46, new ListType(47, IcebergTypes.Int, false), false)),
        NestedField.Optional(48, "dec1", IcebergTypes.Decimal(1, 0)),
        NestedField.Optional(49, "dec19", IcebergTypes.Decimal(19, 4)),
        NestedField.Optional(50, "vl", new ListType(51, IcebergTypes.Variant, false)),
        NestedField.Optional(52, "sv", new StructType(NestedField.Optional(53, "inner_v", IcebergTypes.Variant), NestedField.Optional(54, "n", IcebergTypes.Int))));

    private static readonly string[] Words = ["alpha", "beta", "gamma", "delta", "épsilon", "日本語", "😀 emoji", ""];

    public static List<Record> Rows(int count = 60)
    {
        var rows = new List<Record>(count);
        for (var n = 0; n < count; n++)
        {
            rows.Add(Row(n));
        }

        return rows;
    }

    public static Record Row(int n)
    {
        bool Null(int k) => (n + k) % 7 == 0;
        var sign = n % 2 == 0 ? 1 : -1;
        var values = new object?[AllTypes.Columns.Count];
        values[0] = n;
        values[1] = Null(1) ? null : n % 3 == 0;
        values[2] = Null(2) ? null : n switch { 1 => int.MinValue, 2 => int.MaxValue, _ => sign * n * 1000 };
        values[3] = Null(3) ? null : n switch { 1 => long.MinValue, 2 => long.MaxValue, _ => sign * (long)n * 1_000_000_007L };
        values[4] = Null(4) ? null : n switch { 3 => float.NaN, 4 => float.NegativeInfinity, 5 => -0.0f, _ => sign * n * 1.5f };
        values[5] = Null(5) ? null : n switch { 3 => double.NaN, 4 => double.PositiveInfinity, 6 => 0.0, _ => sign * n * 2.25 };
        values[6] = Null(6) ? null : new IcebergDecimal(sign * (n * 1234567L % 999_999_999), 2);
        values[7] = Null(0) ? null : new IcebergDecimal(sign * (n * 98765432109L % 999_999_999_999_999_999L), 6);
        values[8] = Null(1) ? null : new IcebergDecimal(sign * (BigInteger.Pow(10, 37) + n) * (n % 4 == 0 ? 1 : 3) / 7, 10);
        values[9] = Null(2) ? null : sign * n * 400;
        values[10] = Null(3) ? null : (long)n * 1_234_567_891 % Values.MicrosPerDay;
        values[11] = Null(4) ? null : sign * (long)n * 86_400_123_456L;
        values[12] = Null(5) ? null : 1_700_000_000_000_000L + n;
        values[13] = Null(6) ? null : sign * 1_700_000_000_000_000_123L + n;
        values[14] = Null(0) ? null : -1L * n;
        values[15] = Null(1) ? null : $"{Words[n % Words.Length]}-{n % 5}";
        values[16] = Null(2) ? null : new Guid(n, (short)n, (short)-n, 1, 2, 3, 4, 5, 6, 7, (byte)n);
        values[17] = Null(3) ? null : new[] { (byte)n, (byte)(n * 2), (byte)255 };
        values[18] = Null(4) ? null : Encoding.UTF8.GetBytes(new string('x', n % 9));
        values[19] = Null(5) ? null : new Record(Point, n, Null(2) ? null : $"y{n}", n % 3 == 0 ? null : new Record(Inner, Null(3) ? null : n / 3.0));
        values[20] = Null(6) ? null : Enumerable.Range(0, n % 5).Select(k => k == 1 ? null : (object?)(n * 10 + k)).ToList();
        values[21] = Null(0) ? null : Enumerable.Range(0, n % 3).Select(k => (object?)new Record(Item, k == 0 ? null : (long)n * k,
            n % 4 == 0 ? null : Enumerable.Range(0, k + 1).Select(t => (object?)$"t{t}").ToList())).ToList();
        values[22] = Null(1) ? null : Enumerable.Range(0, n % 4).Select(k => new KeyValuePair<object?, object?>($"k{k}", k == 2 ? null : n + k)).ToList();
        values[23] = Null(2) ? null : Enumerable.Range(0, n % 3).Select(k => new KeyValuePair<object?, object?>(k,
            Enumerable.Range(0, k).Select(j => new KeyValuePair<object?, object?>($"in{j}", j == 1 ? null : (object?)(j * 0.5))).ToList())).ToList();
        values[24] = Null(3) ? null : (n % 4) switch
        {
            0 => Variant.Of(new Dictionary<string, object?> { ["id"] = (long)n, ["name"] = $"n{n}", ["tags"] = new List<object?> { "a", 1L, null, true } }),
            1 => Variant.Of((long)n * 1000),
            2 => Variant.Of(new List<object?> { 1.5, "two", new Dictionary<string, object?> { ["deep"] = n } }),
            _ => Variant.Of(null),
        };
        values[25] = Null(4) ? null : Geo.Wkt.ToWkb(n % 2 == 0 ? $"POINT ({n} {n + 0.5})" : $"LINESTRING (0 0, {n} {-n})");
        values[26] = Null(5) ? null : Geo.Wkt.ToWkb($"POINT ({n % 180} {n % 90})");
        values[27] = null;
        values[28] = $"required-{n}";
        values[29] = Null(6) ? null : Enumerable.Range(0, n % 3).Select(k => k == 1 && n % 2 == 0 ? null
            : (object?)Enumerable.Range(0, k + n % 2).Select(j => j == 0 ? null : (object?)(j * n)).ToList()).ToList();
        values[30] = Null(0) ? null : new IcebergDecimal(sign * (n % 10), 0);
        values[31] = Null(1) ? null : new IcebergDecimal(sign * (BigInteger.Parse("1234567890123456789") - n), 4);
        values[32] = Null(2) ? null : Enumerable.Range(0, n % 3).Select(k => k == 1 ? null : (object?)Variant.Of(new List<object?> { (long)k, $"e{n}" })).ToList();
        values[33] = Null(3) ? null : new Record((StructType)AllTypes.Columns[33].Type, n % 2 == 0 ? Variant.Of(n * 0.25) : null, n);
        return new Record(AllTypes, values);
    }
}
