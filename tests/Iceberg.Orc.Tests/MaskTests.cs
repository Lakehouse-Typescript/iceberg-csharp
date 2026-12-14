using System.Text;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>Data masks for encrypted columns (ORC Java's nullify, sha256 and redact semantics).</summary>
public class MaskTests
{
    [Fact]
    public void MaskDescriptionsUseOrcSyntax()
    {
        var plain = MaskDescription.Parse("redact");
        Assert.Equal("redact", plain.Name);
        Assert.Empty(plain.Parameters);
        var d = MaskDescription.Parse("redact,Xx9,`2000 1 1`,`0:1,-2:-1`");
        Assert.Equal("redact", d.Name);
        Assert.Equal(["Xx9", "2000 1 1", "0:1,-2:-1"], d.Parameters);
        Assert.Equal(["a`b"], MaskDescription.Parse("sha256,`a``b`").Parameters);
        Assert.Throws<ValidationException>(() => MaskDescription.Parse("redact,`unclosed"));
        Assert.Throws<NotSupportedException>(() => ValueMask.Create(MaskDescription.Parse("scramble")));
    }

    [Fact]
    public void RedactsNumbersLikeOrcJava()
    {
        var redact = new RedactMask([]);
        Assert.Equal([9L, 9, 99, -999, 999_999_999_999_999_999, -999_999_999_999_999_999],
            new long[] { 0, 5, 42, -123, long.MaxValue, long.MinValue }.Select(redact.MaskLong));
        Assert.Equal(12_999L, new RedactMask(["Xx9", "", "0:1"]).MaskLong(12_345)); // unmask ranges use the decimal string
        Assert.Equal(12_999L, new RedactMask(["Xx9", "_", "0:1"]).MaskLong(12_345));
        Assert.Equal(-12_999L, new RedactMask(["Xx9", "_", "0:2"]).MaskLong(-12_345)); // the sign counts as index 0
        Assert.Equal(7_777_777_777_777_777_777L, new RedactMask(["Xx7"]).MaskLong(long.MaxValue));
        Assert.Equal(0L, new RedactMask(["Xx0"]).MaskLong(123));

        Assert.Equal(9 * 1.11111, redact.MaskDouble(0.0));
        Assert.Equal(9 * 1.11111 * 100, redact.MaskDouble(123.4));
        Assert.Equal(9 * -1.11111 * 1e-5, redact.MaskDouble(-1e-5));
        Assert.Equal(9 * -1.11111 * 1e307, redact.MaskDouble(double.NaN)); // NaN sorts after every power of ten
        Assert.Equal(9 * 1.11111 * 1e307, redact.MaskDouble(double.PositiveInfinity)); // the largest power in the table
    }

    [Theory]
    // java.lang.Double.toString (JDK 19+)
    [InlineData(100.0, "100.0")]
    [InlineData(1e10, "1.0E10")]
    [InlineData(0.001, "0.001")]
    [InlineData(1e-4, "1.0E-4")]
    [InlineData(123456.789, "123456.789")]
    [InlineData(12345678.9, "1.23456789E7")]
    [InlineData(-0.0, "-0.0")]
    [InlineData(4.9e-324, "4.9E-324")]
    [InlineData(1.7976931348623157e308, "1.7976931348623157E308")]
    [InlineData(-2.5, "-2.5")]
    public void JavaDoubleFormatting(double value, string expected) => Assert.Equal(expected, JavaDouble.ToString(value));

    [Fact]
    public void RedactsStringsByUnicodeCategory()
    {
        string Redact(RedactMask mask, string s) => Encoding.UTF8.GetString(mask.MaskString(Encoding.UTF8.GetBytes(s)));
        var redact = new RedactMask([]);
        Assert.Equal("Xxxxx. Xxxxx. 999", Redact(redact, "Hello, World! 123")); // "," and "!" are other punctuation
        Assert.Equal("ªª ²² $$ .. ۝۝", Redact(redact, "日本 Ⅻ½ €© -( «»"));
        Assert.Equal("xःx", Redact(redact, "áb"));
        Assert.Equal("Zz7#!-ΩmΩ5?", Redact(new RedactMask(["Zz7#!-Ωm5?"]), "Ab3+, ǅ́日²«"));
        Assert.Equal("Hexxx", Redact(new RedactMask(["Xx9", "", "0:1"]), "Hello"));
        Assert.Equal("Xxxlo", Redact(new RedactMask(["Xx9", "", "-2:-1"]), "Hello"));
    }

    [Fact]
    public void RedactsDatesAndTimesWithCalendarFields()
    {
        var days = Values.DaysFromDate(new DateOnly(2024, 2, 29));
        var redact = new RedactMask([]);
        Assert.Equal(Values.DaysFromDate(new DateOnly(2024, 1, 1)), redact.Apply(IcebergTypes.Date, days));
        var custom = new RedactMask(["Xx9", "2000 2 31 13 5 7"]);
        Assert.Equal(Values.DaysFromDate(new DateOnly(2000, 3, 2)), custom.Apply(IcebergTypes.Date, days)); // lenient Feb 31
        var micros = Values.MicrosFromTimestamp(new DateTime(2020, 8, 9, 10, 11, 12, DateTimeKind.Utc)) + 345_678;
        Assert.Equal(Values.MicrosFromTimestamp(new DateTime(2000, 3, 2, 13, 5, 7, DateTimeKind.Utc)), custom.Apply(IcebergTypes.Timestamp, micros));
        Assert.Equal(Values.MicrosFromTimestamp(new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc)), redact.Apply(IcebergTypes.TimestampTz, micros));
        var keep = new RedactMask(["Xx9", "_ _ _ _ _ _"]);
        Assert.Equal(micros, keep.Apply(IcebergTypes.Timestamp, micros));
        Assert.Equal(days, keep.Apply(IcebergTypes.Date, days));
    }

    [Fact]
    public void RedactKeepsStructureAndNullsBinary()
    {
        var schema = new StructType(
            NestedField.Optional(1, "b", IcebergTypes.Binary),
            NestedField.Optional(2, "u", IcebergTypes.Uuid),
            NestedField.Optional(3, "flag", IcebergTypes.Boolean),
            NestedField.Optional(4, "tags", new ListType(5, IcebergTypes.String, false)),
            NestedField.Optional(6, "dec", IcebergTypes.Decimal(6, 2)));
        var row = new Record(schema, new byte[] { 1 }, Guid.NewGuid(), false, new List<object?> { "Ab", null }, new IcebergDecimal(-1250, 2));
        var masked = (Record)new RedactMask([]).Apply(schema, row)!;
        Assert.Null(masked[0]);
        Assert.Null(masked[1]);
        Assert.Equal(true, masked[2]);
        Assert.Equal(["Xx"u8.ToArray(), null], ((List<object?>)masked[3]!).Select(e => (byte[]?)e));
        Assert.Equal(new IcebergDecimal(-9990, 2), masked[4]); // HiveDecimal "-12.5" -> "-99.9"
        Assert.Equal(new IcebergDecimal(0, 2), new RedactMask(["Xx0"]).Apply(IcebergTypes.Decimal(6, 2), new IcebergDecimal(1234, 2)));
        Assert.Equal(false, new RedactMask(["Xx0"]).Apply(IcebergTypes.Boolean, true));
        Assert.Null(new RedactMask([]).Apply(schema, null));
    }
}
