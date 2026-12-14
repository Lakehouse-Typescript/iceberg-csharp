using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using Iceberg.Types;

namespace Iceberg;

/// <summary>
/// An exact decimal value: <c>Unscaled * 10^-Scale</c>. Iceberg decimals reach 38 digits,
/// beyond <see cref="decimal"/>'s range, so values are carried as a <see cref="BigInteger"/>.
/// </summary>
public readonly record struct IcebergDecimal(BigInteger Unscaled, int Scale) : IComparable<IcebergDecimal>
{
    public static IcebergDecimal FromDecimal(decimal value)
    {
        var bits = decimal.GetBits(value);
        var scale = (bits[3] >> 16) & 0xFF;
        var magnitude = new BigInteger((uint)bits[0]) | (new BigInteger((uint)bits[1]) << 32) | (new BigInteger((uint)bits[2]) << 64);
        return new IcebergDecimal(value < 0 ? -magnitude : magnitude, scale);
    }

    public IcebergDecimal Rescale(int scale)
    {
        if (scale == Scale)
        {
            return this;
        }

        if (scale > Scale)
        {
            return new IcebergDecimal(Unscaled * BigInteger.Pow(10, scale - Scale), scale);
        }

        var divisor = BigInteger.Pow(10, Scale - scale);
        ValidationException.Check(Unscaled % divisor == 0, $"Cannot rescale {this} to scale {scale} without rounding");
        return new IcebergDecimal(Unscaled / divisor, scale);
    }

    public int CompareTo(IcebergDecimal other)
    {
        var scale = Math.Max(Scale, other.Scale);
        return Rescale(scale).Unscaled.CompareTo(other.Rescale(scale).Unscaled);
    }

    public override string ToString()
    {
        var digits = BigInteger.Abs(Unscaled).ToString(CultureInfo.InvariantCulture);
        if (Scale > 0)
        {
            digits = digits.PadLeft(Scale + 1, '0');
            digits = digits[..^Scale] + "." + digits[^Scale..];
        }
        else if (Scale < 0)
        {
            digits += new string('0', -Scale);
        }

        return Unscaled.Sign < 0 ? "-" + digits : digits;
    }

    public static bool operator <(IcebergDecimal a, IcebergDecimal b) => a.CompareTo(b) < 0;
    public static bool operator >(IcebergDecimal a, IcebergDecimal b) => a.CompareTo(b) > 0;
    public static bool operator <=(IcebergDecimal a, IcebergDecimal b) => a.CompareTo(b) <= 0;
    public static bool operator >=(IcebergDecimal a, IcebergDecimal b) => a.CompareTo(b) >= 0;
}

/// <summary>
/// The in-memory representation of Iceberg values used throughout this library:
/// boolean→bool, int→int, long→long, float→float, double→double, date→int (days from epoch),
/// time→long (µs from midnight), timestamp/timestamptz→long (µs from epoch),
/// timestamp_ns/timestamptz_ns→long (ns from epoch), string→string, uuid→Guid,
/// fixed/binary→byte[], decimal→<see cref="IcebergDecimal"/>.
/// </summary>
public static class Values
{
    public const long MicrosPerSecond = 1_000_000L;
    public const long MicrosPerHour = 3_600L * MicrosPerSecond;
    public const long MicrosPerDay = 24L * MicrosPerHour;
    internal static readonly int EpochDayNumber = new DateOnly(1970, 1, 1).DayNumber;

    /// <summary>Division rounding toward negative infinity (pre-epoch values must floor, not truncate).</summary>
    public static long FloorDiv(long a, long b)
    {
        var q = a / b;
        return (a % b != 0) && ((a < 0) != (b < 0)) ? q - 1 : q;
    }

    public static int DaysFromDate(DateOnly date) => date.DayNumber - EpochDayNumber;
    public static DateOnly DateFromDays(int days) => DateOnly.FromDayNumber(EpochDayNumber + days);

    public static long MicrosFromTimestamp(DateTime value)
    {
        var utc = value.Kind == DateTimeKind.Local ? value.ToUniversalTime() : value;
        return (utc.Ticks - DateTime.UnixEpoch.Ticks) / 10;
    }

    public static long MicrosFromTimestamp(DateTimeOffset value) => (value.UtcTicks - DateTime.UnixEpoch.Ticks) / 10;
    public static DateTime TimestampFromMicros(long micros) => DateTime.UnixEpoch.AddTicks(micros * 10);
    public static long MicrosFromTime(TimeOnly time) => time.Ticks / 10;

    /// <summary>Compares two non-null values of the given Iceberg type using the spec's sort order.</summary>
    public static int Compare(IcebergType type, object a, object b)
    {
        switch (type.TypeId)
        {
            case TypeId.Boolean: return ((bool)a).CompareTo((bool)b);
            case TypeId.Int or TypeId.Date: return Convert.ToInt64(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToInt64(b, CultureInfo.InvariantCulture));
            case TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs:
                return Convert.ToInt64(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToInt64(b, CultureInfo.InvariantCulture));
            case TypeId.Float or TypeId.Double:
                return Convert.ToDouble(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToDouble(b, CultureInfo.InvariantCulture));
            case TypeId.String:
                return a is string sa && b is string sb
                    ? CompareStrings(sa, sb)
                    : Utf8String.GetBytes(a).AsSpan().SequenceCompareTo(Utf8String.GetBytes(b)); // UTF-8 order = code point order
            case TypeId.Decimal: return ((IcebergDecimal)a).CompareTo((IcebergDecimal)b);
            case TypeId.Uuid: return CompareUnsigned(UuidToBytes((Guid)a), UuidToBytes((Guid)b));
            case TypeId.Fixed or TypeId.Binary: return CompareUnsigned((byte[])a, (byte[])b);
            default: throw new NotSupportedException($"Cannot compare values of type {type}");
        }
    }

    /// <summary>Unicode code point order, which equals UTF-8 byte order (unlike UTF-16 ordinal order).</summary>
    public static int CompareStrings(string a, string b)
    {
        // UTF-16 order differs from code point order only around surrogates, so everything up to the first
        // differing code unit can be skipped, and that unit decides unless one side is a surrogate there.
        var common = a.AsSpan().CommonPrefixLength(b);
        if (common == a.Length || common == b.Length)
        {
            return a.Length.CompareTo(b.Length);
        }

        var ca = a[common];
        var cb = b[common];
        if (!char.IsSurrogate(ca) && !char.IsSurrogate(cb))
        {
            return ca < cb ? -1 : 1;
        }

        return CompareRunes(a, b);
    }

    private static int CompareRunes(string a, string b)
    {
        var ea = a.EnumerateRunes();
        var eb = b.EnumerateRunes();
        while (true)
        {
            var hasA = ea.MoveNext();
            var hasB = eb.MoveNext();
            if (!hasA || !hasB)
            {
                return hasA.CompareTo(hasB);
            }

            var c = ea.Current.Value.CompareTo(eb.Current.Value);
            if (c != 0)
            {
                return c;
            }
        }
    }

    public static int CompareUnsigned(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b) => a.SequenceCompareTo(b);

    public static byte[] UuidToBytes(Guid g) => g.ToByteArray(bigEndian: true);
    public static Guid UuidFromBytes(ReadOnlySpan<byte> bytes) => new(bytes, bigEndian: true);

    /// <summary>Normalizes CLR values (e.g. DateOnly, DateTime, decimal, short) into this library's representation.</summary>
    public static object Normalize(IcebergType type, object value)
    {
        switch (type.TypeId)
        {
            case TypeId.Boolean:
                return value is bool ? value : throw Mismatch(type, value);
            case TypeId.Int:
                return value switch { int i => i, short s => (int)s, byte b => (int)b, sbyte sb => (int)sb, long l and >= int.MinValue and <= int.MaxValue => (int)l, _ => throw Mismatch(type, value) };
            case TypeId.Long:
                return value switch { long l => l, int i => (long)i, short s => (long)s, byte b => (long)b, uint u => (long)u, _ => throw Mismatch(type, value) };
            case TypeId.Float:
                return value switch { float f => f, double d => (float)d, int i => (float)i, long l => (float)l, _ => throw Mismatch(type, value) };
            case TypeId.Double:
                return value switch { double d => d, float f => (double)f, int i => (double)i, long l => (double)l, _ => throw Mismatch(type, value) };
            case TypeId.Date:
                return value switch { int i => i, DateOnly d => DaysFromDate(d), DateTime dt => DaysFromDate(DateOnly.FromDateTime(dt)), string s => DaysFromDate(DateOnly.Parse(s, CultureInfo.InvariantCulture)), _ => throw Mismatch(type, value) };
            case TypeId.Time:
                return value switch { long l => l, TimeOnly t => MicrosFromTime(t), TimeSpan ts => ts.Ticks / 10, string s => MicrosFromTime(TimeOnly.Parse(s, CultureInfo.InvariantCulture)), _ => throw Mismatch(type, value) };
            case TypeId.Timestamp or TypeId.TimestampTz:
                return value switch
                {
                    long l => l,
                    DateTimeOffset dto => MicrosFromTimestamp(dto),
                    DateTime dt => MicrosFromTimestamp(dt),
                    DateOnly d => (long)DaysFromDate(d) * MicrosPerDay,
                    string s => MicrosFromTimestamp(DateTimeOffset.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal)),
                    _ => throw Mismatch(type, value),
                };
            case TypeId.TimestampNs or TypeId.TimestampTzNs:
                return value switch
                {
                    long l => l,
                    DateTimeOffset dto => MicrosFromTimestamp(dto) * 1000,
                    DateTime dt => MicrosFromTimestamp(dt) * 1000,
                    _ => throw Mismatch(type, value),
                };
            case TypeId.String:
                return value is string or Utf8String ? value : throw Mismatch(type, value);
            case TypeId.Uuid:
                return value switch { Guid g => g, string s => Guid.Parse(s), byte[] b when b.Length == 16 => UuidFromBytes(b), _ => throw Mismatch(type, value) };
            case TypeId.Fixed or TypeId.Binary:
                return value switch { byte[] b => b, ReadOnlyMemory<byte> m => m.ToArray(), _ => throw Mismatch(type, value) };
            case TypeId.Decimal:
                var scale = ((DecimalType)type).Scale;
                return value switch
                {
                    IcebergDecimal d => d.Rescale(scale),
                    decimal m => IcebergDecimal.FromDecimal(m).Rescale(scale),
                    int i => new IcebergDecimal(i, 0).Rescale(scale),
                    long l => new IcebergDecimal(l, 0).Rescale(scale),
                    _ => throw Mismatch(type, value),
                };
            default:
                throw new NotSupportedException($"Values of type {type} are not supported");
        }
    }

    private static ValidationException Mismatch(IcebergType type, object value) =>
        new($"Cannot convert {value} ({value.GetType().Name}) to Iceberg type {type}");

    /// <summary>Renders a value for humans (dates as ISO dates, timestamps as ISO instants, etc.).</summary>
    public static string ToHumanString(IcebergType type, object? value)
    {
        if (value is null)
        {
            return "null";
        }

        return type.TypeId switch
        {
            TypeId.Date => DateFromDays((int)value).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            TypeId.Time => TimeOnly.FromTimeSpan(TimeSpan.FromTicks((long)value * 10)).ToString("HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
            TypeId.Timestamp => TimestampFromMicros((long)value).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
            TypeId.TimestampTz => TimestampFromMicros((long)value).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'+00:00'", CultureInfo.InvariantCulture),
            TypeId.TimestampNs or TypeId.TimestampTzNs => ((long)value).ToString(CultureInfo.InvariantCulture) + "ns",
            TypeId.Fixed or TypeId.Binary => Convert.ToHexString((byte[])value),
            TypeId.Boolean => (bool)value ? "true" : "false",
            _ => Convert.ToString(value, CultureInfo.InvariantCulture) ?? "",
        };
    }
}

/// <summary>Iceberg's single-value binary serialization, used for column bounds and partition summaries.</summary>
public static class Conversions
{
    public static byte[] ToBytes(IcebergType type, object value)
    {
        switch (type.TypeId)
        {
            case TypeId.Boolean:
                return [(bool)value ? (byte)1 : (byte)0];
            case TypeId.Int or TypeId.Date:
            {
                var b = new byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(b, (int)value);
                return b;
            }

            case TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs:
            {
                var b = new byte[8];
                BinaryPrimitives.WriteInt64LittleEndian(b, (long)value);
                return b;
            }

            case TypeId.Float:
            {
                var b = new byte[4];
                BinaryPrimitives.WriteSingleLittleEndian(b, (float)value);
                return b;
            }

            case TypeId.Double:
            {
                var b = new byte[8];
                BinaryPrimitives.WriteDoubleLittleEndian(b, (double)value);
                return b;
            }

            case TypeId.String:
                return Utf8String.GetBytes(value);
            case TypeId.Uuid:
                return Values.UuidToBytes((Guid)value);
            case TypeId.Fixed or TypeId.Binary:
                return (byte[])value;
            case TypeId.Decimal:
                return ((IcebergDecimal)value).Unscaled.ToByteArray(isUnsigned: false, isBigEndian: true);
            default:
                throw new NotSupportedException($"Cannot serialize values of type {type}");
        }
    }

    public static object FromBytes(IcebergType type, ReadOnlySpan<byte> bytes)
    {
        switch (type.TypeId)
        {
            case TypeId.Boolean:
                return bytes[0] != 0;
            case TypeId.Int or TypeId.Date:
                return BinaryPrimitives.ReadInt32LittleEndian(bytes);
            case TypeId.Long or TypeId.Time:
                // Columns promoted from int keep 4-byte bounds in older files.
                return bytes.Length == 4 ? (long)BinaryPrimitives.ReadInt32LittleEndian(bytes) : BinaryPrimitives.ReadInt64LittleEndian(bytes);
            case TypeId.Timestamp or TypeId.TimestampTz:
                // v3 date→timestamp promotion: 4-byte bounds are days.
                return bytes.Length == 4 ? BinaryPrimitives.ReadInt32LittleEndian(bytes) * Values.MicrosPerDay : BinaryPrimitives.ReadInt64LittleEndian(bytes);
            case TypeId.TimestampNs or TypeId.TimestampTzNs:
                return bytes.Length == 4 ? BinaryPrimitives.ReadInt32LittleEndian(bytes) * Values.MicrosPerDay * 1000 : BinaryPrimitives.ReadInt64LittleEndian(bytes);
            case TypeId.Float:
                return BinaryPrimitives.ReadSingleLittleEndian(bytes);
            case TypeId.Double:
                // Columns promoted from float keep 4-byte bounds in older files.
                return bytes.Length == 4 ? BinaryPrimitives.ReadSingleLittleEndian(bytes) : BinaryPrimitives.ReadDoubleLittleEndian(bytes);
            case TypeId.String:
                return Encoding.UTF8.GetString(bytes);
            case TypeId.Uuid:
                return Values.UuidFromBytes(bytes);
            case TypeId.Fixed or TypeId.Binary:
                return bytes.ToArray();
            case TypeId.Decimal:
                return new IcebergDecimal(new BigInteger(bytes, isUnsigned: false, isBigEndian: true), ((DecimalType)type).Scale);
            default:
                throw new NotSupportedException($"Cannot deserialize values of type {type}");
        }
    }
}
