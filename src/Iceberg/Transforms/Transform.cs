using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Iceberg.Types;

namespace Iceberg.Transforms;

/// <summary>A partition or sort transform: maps a source value to a (usually coarser) result value.</summary>
public abstract partial class Transform : IEquatable<Transform>
{
    /// <summary>Applies the transform to a non-null source value of <paramref name="sourceType"/>.</summary>
    public abstract object? Apply(IcebergType sourceType, object? value);

    public abstract bool CanTransform(IcebergType sourceType);

    public abstract IcebergType ResultType(IcebergType sourceType);

    /// <summary>True when the transform preserves order (x &lt;= y implies t(x) &lt;= t(y)).</summary>
    public virtual bool PreservesOrder => false;

    /// <summary>True when the transform is the identity.</summary>
    public virtual bool IsIdentity => false;

    public bool IsVoid => this is VoidTransform;

    public abstract override string ToString();

    public bool Equals(Transform? other) => other is not null && ToString() == other.ToString();
    public override bool Equals(object? obj) => obj is Transform t && Equals(t);
    public override int GetHashCode() => ToString().GetHashCode(StringComparison.Ordinal);

    public static readonly Transform Identity = new IdentityTransform();
    public static readonly Transform Year = new TimeTransform(TimeUnit.Year);
    public static readonly Transform Month = new TimeTransform(TimeUnit.Month);
    public static readonly Transform Day = new TimeTransform(TimeUnit.Day);
    public static readonly Transform Hour = new TimeTransform(TimeUnit.Hour);
    public static readonly Transform Void = new VoidTransform();

    public static Transform Bucket(int numBuckets) => new BucketTransform(numBuckets);
    public static Transform Truncate(int width) => new TruncateTransform(width);

    [GeneratedRegex(@"^(bucket|truncate)\[\s*(\d+)\s*\]$")]
    private static partial Regex ParamPattern();

    /// <summary>Parses the transform's string form (e.g. <c>bucket[16]</c>). Unknown names are preserved, not rejected.</summary>
    public static Transform Parse(string text)
    {
        var s = text.Trim().ToLowerInvariant();
        switch (s)
        {
            case "identity": return Identity;
            case "year": return Year;
            case "month": return Month;
            case "day": return Day;
            case "hour": return Hour;
            case "void" or "alwaysnull": return Void;
        }

        var m = ParamPattern().Match(s);
        if (m.Success)
        {
            var n = int.Parse(m.Groups[2].Value, CultureInfo.InvariantCulture);
            return m.Groups[1].Value == "bucket" ? Bucket(n) : Truncate(n);
        }

        return new UnknownTransform(text);
    }
}

public sealed class IdentityTransform : Transform
{
    internal IdentityTransform() { }

    public override object? Apply(IcebergType sourceType, object? value) => value;
    public override bool CanTransform(IcebergType sourceType) => sourceType.IsPrimitive && sourceType.TypeId is not (TypeId.Variant or TypeId.Geometry or TypeId.Geography or TypeId.Unknown);
    public override IcebergType ResultType(IcebergType sourceType) => sourceType;
    public override bool PreservesOrder => true;
    public override bool IsIdentity => true;
    public override string ToString() => "identity";
}

public sealed class BucketTransform : Transform
{
    public BucketTransform(int numBuckets)
    {
        ValidationException.Check(numBuckets > 0, $"Invalid number of buckets: {numBuckets}");
        NumBuckets = numBuckets;
    }

    public int NumBuckets { get; }

    public override object? Apply(IcebergType sourceType, object? value) =>
        value is null ? null : (Murmur3.HashValue(sourceType, value) & int.MaxValue) % NumBuckets;

    public override bool CanTransform(IcebergType sourceType) => sourceType.TypeId is
        TypeId.Int or TypeId.Long or TypeId.Decimal or TypeId.Date or TypeId.Time or TypeId.Timestamp
        or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs or TypeId.String or TypeId.Uuid
        or TypeId.Fixed or TypeId.Binary;

    public override IcebergType ResultType(IcebergType sourceType) => IcebergTypes.Int;
    public override string ToString() => $"bucket[{NumBuckets}]";
}

public sealed class TruncateTransform : Transform
{
    public TruncateTransform(int width)
    {
        ValidationException.Check(width > 0, $"Invalid truncate width: {width}");
        Width = width;
    }

    public int Width { get; }

    public override object? Apply(IcebergType sourceType, object? value)
    {
        if (value is null)
        {
            return null;
        }

        switch (sourceType.TypeId)
        {
            case TypeId.Int:
            {
                var v = (int)value;
                return v - (((v % Width) + Width) % Width);
            }

            case TypeId.Long:
            {
                var v = (long)value;
                return v - (((v % Width) + Width) % Width);
            }

            case TypeId.Decimal:
            {
                var d = (IcebergDecimal)value;
                var rem = ((d.Unscaled % Width) + Width) % Width;
                return new IcebergDecimal(d.Unscaled - rem, d.Scale);
            }

            case TypeId.String:
                return value is Utf8String u ? u.Prefix(Width) : TruncateString((string)value, Width);
            case TypeId.Binary:
            {
                var b = (byte[])value;
                return b.Length <= Width ? b : b[..Width];
            }

            default:
                throw new NotSupportedException($"Cannot truncate type {sourceType}");
        }
    }

    /// <summary>Truncates to <paramref name="codePoints"/> Unicode code points (never splitting surrogate pairs).</summary>
    internal static string TruncateString(string s, int codePoints)
    {
        var sb = new StringBuilder();
        var count = 0;
        foreach (var rune in s.EnumerateRunes())
        {
            if (count++ == codePoints)
            {
                break;
            }

            sb.Append(rune.ToString());
        }

        return sb.ToString();
    }

    public override bool CanTransform(IcebergType sourceType) =>
        sourceType.TypeId is TypeId.Int or TypeId.Long or TypeId.Decimal or TypeId.String or TypeId.Binary;

    public override IcebergType ResultType(IcebergType sourceType) => sourceType;
    public override bool PreservesOrder => true;
    public override string ToString() => $"truncate[{Width}]";
}

public enum TimeUnit
{
    Year,
    Month,
    Day,
    Hour,
}

public sealed class TimeTransform : Transform
{
    internal TimeTransform(TimeUnit unit)
    {
        Unit = unit;
    }

    public TimeUnit Unit { get; }

    public override object? Apply(IcebergType sourceType, object? value)
    {
        if (value is null)
        {
            return null;
        }

        long micros = sourceType.TypeId switch
        {
            TypeId.Date => (long)(int)value * Values.MicrosPerDay,
            TypeId.Timestamp or TypeId.TimestampTz => (long)value,
            TypeId.TimestampNs or TypeId.TimestampTzNs => Values.FloorDiv((long)value, 1000),
            _ => throw new NotSupportedException($"Cannot apply {this} to {sourceType}"),
        };

        switch (Unit)
        {
            case TimeUnit.Hour:
                return checked((int)Values.FloorDiv(micros, Values.MicrosPerHour));
            case TimeUnit.Day:
                return checked((int)Values.FloorDiv(micros, Values.MicrosPerDay));
            default:
                var date = Values.DateFromDays(checked((int)Values.FloorDiv(micros, Values.MicrosPerDay)));
                return Unit == TimeUnit.Year ? date.Year - 1970 : ((date.Year - 1970) * 12) + (date.Month - 1);
        }
    }

    public override bool CanTransform(IcebergType sourceType) => sourceType.TypeId switch
    {
        TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs => true,
        TypeId.Date => Unit != TimeUnit.Hour,
        _ => false,
    };

    // Java and PyIceberg report day() results as dates; all other time transforms produce ints.
    public override IcebergType ResultType(IcebergType sourceType) => Unit == TimeUnit.Day ? IcebergTypes.Date : IcebergTypes.Int;
    public override bool PreservesOrder => true;
    public override string ToString() => Unit.ToString().ToLowerInvariant();
}

public sealed class VoidTransform : Transform
{
    internal VoidTransform() { }

    public override object? Apply(IcebergType sourceType, object? value) => null;
    public override bool CanTransform(IcebergType sourceType) => true;
    public override IcebergType ResultType(IcebergType sourceType) => sourceType;
    public override string ToString() => "void";
}

/// <summary>A transform this library does not implement; kept so metadata still round-trips.</summary>
public sealed class UnknownTransform : Transform
{
    private readonly string _text;

    internal UnknownTransform(string text)
    {
        _text = text;
    }

    public override object? Apply(IcebergType sourceType, object? value) =>
        throw new NotSupportedException($"Unsupported transform: {_text}");

    public override bool CanTransform(IcebergType sourceType) => false;
    public override IcebergType ResultType(IcebergType sourceType) => IcebergTypes.String;
    public override string ToString() => _text;
}
