using System.Globalization;
using System.Numerics;
using System.Text;
using Iceberg.Variants;

namespace Iceberg.Data;

/// <summary>
/// Collects v3 variant bounds (spec "Bounds for Variant"): per normalized JSON path (<c>$</c>, <c>$['a']['b']</c>;
/// arrays are transparent), the min and max of the field's values. A path gets bounds only when all of its
/// non-null values share one type family; bounds are written as a Variant object (metadata + value concatenated).
/// </summary>
internal sealed class VariantBoundsCollector(int truncateLength)
{
    private const int MaxPaths = 100;
    private readonly Dictionary<string, PathStats> _paths = new(StringComparer.Ordinal);

    private enum Family { Boolean, Integer, Float, Double, Decimal, String, Binary, Date, Time, TimestampTz, TimestampNtz, TimestampTzNanos, TimestampNtzNanos, Uuid }

    private sealed class PathStats
    {
        public Family? Family;
        public bool Mixed;
        public object? Min, Max;
    }

    public void Add(Variant variant) => Visit(variant.Root, "$");

    private void Visit(VariantValue value, string path)
    {
        switch (value.Type)
        {
            case VariantType.Object:
                foreach (var (key, child) in value.Fields)
                {
                    Visit(child, $"{path}['{Escape(key)}']");
                }

                return;
            case VariantType.Array:
                foreach (var element in value.Elements)
                {
                    Visit(element, path);
                }

                return;
            case VariantType.Null:
                return;
        }

        var (family, v) = Normalize(value);
        if (!_paths.TryGetValue(path, out var stats))
        {
            if (_paths.Count >= MaxPaths)
            {
                return;
            }

            _paths[path] = stats = new PathStats { Family = family };
        }

        if (stats.Mixed)
        {
            return;
        }

        if (stats.Family != family)
        {
            stats.Mixed = true;
            return;
        }

        if (family is Family.Float or Family.Double && double.IsNaN(Convert.ToDouble(v, CultureInfo.InvariantCulture)))
        {
            return;
        }

        if (stats.Min is null || Compare(family, v, stats.Min) < 0)
        {
            stats.Min = v;
        }

        if (stats.Max is null || Compare(family, v, stats.Max) > 0)
        {
            stats.Max = v;
        }
    }

    private static string Escape(string key) => key.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("'", "\\'", StringComparison.Ordinal);

    private static (Family, object) Normalize(VariantValue value)
    {
        var p = value.GetPrimitive()!;
        return value.Type switch
        {
            VariantType.BooleanTrue or VariantType.BooleanFalse => (Family.Boolean, p),
            VariantType.Int8 or VariantType.Int16 or VariantType.Int32 or VariantType.Int64 => (Family.Integer, Convert.ToInt64(p, CultureInfo.InvariantCulture)),
            VariantType.Float => (Family.Float, p),
            VariantType.Double => (Family.Double, p),
            VariantType.Decimal4 or VariantType.Decimal8 or VariantType.Decimal16 => (Family.Decimal, p),
            VariantType.String => (Family.String, p),
            VariantType.Binary => (Family.Binary, p),
            VariantType.Date => (Family.Date, p),
            VariantType.Time => (Family.Time, p),
            VariantType.TimestampTz => (Family.TimestampTz, p),
            VariantType.TimestampNtz => (Family.TimestampNtz, p),
            VariantType.TimestampTzNanos => (Family.TimestampTzNanos, p),
            VariantType.TimestampNtzNanos => (Family.TimestampNtzNanos, p),
            VariantType.Uuid => (Family.Uuid, p),
            var t => throw new InvalidOperationException($"Unexpected variant type {t}"),
        };
    }

    private static int Compare(Family family, object a, object b) => family switch
    {
        Family.Boolean => ((bool)a).CompareTo((bool)b),
        Family.Float or Family.Double => Convert.ToDouble(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToDouble(b, CultureInfo.InvariantCulture)),
        Family.Decimal => ((IcebergDecimal)a).CompareTo((IcebergDecimal)b),
        Family.String => Values.CompareStrings((string)a, (string)b),
        Family.Binary => Values.CompareUnsigned((byte[])a, (byte[])b),
        Family.Uuid => Values.CompareUnsigned(Values.UuidToBytes((Guid)a), Values.UuidToBytes((Guid)b)),
        Family.Date => ((int)a).CompareTo((int)b),
        _ => Convert.ToInt64(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToInt64(b, CultureInfo.InvariantCulture)),
    };

    /// <summary>The (lower, upper) bound objects, or nulls when no path has bounds.</summary>
    public (byte[]? Lower, byte[]? Upper) Build()
    {
        var lower = new Dictionary<string, object?>(StringComparer.Ordinal);
        var upper = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var (path, s) in _paths)
        {
            if (s.Mixed || s.Min is null || s.Max is null)
            {
                continue;
            }

            var hi = Bound(s.Family!.Value, s.Max, upper: true);
            if (hi is null)
            {
                continue;
            }

            lower[path] = Bound(s.Family!.Value, s.Min, upper: false);
            upper[path] = hi;
        }

        return lower.Count == 0 ? (null, null) : (Variant.Of(lower).ToConcatenated(), Variant.Of(upper).ToConcatenated());
    }

    /// <summary>A bound as a typed variant primitive; strings and binary are truncated like column bounds.</summary>
    private object? Bound(Family family, object value, bool upper)
    {
        switch (family)
        {
            case Family.String:
            {
                var bytes = upper
                    ? MetricsCollector.TruncateUpper(Types.IcebergTypes.String, value, truncateLength)
                    : MetricsCollector.TruncateLower(Types.IcebergTypes.String, value, truncateLength);
                return bytes is null ? null : Encoding.UTF8.GetString(bytes);
            }

            case Family.Binary:
            {
                var bytes = upper
                    ? MetricsCollector.TruncateUpper(Types.IcebergTypes.Binary, value, truncateLength)
                    : MetricsCollector.TruncateLower(Types.IcebergTypes.Binary, value, truncateLength);
                return bytes;
            }

            case Family.Integer:
                return new VariantPrimitive(VariantType.Int64, value);
            case Family.Decimal:
            {
                var d = (IcebergDecimal)value;
                return new VariantPrimitive(BigInteger.Abs(d.Unscaled) < BigInteger.Pow(10, 18) ? VariantType.Decimal8 : VariantType.Decimal16, d);
            }

            default:
                return new VariantPrimitive(family switch
                {
                    Family.Boolean => (bool)value ? VariantType.BooleanTrue : VariantType.BooleanFalse,
                    Family.Float => VariantType.Float,
                    Family.Double => VariantType.Double,
                    Family.Date => VariantType.Date,
                    Family.Time => VariantType.Time,
                    Family.TimestampTz => VariantType.TimestampTz,
                    Family.TimestampNtz => VariantType.TimestampNtz,
                    Family.TimestampTzNanos => VariantType.TimestampTzNanos,
                    Family.TimestampNtzNanos => VariantType.TimestampNtzNanos,
                    _ => VariantType.Uuid,
                }, value);
        }
    }
}
