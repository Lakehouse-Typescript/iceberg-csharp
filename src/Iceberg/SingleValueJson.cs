using System.Globalization;
using System.Numerics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Geo;
using Iceberg.Types;

namespace Iceberg;

/// <summary>Appendix D JSON single-value serialization (used for default values and REST payloads).</summary>
public static class SingleValueJson
{
    public static JsonNode? ToJson(IcebergType type, object? value)
    {
        if (value is null)
        {
            return null;
        }

        switch (type)
        {
            case StructType s:
            {
                var record = (Record)value;
                var obj = new JsonObject();
                for (var i = 0; i < s.Fields.Count; i++)
                {
                    if (record[i] is not null)
                    {
                        obj[s.Fields[i].Id.ToString(CultureInfo.InvariantCulture)] = ToJson(s.Fields[i].Type, record[i]);
                    }
                }

                return obj;
            }

            case ListType l:
                return new JsonArray(DataValues.ListElements(value).Select(e => ToJson(l.ElementType, e)).ToArray());
            case MapType m:
            {
                var entries = DataValues.MapEntries(value).ToList();
                return new JsonObject
                {
                    ["keys"] = new JsonArray(entries.Select(e => ToJson(m.KeyType, e.Key)).ToArray()),
                    ["values"] = new JsonArray(entries.Select(e => ToJson(m.ValueType, e.Value)).ToArray()),
                };
            }
        }

        return type.TypeId switch
        {
            TypeId.Boolean => JsonValue.Create((bool)value),
            TypeId.Int => JsonValue.Create((int)value),
            TypeId.Long => JsonValue.Create((long)value),
            TypeId.Float => JsonValue.Create((float)value),
            TypeId.Double => JsonValue.Create((double)value),
            TypeId.Decimal => JsonValue.Create(FormatDecimal((IcebergDecimal)value)),
            TypeId.Date => JsonValue.Create(Values.DateFromDays((int)value).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)),
            TypeId.Time => JsonValue.Create(TimeOnly.FromTimeSpan(TimeSpan.FromTicks((long)value * 10)).ToString("HH:mm:ss.ffffff", CultureInfo.InvariantCulture)),
            TypeId.Timestamp => JsonValue.Create(Values.TimestampFromMicros((long)value).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff", CultureInfo.InvariantCulture)),
            TypeId.TimestampTz => JsonValue.Create(Values.TimestampFromMicros((long)value).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "+00:00"),
            TypeId.TimestampNs => JsonValue.Create(FormatNanos((long)value, utc: false)),
            TypeId.TimestampTzNs => JsonValue.Create(FormatNanos((long)value, utc: true)),
            TypeId.String => JsonValue.Create((string)value),
            TypeId.Uuid => JsonValue.Create(((Guid)value).ToString("D")),
            TypeId.Fixed or TypeId.Binary => JsonValue.Create(Convert.ToHexString((byte[])value).ToLowerInvariant()),
            TypeId.Geometry or TypeId.Geography => JsonValue.Create(Wkt.FromWkb((byte[])value)),
            _ => throw new NotSupportedException($"Type {type} has no JSON single-value representation"),
        };
    }

    public static object? FromJson(IcebergType type, JsonNode? node)
    {
        if (node is null)
        {
            return null;
        }

        switch (type)
        {
            case StructType s:
            {
                var obj = node.AsObject();
                var values = new object?[s.Fields.Count];
                for (var i = 0; i < s.Fields.Count; i++)
                {
                    var key = s.Fields[i].Id.ToString(CultureInfo.InvariantCulture);
                    // Missing struct fields fall back to the field's own initial-default.
                    values[i] = obj.TryGetPropertyValue(key, out var fieldNode) ? FromJson(s.Fields[i].Type, fieldNode) : FromJson(s.Fields[i].Type, s.Fields[i].InitialDefault);
                }

                return new Record(s, values);
            }

            case ListType l:
                return node.AsArray().Select(e => FromJson(l.ElementType, e)).ToList();
            case MapType m:
            {
                var keys = node["keys"]!.AsArray();
                var vals = node["values"]!.AsArray();
                ValidationException.Check(keys.Count == vals.Count, "Map JSON value has different numbers of keys and values");
                return keys.Zip(vals).Select(p => new KeyValuePair<object?, object?>(FromJson(m.KeyType, p.First), FromJson(m.ValueType, p.Second))).ToList();
            }
        }

        var v = node.AsValue();
        string Str() => v.GetValueKind() == JsonValueKind.String ? v.GetValue<string>() : throw new ValidationException($"Expected a JSON string for {type}, got {node.ToJsonString()}");

        return type.TypeId switch
        {
            TypeId.Boolean => v.GetValue<bool>(),
            TypeId.Int => checked((int)ParseLong(v)),
            TypeId.Long => ParseLong(v),
            TypeId.Float => (float)v.GetValue<double>(),
            TypeId.Double => v.GetValue<double>(),
            TypeId.Decimal => ParseDecimal(Str(), (DecimalType)type),
            TypeId.Date => Values.DaysFromDate(DateOnly.ParseExact(Str(), "yyyy-MM-dd", CultureInfo.InvariantCulture)),
            TypeId.Time => Values.MicrosFromTime(TimeOnly.Parse(Str(), CultureInfo.InvariantCulture)),
            TypeId.Timestamp => ParseTimestampMicros(Str(), requireZone: false),
            TypeId.TimestampTz => ParseTimestampMicros(Str(), requireZone: true),
            TypeId.TimestampNs => ParseNanos(Str(), requireZone: false),
            TypeId.TimestampTzNs => ParseNanos(Str(), requireZone: true),
            TypeId.String => Str(),
            TypeId.Uuid => Guid.Parse(Str()),
            TypeId.Fixed or TypeId.Binary => Convert.FromHexString(Str()),
            TypeId.Geometry or TypeId.Geography => Wkt.ToWkb(Str()),
            _ => throw new NotSupportedException($"Type {type} has no JSON single-value representation"),
        };
    }

    private static long ParseLong(JsonValue v) =>
        v.TryGetValue<long>(out var l) ? l : long.Parse(v.ToJsonString(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);

    /// <summary>Positive scale: plain digits with that many decimals; negative scale: scientific with exponent = -scale.</summary>
    public static string FormatDecimal(IcebergDecimal d)
    {
        if (d.Scale >= 0)
        {
            return d.ToString();
        }

        return $"{d.Unscaled.ToString(CultureInfo.InvariantCulture)}E+{-d.Scale}";
    }

    public static IcebergDecimal ParseDecimal(string text, DecimalType type)
    {
        var s = text.Trim();
        var exponent = 0;
        var e = s.IndexOfAny(['e', 'E']);
        if (e >= 0)
        {
            exponent = int.Parse(s[(e + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
            s = s[..e];
        }

        var dot = s.IndexOf('.', StringComparison.Ordinal);
        var scale = dot < 0 ? 0 : s.Length - dot - 1;
        var unscaled = BigInteger.Parse(dot < 0 ? s : s.Remove(dot, 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        var value = new IcebergDecimal(unscaled, scale - exponent);
        ValidationException.Check(value.Scale == type.Scale || value.Scale < type.Scale,
            $"Decimal '{text}' has scale {value.Scale}, expected {type.Scale}");
        return value.Rescale(type.Scale);
    }

    private static long ParseTimestampMicros(string s, bool requireZone)
    {
        var hasZone = HasZone(s);
        ValidationException.Check(hasZone == requireZone,
            requireZone ? $"timestamptz value must include a zone offset: {s}" : $"timestamp value must not include a zone offset: {s}");
        var dto = DateTimeOffset.Parse(s, CultureInfo.InvariantCulture, hasZone ? DateTimeStyles.None : DateTimeStyles.AssumeUniversal);
        return Values.MicrosFromTimestamp(dto);
    }

    private static long ParseNanos(string s, bool requireZone)
    {
        var hasZone = HasZone(s);
        ValidationException.Check(hasZone == requireZone,
            requireZone ? $"timestamptz_ns value must include a zone offset: {s}" : $"timestamp_ns value must not include a zone offset: {s}");

        // .NET ticks are 100ns, so split off the sub-second digits to keep full nanosecond precision.
        var body = hasZone ? s[..^6] : s;
        var offset = hasZone ? TimeSpan.Parse(s[^5..].Replace("+", "", StringComparison.Ordinal), CultureInfo.InvariantCulture) * (s[^6] == '-' ? -1 : 1) : TimeSpan.Zero;
        if (s.EndsWith('Z'))
        {
            body = s[..^1];
            offset = TimeSpan.Zero;
        }

        var dot = body.IndexOf('.', StringComparison.Ordinal);
        var fraction = dot < 0 ? "" : body[(dot + 1)..];
        var whole = DateTime.ParseExact(dot < 0 ? body : body[..dot], "yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
        var nanos = fraction.Length == 0 ? 0 : long.Parse(fraction.PadRight(9, '0')[..9], CultureInfo.InvariantCulture);
        var seconds = (whole - DateTime.UnixEpoch - offset).Ticks / TimeSpan.TicksPerSecond;
        return (seconds * 1_000_000_000L) + nanos;
    }

    private static bool HasZone(string s)
    {
        if (s.EndsWith('Z'))
        {
            return true;
        }

        var t = s.IndexOf('T', StringComparison.Ordinal);
        return t >= 0 && (s.IndexOf('+', t) >= 0 || s.IndexOf('-', t) >= 0);
    }

    public static string FormatNanos(long nanos, bool utc)
    {
        var seconds = Values.FloorDiv(nanos, 1_000_000_000L);
        var rem = nanos - (seconds * 1_000_000_000L);
        var dt = DateTime.UnixEpoch.AddSeconds(seconds);
        var text = dt.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture) + "." + rem.ToString("D9", CultureInfo.InvariantCulture);
        return utc ? text + "+00:00" : text;
    }
}
