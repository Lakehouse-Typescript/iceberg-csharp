using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Tests;

internal static class Fixtures
{
    public static string Root => System.IO.Path.Combine(AppContext.BaseDirectory, "Fixtures");

    public static string Path(params string[] parts) => System.IO.Path.Combine([Root, .. parts]);

    /// <summary>The source Fixtures directory (for regenerating committed fixtures).</summary>
    public static string SourceRoot => System.IO.Path.Combine(System.IO.Path.GetDirectoryName(ThisFile())!, "Fixtures");

    private static string ThisFile([System.Runtime.CompilerServices.CallerFilePath] string path = "") => path;
}

/// <summary>
/// Renders Iceberg values in the canonical JSON form produced by tools/parquet/canonical.py, so rows read
/// by this library can be compared with what pyarrow reads.
/// </summary>
internal static class Canonical
{
    /// <param name="pyArrowView">Render as pyarrow sees Iceberg-written files: variants as their
    /// metadata/value storage, unknown columns omitted.</param>
    public static JsonObject Row(Record record, bool pyArrowView = false)
    {
        var obj = new JsonObject();
        for (var i = 0; i < record.Count; i++)
        {
            var f = record.Type.Fields[i];
            if (pyArrowView && f.Type.TypeId == TypeId.Unknown)
            {
                continue;
            }

            obj[f.Name] = Value(f.Type, record[i], pyArrowView);
        }

        return obj;
    }

    public static JsonNode? Value(IcebergType type, object? value, bool pyArrowView = false)
    {
        if (value is null)
        {
            return null;
        }

        switch (type)
        {
            case StructType:
                return Row((Record)value, pyArrowView);
            case ListType l:
                return new JsonArray(DataValues.ListElements(value).Select(e => Value(l.ElementType, e, pyArrowView)).ToArray());
            case MapType m:
                return new JsonArray(DataValues.MapEntries(value)
                    .Select(e => (JsonNode)new JsonArray(Value(m.KeyType, e.Key, pyArrowView), Value(m.ValueType, e.Value, pyArrowView))).ToArray());
        }

        if (pyArrowView && value is Variant variant)
        {
            return new JsonObject
            {
                ["metadata"] = Convert.ToHexString(variant.Metadata),
                ["value"] = Convert.ToHexString(variant.Value),
            };
        }

        return type.TypeId switch
        {
            TypeId.Boolean => JsonValue.Create((bool)value),
            TypeId.Int or TypeId.Date => JsonValue.Create(Convert.ToInt64(value, CultureInfo.InvariantCulture)),
            TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs
                => JsonValue.Create((long)value),
            TypeId.Float => Float((float)value),
            TypeId.Double => Float((double)value),
            TypeId.Decimal => JsonValue.Create(((IcebergDecimal)value).ToString()),
            TypeId.String => JsonValue.Create((string)value),
            TypeId.Uuid => JsonValue.Create(Convert.ToHexString(Values.UuidToBytes((Guid)value))),
            TypeId.Fixed or TypeId.Binary or TypeId.Geometry or TypeId.Geography => JsonValue.Create(Convert.ToHexString((byte[])value)),
            TypeId.Variant => JsonNode.Parse(((Variant)value).ToJson()),
            _ => throw new NotSupportedException(type.ToString()),
        };
    }

    private static JsonNode Float(double v) =>
        double.IsNaN(v) ? JsonValue.Create("NaN")
        : double.IsPositiveInfinity(v) ? JsonValue.Create("Infinity")
        : double.IsNegativeInfinity(v) ? JsonValue.Create("-Infinity")
        : JsonValue.Create(v);

    /// <summary>Deep comparison that treats numbers numerically; returns the path of the first difference.</summary>
    public static string? Diff(JsonNode? expected, JsonNode? actual, string path = "$")
    {
        switch (expected, actual)
        {
            case (null, null):
                return null;
            case (null, _) or (_, null):
                return $"{path}: expected {expected?.ToJsonString() ?? "null"}, got {actual?.ToJsonString() ?? "null"}";
            case (JsonObject e, JsonObject a):
            {
                foreach (var (k, v) in e)
                {
                    if (!a.ContainsKey(k))
                    {
                        return $"{path}.{k}: missing";
                    }

                    if (Diff(v, a[k], $"{path}.{k}") is { } d)
                    {
                        return d;
                    }
                }

                var extra = a.Select(kv => kv.Key).FirstOrDefault(k => !e.ContainsKey(k));
                return extra is null ? null : $"{path}.{extra}: unexpected";
            }

            case (JsonArray e, JsonArray a):
            {
                if (e.Count != a.Count)
                {
                    return $"{path}: expected {e.Count} items, got {a.Count}: {Short(actual)}";
                }

                for (var i = 0; i < e.Count; i++)
                {
                    if (Diff(e[i], a[i], $"{path}[{i}]") is { } d)
                    {
                        return d;
                    }
                }

                return null;
            }

            case (JsonValue e, JsonValue a):
            {
                var ek = e.GetValueKind();
                var ak = a.GetValueKind();
                if (ek == JsonValueKind.Number && ak == JsonValueKind.Number)
                {
                    var es = e.ToJsonString();
                    var @as = a.ToJsonString();
                    if (long.TryParse(es, CultureInfo.InvariantCulture, out var el) && long.TryParse(@as, CultureInfo.InvariantCulture, out var al))
                    {
                        return el == al ? null : $"{path}: expected {es}, got {@as}";
                    }

                    return e.GetValue<double>() == a.GetValue<double>() ? null : $"{path}: expected {es}, got {@as}";
                }

                return JsonNode.DeepEquals(e, a) ? null : $"{path}: expected {e.ToJsonString()}, got {a.ToJsonString()}";
            }

            default:
                return $"{path}: expected {Short(expected)}, got {Short(actual)}";
        }
    }

    private static string Short(JsonNode? node)
    {
        var s = node?.ToJsonString() ?? "null";
        return s.Length > 200 ? s[..200] + "..." : s;
    }
}
