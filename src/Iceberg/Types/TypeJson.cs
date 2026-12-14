using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Iceberg.Json;

namespace Iceberg.Types;

/// <summary>Reads and writes Iceberg types in the JSON form used by table metadata.</summary>
public static partial class TypeJson
{
    [GeneratedRegex(@"^fixed\[\s*(\d+)\s*\]$")]
    private static partial Regex FixedPattern();

    [GeneratedRegex(@"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")]
    private static partial Regex DecimalPattern();

    [GeneratedRegex(@"^(geometry|geography)(?:\((.*)\))?$", RegexOptions.IgnoreCase)]
    private static partial Regex GeoPattern();

    public static IcebergType Parse(JsonNode? node)
    {
        switch (node)
        {
            case JsonValue v when v.GetValueKind() == JsonValueKind.String:
                return ParsePrimitive(v.GetValue<string>());
            case JsonObject obj:
                var kind = JsonUtil.GetString(obj, "type", "nested type");
                return kind switch
                {
                    "struct" => ParseStruct(obj),
                    "list" => new ListType(
                        JsonUtil.GetInt(obj, "element-id", "list"),
                        Parse(JsonUtil.Required(obj, "element", "list")),
                        JsonUtil.GetBool(obj, "element-required", "list")),
                    "map" => new MapType(
                        JsonUtil.GetInt(obj, "key-id", "map"),
                        Parse(JsonUtil.Required(obj, "key", "map")),
                        JsonUtil.GetInt(obj, "value-id", "map"),
                        Parse(JsonUtil.Required(obj, "value", "map")),
                        JsonUtil.GetBool(obj, "value-required", "map")),
                    _ => throw new ValidationException($"Unknown nested type: {kind}"),
                };
            default:
                throw new ValidationException($"Cannot parse type from JSON: {node?.ToJsonString() ?? "null"}");
        }
    }

    public static PrimitiveType ParsePrimitive(string text)
    {
        var s = text.Trim().ToLowerInvariant();
        switch (s)
        {
            case "unknown": return IcebergTypes.Unknown;
            case "boolean": return IcebergTypes.Boolean;
            case "int" or "integer": return IcebergTypes.Int;
            case "long": return IcebergTypes.Long;
            case "float": return IcebergTypes.Float;
            case "double": return IcebergTypes.Double;
            case "date": return IcebergTypes.Date;
            case "time": return IcebergTypes.Time;
            case "timestamp": return IcebergTypes.Timestamp;
            case "timestamptz": return IcebergTypes.TimestampTz;
            case "timestamp_ns": return IcebergTypes.TimestampNs;
            case "timestamptz_ns": return IcebergTypes.TimestampTzNs;
            case "string": return IcebergTypes.String;
            case "uuid": return IcebergTypes.Uuid;
            case "binary": return IcebergTypes.Binary;
            case "variant": return IcebergTypes.Variant;
        }

        var m = FixedPattern().Match(s);
        if (m.Success)
        {
            return new FixedType(int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture));
        }

        m = DecimalPattern().Match(s);
        if (m.Success)
        {
            return new DecimalType(
                int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture),
                int.Parse(m.Groups[2].Value, CultureInfo.InvariantCulture));
        }

        // CRS identifiers are case-sensitive, so match against the original (untrimmed-case) text.
        m = GeoPattern().Match(text.Trim());
        if (m.Success)
        {
            var kind = m.Groups[1].Value.Equals("geometry", StringComparison.OrdinalIgnoreCase) ? TypeId.Geometry : TypeId.Geography;
            string? crs = null, algorithm = null;
            if (m.Groups[2].Success)
            {
                var parts = m.Groups[2].Value.Split(',', 2, StringSplitOptions.TrimEntries);
                crs = parts[0].Length == 0 ? null : parts[0];
                algorithm = parts.Length > 1 ? parts[1] : null;
            }

            return new GeoType(kind, crs, algorithm);
        }

        throw new ValidationException($"Unknown primitive type: {text}");
    }

    private static StructType ParseStruct(JsonObject obj)
    {
        var fields = JsonUtil.GetArrayOrNull(obj, "fields") ?? throw new ValidationException("invalid metadata: struct is missing fields");
        return new StructType(fields.Select(ParseField));
    }

    internal static NestedField ParseField(JsonNode? node)
    {
        var f = JsonUtil.AsObject(node, "field");
        var name = JsonUtil.GetString(f, "name", "field");
        return new NestedField(
            JsonUtil.GetInt(f, "id", $"field {name}"),
            name,
            Parse(JsonUtil.Required(f, "type", $"field {name}")),
            JsonUtil.GetBool(f, "required", $"field {name}"),
            JsonUtil.GetStringOrNull(f, "doc"),
            f["initial-default"]?.DeepClone(),
            f["write-default"]?.DeepClone());
    }

    public static string ToJson(IcebergType type)
    {
        using var buffer = new MemoryStream();
        using (var w = new Utf8JsonWriter(buffer, JsonUtil.WriterOptions))
        {
            Write(w, type);
        }

        return System.Text.Encoding.UTF8.GetString(buffer.ToArray());
    }

    public static void Write(Utf8JsonWriter w, IcebergType type)
    {
        switch (type)
        {
            case StructType s:
                w.WriteStartObject();
                w.WriteString("type", "struct");
                WriteFields(w, s.Fields);
                w.WriteEndObject();
                break;
            case ListType l:
                w.WriteStartObject();
                w.WriteString("type", "list");
                w.WriteNumber("element-id", l.ElementId);
                w.WritePropertyName("element");
                Write(w, l.ElementType);
                w.WriteBoolean("element-required", l.ElementRequired);
                w.WriteEndObject();
                break;
            case MapType m:
                w.WriteStartObject();
                w.WriteString("type", "map");
                w.WriteNumber("key-id", m.KeyId);
                w.WritePropertyName("key");
                Write(w, m.KeyType);
                w.WriteNumber("value-id", m.ValueId);
                w.WritePropertyName("value");
                Write(w, m.ValueType);
                w.WriteBoolean("value-required", m.ValueRequired);
                w.WriteEndObject();
                break;
            default:
                w.WriteStringValue(type.ToString());
                break;
        }
    }

    internal static void WriteFields(Utf8JsonWriter w, IEnumerable<NestedField> fields)
    {
        w.WriteStartArray("fields");
        foreach (var f in fields)
        {
            w.WriteStartObject();
            w.WriteNumber("id", f.Id);
            w.WriteString("name", f.Name);
            w.WriteBoolean("required", f.IsRequired);
            w.WritePropertyName("type");
            Write(w, f.Type);
            if (f.Doc is not null)
            {
                w.WriteString("doc", f.Doc);
            }

            if (f.InitialDefault is not null)
            {
                w.WritePropertyName("initial-default");
                f.InitialDefault.WriteTo(w);
            }

            if (f.WriteDefault is not null)
            {
                w.WritePropertyName("write-default");
                f.WriteDefault.WriteTo(w);
            }

            w.WriteEndObject();
        }

        w.WriteEndArray();
    }
}
