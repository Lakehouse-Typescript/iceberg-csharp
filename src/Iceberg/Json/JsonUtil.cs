using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Iceberg.Json;

/// <summary>Strict accessors over <see cref="JsonObject"/> that raise <see cref="ValidationException"/>.</summary>
internal static class JsonUtil
{
    /// <summary>Writer options for metadata JSON: raw UTF-8 and no HTML-motivated escaping (e.g. of '+').</summary>
    public static readonly JsonWriterOptions WriterOptions = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public static readonly JsonWriterOptions IndentedWriterOptions = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping, Indented = true };

    public static readonly JsonSerializerOptions SerializerOptions = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public static JsonObject AsObject(JsonNode? node, string what)
    {
        if (node is JsonObject obj)
        {
            return obj;
        }

        throw new ValidationException($"invalid metadata: {what} must be a JSON object");
    }

    public static bool Has(JsonObject obj, string key) => obj.TryGetPropertyValue(key, out var v) && v is not null;

    public static JsonNode Required(JsonObject obj, string key, string context) =>
        obj.TryGetPropertyValue(key, out var v) && v is not null
            ? v
            : throw new ValidationException($"invalid metadata: missing {key} in {context}");

    public static int GetInt(JsonObject obj, string key, string context) => ToInt(Required(obj, key, context), key);
    public static long GetLong(JsonObject obj, string key, string context) => ToLong(Required(obj, key, context), key);
    public static string GetString(JsonObject obj, string key, string context) => ToStr(Required(obj, key, context), key);
    public static bool GetBool(JsonObject obj, string key, string context) => ToBool(Required(obj, key, context), key);

    public static int? GetIntOrNull(JsonObject obj, string key) =>
        obj.TryGetPropertyValue(key, out var v) && v is not null ? ToInt(v, key) : null;

    public static long? GetLongOrNull(JsonObject obj, string key) =>
        obj.TryGetPropertyValue(key, out var v) && v is not null ? ToLong(v, key) : null;

    public static string? GetStringOrNull(JsonObject obj, string key) =>
        obj.TryGetPropertyValue(key, out var v) && v is not null ? ToStr(v, key) : null;

    public static bool? GetBoolOrNull(JsonObject obj, string key) =>
        obj.TryGetPropertyValue(key, out var v) && v is not null ? ToBool(v, key) : null;

    public static JsonArray? GetArrayOrNull(JsonObject obj, string key) =>
        obj.TryGetPropertyValue(key, out var v) && v is not null
            ? v as JsonArray ?? throw new ValidationException($"invalid metadata: {key} must be an array")
            : null;

    public static JsonObject? GetObjectOrNull(JsonObject obj, string key) =>
        obj.TryGetPropertyValue(key, out var v) && v is not null
            ? v as JsonObject ?? throw new ValidationException($"invalid metadata: {key} must be an object")
            : null;

    public static Dictionary<string, string> GetStringMap(JsonObject obj, string key)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        var map = GetObjectOrNull(obj, key);
        if (map is null)
        {
            return result;
        }

        foreach (var (k, v) in map)
        {
            result[k] = v is null ? "" : ToStr(v, k);
        }

        return result;
    }

    public static List<int> GetIntList(JsonObject obj, string key)
    {
        var arr = GetArrayOrNull(obj, key);
        return arr is null ? [] : arr.Select(n => ToInt(n, key)).ToList();
    }

    public static int ToInt(JsonNode? node, string key)
    {
        if (TryGetIntegral(node, out var value) && value is >= int.MinValue and <= int.MaxValue)
        {
            return (int)value;
        }

        throw new ValidationException($"invalid metadata: {key} must be an int, got {node?.ToJsonString() ?? "null"}");
    }

    public static long ToLong(JsonNode? node, string key)
    {
        if (TryGetIntegral(node, out var value))
        {
            return value;
        }

        throw new ValidationException($"invalid metadata: {key} must be a long, got {node?.ToJsonString() ?? "null"}");
    }

    /// <summary>
    /// Reads an integral JSON number. Parsed nodes wrap a JsonElement, but nodes built in code wrap the
    /// CLR value (int, long, ...), and <c>TryGetValue&lt;long&gt;</c> fails on a boxed int, so fall back to the text.
    /// </summary>
    private static bool TryGetIntegral(JsonNode? node, out long value)
    {
        value = 0;
        if (node is not JsonValue v || v.GetValueKind() != JsonValueKind.Number)
        {
            return false;
        }

        return v.TryGetValue(out value)
            || long.TryParse(v.ToJsonString(), System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out value);
    }

    public static string ToStr(JsonNode? node, string key)
    {
        if (node is JsonValue v && v.GetValueKind() == JsonValueKind.String)
        {
            return v.GetValue<string>();
        }

        throw new ValidationException($"invalid metadata: {key} must be a string, got {node?.ToJsonString() ?? "null"}");
    }

    public static bool ToBool(JsonNode? node, string key)
    {
        if (node is JsonValue v && v.GetValueKind() is JsonValueKind.True or JsonValueKind.False)
        {
            return v.GetValue<bool>();
        }

        throw new ValidationException($"invalid metadata: {key} must be a boolean, got {node?.ToJsonString() ?? "null"}");
    }

    public static void WriteStringMap(Utf8JsonWriter w, string name, IReadOnlyDictionary<string, string> map)
    {
        w.WriteStartObject(name);
        foreach (var (k, v) in map)
        {
            w.WriteString(k, v);
        }

        w.WriteEndObject();
    }
}
