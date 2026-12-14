using System.Text.Json;
using System.Text.Json.Nodes;

namespace Iceberg.Avro;

public enum AvroKind
{
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Record,
    Enum,
    Array,
    Map,
    Union,
    Fixed,
}

/// <summary>A parsed Avro schema node, keeping the Iceberg-specific attributes (field-id, element-id, ...).</summary>
public abstract class AvroSchema
{
    public abstract AvroKind Kind { get; }

    /// <summary>The <c>logicalType</c> attribute, if any.</summary>
    public string? LogicalType { get; internal set; }

    /// <summary>All attributes of the schema object, for Iceberg ids such as <c>element-id</c>.</summary>
    public JsonObject? Properties { get; internal set; }

    public int? IntProperty(string name) =>
        Properties is not null && Properties.TryGetPropertyValue(name, out var v) && v is JsonValue jv && jv.TryGetValue<int>(out var i) ? i : null;

    /// <summary>Parses a schema from its JSON text, resolving named type references.</summary>
    public static AvroSchema Parse(string json) => new Parser().Parse(JsonNode.Parse(json), null);

    private sealed class Parser
    {
        private readonly Dictionary<string, AvroSchema> _named = new(StringComparer.Ordinal);

        public AvroSchema Parse(JsonNode? node, string? enclosingNamespace)
        {
            switch (node)
            {
                case JsonValue v when v.GetValueKind() == JsonValueKind.String:
                    return ParseName(v.GetValue<string>(), enclosingNamespace);
                case JsonArray arr:
                    return new AvroUnionSchema(arr.Select(b => Parse(b, enclosingNamespace)).ToArray());
                case JsonObject obj:
                    return ParseObject(obj, enclosingNamespace);
                default:
                    throw new IcebergException($"Invalid Avro schema: {node?.ToJsonString() ?? "null"}");
            }
        }

        private AvroSchema ParseName(string name, string? ns) => name switch
        {
            "null" => new AvroPrimitiveSchema(AvroKind.Null),
            "boolean" => new AvroPrimitiveSchema(AvroKind.Boolean),
            "int" => new AvroPrimitiveSchema(AvroKind.Int),
            "long" => new AvroPrimitiveSchema(AvroKind.Long),
            "float" => new AvroPrimitiveSchema(AvroKind.Float),
            "double" => new AvroPrimitiveSchema(AvroKind.Double),
            "bytes" => new AvroPrimitiveSchema(AvroKind.Bytes),
            "string" => new AvroPrimitiveSchema(AvroKind.String),
            _ => _named.GetValueOrDefault(FullName(name, ns)) ?? _named.GetValueOrDefault(name)
                 ?? throw new IcebergException($"Unknown Avro type reference: {name}"),
        };

        private static string FullName(string name, string? ns) =>
            name.Contains('.', StringComparison.Ordinal) || string.IsNullOrEmpty(ns) ? name : $"{ns}.{name}";

        private void Register(string name, string? ns, AvroSchema schema)
        {
            _named[FullName(name, ns)] = schema;
            _named.TryAdd(name, schema);
        }

        private AvroSchema ParseObject(JsonObject obj, string? ns)
        {
            var typeNode = obj["type"];
            if (typeNode is not JsonValue tv || tv.GetValueKind() != JsonValueKind.String)
            {
                // {"type": {...}} or {"type": [...]} wraps another schema.
                var inner = Parse(typeNode, ns);
                return inner;
            }

            var type = tv.GetValue<string>();
            var name = obj["name"]?.GetValue<string>();
            var childNs = obj["namespace"]?.GetValue<string>() ?? ns;
            AvroSchema schema;
            switch (type)
            {
                case "record" or "error":
                {
                    var record = new AvroRecordSchema(name ?? "record");
                    Register(record.Name, childNs, record);
                    foreach (var f in obj["fields"]?.AsArray() ?? [])
                    {
                        var fo = f!.AsObject();
                        record.AddField(new AvroField(
                            fo["name"]!.GetValue<string>(),
                            Parse(fo["type"], childNs),
                            fo.TryGetPropertyValue("field-id", out var id) && id is JsonValue idv && idv.TryGetValue<int>(out var fid) ? fid : null,
                            fo.TryGetPropertyValue("default", out var def) ? def?.DeepClone() : null,
                            fo.ContainsKey("default")));
                    }

                    schema = record;
                    break;
                }

                case "enum":
                {
                    var symbols = obj["symbols"]?.AsArray().Select(s => s!.GetValue<string>()).ToArray() ?? [];
                    schema = new AvroEnumSchema(name ?? "enum", symbols);
                    Register(name ?? "enum", childNs, schema);
                    break;
                }

                case "fixed":
                    schema = new AvroFixedSchema(name ?? "fixed", obj["size"]!.GetValue<int>());
                    Register(name ?? "fixed", childNs, schema);
                    break;
                case "array":
                    schema = new AvroArraySchema(Parse(obj["items"], ns));
                    break;
                case "map":
                    schema = new AvroMapSchema(Parse(obj["values"], ns));
                    break;
                default:
                    schema = ParseName(type, ns);
                    if (schema is not AvroPrimitiveSchema)
                    {
                        return schema;
                    }

                    // Primitives written as objects can carry logical types, so give each its own node.
                    schema = new AvroPrimitiveSchema(schema.Kind);
                    break;
            }

            schema.LogicalType = obj["logicalType"]?.GetValue<string>();
            schema.Properties = obj.DeepClone().AsObject();
            return schema;
        }
    }
}

public sealed class AvroPrimitiveSchema(AvroKind kind) : AvroSchema
{
    public override AvroKind Kind { get; } = kind;
}

public sealed record AvroField(string Name, AvroSchema Schema, int? FieldId, JsonNode? Default, bool HasDefault);

public sealed class AvroRecordSchema(string name) : AvroSchema
{
    private readonly List<AvroField> _fields = [];
    private readonly Dictionary<string, int> _positions = new(StringComparer.Ordinal);

    public override AvroKind Kind => AvroKind.Record;
    public string Name { get; } = name;
    public IReadOnlyList<AvroField> Fields => _fields;

    internal void AddField(AvroField field)
    {
        _positions[field.Name] = _fields.Count;
        _fields.Add(field);
    }

    public int? Position(string fieldName) => _positions.TryGetValue(fieldName, out var p) ? p : null;
}

public sealed class AvroEnumSchema(string name, IReadOnlyList<string> symbols) : AvroSchema
{
    public override AvroKind Kind => AvroKind.Enum;
    public string Name { get; } = name;
    public IReadOnlyList<string> Symbols { get; } = symbols;
}

public sealed class AvroFixedSchema(string name, int size) : AvroSchema
{
    public override AvroKind Kind => AvroKind.Fixed;
    public string Name { get; } = name;
    public int Size { get; } = size;
}

public sealed class AvroArraySchema(AvroSchema items) : AvroSchema
{
    public override AvroKind Kind => AvroKind.Array;
    public AvroSchema Items { get; } = items;
}

public sealed class AvroMapSchema(AvroSchema values) : AvroSchema
{
    public override AvroKind Kind => AvroKind.Map;
    public AvroSchema Values { get; } = values;
}

public sealed class AvroUnionSchema(IReadOnlyList<AvroSchema> branches) : AvroSchema
{
    public override AvroKind Kind => AvroKind.Union;
    public IReadOnlyList<AvroSchema> Branches { get; } = branches;
}
