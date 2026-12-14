using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Json;
using Iceberg.Types;

namespace Iceberg.Mapping;

/// <summary>Maps one or more file column names to a field id, with nested mappings for structs/lists/maps.</summary>
public sealed record MappedField(int? FieldId, IReadOnlyList<string> Names, NameMapping? Nested = null);

/// <summary>
/// A name mapping (Appendix C), read from the <c>schema.name-mapping.default</c> table property, used to
/// assign field ids to columns of data files written without them.
/// </summary>
public sealed class NameMapping
{
    public const string DefaultMappingProperty = "schema.name-mapping.default";

    private readonly Dictionary<string, MappedField> _byName = new(StringComparer.Ordinal);

    public NameMapping(IEnumerable<MappedField> fields)
    {
        Fields = fields.ToList();
        foreach (var f in Fields)
        {
            foreach (var name in f.Names)
            {
                _byName.TryAdd(name, f);
            }
        }
    }

    public IReadOnlyList<MappedField> Fields { get; }

    public MappedField? Find(string name) => _byName.GetValueOrDefault(name);

    /// <summary>Finds a nested mapping by path, e.g. <c>Find("location", "lat")</c>.</summary>
    public MappedField? Find(params string[] path)
    {
        var mapping = this;
        MappedField? field = null;
        foreach (var name in path)
        {
            field = mapping?.Find(name);
            if (field is null)
            {
                return null;
            }

            mapping = field.Nested;
        }

        return field;
    }

    /// <summary>A mapping where every field is found by its current name.</summary>
    public static NameMapping FromSchema(Schema schema) => FromStruct(schema.AsStruct);

    private static NameMapping FromStruct(StructType type) => new(type.Fields.Select(f => new MappedField(f.Id, [f.Name], NestedOf(f.Type))));

    private static NameMapping? NestedOf(IcebergType type) => type switch
    {
        StructType s => FromStruct(s),
        ListType l => new NameMapping([new MappedField(l.ElementId, ["element"], NestedOf(l.ElementType))]),
        MapType m => new NameMapping([
            new MappedField(m.KeyId, ["key"], NestedOf(m.KeyType)),
            new MappedField(m.ValueId, ["value"], NestedOf(m.ValueType)),
        ]),
        _ => null,
    };

    public static NameMapping Parse(string json) => FromJson(JsonNode.Parse(json));

    public static NameMapping FromJson(JsonNode? node) =>
        new((node as JsonArray ?? throw new ValidationException("Name mapping must be a JSON array")).Select(ParseField));

    private static MappedField ParseField(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "name mapping field");
        var names = JsonUtil.GetArrayOrNull(o, "names")?.Select(n => JsonUtil.ToStr(n, "names")).ToList() ?? [];
        var nested = JsonUtil.GetArrayOrNull(o, "fields");
        return new MappedField(JsonUtil.GetIntOrNull(o, "field-id"), names, nested is null || nested.Count == 0 ? null : FromJson(nested));
    }

    public string ToJson()
    {
        using var buffer = new MemoryStream();
        using (var w = new Utf8JsonWriter(buffer, JsonUtil.WriterOptions))
        {
            Write(w, this);
        }

        return System.Text.Encoding.UTF8.GetString(buffer.ToArray());
    }

    private static void Write(Utf8JsonWriter w, NameMapping mapping)
    {
        w.WriteStartArray();
        foreach (var f in mapping.Fields)
        {
            w.WriteStartObject();
            if (f.FieldId is { } id)
            {
                w.WriteNumber("field-id", id);
            }

            w.WriteStartArray("names");
            foreach (var n in f.Names)
            {
                w.WriteStringValue(n);
            }

            w.WriteEndArray();
            if (f.Nested is not null)
            {
                w.WritePropertyName("fields");
                Write(w, f.Nested);
            }

            w.WriteEndObject();
        }

        w.WriteEndArray();
    }
}
