using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Json;
using Iceberg.Types;

namespace Iceberg;

/// <summary>A table schema: a struct of id'd fields plus an id and optional identifier fields.</summary>
public sealed class Schema
{
    private readonly Dictionary<int, NestedField> _idToField = [];
    private readonly Dictionary<int, int> _idToParent = [];
    private readonly Dictionary<string, int> _nameToId = new(StringComparer.Ordinal);
    private readonly Dictionary<string, int> _lowerNameToId = new(StringComparer.Ordinal);
    private readonly HashSet<int> _repeatedIds = [];

    public Schema(int schemaId, IEnumerable<NestedField> fields, IEnumerable<int>? identifierFieldIds = null)
    {
        SchemaId = schemaId;
        AsStruct = new StructType(fields);
        IdentifierFieldIds = identifierFieldIds?.ToArray() ?? [];
        Index(AsStruct, prefix: null, parentId: null, inRepeated: false);
        HighestFieldId = _idToField.Count == 0 ? 0 : _idToField.Keys.Max();
        foreach (var id in IdentifierFieldIds)
        {
            ValidationException.Check(_idToField.ContainsKey(id), $"Cannot find identifier field id {id} in schema {schemaId}");
        }
    }

    public Schema(params NestedField[] fields) : this(0, fields) { }

    public int SchemaId { get; }
    public StructType AsStruct { get; }
    public IReadOnlyList<NestedField> Columns => AsStruct.Fields;
    public IReadOnlyList<int> IdentifierFieldIds { get; }
    public int HighestFieldId { get; }

    /// <summary>Finds a field by id, at any nesting depth.</summary>
    public NestedField? FindField(int id) => _idToField.GetValueOrDefault(id);

    /// <summary>Finds a field by its dotted full name, e.g. <c>location.lat</c> or <c>points.element.x</c>.</summary>
    public NestedField? FindField(string name, bool caseSensitive = true)
    {
        var id = FindFieldId(name, caseSensitive);
        return id is null ? null : _idToField[id.Value];
    }

    public int? FindFieldId(string name, bool caseSensitive = true)
    {
        if (caseSensitive)
        {
            return _nameToId.TryGetValue(name, out var id) ? id : null;
        }

        return _lowerNameToId.TryGetValue(name.ToLowerInvariant(), out var lid) ? lid : null;
    }

    public IcebergType? FindType(int id) => FindField(id)?.Type;

    /// <summary>The dotted full name of a field id, or null if absent.</summary>
    public string? FindColumnName(int id) => _nameToId.FirstOrDefault(kv => kv.Value == id).Key;

    /// <summary>The id of the struct/list/map field containing <paramref name="id"/>, or null at the top level.</summary>
    public int? ParentId(int id) => _idToParent.TryGetValue(id, out var p) ? p : null;

    /// <summary>True when the field is nested inside a list or a map, where file metrics are not usable.</summary>
    public bool IsInRepeatedField(int id) => _repeatedIds.Contains(id);

    /// <summary>
    /// False only when the field and every field enclosing it are required. A required field inside an
    /// optional struct is null whenever that struct is null.
    /// </summary>
    internal bool MayBeNull(int id)
    {
        for (int? current = id; current is not null; current = ParentId(current.Value))
        {
            if (FindField(current.Value) is not { IsRequired: true })
            {
                return true;
            }
        }

        return false;
    }

    public IReadOnlyCollection<int> FieldIds => _idToField.Keys;

    private void Index(IcebergType type, string? prefix, int? parentId, bool inRepeated)
    {
        switch (type)
        {
            case StructType s:
                foreach (var f in s.Fields)
                {
                    Add(f, prefix, parentId, inRepeated);
                }

                break;
            case ListType l:
                Add(l.ElementField, prefix, parentId, true);
                break;
            case MapType m:
                Add(m.KeyField, prefix, parentId, true);
                Add(m.ValueField, prefix, parentId, true);
                break;
        }
    }

    private void Add(NestedField field, string? prefix, int? parentId, bool inRepeated)
    {
        ValidationException.Check(!_idToField.ContainsKey(field.Id), $"Duplicate field id {field.Id} in schema {SchemaId}");
        _idToField[field.Id] = field;
        if (parentId is not null)
        {
            _idToParent[field.Id] = parentId.Value;
        }

        if (inRepeated)
        {
            _repeatedIds.Add(field.Id);
        }

        var fullName = prefix is null ? field.Name : $"{prefix}.{field.Name}";
        ValidationException.Check(_nameToId.TryAdd(fullName, field.Id), $"Duplicate field name {fullName} in schema {SchemaId}");
        _lowerNameToId.TryAdd(fullName.ToLowerInvariant(), field.Id);
        Index(field.Type, fullName, field.Id, inRepeated);
    }

    public bool SameSchema(Schema other) => AsStruct == other.AsStruct && IdentifierFieldIds.SequenceEqual(other.IdentifierFieldIds);

    public override string ToString() =>
        $"table {{\n{string.Join("\n", Columns.Select(c => "  " + c))}\n}}";

    // ---- JSON ----

    public static Schema FromJson(JsonNode? node)
    {
        var obj = JsonUtil.AsObject(node, "schema");
        var type = JsonUtil.GetStringOrNull(obj, "type") ?? "struct";
        ValidationException.Check(type == "struct", $"Schema must be a struct, got {type}");
        var fields = JsonUtil.GetArrayOrNull(obj, "fields") ?? throw new ValidationException("invalid metadata: schema is missing fields");
        return new Schema(
            JsonUtil.GetIntOrNull(obj, "schema-id") ?? 0,
            fields.Select(TypeJson.ParseField),
            JsonUtil.GetIntList(obj, "identifier-field-ids"));
    }

    public static Schema FromJson(string json) => FromJson(JsonNode.Parse(json));

    public void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        w.WriteString("type", "struct");
        w.WriteNumber("schema-id", SchemaId);
        if (IdentifierFieldIds.Count > 0)
        {
            w.WriteStartArray("identifier-field-ids");
            foreach (var id in IdentifierFieldIds)
            {
                w.WriteNumberValue(id);
            }

            w.WriteEndArray();
        }

        TypeJson.WriteFields(w, Columns);
        w.WriteEndObject();
    }

    public string ToJson()
    {
        using var buffer = new MemoryStream();
        using (var w = new Utf8JsonWriter(buffer, JsonUtil.WriterOptions))
        {
            WriteJson(w);
        }

        return System.Text.Encoding.UTF8.GetString(buffer.ToArray());
    }
}
