using Iceberg.Transforms;
using Iceberg.Types;
using Iceberg.Updates;

namespace Iceberg.Operations;

/// <summary>
/// Schema evolution (spec "Schema Evolution"): add, delete, rename, reorder, and promote columns, including
/// nested fields; maintain identifier fields and v3 default values. Column names refer to the table's
/// current schema (dotted names for nested fields).
/// </summary>
public sealed class UpdateSchema : PendingUpdate
{
    private const int Root = -1;

    private readonly HashSet<int> _deletes = [];
    private readonly Dictionary<int, NestedField> _updates = [];
    private readonly Dictionary<int, List<NestedField>> _adds = [];
    private readonly Dictionary<int, List<(int Field, int? Reference, bool After)>> _moves = [];
    private readonly Dictionary<string, int> _addedNames = new(StringComparer.Ordinal);
    private readonly int _baseSchemaId;
    private readonly int _formatVersion;
    private readonly Schema _schema;
    private List<string>? _identifierNames;
    private bool _caseSensitive = true;
    private bool _allowIncompatible;
    private int _lastColumnId;

    internal UpdateSchema(Transaction t) : base(t)
    {
        _schema = t.Current.CurrentSchema;
        _baseSchemaId = _schema.SchemaId;
        _formatVersion = t.Current.FormatVersion;
        _lastColumnId = t.Current.LastColumnId;
    }

    public UpdateSchema CaseSensitive(bool value)
    {
        _caseSensitive = value;
        return this;
    }

    /// <summary>Allows changes that can break readers or writers (e.g. making a column required).</summary>
    public UpdateSchema AllowIncompatibleChanges()
    {
        _allowIncompatible = true;
        return this;
    }

    // ---- adds ----

    public UpdateSchema AddColumn(string name, IcebergType type, string? doc = null, object? defaultValue = null)
    {
        ValidationException.Check(!name.Contains('.', StringComparison.Ordinal),
            $"Cannot add column with ambiguous name: {name}, use AddColumn(parent, name, type)");
        return AddColumn(null, name, type, doc, defaultValue);
    }

    public UpdateSchema AddColumn(string? parent, string name, IcebergType type, string? doc = null, object? defaultValue = null) =>
        Add(parent, name, type, doc, defaultValue, required: false);

    public UpdateSchema AddRequiredColumn(string name, IcebergType type, string? doc = null, object? defaultValue = null) =>
        Add(null, name, type, doc, defaultValue, required: true);

    public UpdateSchema AddRequiredColumn(string? parent, string name, IcebergType type, string? doc = null, object? defaultValue = null) =>
        Add(parent, name, type, doc, defaultValue, required: true);

    private UpdateSchema Add(string? parent, string name, IcebergType type, string? doc, object? defaultValue, bool required)
    {
        var parentId = Root;
        var fullName = name;
        if (parent is not null)
        {
            var parentField = Find(parent);
            ValidationException.Check(!_deletes.Contains(parentField.Id), $"Cannot add to a column that will be deleted: {parent}");
            parentId = parentField.Type switch
            {
                StructType => parentField.Id,
                ListType { ElementType: StructType } l => l.ElementId,
                MapType { ValueType: StructType } m => m.ValueId,
                _ => throw new ValidationException($"Cannot add column to non-struct type: {parent}"),
            };
            fullName = $"{_schema.FindColumnName(parentField.Id)}.{name}";
        }

        var existing = _schema.FindField(fullName, _caseSensitive);
        ValidationException.Check(existing is null || _deletes.Contains(existing.Id), $"Cannot add column, name already exists: {fullName}");
        ValidationException.Check(!_addedNames.ContainsKey(_caseSensitive ? fullName : fullName.ToLowerInvariant()), $"Cannot add column twice: {fullName}");

        System.Text.Json.Nodes.JsonNode? defaultJson = null;
        if (defaultValue is not null)
        {
            ValidationException.Check(_formatVersion >= 3, $"Default values require format version 3: {fullName}");
            defaultJson = SingleValueJson.ToJson(type, type.IsPrimitive ? Values.Normalize(type, defaultValue) : defaultValue);
        }

        if (required && defaultJson is null)
        {
            ValidationException.Check(_allowIncompatible,
                $"Incompatible change: cannot add required column without a default value: {fullName}");
        }

        var id = ++_lastColumnId;
        var freshType = AssignIds(type);
        var field = new NestedField(id, name, freshType, required, doc, defaultJson, defaultJson);
        if (!_adds.TryGetValue(parentId, out var list))
        {
            _adds[parentId] = list = [];
        }

        list.Add(field);
        _addedNames[_caseSensitive ? fullName : fullName.ToLowerInvariant()] = id;
        return this;
    }

    private IcebergType AssignIds(IcebergType type) => type switch
    {
        StructType s => new StructType(s.Fields.Select(f => (f, id: ++_lastColumnId)).ToList()
            .Select(x => new NestedField(x.id, x.f.Name, AssignIds(x.f.Type), x.f.IsRequired, x.f.Doc, x.f.InitialDefault, x.f.WriteDefault))),
        ListType l => new ListType(++_lastColumnId, AssignIds(l.ElementType), l.ElementRequired),
        MapType m => AssignMap(m),
        _ => type,
    };

    private MapType AssignMap(MapType m)
    {
        var k = ++_lastColumnId;
        var v = ++_lastColumnId;
        return new MapType(k, AssignIds(m.KeyType), v, AssignIds(m.ValueType), m.ValueRequired);
    }

    // ---- deletes / updates ----

    public UpdateSchema DeleteColumn(string name)
    {
        var field = Find(name);
        ValidationException.Check(!_adds.ContainsKey(field.Id), $"Cannot delete a column that has additions: {name}");
        ValidationException.Check(!_updates.ContainsKey(field.Id), $"Cannot delete a column that has updates: {name}");
        _deletes.Add(field.Id);
        return this;
    }

    public UpdateSchema RenameColumn(string name, string newName)
    {
        var field = Find(name);
        ValidationException.Check(!_deletes.Contains(field.Id), $"Cannot rename a column that will be deleted: {name}");
        ValidationException.Check(!newName.Contains('.', StringComparison.Ordinal), $"Invalid column name: {newName}");
        var current = Current(field);
        _updates[field.Id] = new NestedField(field.Id, newName, current.Type, current.IsRequired, current.Doc, current.InitialDefault, current.WriteDefault);
        if (_identifierNames is not null && _identifierNames.Remove(name))
        {
            _identifierNames.Add(RenamedPath(name, newName));
        }

        return this;
    }

    private static string RenamedPath(string name, string newName)
    {
        var dot = name.LastIndexOf('.');
        return dot < 0 ? newName : name[..(dot + 1)] + newName;
    }

    /// <summary>Promotes a column's type (int→long, float→double, decimal widening; v3: date→timestamp[_ns], unknown→any).</summary>
    public UpdateSchema UpdateColumn(string name, IcebergType newType)
    {
        var field = Find(name);
        ValidationException.Check(!_deletes.Contains(field.Id), $"Cannot update a column that will be deleted: {name}");
        var current = Current(field);
        if (current.Type == newType)
        {
            return this;
        }

        ValidationException.Check(IsPromotionAllowed(current.Type, newType, _formatVersion),
            $"Cannot change column type: {name}: {current.Type} -> {newType}");
        if (current.Type.TypeId == TypeId.Date)
        {
            // Promotion must not change partition values computed from the column.
            foreach (var spec in Transaction.Current.PartitionSpecs)
            {
                foreach (var pf in spec.Fields.Where(f => f.SourceIds.Contains(field.Id)))
                {
                    ValidationException.Check(pf.Transform is TimeTransform { Unit: not TimeUnit.Hour } or VoidTransform,
                        $"Cannot promote {name} from date: partition field {pf.Name} uses {pf.Transform}");
                }
            }
        }

        _updates[field.Id] = new NestedField(field.Id, current.Name, newType, current.IsRequired, current.Doc, current.InitialDefault, current.WriteDefault);
        return this;
    }

    public static bool IsPromotionAllowed(IcebergType from, IcebergType to, int formatVersion) => (from, to) switch
    {
        _ when from == to => true,
        ({ TypeId: TypeId.Int }, { TypeId: TypeId.Long }) => true,
        ({ TypeId: TypeId.Float }, { TypeId: TypeId.Double }) => true,
        (DecimalType a, DecimalType b) => a.Scale == b.Scale && b.Precision > a.Precision,
        ({ TypeId: TypeId.Date }, { TypeId: TypeId.Timestamp or TypeId.TimestampNs }) => formatVersion >= 3,
        ({ TypeId: TypeId.Unknown }, _) => formatVersion >= 3,
        _ => false,
    };

    public UpdateSchema UpdateColumnDoc(string name, string? doc)
    {
        var field = Find(name);
        var current = Current(field);
        _updates[field.Id] = new NestedField(field.Id, current.Name, current.Type, current.IsRequired, doc, current.InitialDefault, current.WriteDefault);
        return this;
    }

    /// <summary>Changes a field's v3 <c>write-default</c> (the <c>initial-default</c> can never change).</summary>
    public UpdateSchema UpdateColumnDefault(string name, object? writeDefault)
    {
        ValidationException.Check(_formatVersion >= 3, "Default values require format version 3");
        var field = Find(name);
        var current = Current(field);
        var json = writeDefault is null ? null : SingleValueJson.ToJson(current.Type, current.Type.IsPrimitive ? Values.Normalize(current.Type, writeDefault) : writeDefault);
        ValidationException.Check(json is not null || current.IsOptional, $"Required column {name} must keep a non-null write default");
        _updates[field.Id] = new NestedField(field.Id, current.Name, current.Type, current.IsRequired, current.Doc, current.InitialDefault, json);
        return this;
    }

    public UpdateSchema MakeColumnOptional(string name) => SetRequired(name, false);

    public UpdateSchema RequireColumn(string name) => SetRequired(name, true);

    private UpdateSchema SetRequired(string name, bool required)
    {
        var field = Find(name);
        var current = Current(field);
        if (current.IsRequired == required)
        {
            return this;
        }

        ValidationException.Check(!required || _allowIncompatible, $"Cannot change column nullability: {name}: optional -> required");
        _updates[field.Id] = new NestedField(field.Id, current.Name, current.Type, required, current.Doc, current.InitialDefault, current.WriteDefault);
        return this;
    }

    // ---- moves ----

    public UpdateSchema MoveFirst(string name) => Move(name, null, after: false);
    public UpdateSchema MoveBefore(string name, string beforeName) => Move(name, beforeName, after: false);
    public UpdateSchema MoveAfter(string name, string afterName) => Move(name, afterName, after: true);

    private UpdateSchema Move(string name, string? reference, bool after)
    {
        var id = FindIdIncludingAdded(name);
        var parent = ParentOf(id);
        int? refId = null;
        if (reference is not null)
        {
            refId = FindIdIncludingAdded(reference);
            ValidationException.Check(refId != id, $"Cannot move {name} relative to itself");
            ValidationException.Check(ParentOf(refId.Value) == parent, $"Cannot move {name} relative to a column in another struct: {reference}");
        }

        if (!_moves.TryGetValue(parent, out var list))
        {
            _moves[parent] = list = [];
        }

        list.Add((id, refId, after));
        return this;
    }

    private int FindIdIncludingAdded(string name) =>
        _addedNames.TryGetValue(_caseSensitive ? name : name.ToLowerInvariant(), out var id) ? id : Find(name).Id;

    private int ParentOf(int id)
    {
        foreach (var (parent, fields) in _adds)
        {
            if (fields.Any(f => f.Id == id))
            {
                return parent;
            }
        }

        // Children of a list element / map value struct are indexed under the element / value field id,
        // which is also the key ApplyStruct uses for them.
        return _schema.ParentId(id) ?? Root;
    }

    // ---- identifier fields ----

    public UpdateSchema SetIdentifierFields(params string[] names)
    {
        _identifierNames = names.ToList();
        return this;
    }

    // ---- union by name ----

    /// <summary>Adds columns from <paramref name="other"/> that are missing (by name) and widens types where allowed.</summary>
    public UpdateSchema UnionByNameWith(Schema other)
    {
        UnionStruct(null, other.AsStruct);
        return this;
    }

    private void UnionStruct(string? prefix, StructType other)
    {
        foreach (var f in other.Fields)
        {
            var path = prefix is null ? f.Name : $"{prefix}.{f.Name}";
            var existing = _schema.FindField(path, _caseSensitive);
            if (existing is null)
            {
                AddColumn(prefix, f.Name, f.Type, f.Doc);
                continue;
            }

            if (f.Type is StructType s && existing.Type is StructType)
            {
                UnionStruct(path, s);
            }
            else if (f.Type.IsPrimitive && existing.Type != f.Type && IsPromotionAllowed(existing.Type, f.Type, _formatVersion))
            {
                UpdateColumn(path, f.Type);
            }

            if (f.Doc is not null && f.Doc != existing.Doc)
            {
                UpdateColumnDoc(path, f.Doc);
            }
        }
    }

    // ---- apply ----

    private NestedField Find(string name) =>
        _schema.FindField(name, _caseSensitive) ?? throw new ValidationException($"Cannot find column: {name}");

    private NestedField Current(NestedField field) => _updates.GetValueOrDefault(field.Id) ?? field;

    /// <summary>The evolved schema (without committing).</summary>
    public Schema Apply()
    {
        var fields = ApplyStruct(_schema.AsStruct, Root).Fields;
        var temp = new Schema(_schema.SchemaId, fields);
        var identifiers = _identifierNames is null
            ? _schema.IdentifierFieldIds.Where(id => !_deletes.Contains(id)).ToList()
            : _identifierNames.Select(n => FindInNew(temp, n)).ToList();
        if (_identifierNames is null)
        {
            ValidationException.Check(_schema.IdentifierFieldIds.All(id => !_deletes.Contains(id)),
                "Cannot delete an identifier field; remove it from the identifier fields first");
        }

        foreach (var id in identifiers)
        {
            ValidateIdentifier(temp, id);
        }

        return new Schema(_schema.SchemaId, fields, identifiers);
    }

    private int FindInNew(Schema schema, string name) =>
        schema.FindFieldId(name, _caseSensitive) ?? throw new ValidationException($"Cannot find identifier field: {name}");

    private static void ValidateIdentifier(Schema schema, int id)
    {
        var field = schema.FindField(id)!;
        var name = schema.FindColumnName(id);
        ValidationException.Check(field.Type.IsPrimitive, $"Identifier field {name} must be a primitive type");
        ValidationException.Check(field.Type.TypeId is not (TypeId.Float or TypeId.Double), $"Identifier field {name} cannot be float or double");
        ValidationException.Check(field.IsRequired, $"Identifier field {name} must be required");
        ValidationException.Check(!schema.IsInRepeatedField(id), $"Identifier field {name} cannot be nested in a list or map");
        for (var p = schema.ParentId(id); p is not null; p = schema.ParentId(p.Value))
        {
            ValidationException.Check(schema.FindField(p.Value)!.IsRequired, $"Identifier field {name} cannot be nested in an optional struct");
        }
    }

    private StructType ApplyStruct(StructType s, int parentId)
    {
        var fields = new List<NestedField>();
        foreach (var f in s.Fields)
        {
            if (_deletes.Contains(f.Id))
            {
                continue;
            }

            var updated = Current(f);
            fields.Add(new NestedField(updated.Id, updated.Name, ApplyType(updated.Type, f.Id), updated.IsRequired, updated.Doc, updated.InitialDefault, updated.WriteDefault));
        }

        if (_adds.TryGetValue(parentId, out var added))
        {
            fields.AddRange(added);
        }

        if (_moves.TryGetValue(parentId, out var moves))
        {
            foreach (var (fieldId, reference, after) in moves)
            {
                var index = fields.FindIndex(x => x.Id == fieldId);
                var moving = fields[index];
                fields.RemoveAt(index);
                var target = reference is null ? 0 : fields.FindIndex(x => x.Id == reference) + (after ? 1 : 0);
                fields.Insert(target, moving);
            }
        }

        ValidationException.Check(fields.Select(f => f.Name).Distinct(StringComparer.Ordinal).Count() == fields.Count, "Duplicate column names after schema update");
        return new StructType(fields);
    }

    private IcebergType ApplyType(IcebergType type, int fieldId) => type switch
    {
        StructType s => ApplyStruct(s, fieldId),
        ListType l => new ListType(l.ElementId, ApplyNested(l.ElementField).Type, ApplyNested(l.ElementField).IsRequired),
        MapType m => new MapType(m.KeyId, ApplyNested(m.KeyField).Type, m.ValueId, ApplyNested(m.ValueField).Type, ApplyNested(m.ValueField).IsRequired),
        _ => type,
    };

    private NestedField ApplyNested(NestedField child)
    {
        var updated = Current(child);
        return new NestedField(child.Id, child.Name, ApplyType(updated.Type, child.Id), updated.IsRequired, updated.Doc);
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        // Schema changes must be based on the current schema (spec: "Commit Conflict Resolution").
        ValidationException.Check(metadata.CurrentSchemaId == _baseSchemaId,
            $"Cannot commit schema update: the table schema changed concurrently (expected {_baseSchemaId}, found {metadata.CurrentSchemaId})");
        var schema = Apply();
        return Builder(metadata).AddSchema(schema).SetCurrentSchema(TableMetadataBuilder.LastAddedId).Build();
    }
}
