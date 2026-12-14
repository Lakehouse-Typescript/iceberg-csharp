using Iceberg.Types;

namespace Iceberg.Data;

/// <summary>Builds projections by field ID while preserving the enclosing structs.</summary>
internal static class DeleteProjection
{
    internal static NestedField[]? FindPath(Schema schema, int id)
    {
        if (schema.FindField(id) is not { } field)
        {
            return null;
        }

        ValidationException.Check(!schema.IsInRepeatedField(id) && field.Type.IsPrimitive &&
            field.Type.TypeId is not (TypeId.Float or TypeId.Double),
            $"Equality delete field {id} must be a non-floating primitive outside lists and maps");

        var path = new List<NestedField> { field };
        while (schema.ParentId(field.Id) is { } parent)
        {
            if (parent < 0)
            {
                return null;
            }

            field = schema.FindField(parent)!;
            path.Add(field);
        }

        path.Reverse();
        return path.ToArray();
    }

    internal static void Include(List<NestedField> fields, NestedField[] path, IcebergType? keyType = null) =>
        Include(fields, path, 0, keyType);

    private static void Include(List<NestedField> fields, NestedField[] path, int depth, IcebergType? keyType)
    {
        var field = path[depth];
        var index = fields.FindIndex(f => f.Id == field.Id);
        if (index >= 0)
        {
            field = fields[index];
        }

        IcebergType type;
        if (depth == path.Length - 1)
        {
            type = keyType ?? field.Type;
        }
        else
        {
            var children = index < 0 ? [] : ((StructType)field.Type).Fields.ToList();
            Include(children, path, depth + 1, keyType);
            type = new StructType(children);
        }

        var name = field.Name;
        if (index < 0 && fields.Any(f => f.Name == name))
        {
            name = $"_iceberg_delete_{field.Id}";
            while (fields.Any(f => f.Name == name))
            {
                name += "_";
            }
        }

        var projected = new NestedField(field.Id, name, type, field.IsRequired, field.Doc, field.InitialDefault, field.WriteDefault);
        if (index >= 0)
        {
            fields[index] = projected;
        }
        else
        {
            fields.Add(projected);
        }
    }

    internal static Record WriteKey(StructType type, IReadOnlyDictionary<int, object?> values)
    {
        var record = new Record(type);
        for (var i = 0; i < type.Fields.Count; i++)
        {
            var field = type.Fields[i];
            if (field.Type is StructType children)
            {
                if (field.IsRequired || HasNonNullKey(children, values))
                {
                    record[i] = WriteKey(children, values);
                }
            }
            else if (values[field.Id] is { } value)
            {
                record[i] = Values.Normalize(field.Type, value);
            }
            else if (field.IsRequired)
            {
                throw new ValidationException($"Required equality delete field {field.Id} cannot be null");
            }
        }

        return record;
    }

    private static bool HasNonNullKey(StructType type, IReadOnlyDictionary<int, object?> values) =>
        type.Fields.Any(f => f.Type is StructType child ? HasNonNullKey(child, values) : values[f.Id] is not null);

    internal static Record ProjectRecord(Record record, StructType type)
    {
        var projected = new Record(type);
        for (var i = 0; i < type.Fields.Count; i++)
        {
            var field = type.Fields[i];
            var value = record.GetById(field.Id);
            projected[i] = value is Record nested && field.Type is StructType child
                ? ProjectRecord(nested, child)
                : value;
        }

        return projected;
    }
}
