using Iceberg.Data;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Types;

namespace Iceberg.Parquet.Reading;

/// <summary>Builds the reader tree that assembles projected Iceberg rows from a Parquet schema.</summary>
internal static class ReaderBuilder
{
    /// <summary>Builds the root reader; <see cref="SchemaNode.AssignedId"/> must already be set.</summary>
    public static StructReader Build(ParquetSchema file, Iceberg.Schema projection) =>
        (StructReader)BuildStruct(projection.AsStruct, file.Root, isRoot: true);

    private static ValueReader BuildStruct(StructType type, SchemaNode group, bool isRoot = false)
    {
        var readers = new List<ValueReader>(type.Fields.Count);
        foreach (var field in type.Fields)
        {
            if (field.Type.TypeId == TypeId.Unknown)
            {
                // Unknown columns are never read: always null.
                readers.Add(new ConstantReader(null));
                continue;
            }

            var node = group.Children.FirstOrDefault(c => c.AssignedId == field.Id);
            readers.Add(node is null ? new ConstantReader(Projections.MissingValue(field)) : BuildField(field.Type, node));
        }

        ValueReader? probe = null;
        if (!isRoot && readers.All(r => r.Columns.Count == 0) && group.Children.Count > 0)
        {
            // Nothing projected exists in the file, but the struct itself does: read one of its fields
            // only to consume its levels, so the struct's null-ness and positions stay correct.
            var child = group.Children[0];
            var next = 1;
            probe = BuildField(TypeMapping.InferType(child, () => next++), child);
        }

        return new StructReader(type, readers, probe);
    }

    private static ValueReader BuildField(IcebergType type, SchemaNode node)
    {
        if (node.Repetition == Repetition.Repeated)
        {
            // An unannotated repeated field: a list (or legacy map) that is never null.
            return type switch
            {
                ListType l => new ListReader(node.MaxDef, node.MaxRep, BuildType(l.ElementType, node)),
                MapType m when node.TryGetMap(out var kv, out var key, out var value) => BuildMap(m, kv, key, value),
                _ => throw new ValidationException($"Cannot read repeated Parquet field {node.Describe()} as {type}"),
            };
        }

        var inner = BuildType(type, node);
        return node.Repetition == Repetition.Optional ? new OptionReader(node.MaxDef, inner) : inner;
    }

    private static ValueReader BuildType(IcebergType type, SchemaNode node)
    {
        switch (type)
        {
            case StructType s:
                if (node.IsLeaf || node.IsListAnnotated || node.IsMapAnnotated || node.IsVariantAnnotated)
                {
                    throw new ValidationException($"Cannot read Parquet column {node.Describe()} as {type}");
                }

                return BuildStruct(s, node);
            case ListType l:
            {
                if (!node.TryGetList(out var repeated, out var element))
                {
                    if (!node.IsLeaf && node.Children.Count == 1 && node.Children[0].Repetition == Repetition.Repeated)
                    {
                        // An unannotated group wrapping a repeated field.
                        repeated = element = node.Children[0];
                    }
                    else
                    {
                        throw new ValidationException($"Cannot read Parquet field {node.Describe()} as {type}");
                    }
                }

                var elementReader = ReferenceEquals(repeated, element)
                    ? BuildType(l.ElementType, element)
                    : BuildField(l.ElementType, element);
                return new ListReader(repeated.MaxDef, repeated.MaxRep, elementReader);
            }

            case MapType m:
            {
                if (!node.TryGetMap(out var kv, out var key, out var value))
                {
                    throw new ValidationException($"Cannot read Parquet field {node.Describe()} as {type}");
                }

                return BuildMap(m, kv, key, value);
            }
        }

        if (type.TypeId == TypeId.Variant)
        {
            return BuildVariant(node);
        }

        if (!node.IsLeaf)
        {
            throw new ValidationException($"Cannot read Parquet group {node.Describe()} as {type}");
        }

        return new PrimitiveReader(node.ColumnIndex, Converters.Create(node, type));
    }

    private static ValueReader BuildMap(MapType type, SchemaNode repeated, SchemaNode key, SchemaNode? value)
    {
        var keyReader = BuildField(type.KeyType, key);
        var valueReader = value is null || type.ValueType.TypeId == TypeId.Unknown
            ? new ConstantReader(null)
            : BuildField(type.ValueType, value);
        if (value is not null && valueReader.Columns.Count == 0 && keyReader.Columns.Count == 0)
        {
            throw new ValidationException($"Map {repeated.Describe()} has no readable columns");
        }

        return new MapReader(repeated.MaxDef, repeated.MaxRep, keyReader, valueReader);
    }

    // ---------------------------------------------------------------- variants

    private static ValueReader BuildVariant(SchemaNode node)
    {
        if (node.IsLeaf)
        {
            throw new ValidationException($"Cannot read Parquet column {node.Describe()} as variant");
        }

        var metadata = node.Child("metadata");
        if (metadata is not { IsLeaf: true } || metadata.PhysicalType != PhysicalType.ByteArray)
        {
            throw new ValidationException($"Variant group {node.Describe()} has no binary metadata column");
        }

        var shredded = BuildShredded(node.Child("value"), node.Child("typed_value"), groupDefinitionLevel: -1);
        return new VariantReader(metadata.ColumnIndex, shredded);
    }

    private static ShreddedReader BuildShredded(SchemaNode? value, SchemaNode? typed, int groupDefinitionLevel)
    {
        if (value is not null && (!value.IsLeaf || value.PhysicalType != PhysicalType.ByteArray))
        {
            throw new ParquetException($"Shredded variant value {value.Describe()} must be a binary column");
        }

        var typedReader = typed is null ? null : BuildTyped(typed);
        return new ShreddedReader(
            value?.ColumnIndex ?? -1,
            value?.MaxDef ?? 0,
            typedReader,
            typed?.MaxDef ?? 0,
            groupDefinitionLevel);
    }

    /// <summary>A shredded field or array element group: <c>{ value, typed_value }</c>, possibly optional.</summary>
    private static ShreddedReader BuildShreddedGroup(SchemaNode group)
    {
        if (group.IsLeaf)
        {
            throw new ParquetException($"Shredded variant field {group.Describe()} must be a group");
        }

        return BuildShredded(group.Child("value"), group.Child("typed_value"), group.Repetition == Repetition.Optional ? group.MaxDef : -1);
    }

    private static TypedReader BuildTyped(SchemaNode typed)
    {
        if (typed.IsLeaf)
        {
            if (typed.Repetition == Repetition.Repeated)
            {
                throw new ParquetException($"Unsupported shredded value type: repeated {typed.Describe()}");
            }

            return new TypedPrimitiveReader(typed.ColumnIndex, VariantBytes.ShreddedPrimitive(typed));
        }

        if (typed.IsListAnnotated)
        {
            if (!typed.TryGetList(out var repeated, out var element) || ReferenceEquals(repeated, element))
            {
                throw new ParquetException($"Invalid shredded variant array {typed.Describe()}");
            }

            return new TypedArrayReader(repeated.MaxDef, repeated.MaxRep, BuildShreddedGroup(element));
        }

        return new TypedObjectReader(typed.Children.Select(c => (c.Name, BuildShreddedGroup(c))).ToList());
    }
}
