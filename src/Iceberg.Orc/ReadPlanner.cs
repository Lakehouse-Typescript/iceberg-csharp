using Iceberg.Data;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc;

/// <summary>
/// Matches a projection schema to an ORC file's columns by field id and builds the column reader tree.
/// Incompatible types fail at planning time; missing fields produce their initial default or null.
/// </summary>
internal sealed class ReadPlanner
{
    private readonly IReadOnlyDictionary<int, int> _fieldIds;

    public ReadPlanner(IReadOnlyDictionary<int, int> fieldIds)
    {
        _fieldIds = fieldIds;
    }

    public ReaderFactory PlanStruct(OrcType column, StructType readType, string path)
    {
        if (column.Kind != OrcTypeKind.Struct || column.IsVariant)
        {
            throw Incompatible(column, readType, path);
        }

        var byId = new Dictionary<int, OrcType>();
        foreach (var child in column.Children)
        {
            if (_fieldIds.TryGetValue(child.Id, out var id))
            {
                byId.TryAdd(id, child);
            }
        }

        var fields = new ReaderFactory[readType.Fields.Count];
        for (var i = 0; i < fields.Length; i++)
        {
            var field = readType.Fields[i];
            var fieldPath = path.Length == 0 ? field.Name : $"{path}.{field.Name}";
            if (field.Type.TypeId == TypeId.Unknown)
            {
                fields[i] = static _ => new ConstantReader(static () => null);
            }
            else if (byId.TryGetValue(field.Id, out var child))
            {
                fields[i] = Plan(child, field.Type, fieldPath);
            }
            else
            {
                fields[i] = MissingField(field);
            }
        }

        return stripe => new StructColumnReader(stripe, column, readType, fields.Select(f => f(stripe)).ToArray());
    }

    private static ReaderFactory MissingField(NestedField field)
    {
        var value = Projections.MissingValue(field);
        if (value is null)
        {
            return static _ => new ConstantReader(static () => null);
        }

        if (field.Type.IsPrimitive && value is not byte[])
        {
            return _ => new ConstantReader(() => value);
        }

        // Mutable defaults (records, lists, byte arrays) are materialized per row.
        return _ => new ConstantReader(() => Projections.MissingValue(field));
    }

    private ReaderFactory Plan(OrcType column, IcebergType readType, string path)
    {
        if (column.Kind == OrcTypeKind.Union)
        {
            throw new NotSupportedException($"ORC column {path} is a union ({column}); unions have no Iceberg equivalent");
        }

        switch (readType)
        {
            case StructType s:
                return PlanStruct(column, s, path);
            case ListType l:
            {
                if (column.Kind != OrcTypeKind.List)
                {
                    throw Incompatible(column, readType, path);
                }

                var element = Plan(column.Children[0], l.ElementType, $"{path}.element");
                return stripe => new ListColumnReader(stripe, column, element(stripe));
            }

            case MapType m:
            {
                if (column.Kind != OrcTypeKind.Map)
                {
                    throw Incompatible(column, readType, path);
                }

                var key = Plan(column.Children[0], m.KeyType, $"{path}.key");
                var value = Plan(column.Children[1], m.ValueType, $"{path}.value");
                return stripe => new MapColumnReader(stripe, column, key(stripe), value(stripe));
            }
        }

        if (readType.TypeId == TypeId.Variant)
        {
            return PlanVariant(column, readType, path);
        }

        return PlanPrimitive(column, readType, path);
    }

    private static ReaderFactory PlanVariant(OrcType column, IcebergType readType, string path)
    {
        if (column.Kind != OrcTypeKind.Struct || column.Children.Count < 2)
        {
            throw Incompatible(column, readType, path);
        }

        var metadataIndex = IndexOf(column, "metadata") ?? 0;
        var valueIndex = IndexOf(column, "value") ?? 1;
        var metadata = column.Children[metadataIndex];
        var value = column.Children[valueIndex];
        if (metadata.Kind != OrcTypeKind.Binary || value.Kind != OrcTypeKind.Binary)
        {
            throw Incompatible(column, readType, path);
        }

        return stripe => new VariantColumnReader(stripe, column,
            new BinaryColumnReader(stripe, metadata, BinaryOutput.Bytes, null, $"{path}.metadata"),
            new BinaryColumnReader(stripe, value, BinaryOutput.Bytes, null, $"{path}.value"));
    }

    private static int? IndexOf(OrcType structType, string name)
    {
        for (var i = 0; i < structType.FieldNames.Count; i++)
        {
            if (structType.FieldNames[i] == name)
            {
                return i;
            }
        }

        return null;
    }

    private static ReaderFactory PlanPrimitive(OrcType column, IcebergType readType, string path)
    {
        var read = readType.TypeId;
        switch (column.Kind)
        {
            case OrcTypeKind.Boolean when read == TypeId.Boolean:
                return stripe => new BooleanColumnReader(stripe, column);

            case OrcTypeKind.Byte when read is TypeId.Int or TypeId.Long:
            {
                var output = read == TypeId.Int ? IntegerOutput.Int : IntegerOutput.Long;
                return stripe => new ByteColumnReader(stripe, column, output);
            }

            case OrcTypeKind.Short or OrcTypeKind.Int when read is TypeId.Int or TypeId.Long:
            {
                var output = read == TypeId.Int ? IntegerOutput.Int : IntegerOutput.Long;
                return stripe => new IntegerColumnReader(stripe, column, output);
            }

            case OrcTypeKind.Long when read is TypeId.Long or TypeId.Time:
                return stripe => new IntegerColumnReader(stripe, column, IntegerOutput.Long);

            case OrcTypeKind.Float when read is TypeId.Float or TypeId.Double:
            {
                var asDouble = read == TypeId.Double;
                return stripe => new FloatColumnReader(stripe, column, asDouble);
            }

            case OrcTypeKind.Double when read == TypeId.Double:
                return stripe => new DoubleColumnReader(stripe, column);

            case OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char when read == TypeId.String:
                return stripe => new StringColumnReader(stripe, column);

            case OrcTypeKind.Binary or OrcTypeKind.Geometry or OrcTypeKind.Geography
                when read is TypeId.Binary or TypeId.Fixed or TypeId.Uuid or TypeId.Geometry or TypeId.Geography:
            {
                var output = read == TypeId.Uuid ? BinaryOutput.Uuid : BinaryOutput.Bytes;
                int? length = readType switch
                {
                    FixedType f => f.Length,
                    _ when read == TypeId.Uuid => 16,
                    _ => null,
                };
                return stripe => new BinaryColumnReader(stripe, column, output, length, path);
            }

            case OrcTypeKind.Decimal when readType is DecimalType d:
            {
                var file = OrcSchemaConversion.DecimalOf(column);
                if (d.Scale < file.Scale || d.Precision - d.Scale < file.Precision - file.Scale)
                {
                    throw Incompatible(column, readType, path);
                }

                return stripe => new DecimalColumnReader(stripe, column, file.Scale, d.Scale);
            }

            case OrcTypeKind.Date when read is TypeId.Date or TypeId.Timestamp or TypeId.TimestampNs:
            {
                var output = read switch
                {
                    TypeId.Date => TemporalOutput.Days,
                    TypeId.Timestamp => TemporalOutput.Micros,
                    _ => TemporalOutput.Nanos,
                };
                return stripe => new DateColumnReader(stripe, column, output);
            }

            // ORC stores nanosecond precision for both kinds; decode directly in the projected unit.
            case OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant
                when read is TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs:
            {
                var instant = column.Kind == OrcTypeKind.TimestampInstant;
                var nanos = read is TypeId.TimestampNs or TypeId.TimestampTzNs;
                return stripe => new TimestampColumnReader(stripe, column, instant, nanos);
            }
        }

        throw Incompatible(column, readType, path);
    }

    private static Exception Incompatible(OrcType column, IcebergType readType, string path) =>
        column.PreOrder().Any(t => t.Kind == OrcTypeKind.Union)
            ? new NotSupportedException($"ORC column {path} ({column}) contains a union; unions have no Iceberg equivalent")
            : new ValidationException($"Cannot read ORC column {path} of type {column} as Iceberg type {readType}");
}
