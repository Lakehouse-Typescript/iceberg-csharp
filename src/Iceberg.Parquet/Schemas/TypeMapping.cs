using Iceberg.Mapping;
using Iceberg.Parquet.Format;
using Iceberg.Types;

namespace Iceberg.Parquet.Schemas;

/// <summary>Conversions between Iceberg types and Parquet schemas (Appendix A of the table spec).</summary>
internal static class TypeMapping
{
    public const string RootName = "table";

    // ---------------------------------------------------------------- Parquet → Iceberg

    /// <summary>The Iceberg type of a Parquet leaf column.</summary>
    public static IcebergType InferPrimitive(SchemaNode leaf)
    {
        var logical = leaf.Logical;
        var converted = leaf.Converted;
        if (logical?.Kind == LogicalKind.Unknown)
        {
            return IcebergTypes.Unknown;
        }

        if (leaf.Decimal is { } dec && dec.Precision > 0)
        {
            return IcebergTypes.Decimal(Math.Min(dec.Precision, 38), dec.Scale);
        }

        switch (leaf.PhysicalType)
        {
            case PhysicalType.Boolean:
                return IcebergTypes.Boolean;
            case PhysicalType.Int32:
                if (logical?.Kind == LogicalKind.Date || converted == ConvertedType.Date)
                {
                    return IcebergTypes.Date;
                }

                if (logical?.Kind == LogicalKind.Time || converted == ConvertedType.TimeMillis)
                {
                    return IcebergTypes.Time;
                }

                if (logical is { Kind: LogicalKind.Integer, IsSigned: false, BitWidth: 32 } || converted == ConvertedType.Uint32)
                {
                    return IcebergTypes.Long;
                }

                return IcebergTypes.Int;
            case PhysicalType.Int64:
                if (logical?.Kind == LogicalKind.Time || converted == ConvertedType.TimeMicros)
                {
                    return IcebergTypes.Time;
                }

                if (logical?.Kind == LogicalKind.Timestamp)
                {
                    return logical.Unit == TimeUnit.Nanos
                        ? logical.IsAdjustedToUtc ? IcebergTypes.TimestampTzNs : IcebergTypes.TimestampNs
                        : logical.IsAdjustedToUtc ? IcebergTypes.TimestampTz : IcebergTypes.Timestamp;
                }

                if (converted is ConvertedType.TimestampMillis or ConvertedType.TimestampMicros)
                {
                    return IcebergTypes.TimestampTz;
                }

                return IcebergTypes.Long;
            case PhysicalType.Int96:
                return IcebergTypes.TimestampTz;
            case PhysicalType.Float:
                return IcebergTypes.Float;
            case PhysicalType.Double:
                return IcebergTypes.Double;
            case PhysicalType.ByteArray:
                if (logical?.Kind is LogicalKind.String or LogicalKind.Enum or LogicalKind.Json
                    || converted is ConvertedType.Utf8 or ConvertedType.Enum or ConvertedType.Json)
                {
                    return IcebergTypes.String;
                }

                if (logical?.Kind == LogicalKind.Geometry)
                {
                    return new GeoType(TypeId.Geometry, logical.Crs, null);
                }

                if (logical?.Kind == LogicalKind.Geography)
                {
                    return new GeoType(TypeId.Geography, logical.Crs, AlgorithmName(logical.Algorithm));
                }

                return IcebergTypes.Binary;
            case PhysicalType.FixedLenByteArray:
                if (logical?.Kind == LogicalKind.Uuid && leaf.TypeLength == 16)
                {
                    return IcebergTypes.Uuid;
                }

                if (logical?.Kind == LogicalKind.Float16 && leaf.TypeLength == 2)
                {
                    return IcebergTypes.Float;
                }

                if (logical?.Kind == LogicalKind.Timestamp && leaf.TypeLength == 12)
                {
                    // 96-bit timestamps exist to go beyond the int64 range of nanoseconds, so every unit is read at
                    // microsecond precision (projecting a *_ns type reads nanoseconds when they fit in 64 bits).
                    return logical.IsAdjustedToUtc ? IcebergTypes.TimestampTz : IcebergTypes.Timestamp;
                }

                if (logical?.Kind is LogicalKind.String or LogicalKind.Enum or LogicalKind.Json || converted is ConvertedType.Utf8)
                {
                    return IcebergTypes.String;
                }

                return leaf.TypeLength > 0 ? IcebergTypes.Fixed(leaf.TypeLength) : IcebergTypes.Binary;
            default:
                throw new ParquetException($"Unsupported Parquet physical type {leaf.Element.Type}");
        }
    }

    public static string? AlgorithmName(EdgeAlgorithm? algorithm) => algorithm switch
    {
        null => null,
        EdgeAlgorithm.Spherical => "spherical",
        EdgeAlgorithm.Vincenty => "vincenty",
        EdgeAlgorithm.Thomas => "thomas",
        EdgeAlgorithm.Andoyer => "andoyer",
        EdgeAlgorithm.Karney => "karney",
        var a => throw new ParquetException($"Unknown edge interpolation algorithm {(int)a}"),
    };

    public static EdgeAlgorithm? ParseAlgorithm(string? name) => name?.Trim().ToLowerInvariant() switch
    {
        null => null,
        "spherical" => EdgeAlgorithm.Spherical,
        "vincenty" => EdgeAlgorithm.Vincenty,
        "thomas" => EdgeAlgorithm.Thomas,
        "andoyer" => EdgeAlgorithm.Andoyer,
        "karney" => EdgeAlgorithm.Karney,
        var other => throw new ValidationException($"Unknown edge interpolation algorithm: {other}"),
    };

    /// <summary>
    /// Infers an Iceberg schema for a Parquet schema. Field ids stored in the file are kept; nodes without
    /// ids get fresh ids above the highest stored id.
    /// </summary>
    public static Iceberg.Schema InferSchema(ParquetSchema schema, bool preserveUnassignedIds = false)
    {
        var next = preserveUnassignedIds ? -1 : ParquetSchema.AllNodes(schema.Root).Max(n => n.Element.FieldId ?? 0) + 1;
        int NextId() => preserveUnassignedIds ? next-- : next++;
        int IdOf(SchemaNode n) => (preserveUnassignedIds ? n.AssignedId : n.Element.FieldId) ?? NextId();
        var fields = schema.Root.Children.Select(c => InferField(c, IdOf, NextId)).ToList();
        return new Iceberg.Schema(0, fields);
    }

    /// <summary>The Iceberg type of any node, with fresh ids from <paramref name="nextId"/> (used for probe readers).</summary>
    public static IcebergType InferType(SchemaNode node, Func<int> nextId)
    {
        int IdOf(SchemaNode _) => nextId();
        return InferField(node, IdOf, nextId).Type;
    }

    private static NestedField InferField(SchemaNode node, Func<SchemaNode, int> idOf, Func<int> nextId)
    {
        var id = idOf(node);
        if (node.Repetition == Repetition.Repeated)
        {
            // An unannotated repeated field is a required list of required elements.
            if (!node.IsLeaf && node.TryGetMap(out _, out var key, out var value))
            {
                return new NestedField(id, node.Name, InferMap(key, value, idOf, nextId), true);
            }

            var element = InferNonRepeated(node, idOf, nextId);
            return new NestedField(id, node.Name, new ListType(nextId(), element, true), true);
        }

        return new NestedField(id, node.Name, InferNonRepeated(node, idOf, nextId), node.Repetition == Repetition.Required);
    }

    private static IcebergType InferNonRepeated(SchemaNode node, Func<SchemaNode, int> idOf, Func<int> nextId)
    {
        if (node.IsLeaf)
        {
            return InferPrimitive(node);
        }

        if (node.IsVariantAnnotated || (node.Child("metadata") is { IsLeaf: true } && node.Child("value") is not null && !node.IsListAnnotated && !node.IsMapAnnotated && node.Children.Count <= 3 && node.Children.All(c => c.Name is "metadata" or "value" or "typed_value")))
        {
            return IcebergTypes.Variant;
        }

        if (node.TryGetList(out var repeated, out var element))
        {
            var elementId = idOf(element);
            if (ReferenceEquals(repeated, element))
            {
                return new ListType(elementId, InferNonRepeated(element, idOf, nextId), true);
            }

            if (element.Repetition == Repetition.Repeated)
            {
                // The element itself is a repeated field, i.e. a nested list.
                var inner = InferField(element, _ => elementId, nextId);
                return new ListType(elementId, inner.Type, true);
            }

            return new ListType(elementId, InferNonRepeated(element, idOf, nextId), element.Repetition == Repetition.Required);
        }

        if (node.TryGetMap(out _, out var key, out var value))
        {
            return InferMap(key, value, idOf, nextId);
        }

        return new StructType(node.Children.Select(c => InferField(c, idOf, nextId)));
    }

    private static MapType InferMap(SchemaNode key, SchemaNode? value, Func<SchemaNode, int> idOf, Func<int> nextId)
    {
        var keyId = idOf(key);
        var keyType = InferNonRepeated(key, idOf, nextId);
        if (value is null)
        {
            return new MapType(keyId, keyType, nextId(), IcebergTypes.Unknown, false);
        }

        var valueId = idOf(value);
        return new MapType(keyId, keyType, valueId, InferNonRepeated(value, idOf, nextId), value.Repetition == Repetition.Required);
    }

    // ---------------------------------------------------------------- field id assignment

    /// <summary>
    /// Sets <see cref="SchemaNode.AssignedId"/> on every node: the stored field id when the file has ids,
    /// otherwise the id from the name mapping (or from the projection's own names when no mapping is given).
    /// </summary>
    public static void AssignIds(ParquetSchema schema, NameMapping? mapping, Iceberg.Schema projection)
    {
        if (schema.HasFieldIds)
        {
            foreach (var n in ParquetSchema.AllNodes(schema.Root))
            {
                n.AssignedId = n.Element.FieldId;
            }

            return;
        }

        mapping ??= NameMapping.FromSchema(projection);
        foreach (var child in schema.Root.Children)
        {
            ApplyMapping(child, mapping.Find(child.Name));
        }
    }

    private static void ApplyMapping(SchemaNode node, MappedField? field)
    {
        node.AssignedId = field?.FieldId;
        if (node.IsLeaf)
        {
            return;
        }

        var nested = field?.Nested;
        if (node.Repetition == Repetition.Repeated && !node.IsMapAnnotated)
        {
            // Repeated group used as a list: its fields belong to the (implicit) element.
            var element = nested?.Find("element");
            if (element?.Nested is not null)
            {
                nested = element.Nested;
            }
        }

        if (node.TryGetList(out var repeated, out var listElement))
        {
            var mapped = nested?.Find("element") ?? nested?.Find(listElement.Name);
            if (!ReferenceEquals(repeated, listElement))
            {
                repeated.AssignedId = null;
            }

            if (ReferenceEquals(repeated, listElement) && !listElement.IsLeaf)
            {
                listElement.AssignedId = mapped?.FieldId;
                foreach (var c in listElement.Children)
                {
                    ApplyMapping(c, mapped?.Nested?.Find(c.Name));
                }
            }
            else
            {
                ApplyMapping(listElement, mapped);
            }

            return;
        }

        if (node.TryGetMap(out var kv, out var key, out var value))
        {
            if (!ReferenceEquals(kv, node))
            {
                kv.AssignedId = null;
            }

            ApplyMapping(key, nested?.Find("key") ?? nested?.Find(key.Name));
            if (value is not null)
            {
                ApplyMapping(value, nested?.Find("value") ?? nested?.Find(value.Name));
            }

            return;
        }

        if (node.IsVariantAnnotated)
        {
            return;
        }

        foreach (var c in node.Children)
        {
            ApplyMapping(c, nested?.Find(c.Name));
        }
    }

    // ---------------------------------------------------------------- Iceberg → Parquet

    /// <summary>Builds the Parquet schema for writing an Iceberg schema (unknown columns are omitted).</summary>
    public static ParquetSchema ToParquet(Iceberg.Schema schema, IReadOnlyDictionary<int, Writing.ShredType>? shredding = null)
    {
        var elements = new List<SchemaElement>();
        var root = new SchemaElement { Name = RootName };
        elements.Add(root);
        var count = 0;
        foreach (var f in schema.Columns)
        {
            if (f.Type.TypeId != TypeId.Unknown)
            {
                AddField(elements, f.Name, f.Id, f.Type, f.IsRequired ? Repetition.Required : Repetition.Optional, shredding);
                count++;
            }
        }

        root.NumChildren = count;
        var result = ParquetSchema.FromElements(elements);
        foreach (var n in ParquetSchema.AllNodes(result.Root))
        {
            n.AssignedId = n.Element.FieldId;
        }

        return result;
    }

    private static void AddField(List<SchemaElement> elements, string name, int id, IcebergType type, Repetition repetition,
        IReadOnlyDictionary<int, Writing.ShredType>? shredding = null)
    {
        switch (type)
        {
            case StructType s:
            {
                var fields = s.Fields.Where(f => f.Type.TypeId != TypeId.Unknown).ToList();
                elements.Add(new SchemaElement { Name = name, RepetitionType = repetition, FieldId = id, NumChildren = fields.Count });
                foreach (var f in fields)
                {
                    AddField(elements, f.Name, f.Id, f.Type, f.IsRequired ? Repetition.Required : Repetition.Optional);
                }

                return;
            }

            case ListType l:
                elements.Add(new SchemaElement
                {
                    Name = name, RepetitionType = repetition, FieldId = id, NumChildren = 1,
                    ConvertedType = ConvertedType.List, LogicalType = new LogicalType(LogicalKind.List),
                });
                elements.Add(new SchemaElement { Name = "list", RepetitionType = Repetition.Repeated, NumChildren = 1 });
                AddField(elements, "element", l.ElementId, l.ElementType, l.ElementRequired ? Repetition.Required : Repetition.Optional);
                return;
            case MapType m:
                elements.Add(new SchemaElement
                {
                    Name = name, RepetitionType = repetition, FieldId = id, NumChildren = 1,
                    ConvertedType = ConvertedType.Map, LogicalType = new LogicalType(LogicalKind.Map),
                });
                elements.Add(new SchemaElement { Name = "key_value", RepetitionType = Repetition.Repeated, NumChildren = 2 });
                AddField(elements, "key", m.KeyId, m.KeyType, Repetition.Required);
                AddField(elements, "value", m.ValueId, m.ValueType, m.ValueRequired ? Repetition.Required : Repetition.Optional);
                return;
        }

        if (type.TypeId == TypeId.Variant)
        {
            var shred = shredding?.GetValueOrDefault(id);
            elements.Add(new SchemaElement
            {
                Name = name, RepetitionType = repetition, FieldId = id, NumChildren = shred is null ? 2 : 3,
                LogicalType = new LogicalType(LogicalKind.Variant) { SpecificationVersion = 1 },
            });
            elements.Add(new SchemaElement { Name = "metadata", RepetitionType = Repetition.Required, Type = PhysicalType.ByteArray });
            elements.Add(new SchemaElement { Name = "value", RepetitionType = shred is null ? Repetition.Required : Repetition.Optional, Type = PhysicalType.ByteArray });
            if (shred is not null)
            {
                Writing.ShreddingSchema.AddTypedValue(elements, shred);
            }

            return;
        }

        var e = new SchemaElement { Name = name, RepetitionType = repetition, FieldId = id };
        Primitive(e, type);
        elements.Add(e);
    }

    private static void Primitive(SchemaElement e, IcebergType type)
    {
        switch (type.TypeId)
        {
            case TypeId.Unknown:
                // Only reachable for unknown list elements / map values, which cannot be omitted.
                e.Type = PhysicalType.Int32;
                e.LogicalType = new LogicalType(LogicalKind.Unknown);
                e.RepetitionType = Repetition.Optional;
                return;
            case TypeId.Boolean:
                e.Type = PhysicalType.Boolean;
                return;
            case TypeId.Int:
                e.Type = PhysicalType.Int32;
                return;
            case TypeId.Long:
                e.Type = PhysicalType.Int64;
                return;
            case TypeId.Float:
                e.Type = PhysicalType.Float;
                return;
            case TypeId.Double:
                e.Type = PhysicalType.Double;
                return;
            case TypeId.Date:
                e.Type = PhysicalType.Int32;
                e.ConvertedType = ConvertedType.Date;
                e.LogicalType = new LogicalType(LogicalKind.Date);
                return;
            case TypeId.Time:
                e.Type = PhysicalType.Int64;
                e.LogicalType = new LogicalType(LogicalKind.Time) { IsAdjustedToUtc = false, Unit = TimeUnit.Micros };
                return;
            case TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs:
            {
                var utc = type.TypeId is TypeId.TimestampTz or TypeId.TimestampTzNs;
                var nanos = type.TypeId is TypeId.TimestampNs or TypeId.TimestampTzNs;
                e.Type = PhysicalType.Int64;
                e.LogicalType = new LogicalType(LogicalKind.Timestamp) { IsAdjustedToUtc = utc, Unit = nanos ? TimeUnit.Nanos : TimeUnit.Micros };
                if (utc && !nanos)
                {
                    e.ConvertedType = ConvertedType.TimestampMicros;
                }

                return;
            }

            case TypeId.String:
                e.Type = PhysicalType.ByteArray;
                e.ConvertedType = ConvertedType.Utf8;
                e.LogicalType = new LogicalType(LogicalKind.String);
                return;
            case TypeId.Uuid:
                e.Type = PhysicalType.FixedLenByteArray;
                e.TypeLength = 16;
                e.LogicalType = new LogicalType(LogicalKind.Uuid);
                return;
            case TypeId.Fixed:
                e.Type = PhysicalType.FixedLenByteArray;
                e.TypeLength = ((FixedType)type).Length;
                return;
            case TypeId.Binary:
                e.Type = PhysicalType.ByteArray;
                return;
            case TypeId.Decimal:
            {
                var d = (DecimalType)type;
                e.Type = d.Precision <= 9 ? PhysicalType.Int32 : d.Precision <= 18 ? PhysicalType.Int64 : PhysicalType.FixedLenByteArray;
                if (e.Type == PhysicalType.FixedLenByteArray)
                {
                    e.TypeLength = DecimalBytes(d.Precision);
                }

                e.ConvertedType = ConvertedType.Decimal;
                e.Scale = d.Scale;
                e.Precision = d.Precision;
                e.LogicalType = new LogicalType(LogicalKind.Decimal) { Precision = d.Precision, Scale = d.Scale };
                return;
            }

            case TypeId.Geometry:
                e.Type = PhysicalType.ByteArray;
                e.LogicalType = new LogicalType(LogicalKind.Geometry) { Crs = ((GeoType)type).Crs };
                return;
            case TypeId.Geography:
            {
                var g = (GeoType)type;
                e.Type = PhysicalType.ByteArray;
                e.LogicalType = new LogicalType(LogicalKind.Geography) { Crs = g.Crs, Algorithm = ParseAlgorithm(g.Algorithm) };
                return;
            }

            default:
                throw new NotSupportedException($"Cannot write Iceberg type {type} to Parquet");
        }
    }

    /// <summary>The minimum number of bytes of a two's complement integer holding any <paramref name="precision"/>-digit value.</summary>
    public static int DecimalBytes(int precision)
    {
        var max = System.Numerics.BigInteger.Pow(10, precision) - 1;
        var bytes = 1;
        while (System.Numerics.BigInteger.Pow(2, (8 * bytes) - 1) - 1 < max)
        {
            bytes++;
        }

        return bytes;
    }
}
