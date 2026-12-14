using System.Globalization;
using Iceberg.Mapping;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc;

/// <summary>ORC type attribute keys Iceberg uses (spec Appendix A).</summary>
public static class OrcAttributes
{
    public const string Id = "iceberg.id";
    public const string Required = "iceberg.required";
    public const string LongType = "iceberg.long-type";
    public const string BinaryType = "iceberg.binary-type";
    public const string Length = "iceberg.length";
    public const string TimestampUnit = "iceberg.timestamp-unit";
    public const string StructType = "iceberg.struct-type";

    /// <summary>User metadata key holding the Iceberg schema JSON.</summary>
    public const string SchemaMetadataKey = "iceberg.schema";
}

/// <summary>A node of an ORC file's type tree; <see cref="Id"/> is the ORC column id (pre-order index).</summary>
internal sealed class OrcType
{
    private OrcType(int id, OrcTypeProto proto, IReadOnlyList<OrcType> children)
    {
        Id = id;
        Kind = proto.Kind;
        Children = children;
        FieldNames = proto.FieldNames;
        Precision = (int)(proto.Precision ?? 0);
        Scale = (int)(proto.Scale ?? 0);
        HasPrecision = proto.Precision is > 0;
        MaximumLength = proto.MaximumLength;
        Crs = proto.Crs;
        Algorithm = proto.Algorithm;
        Attributes = proto.Attributes.GroupBy(a => a.Key).ToDictionary(g => g.Key, g => g.Last().Value, StringComparer.Ordinal);
    }

    public int Id { get; }
    public OrcTypeKind Kind { get; }
    public IReadOnlyList<OrcType> Children { get; }
    public IReadOnlyList<string> FieldNames { get; }
    public int Precision { get; }
    public int Scale { get; }
    public bool HasPrecision { get; }
    public uint? MaximumLength { get; }
    public string? Crs { get; }
    public int? Algorithm { get; }
    public IReadOnlyDictionary<string, string> Attributes { get; }

    /// <summary>Highest column id in this subtree.</summary>
    public int MaxId => Children.Count == 0 ? Id : Children[^1].MaxId;

    public string? Attribute(string key) => Attributes.GetValueOrDefault(key);

    public int? IcebergId =>
        Attribute(OrcAttributes.Id) is { } s && int.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id) ? id : null;

    public bool IsVariant =>
        Kind == OrcTypeKind.Struct && string.Equals(Attribute(OrcAttributes.StructType), "VARIANT", StringComparison.OrdinalIgnoreCase);

    public IEnumerable<OrcType> PreOrder()
    {
        yield return this;
        foreach (var c in Children)
        {
            foreach (var d in c.PreOrder())
            {
                yield return d;
            }
        }
    }

    public static OrcType Build(IReadOnlyList<OrcTypeProto> types)
    {
        if (types.Count == 0)
        {
            throw new InvalidDataException("Corrupt ORC file: footer has no types");
        }

        return Build(types, 0);
    }

    private static OrcType Build(IReadOnlyList<OrcTypeProto> types, int id)
    {
        var proto = types[id];
        var children = new List<OrcType>(proto.Subtypes.Count);
        foreach (var sub in proto.Subtypes)
        {
            // Column ids are assigned in pre-order, so children always follow their parent.
            if (sub <= id || sub >= types.Count)
            {
                throw new InvalidDataException($"Corrupt ORC file: invalid subtype {sub} of column {id}");
            }

            children.Add(Build(types, sub));
        }

        if (proto.Kind == OrcTypeKind.Struct && proto.FieldNames.Count != children.Count)
        {
            throw new InvalidDataException($"Corrupt ORC file: struct column {id} has {children.Count} children but {proto.FieldNames.Count} names");
        }

        if (proto.Kind == OrcTypeKind.List && children.Count != 1 || proto.Kind == OrcTypeKind.Map && children.Count != 2)
        {
            throw new InvalidDataException($"Corrupt ORC file: {proto.Kind} column {id} has {children.Count} children");
        }

        return new OrcType(id, proto, children);
    }

    public override string ToString() => Kind switch
    {
        OrcTypeKind.Struct => $"struct<{string.Join(",", FieldNames.Zip(Children).Select(p => $"{p.First}:{p.Second}"))}>",
        OrcTypeKind.List => $"array<{Children[0]}>",
        OrcTypeKind.Map => $"map<{Children[0]},{Children[1]}>",
        OrcTypeKind.Union => $"uniontype<{string.Join(",", Children)}>",
        OrcTypeKind.Decimal => $"decimal({Precision},{Scale})",
        OrcTypeKind.Varchar => $"varchar({MaximumLength})",
        OrcTypeKind.Char => $"char({MaximumLength})",
        OrcTypeKind.TimestampInstant => "timestamp with local time zone",
        _ => Kind.ToString().ToLowerInvariant(),
    };
}

/// <summary>Conversions between ORC type trees and Iceberg types (spec Appendix A).</summary>
internal static class OrcSchemaConversion
{
    public const int DefaultDecimalPrecision = 38;
    public const int DefaultDecimalScale = 10;

    public static bool HasIds(OrcType root) => root.PreOrder().Any(t => t.IcebergId is not null);

    /// <summary>
    /// Field ids of the file's columns: from <c>iceberg.id</c> attributes when present, otherwise from the
    /// name mapping (ORC column id → Iceberg field id).
    /// </summary>
    public static Dictionary<int, int> ColumnIds(OrcType root, NameMapping? mapping)
    {
        var ids = new Dictionary<int, int>();
        if (HasIds(root))
        {
            foreach (var t in root.PreOrder())
            {
                if (t.IcebergId is { } id)
                {
                    ids[t.Id] = id;
                }
            }

            return ids;
        }

        if (mapping is not null && root.Kind == OrcTypeKind.Struct)
        {
            AssignStruct(root, mapping, ids);
        }

        return ids;
    }

    private static void AssignStruct(OrcType structType, NameMapping? mapping, Dictionary<int, int> ids)
    {
        for (var i = 0; i < structType.Children.Count; i++)
        {
            var mapped = mapping?.Find(structType.FieldNames[i]);
            Assign(structType.Children[i], mapped, ids);
        }
    }

    private static void Assign(OrcType column, MappedField? mapped, Dictionary<int, int> ids)
    {
        if (mapped?.FieldId is { } id)
        {
            ids[column.Id] = id;
        }

        var nested = mapped?.Nested;
        switch (column.Kind)
        {
            case OrcTypeKind.Struct when !column.IsVariant:
                AssignStruct(column, nested, ids);
                break;
            case OrcTypeKind.List:
                Assign(column.Children[0], nested?.Find("element"), ids);
                break;
            case OrcTypeKind.Map:
                Assign(column.Children[0], nested?.Find("key"), ids);
                Assign(column.Children[1], nested?.Find("value"), ids);
                break;
        }
    }

    /// <summary>The Iceberg primitive type an ORC column holds, from its kind and Iceberg attributes; null for nested kinds.</summary>
    public static IcebergType? PrimitiveType(OrcType t)
    {
        switch (t.Kind)
        {
            case OrcTypeKind.Boolean:
                return IcebergTypes.Boolean;
            case OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int:
                return IcebergTypes.Int;
            case OrcTypeKind.Long:
                return string.Equals(t.Attribute(OrcAttributes.LongType), "TIME", StringComparison.OrdinalIgnoreCase)
                    ? IcebergTypes.Time
                    : IcebergTypes.Long;
            case OrcTypeKind.Float:
                return IcebergTypes.Float;
            case OrcTypeKind.Double:
                return IcebergTypes.Double;
            case OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char:
                return IcebergTypes.String;
            case OrcTypeKind.Date:
                return IcebergTypes.Date;
            case OrcTypeKind.Timestamp:
                return IsNanos(t) ? IcebergTypes.TimestampNs : IcebergTypes.Timestamp;
            case OrcTypeKind.TimestampInstant:
                return IsNanos(t) ? IcebergTypes.TimestampTzNs : IcebergTypes.TimestampTz;
            case OrcTypeKind.Decimal:
                return DecimalOf(t);
            case OrcTypeKind.Binary:
                return (t.Attribute(OrcAttributes.BinaryType) ?? "BINARY").ToUpperInvariant() switch
                {
                    "UUID" => IcebergTypes.Uuid,
                    "FIXED" when t.Attribute(OrcAttributes.Length) is { } len
                        && int.TryParse(len, NumberStyles.Integer, CultureInfo.InvariantCulture, out var length) && length > 0 => IcebergTypes.Fixed(length),
                    "GEOMETRY" => new GeoType(TypeId.Geometry, null, null),
                    "GEOGRAPHY" => new GeoType(TypeId.Geography, null, null),
                    _ => IcebergTypes.Binary,
                };
            case OrcTypeKind.Geometry:
                return new GeoType(TypeId.Geometry, NormalizeCrs(t.Crs), null);
            case OrcTypeKind.Geography:
                return new GeoType(TypeId.Geography, NormalizeCrs(t.Crs), AlgorithmName(t.Algorithm));
            case OrcTypeKind.Struct when t.IsVariant:
                return IcebergTypes.Variant;
            default:
                return null;
        }
    }

    public static DecimalType DecimalOf(OrcType t)
    {
        var precision = t.HasPrecision ? t.Precision : DefaultDecimalPrecision;
        var scale = t.HasPrecision ? t.Scale : DefaultDecimalScale;
        return IcebergTypes.Decimal(Math.Clamp(precision, 1, 38), Math.Min(scale, Math.Clamp(precision, 1, 38)));
    }

    private static bool IsNanos(OrcType t) =>
        string.Equals(t.Attribute(OrcAttributes.TimestampUnit), "NANOS", StringComparison.OrdinalIgnoreCase);

    private static string? NormalizeCrs(string? crs) =>
        string.IsNullOrEmpty(crs) || string.Equals(crs, "OGC:CRS84", StringComparison.OrdinalIgnoreCase) ? null : crs;

    private static string? AlgorithmName(int? algorithm) => algorithm switch
    {
        null or 0 => null,
        1 => "vincenty",
        2 => "thomas",
        3 => "andoyer",
        4 => "karney",
        _ => null,
    };

    /// <summary>
    /// Builds an Iceberg schema from an ORC type tree: ids and requiredness come from Iceberg attributes when
    /// present; columns without ids get fresh ids (pre-order, after the highest existing id) and are optional.
    /// </summary>
    /// <param name="skipUnsupported">Drop top-level columns containing unions instead of failing.</param>
    public static Schema ToIcebergSchema(OrcType root, bool skipUnsupported = false, IReadOnlyDictionary<int, int>? identifiedIds = null)
    {
        if (root.Kind != OrcTypeKind.Struct)
        {
            throw new NotSupportedException($"ORC files whose root type is not a struct ({root}) cannot be read as Iceberg tables");
        }

        var hasIds = HasIds(root);
        var next = identifiedIds is not null ? -1 : hasIds ? root.PreOrder().Max(t => t.IcebergId ?? 0) + 1 : 1;
        int IdOf(OrcType t) => identifiedIds is not null
            ? identifiedIds.TryGetValue(t.Id, out var mapped) ? mapped : next--
            : hasIds && t.IcebergId is { } id ? id : next++;
        bool Required(OrcType t) => string.Equals(t.Attribute(OrcAttributes.Required), "true", StringComparison.OrdinalIgnoreCase);

        // Assign ids in pre-order so files without ids get 1..n in column order.
        var ids = new Dictionary<int, int>();
        foreach (var t in root.PreOrder().Skip(1))
        {
            if (!IsInsideVariant(root, t))
            {
                ids[t.Id] = IdOf(t);
            }
        }

        IcebergType Convert(OrcType t)
        {
            if (PrimitiveType(t) is { } primitive)
            {
                return primitive;
            }

            return t.Kind switch
            {
                OrcTypeKind.Struct => new StructType(t.Children.Select((c, i) => new NestedField(ids[c.Id], t.FieldNames[i], Convert(c), Required(c)))),
                OrcTypeKind.List => new ListType(ids[t.Children[0].Id], Convert(t.Children[0]), Required(t.Children[0])),
                OrcTypeKind.Map => new MapType(ids[t.Children[0].Id], Convert(t.Children[0]), ids[t.Children[1].Id], Convert(t.Children[1]), Required(t.Children[1])),
                _ => throw new NotSupportedException($"ORC type {t} (column {t.Id}) has no Iceberg equivalent"),
            };
        }

        var fields = root.Children
            .Select((c, i) => (Column: c, Name: root.FieldNames[i]))
            .Where(p => !skipUnsupported || !p.Column.PreOrder().Any(t => t.Kind == OrcTypeKind.Union))
            .Select(p => new NestedField(ids[p.Column.Id], p.Name, Convert(p.Column), Required(p.Column)));
        return new Schema(0, fields);
    }

    private static bool IsInsideVariant(OrcType root, OrcType target)
    {
        foreach (var t in root.PreOrder())
        {
            if (t.IsVariant && target.Id > t.Id && target.Id <= t.MaxId)
            {
                return true;
            }
        }

        return false;
    }
}
