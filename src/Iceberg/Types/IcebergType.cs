using System.Globalization;
using System.Text.Json.Nodes;

namespace Iceberg.Types;

/// <summary>The kind of an Iceberg type, following the table spec.</summary>
public enum TypeId
{
    Unknown,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    TimestampNs,
    TimestampTzNs,
    String,
    Uuid,
    Fixed,
    Binary,
    Decimal,
    Variant,
    Geometry,
    Geography,
    Struct,
    List,
    Map,
}

/// <summary>Base class of all Iceberg types.</summary>
public abstract class IcebergType : IEquatable<IcebergType>
{
    public abstract TypeId TypeId { get; }

    public virtual bool IsPrimitive => true;
    public bool IsNested => !IsPrimitive;

    public abstract bool Equals(IcebergType? other);
    public override bool Equals(object? obj) => obj is IcebergType t && Equals(t);
    public abstract override int GetHashCode();

    public static bool operator ==(IcebergType? a, IcebergType? b) => a is null ? b is null : a.Equals(b);
    public static bool operator !=(IcebergType? a, IcebergType? b) => !(a == b);
}

/// <summary>A primitive (non-nested) type.</summary>
public class PrimitiveType : IcebergType
{
    private readonly string _name;

    protected PrimitiveType(TypeId typeId, string name)
    {
        TypeId = typeId;
        _name = name;
    }

    public override TypeId TypeId { get; }

    public override string ToString() => _name;
    public override bool Equals(IcebergType? other) => other is PrimitiveType p && p.TypeId == TypeId && p._name == _name;
    public override int GetHashCode() => HashCode.Combine(TypeId, _name);

    internal static PrimitiveType Of(TypeId id, string name) => new(id, name);
}

/// <summary>fixed[L]: a fixed-length byte array.</summary>
public sealed class FixedType : PrimitiveType
{
    public FixedType(int length) : base(TypeId.Fixed, $"fixed[{length}]")
    {
        ValidationException.Check(length > 0, $"Invalid fixed length: {length}");
        Length = length;
    }

    public int Length { get; }
}

/// <summary>decimal(P,S): a fixed-point decimal with precision P (max 38) and scale S.</summary>
public sealed class DecimalType : PrimitiveType
{
    public DecimalType(int precision, int scale) : base(TypeId.Decimal, $"decimal({precision}, {scale})")
    {
        ValidationException.Check(precision is > 0 and <= 38, $"Decimal precision must be in [1, 38]: {precision}");
        ValidationException.Check(scale <= precision, $"Decimal scale {scale} exceeds precision {precision}");
        Precision = precision;
        Scale = scale;
    }

    public int Precision { get; }
    public int Scale { get; }
}

/// <summary>geometry(C) / geography(C, A): spatial types added in format v3.</summary>
public sealed class GeoType : PrimitiveType
{
    public GeoType(TypeId kind, string? crs, string? algorithm)
        : base(kind, Format(kind, crs, algorithm))
    {
        ValidationException.Check(kind is TypeId.Geometry or TypeId.Geography, $"Not a spatial type: {kind}");
        ValidationException.Check(algorithm is null || kind == TypeId.Geography && EdgeAlgorithms.Contains(algorithm.ToLowerInvariant()),
            $"Invalid edge-interpolation algorithm for {kind}: {algorithm} (expected one of {string.Join(", ", EdgeAlgorithms)})");
        Crs = crs;
        Algorithm = algorithm;
    }

    /// <summary>The geography edge-interpolation algorithms defined by the spec.</summary>
    public static readonly IReadOnlyList<string> EdgeAlgorithms = ["spherical", "vincenty", "thomas", "andoyer", "karney"];

    public string? Crs { get; }
    public string? Algorithm { get; }

    private static string Format(TypeId kind, string? crs, string? algorithm)
    {
        var name = kind == TypeId.Geometry ? "geometry" : "geography";
        if (crs is null && algorithm is null)
        {
            return name;
        }

        return algorithm is null ? $"{name}({crs})" : $"{name}({crs ?? "OGC:CRS84"}, {algorithm})";
    }
}

/// <summary>A field of a struct, or the implicit element/key/value field of a list or map.</summary>
public sealed class NestedField : IEquatable<NestedField>
{
    public NestedField(int id, string name, IcebergType type, bool required, string? doc = null,
        JsonNode? initialDefault = null, JsonNode? writeDefault = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(type);
        Id = id;
        Name = name;
        Type = type;
        IsRequired = required;
        Doc = doc;
        InitialDefault = initialDefault;
        WriteDefault = writeDefault;
    }

    public int Id { get; }
    public string Name { get; }
    public IcebergType Type { get; }
    public bool IsRequired { get; }
    public bool IsOptional => !IsRequired;
    public string? Doc { get; }

    /// <summary>Default for rows written before the field existed (v3), as its JSON single-value form.</summary>
    public JsonNode? InitialDefault { get; }

    /// <summary>Default used by writers when no value is supplied (v3), as its JSON single-value form.</summary>
    public JsonNode? WriteDefault { get; }

    public static NestedField Required(int id, string name, IcebergType type, string? doc = null) => new(id, name, type, true, doc);
    public static NestedField Optional(int id, string name, IcebergType type, string? doc = null) => new(id, name, type, false, doc);

    public bool Equals(NestedField? other) =>
        other is not null && Id == other.Id && Name == other.Name && Type == other.Type
        && IsRequired == other.IsRequired && Doc == other.Doc
        && JsonNode.DeepEquals(InitialDefault, other.InitialDefault)
        && JsonNode.DeepEquals(WriteDefault, other.WriteDefault);

    public override bool Equals(object? obj) => obj is NestedField f && Equals(f);
    public override int GetHashCode() => HashCode.Combine(Id, Name, Type, IsRequired);

    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"{Id}: {Name}: {(IsRequired ? "required" : "optional")} {Type}{(Doc is null ? "" : $" ({Doc})")}");
}

/// <summary>struct&lt;...&gt;: a tuple of named, id'd fields.</summary>
public sealed class StructType : IcebergType
{
    private readonly NestedField[] _fields;
    private Dictionary<int, NestedField>? _byId;

    public StructType(IEnumerable<NestedField> fields)
    {
        _fields = fields.ToArray();
    }

    public StructType(params NestedField[] fields) : this((IEnumerable<NestedField>)fields) { }

    public override TypeId TypeId => TypeId.Struct;
    public override bool IsPrimitive => false;
    public IReadOnlyList<NestedField> Fields => _fields;

    public NestedField? Field(int id)
    {
        _byId ??= _fields.ToDictionary(f => f.Id);
        return _byId.GetValueOrDefault(id);
    }

    public NestedField? Field(string name, bool caseSensitive = true) =>
        _fields.FirstOrDefault(f => string.Equals(f.Name, name, caseSensitive ? StringComparison.Ordinal : StringComparison.OrdinalIgnoreCase));

    public override bool Equals(IcebergType? other) => other is StructType s && _fields.SequenceEqual(s._fields);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        foreach (var f in _fields)
        {
            hash.Add(f);
        }

        return hash.ToHashCode();
    }

    public override string ToString() => $"struct<{string.Join(", ", _fields.Select(f => f.ToString()))}>";
}

/// <summary>list&lt;E&gt;.</summary>
public sealed class ListType : IcebergType
{
    public ListType(int elementId, IcebergType elementType, bool elementRequired)
    {
        ElementField = new NestedField(elementId, "element", elementType, elementRequired);
    }

    public override TypeId TypeId => TypeId.List;
    public override bool IsPrimitive => false;
    public NestedField ElementField { get; }
    public int ElementId => ElementField.Id;
    public IcebergType ElementType => ElementField.Type;
    public bool ElementRequired => ElementField.IsRequired;

    public override bool Equals(IcebergType? other) => other is ListType l && ElementField.Equals(l.ElementField);
    public override int GetHashCode() => HashCode.Combine(TypeId.List, ElementField);
    public override string ToString() => $"list<{ElementType}>";
}

/// <summary>map&lt;K, V&gt;. Keys are always required.</summary>
public sealed class MapType : IcebergType
{
    public MapType(int keyId, IcebergType keyType, int valueId, IcebergType valueType, bool valueRequired)
    {
        KeyField = new NestedField(keyId, "key", keyType, true);
        ValueField = new NestedField(valueId, "value", valueType, valueRequired);
    }

    public override TypeId TypeId => TypeId.Map;
    public override bool IsPrimitive => false;
    public NestedField KeyField { get; }
    public NestedField ValueField { get; }
    public int KeyId => KeyField.Id;
    public int ValueId => ValueField.Id;
    public IcebergType KeyType => KeyField.Type;
    public IcebergType ValueType => ValueField.Type;
    public bool ValueRequired => ValueField.IsRequired;

    public override bool Equals(IcebergType? other) => other is MapType m && KeyField.Equals(m.KeyField) && ValueField.Equals(m.ValueField);
    public override int GetHashCode() => HashCode.Combine(TypeId.Map, KeyField, ValueField);
    public override string ToString() => $"map<{KeyType}, {ValueType}>";
}

/// <summary>Singletons for the parameterless primitive types.</summary>
public static class IcebergTypes
{
    public static readonly PrimitiveType Unknown = PrimitiveType.Of(TypeId.Unknown, "unknown");
    public static readonly PrimitiveType Boolean = PrimitiveType.Of(TypeId.Boolean, "boolean");
    public static readonly PrimitiveType Int = PrimitiveType.Of(TypeId.Int, "int");
    public static readonly PrimitiveType Long = PrimitiveType.Of(TypeId.Long, "long");
    public static readonly PrimitiveType Float = PrimitiveType.Of(TypeId.Float, "float");
    public static readonly PrimitiveType Double = PrimitiveType.Of(TypeId.Double, "double");
    public static readonly PrimitiveType Date = PrimitiveType.Of(TypeId.Date, "date");
    public static readonly PrimitiveType Time = PrimitiveType.Of(TypeId.Time, "time");
    public static readonly PrimitiveType Timestamp = PrimitiveType.Of(TypeId.Timestamp, "timestamp");
    public static readonly PrimitiveType TimestampTz = PrimitiveType.Of(TypeId.TimestampTz, "timestamptz");
    public static readonly PrimitiveType TimestampNs = PrimitiveType.Of(TypeId.TimestampNs, "timestamp_ns");
    public static readonly PrimitiveType TimestampTzNs = PrimitiveType.Of(TypeId.TimestampTzNs, "timestamptz_ns");
    public static readonly PrimitiveType String = PrimitiveType.Of(TypeId.String, "string");
    public static readonly PrimitiveType Uuid = PrimitiveType.Of(TypeId.Uuid, "uuid");
    public static readonly PrimitiveType Binary = PrimitiveType.Of(TypeId.Binary, "binary");
    public static readonly PrimitiveType Variant = PrimitiveType.Of(TypeId.Variant, "variant");

    public static FixedType Fixed(int length) => new(length);
    public static DecimalType Decimal(int precision, int scale) => new(precision, scale);
}
