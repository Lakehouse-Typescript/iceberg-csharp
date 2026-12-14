using System.Numerics;
using System.Text;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;
using Iceberg.Parquet.Schemas;
using Iceberg.Variants;

namespace Iceberg.Parquet.Writing;

/// <summary>The shape of a shredded variant's <c>typed_value</c>.</summary>
internal abstract record ShredType;

/// <summary>A primitive typed_value; booleans use <see cref="VariantType.BooleanTrue"/>; decimals carry their scale.</summary>
internal sealed record ShredPrimitive(VariantType Type, int Scale = 0) : ShredType;

/// <summary>An object typed_value: shredded fields in name order.</summary>
internal sealed record ShredObject(IReadOnlyList<(string Name, ShredType Type)> Fields) : ShredType;

internal sealed record ShredArray(ShredType Element) : ShredType;

/// <summary>
/// Infers a shredding schema from buffered variant values, following Iceberg Java's VariantShreddingAnalyzer:
/// a value (or object field) is shredded when all its observations fall into one type family (integers and
/// decimals widen within their family); object fields seen in under 10% of rows are pruned, at most 300 fields
/// are kept per object, and recursion stops at depth 50.
/// </summary>
internal static class VariantShreddingAnalyzer
{
    private const double MinFieldFrequency = 0.10;
    private const int MaxShreddedFields = 300;
    private const int MaxDepth = 50;
    private const int MaxIntermediateFields = 1000;

    private static readonly VariantType[] IntegerFamily = [VariantType.Int8, VariantType.Int16, VariantType.Int32, VariantType.Int64];
    private static readonly VariantType[] DecimalFamily = [VariantType.Decimal4, VariantType.Decimal8, VariantType.Decimal16];

    public static ShredType? Analyze(IEnumerable<VariantValue> values)
    {
        var root = new PathNode();
        var any = false;
        foreach (var v in values)
        {
            Traverse(root, v, 0);
            any = true;
        }

        if (!any || root.Admitted() is not { } type)
        {
            return null;
        }

        Prune(root, root.Observations);
        return Build(root, type);
    }

    private sealed class PathNode
    {
        public Dictionary<string, PathNode> Fields { get; } = new(StringComparer.Ordinal);
        public PathNode? Element { get; set; }
        public Dictionary<VariantType, int> Types { get; } = [];
        public int Observations { get; set; }
        public int MaxDecimalScale { get; set; }

        public void Observe(VariantValue v)
        {
            Observations++;
            var type = v.Type == VariantType.BooleanFalse ? VariantType.BooleanTrue : v.Type;
            Types[type] = Types.GetValueOrDefault(type) + 1;
            if (type is VariantType.Decimal4 or VariantType.Decimal8 or VariantType.Decimal16 && v.GetPrimitive() is IcebergDecimal d)
            {
                MaxDecimalScale = Math.Max(MaxDecimalScale, d.Scale);
            }
        }

        /// <summary>The single type family of all observations after widening, or null when mixed.</summary>
        public VariantType? Admitted()
        {
            VariantType? admitted = null;
            foreach (var type in Types.Keys.OrderBy(t => (int)t))
            {
                if (admitted is null)
                {
                    admitted = type;
                    continue;
                }

                if (admitted == type)
                {
                    continue;
                }

                var family = Array.IndexOf(IntegerFamily, admitted.Value) >= 0 ? IntegerFamily
                    : Array.IndexOf(DecimalFamily, admitted.Value) >= 0 ? DecimalFamily
                    : null;
                if (family is null || Array.IndexOf(family, type) < 0)
                {
                    return null;
                }

                admitted = Array.IndexOf(family, type) > Array.IndexOf(family, admitted.Value) ? type : admitted;
            }

            return admitted;
        }
    }

    private static void Traverse(PathNode node, VariantValue value, int depth)
    {
        if (value.Type == VariantType.Null)
        {
            return;
        }

        node.Observe(value);
        if (depth >= MaxDepth)
        {
            return;
        }

        if (value.Type == VariantType.Object)
        {
            foreach (var (name, field) in value.Fields)
            {
                if (!node.Fields.TryGetValue(name, out var child))
                {
                    if (node.Fields.Count >= MaxIntermediateFields)
                    {
                        continue;
                    }

                    child = new PathNode();
                    node.Fields[name] = child;
                }

                Traverse(child, field, depth + 1);
            }
        }
        else if (value.Type == VariantType.Array)
        {
            node.Element ??= new PathNode();
            foreach (var element in value.Elements)
            {
                Traverse(node.Element, element, depth + 1);
            }
        }
    }

    private static void Prune(PathNode node, int totalRows)
    {
        foreach (var name in node.Fields.Where(f => (double)f.Value.Observations / totalRows < MinFieldFrequency).Select(f => f.Key).ToList())
        {
            node.Fields.Remove(name);
        }

        if (node.Fields.Count > MaxShreddedFields)
        {
            var keep = node.Fields.OrderByDescending(f => f.Value.Observations).ThenBy(f => f.Key, StringComparer.Ordinal)
                .Take(MaxShreddedFields).Select(f => f.Key).ToHashSet(StringComparer.Ordinal);
            foreach (var name in node.Fields.Keys.Where(k => !keep.Contains(k)).ToList())
            {
                node.Fields.Remove(name);
            }
        }

        foreach (var child in node.Fields.Values)
        {
            Prune(child, totalRows);
        }

        if (node.Element is not null)
        {
            Prune(node.Element, totalRows);
        }
    }

    private static ShredType? Build(PathNode node, VariantType type)
    {
        switch (type)
        {
            case VariantType.Object:
            {
                var fields = new List<(string, ShredType)>();
                foreach (var (name, child) in node.Fields.OrderBy(f => f.Key, Comparer<string>.Create(Values.CompareStrings)))
                {
                    if (child.Admitted() is { } childType && Build(child, childType) is { } shred)
                    {
                        fields.Add((name, shred));
                    }
                }

                return fields.Count == 0 ? null : new ShredObject(fields);
            }

            case VariantType.Array:
                return node.Element?.Admitted() is { } elementType && Build(node.Element, elementType) is { } element ? new ShredArray(element) : null;
            case VariantType.Null:
                return null;
            case VariantType.Decimal4 or VariantType.Decimal8 or VariantType.Decimal16:
                return new ShredPrimitive(type, node.MaxDecimalScale);
            default:
                return new ShredPrimitive(type);
        }
    }
}

/// <summary>Writes a shredded variant column: the metadata plus a value/typed_value tree.</summary>
internal sealed class ShreddedVariantWriter(ColumnWriter<byte[]> metadata, ShredNodeWriter root) : FieldWriter
{
    public override void Write(object? value, int rl, int dl)
    {
        var variant = (Variant)value!;
        metadata.Add(rl, dl, variant.Metadata);
        root.Write(variant.Root, rl, dl);
    }

    public override void WriteNull(int rl, int dl)
    {
        metadata.AddNull(rl, dl);
        root.WriteNull(rl, dl);
    }
}

/// <summary>A <c>{ value, typed_value }</c> group, defined at the definition level passed in.</summary>
internal sealed class ShredNodeWriter(ColumnWriter<byte[]>? value, ShredTypedWriter? typed)
{
    public void Write(VariantValue v, int rl, int dl)
    {
        if (typed is not null && typed.Accepts(v))
        {
            var residual = typed.Write(v, rl, dl + 1);
            if (residual is not null)
            {
                (value ?? throw new ParquetException("Shredded variant has no value column for residual fields")).Add(rl, dl + 1, residual);
            }
            else
            {
                value?.AddNull(rl, dl);
            }

            return;
        }

        (value ?? throw new ParquetException("Shredded variant has no value column")).Add(rl, dl + 1, v.ValueBytes());
        typed?.WriteNull(rl, dl);
    }

    /// <summary>A missing value (object field absent), or an ancestor that is null.</summary>
    public void WriteNull(int rl, int dl)
    {
        value?.AddNull(rl, dl);
        typed?.WriteNull(rl, dl);
    }
}

/// <summary>The writer of a <c>typed_value</c>; it only takes values it can reconstruct byte for byte.</summary>
internal abstract class ShredTypedWriter
{
    public abstract bool Accepts(VariantValue v);

    /// <summary>Writes the shredded value (defined at <paramref name="dl"/>); returns residual object bytes, if any.</summary>
    public abstract byte[]? Write(VariantValue v, int rl, int dl);

    public abstract void WriteNull(int rl, int dl);
}

internal sealed class ShredPrimitiveWriter<T>(ColumnWriter<T> column, VariantType type, int scale, Func<VariantValue, T> convert) : ShredTypedWriter
    where T : notnull
{
    public override bool Accepts(VariantValue v)
    {
        var actual = v.Type == VariantType.BooleanFalse ? VariantType.BooleanTrue : v.Type;
        if (actual != type)
        {
            return false;
        }

        return type switch
        {
            VariantType.Decimal4 or VariantType.Decimal8 or VariantType.Decimal16 => v.GetPrimitive() is IcebergDecimal d && d.Scale == scale,
            // Strings have a short and a long form; only the canonical one is reconstructed identically.
            VariantType.String => v.ValueBytes().AsSpan().SequenceEqual(VariantBytes.String(Encoding.UTF8.GetBytes((string)v.GetPrimitive()!))),
            _ => true,
        };
    }

    public override byte[]? Write(VariantValue v, int rl, int dl)
    {
        column.Add(rl, dl, convert(v));
        return null;
    }

    public override void WriteNull(int rl, int dl) => column.AddNull(rl, dl);
}

internal sealed class ShredObjectWriter(IReadOnlyList<(string Name, ShredNodeWriter Node)> fields) : ShredTypedWriter
{
    private readonly HashSet<string> _names = new(fields.Select(f => f.Name), StringComparer.Ordinal);

    public override bool Accepts(VariantValue v) => v.Type == VariantType.Object && VariantCanonical.IsCanonicalObject(v);

    public override byte[]? Write(VariantValue v, int rl, int dl)
    {
        var present = v.Fields.ToDictionary(f => f.Key, f => f.Value, StringComparer.Ordinal);
        foreach (var (name, node) in fields)
        {
            if (present.TryGetValue(name, out var field))
            {
                node.Write(field, rl, dl);
            }
            else
            {
                node.WriteNull(rl, dl);
            }
        }

        var residual = present.Where(f => !_names.Contains(f.Key)).OrderBy(f => f.Key, Comparer<string>.Create(Values.CompareStrings))
            .Select(f => (v.Metadata.IdOf(f.Key), f.Value.ValueBytes())).ToList();
        return residual.Count == 0 ? null : VariantBytes.Object(residual);
    }

    public override void WriteNull(int rl, int dl)
    {
        foreach (var (_, node) in fields)
        {
            node.WriteNull(rl, dl);
        }
    }
}

internal sealed class ShredArrayWriter(int repetitionLevel, ShredNodeWriter element) : ShredTypedWriter
{
    public override bool Accepts(VariantValue v) => v.Type == VariantType.Array && VariantCanonical.IsCanonicalArray(v);

    public override byte[]? Write(VariantValue v, int rl, int dl)
    {
        var count = v.Count;
        if (count == 0)
        {
            element.WriteNull(rl, dl);
            return null;
        }

        var r = rl;
        for (var i = 0; i < count; i++)
        {
            element.Write(v[i], r, dl + 1);
            r = repetitionLevel;
        }

        return null;
    }

    public override void WriteNull(int rl, int dl) => element.WriteNull(rl, dl);
}

internal static class VariantCanonical
{
    /// <summary>True when re-encoding the object from its fields reproduces its bytes (minimal sizes, sorted layout).</summary>
    public static bool IsCanonicalObject(VariantValue v)
    {
        var fields = v.Fields.OrderBy(f => f.Key, Comparer<string>.Create(Values.CompareStrings))
            .Select(f => (v.Metadata.IdOf(f.Key), f.Value.ValueBytes())).ToList();
        return VariantBytes.Object(fields).AsSpan().SequenceEqual(v.ValueBytes());
    }

    public static bool IsCanonicalArray(VariantValue v) =>
        VariantBytes.Array(v.Elements.Select(e => e.ValueBytes()).ToList()).AsSpan().SequenceEqual(v.ValueBytes());
}

/// <summary>Builds the Parquet schema of shredded variants and their writers.</summary>
internal static class ShreddingSchema
{
    /// <summary>Appends the <c>typed_value</c> elements of a shredding type.</summary>
    public static void AddTypedValue(List<SchemaElement> elements, ShredType type)
    {
        switch (type)
        {
            case ShredObject o:
                elements.Add(new SchemaElement { Name = "typed_value", RepetitionType = Repetition.Optional, NumChildren = o.Fields.Count });
                foreach (var (name, fieldType) in o.Fields)
                {
                    elements.Add(new SchemaElement { Name = name, RepetitionType = Repetition.Required, NumChildren = 2 });
                    elements.Add(new SchemaElement { Name = "value", RepetitionType = Repetition.Optional, Type = PhysicalType.ByteArray });
                    AddTypedValue(elements, fieldType);
                }

                return;
            case ShredArray a:
                elements.Add(new SchemaElement
                {
                    Name = "typed_value", RepetitionType = Repetition.Optional, NumChildren = 1,
                    ConvertedType = ConvertedType.List, LogicalType = new LogicalType(LogicalKind.List),
                });
                elements.Add(new SchemaElement { Name = "list", RepetitionType = Repetition.Repeated, NumChildren = 1 });
                elements.Add(new SchemaElement { Name = "element", RepetitionType = Repetition.Required, NumChildren = 2 });
                elements.Add(new SchemaElement { Name = "value", RepetitionType = Repetition.Optional, Type = PhysicalType.ByteArray });
                AddTypedValue(elements, a.Element);
                return;
            case ShredPrimitive p:
                elements.Add(Primitive(p));
                return;
        }
    }

    private static SchemaElement Primitive(ShredPrimitive p)
    {
        var e = new SchemaElement { Name = "typed_value", RepetitionType = Repetition.Optional };
        LogicalType Int(int bits) => new(LogicalKind.Integer) { BitWidth = bits, IsSigned = true };
        LogicalType Ts(bool utc, TimeUnit unit) => new(LogicalKind.Timestamp) { IsAdjustedToUtc = utc, Unit = unit };
        switch (p.Type)
        {
            case VariantType.BooleanTrue: e.Type = PhysicalType.Boolean; break;
            case VariantType.Int8: e.Type = PhysicalType.Int32; e.LogicalType = Int(8); break;
            case VariantType.Int16: e.Type = PhysicalType.Int32; e.LogicalType = Int(16); break;
            case VariantType.Int32: e.Type = PhysicalType.Int32; e.LogicalType = Int(32); break;
            case VariantType.Int64: e.Type = PhysicalType.Int64; e.LogicalType = Int(64); break;
            case VariantType.Float: e.Type = PhysicalType.Float; break;
            case VariantType.Double: e.Type = PhysicalType.Double; break;
            case VariantType.Date: e.Type = PhysicalType.Int32; e.LogicalType = new LogicalType(LogicalKind.Date); break;
            case VariantType.Time: e.Type = PhysicalType.Int64; e.LogicalType = new LogicalType(LogicalKind.Time) { IsAdjustedToUtc = false, Unit = TimeUnit.Micros }; break;
            case VariantType.TimestampTz: e.Type = PhysicalType.Int64; e.LogicalType = Ts(true, TimeUnit.Micros); break;
            case VariantType.TimestampNtz: e.Type = PhysicalType.Int64; e.LogicalType = Ts(false, TimeUnit.Micros); break;
            case VariantType.TimestampTzNanos: e.Type = PhysicalType.Int64; e.LogicalType = Ts(true, TimeUnit.Nanos); break;
            case VariantType.TimestampNtzNanos: e.Type = PhysicalType.Int64; e.LogicalType = Ts(false, TimeUnit.Nanos); break;
            case VariantType.String: e.Type = PhysicalType.ByteArray; e.LogicalType = new LogicalType(LogicalKind.String); break;
            case VariantType.Binary: e.Type = PhysicalType.ByteArray; break;
            case VariantType.Uuid: e.Type = PhysicalType.FixedLenByteArray; e.TypeLength = 16; e.LogicalType = new LogicalType(LogicalKind.Uuid); break;
            case VariantType.Decimal4 or VariantType.Decimal8 or VariantType.Decimal16:
            {
                var precision = p.Type == VariantType.Decimal4 ? 9 : p.Type == VariantType.Decimal8 ? 18 : 38;
                e.Type = p.Type == VariantType.Decimal4 ? PhysicalType.Int32 : p.Type == VariantType.Decimal8 ? PhysicalType.Int64 : PhysicalType.FixedLenByteArray;
                if (e.Type == PhysicalType.FixedLenByteArray)
                {
                    e.TypeLength = 16;
                }

                e.LogicalType = new LogicalType(LogicalKind.Decimal) { Precision = precision, Scale = p.Scale };
                break;
            }

            default:
                throw new NotSupportedException($"Cannot shred variant type {p.Type}");
        }

        return e;
    }

    /// <summary>Builds the writer of a shredded variant group from its Parquet schema nodes.</summary>
    public static ShredNodeWriter BuildNode(SchemaNode group, int fieldId, WriterSettings settings, List<ColumnWriter> columns)
    {
        ColumnWriter<byte[]>? value = null;
        if (group.Child("value") is { } valueNode)
        {
            value = new ColumnWriter<byte[]>(valueNode, fieldId, settings, new BinaryCodec(false, false), collectStats: false);
            columns.Add(value);
        }

        var typed = group.Child("typed_value") is { } typedNode ? BuildTyped(typedNode, fieldId, settings, columns) : null;
        return new ShredNodeWriter(value, typed);
    }

    private static ShredTypedWriter BuildTyped(SchemaNode node, int fieldId, WriterSettings settings, List<ColumnWriter> columns)
    {
        if (!node.IsLeaf)
        {
            if (node.IsListAnnotated)
            {
                var repeated = node.Children[0];
                return new ShredArrayWriter(repeated.MaxRep, BuildNode(repeated.Children[0], fieldId, settings, columns));
            }

            return new ShredObjectWriter(node.Children.Select(c => (c.Name, BuildNode(c, fieldId, settings, columns))).ToList());
        }

        ShredPrimitiveWriter<TValue> Make<TValue>(PhysicalCodec<TValue> codec, VariantType type, int scale, Func<VariantValue, TValue> convert)
            where TValue : notnull
        {
            var column = new ColumnWriter<TValue>(node, fieldId, settings, codec, collectStats: true);
            columns.Add(column);
            return new ShredPrimitiveWriter<TValue>(column, type, scale, convert);
        }

        var logical = node.Logical;
        if (node.Decimal is { } dec)
        {
            return node.PhysicalType switch
            {
                PhysicalType.Int32 => Make(Int32Codec.Instance, VariantType.Decimal4, dec.Scale, v => (int)((IcebergDecimal)v.GetPrimitive()!).Unscaled),
                PhysicalType.Int64 => Make(Int64Codec.Instance, VariantType.Decimal8, dec.Scale, v => (long)((IcebergDecimal)v.GetPrimitive()!).Unscaled),
                _ => Make(new BinaryCodec(true, true), VariantType.Decimal16, dec.Scale, v => WriterBuilder.ToFixedBigEndian(((IcebergDecimal)v.GetPrimitive()!).Unscaled, node.TypeLength)),
            };
        }

        switch (node.PhysicalType)
        {
            case PhysicalType.Boolean:
                return Make(BooleanCodec.Instance, VariantType.BooleanTrue, 0, v => v.Type == VariantType.BooleanTrue);
            case PhysicalType.Int32:
            {
                var type = logical?.Kind == LogicalKind.Date ? VariantType.Date
                    : logical is { Kind: LogicalKind.Integer, BitWidth: 8 } ? VariantType.Int8
                    : logical is { Kind: LogicalKind.Integer, BitWidth: 16 } ? VariantType.Int16
                    : VariantType.Int32;
                return Make(Int32Codec.Instance, type, 0, v => Convert.ToInt32(v.GetPrimitive(), System.Globalization.CultureInfo.InvariantCulture));
            }

            case PhysicalType.Int64:
            {
                var type = logical switch
                {
                    { Kind: LogicalKind.Time } => VariantType.Time,
                    { Kind: LogicalKind.Timestamp, Unit: TimeUnit.Micros } l => l.IsAdjustedToUtc ? VariantType.TimestampTz : VariantType.TimestampNtz,
                    { Kind: LogicalKind.Timestamp, Unit: TimeUnit.Nanos } l => l.IsAdjustedToUtc ? VariantType.TimestampTzNanos : VariantType.TimestampNtzNanos,
                    _ => VariantType.Int64,
                };
                return Make(Int64Codec.Instance, type, 0, v => (long)v.GetPrimitive()!);
            }

            case PhysicalType.Float:
                return Make(FloatCodec.Instance, VariantType.Float, 0, v => (float)v.GetPrimitive()!);
            case PhysicalType.Double:
                return Make(DoubleCodec.Instance, VariantType.Double, 0, v => (double)v.GetPrimitive()!);
            case PhysicalType.ByteArray when logical?.Kind == LogicalKind.String:
                return Make(new BinaryCodec(false, false, utf8: true), VariantType.String, 0, v => Encoding.UTF8.GetBytes((string)v.GetPrimitive()!));
            case PhysicalType.ByteArray:
                return Make(new BinaryCodec(false, false), VariantType.Binary, 0, v => (byte[])v.GetPrimitive()!);
            case PhysicalType.FixedLenByteArray when logical?.Kind == LogicalKind.Uuid:
                return Make(new BinaryCodec(true, false), VariantType.Uuid, 0, v => Values.UuidToBytes((Guid)v.GetPrimitive()!));
            default:
                throw new NotSupportedException($"Cannot shred into {node.Describe()}");
        }
    }
}
