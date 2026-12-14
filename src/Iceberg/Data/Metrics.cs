using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Iceberg.Geo;
using Iceberg.Types;

namespace Iceberg.Data;

/// <summary>Column-level metrics of a data or delete file, as stored in manifests.</summary>
public sealed class Metrics
{
    public long RecordCount { get; init; }
    public IReadOnlyDictionary<int, long>? ColumnSizes { get; init; }
    public IReadOnlyDictionary<int, long>? ValueCounts { get; init; }
    public IReadOnlyDictionary<int, long>? NullValueCounts { get; init; }
    public IReadOnlyDictionary<int, long>? NanValueCounts { get; init; }
    public IReadOnlyDictionary<int, byte[]>? LowerBounds { get; init; }
    public IReadOnlyDictionary<int, byte[]>? UpperBounds { get; init; }
}

/// <summary>A metrics mode (<c>none</c>, <c>counts</c>, <c>truncate(N)</c>, <c>full</c>).</summary>
public sealed partial record MetricsMode(string Kind, int TruncateLength = 0)
{
    public static readonly MetricsMode None = new("none");
    public static readonly MetricsMode Counts = new("counts");
    public static readonly MetricsMode Full = new("full");
    public static MetricsMode Truncate(int length) => new("truncate", length);

    public bool CollectsCounts => Kind != "none";
    public bool CollectsBounds => Kind is "truncate" or "full";

    [GeneratedRegex(@"^truncate\((\d+)\)$")]
    private static partial Regex TruncatePattern();

    public static MetricsMode Parse(string text)
    {
        var s = text.Trim().ToLowerInvariant();
        if (s is "none" or "counts" or "full")
        {
            return new MetricsMode(s);
        }

        var m = TruncatePattern().Match(s);
        if (m.Success)
        {
            var n = int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture);
            ValidationException.Check(n > 0, $"Truncate length must be positive: {text}");
            return Truncate(n);
        }

        throw new ValidationException($"Invalid metrics mode: {text}");
    }

    public override string ToString() => Kind == "truncate" ? $"truncate({TruncateLength})" : Kind;
}

/// <summary>Per-column metrics modes derived from <c>write.metadata.metrics.*</c> table properties.</summary>
public sealed class MetricsConfig
{
    public const string DefaultModeProperty = "write.metadata.metrics.default";
    public const string ColumnModePrefix = "write.metadata.metrics.column.";
    public const string MaxInferredColumnsProperty = "write.metadata.metrics.max-inferred-column-defaults";
    public static readonly MetricsMode DefaultMode = MetricsMode.Truncate(16);

    private readonly Dictionary<int, MetricsMode> _modes;
    private readonly MetricsMode _fallback;

    private MetricsConfig(Dictionary<int, MetricsMode> modes, MetricsMode fallback)
    {
        _modes = modes;
        _fallback = fallback;
    }

    public static MetricsConfig Default { get; } = new([], DefaultMode);

    /// <summary>Metrics for delete files are always full so planning can match deletes precisely.</summary>
    public static MetricsConfig ForDeletes { get; } = new([], MetricsMode.Full);

    public MetricsMode ModeFor(int fieldId) => _modes.GetValueOrDefault(fieldId, _fallback);

    public static MetricsConfig FromProperties(IReadOnlyDictionary<string, string> properties, Schema schema, SortOrder? sortOrder = null)
    {
        var modes = new Dictionary<int, MetricsMode>();
        MetricsMode fallback;
        if (properties.TryGetValue(DefaultModeProperty, out var explicitDefault))
        {
            fallback = MetricsMode.Parse(explicitDefault);
        }
        else
        {
            // Without an explicit default, only the first N leaf columns get metrics (wide tables stay small).
            var max = properties.TryGetValue(MaxInferredColumnsProperty, out var m) ? int.Parse(m, CultureInfo.InvariantCulture) : 100;
            var leaves = LeafIds(schema.AsStruct).ToList();
            fallback = leaves.Count > max ? MetricsMode.None : DefaultMode;
            if (leaves.Count > max)
            {
                foreach (var id in leaves.Take(max))
                {
                    modes[id] = DefaultMode;
                }
            }
        }

        // Sorted columns always keep bounds: they are the most useful for pruning.
        foreach (var field in sortOrder?.Fields ?? [])
        {
            var mode = modes.GetValueOrDefault(field.SourceId, fallback);
            if (!mode.CollectsBounds)
            {
                modes[field.SourceId] = DefaultMode;
            }
        }

        foreach (var (key, value) in properties)
        {
            if (key.StartsWith(ColumnModePrefix, StringComparison.Ordinal))
            {
                var column = key[ColumnModePrefix.Length..];
                var id = schema.FindFieldId(column) ?? throw new ValidationException($"Metrics config references unknown column {column}");
                modes[id] = MetricsMode.Parse(value);
            }
        }

        return new MetricsConfig(modes, fallback);
    }

    private static IEnumerable<int> LeafIds(IcebergType type) => type switch
    {
        StructType s => s.Fields.SelectMany(f => f.Type.IsPrimitive ? [f.Id] : LeafIds(f.Type)),
        ListType l => l.ElementType.IsPrimitive ? [l.ElementId] : LeafIds(l.ElementType),
        MapType m => (m.KeyType.IsPrimitive ? [m.KeyId] : LeafIds(m.KeyType)).Concat(m.ValueType.IsPrimitive ? [m.ValueId] : LeafIds(m.ValueType)),
        _ => [],
    };
}

/// <summary>
/// Accumulates value/null/NaN counts and lower/upper bounds for every primitive column while rows are
/// written. All file format writers use it, so metrics are identical regardless of format.
/// </summary>
public sealed class MetricsCollector
{
    private readonly MetricsConfig _config;
    private readonly Node[] _columns;

    /// <summary>Columns with statistics, in the order they were first seen (the order metrics are reported in).</summary>
    private readonly List<Leaf> _stats = [];

    public MetricsCollector(Schema schema, MetricsConfig config)
    {
        _config = config;
        _columns = Children(schema.AsStruct);
    }

    public long RecordCount { get; private set; }

    public void Add(Record row)
    {
        RecordCount++;
        var columns = _columns;
        for (var i = 0; i < columns.Length; i++)
        {
            columns[i].Visit(row[i]);
        }
    }

    // The schema is compiled once into a tree of visitors, so no field, mode or type is looked up per value.

    private Node[] Children(StructType type)
    {
        var nodes = new Node[type.Fields.Count];
        for (var i = 0; i < nodes.Length; i++)
        {
            nodes[i] = Compile(type.Fields[i]);
        }

        return nodes;
    }

    private Node Compile(NestedField field)
    {
        switch (field.Type)
        {
            case StructType s:
                return new StructNode(Children(s));
            case ListType l:
                return new ListNode(Compile(l.ElementField));
            case MapType m:
                return new MapNode(Compile(m.KeyField), Compile(m.ValueField));
        }

        var mode = _config.ModeFor(field.Id);
        if (!mode.CollectsCounts || field.Type.TypeId == TypeId.Unknown)
        {
            return SkipNode.Instance;
        }

        return field.Type.TypeId switch
        {
            TypeId.Boolean => new BooleanLeaf(this, field, mode),
            TypeId.Int or TypeId.Date => new IntLeaf(this, field, mode),
            TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs => new LongLeaf(this, field, mode),
            TypeId.Float => new FloatLeaf(this, field, mode),
            TypeId.Double => new DoubleLeaf(this, field, mode),
            TypeId.String => new StringLeaf(this, field, mode),
            TypeId.Decimal => new DecimalLeaf(this, field, mode),
            TypeId.Uuid => new UuidLeaf(this, field, mode),
            TypeId.Fixed or TypeId.Binary => new BytesLeaf(this, field, mode),
            _ => new GenericLeaf(this, field, mode),
        };
    }

    private abstract class Node
    {
        public abstract void Visit(object? value);
    }

    private sealed class SkipNode : Node
    {
        public static readonly SkipNode Instance = new();

        public override void Visit(object? value)
        {
        }
    }

    private sealed class StructNode(Node[] fields) : Node
    {
        public override void Visit(object? value)
        {
            // A null (or absent) struct counts as a null in each of its fields.
            var record = value as Record;
            for (var i = 0; i < fields.Length; i++)
            {
                fields[i].Visit(record?[i]);
            }
        }
    }

    private sealed class ListNode(Node element) : Node
    {
        public override void Visit(object? value)
        {
            switch (value)
            {
                case null:
                    return;
                case List<object?> list:
                    foreach (var e in list)
                    {
                        element.Visit(e);
                    }

                    return;
                default:
                    foreach (var e in DataValues.ListElements(value))
                    {
                        element.Visit(e);
                    }

                    return;
            }
        }
    }

    private sealed class MapNode(Node key, Node value) : Node
    {
        public override void Visit(object? map)
        {
            switch (map)
            {
                case null:
                    return;
                case List<KeyValuePair<object?, object?>> entries:
                    foreach (var entry in entries)
                    {
                        key.Visit(entry.Key);
                        value.Visit(entry.Value);
                    }

                    return;
                default:
                    foreach (var (k, v) in DataValues.MapEntries(map))
                    {
                        key.Visit(k);
                        value.Visit(v);
                    }

                    return;
            }
        }
    }

    /// <summary>Statistics of one primitive column.</summary>
    private abstract class Leaf(MetricsCollector owner, NestedField field, MetricsMode mode) : Node
    {
        private bool _seen;

        public int Id { get; } = field.Id;
        public IcebergType Type { get; } = field.Type;
        public long Values { get; private set; }
        public long Nulls { get; private set; }
        public long NaNs { get; protected set; }
        public BoundingBox? Box { get; private set; }
        public VariantBoundsCollector? VariantBounds { get; private set; }
        public bool GeographyEdges { get; private set; }

        protected bool CollectsBounds { get; } = mode.CollectsBounds;

        /// <summary>
        /// Set once a value arrives that is not in the column's canonical representation: from then on bounds are
        /// kept as the original objects and compared with <see cref="Iceberg.Values.Compare"/>.
        /// </summary>
        protected bool Untyped { get; private set; }

        protected object? LowerObject { get; set; }
        protected object? UpperObject { get; set; }

        public abstract object? Lower { get; }
        public abstract object? Upper { get; }

        public sealed override void Visit(object? value)
        {
            if (!_seen)
            {
                _seen = true;
                owner._stats.Add(this);
            }

            Values++;
            if (value is null)
            {
                Nulls++;
                return;
            }

            VisitValue(value);
        }

        protected abstract void VisitValue(object value);

        /// <summary>Hands typed bounds over to <see cref="LowerObject"/> and <see cref="UpperObject"/>.</summary>
        protected virtual void SwitchToUntyped()
        {
        }

        protected void VisitUntyped(object value)
        {
            if (!Untyped)
            {
                SwitchToUntyped();
                Untyped = true;
            }

            if (value is double d && double.IsNaN(d) || value is float f && float.IsNaN(f))
            {
                NaNs++;
                return;
            }

            if (!CollectsBounds)
            {
                return;
            }

            if (Type.TypeId == TypeId.Variant)
            {
                VariantBounds ??= new VariantBoundsCollector(mode.Kind == "truncate" ? mode.TruncateLength : int.MaxValue);
                VariantBounds.Add((Variants.Variant)value);
                return;
            }

            if (Type.TypeId is TypeId.Geometry or TypeId.Geography)
            {
                Box ??= new BoundingBox();
                var geometry = Wkb.Parse((byte[])value);
                if (Type.TypeId == TypeId.Geography && !IsPointLike(geometry))
                {
                    // Geodesic edges can cross the antimeridian or bulge past their vertices' latitudes, so a vertex
                    // box is not a valid bound; bounds are optional, so none are written for such files.
                    GeographyEdges = true;
                }

                Box.Add(geometry);
                return;
            }

            if (LowerObject is null || CompareBounds(Type, value, LowerObject) < 0)
            {
                LowerObject = value;
            }

            if (UpperObject is null || CompareBounds(Type, value, UpperObject) > 0)
            {
                UpperObject = value;
            }
        }
    }

    /// <summary>Columns whose bounds are not plain comparisons (variant, geometry, geography).</summary>
    private sealed class GenericLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : Leaf(owner, field, mode)
    {
        public override object? Lower => LowerObject;
        public override object? Upper => UpperObject;

        protected override void VisitValue(object value) => VisitUntyped(value);
    }

    /// <summary>A column whose canonical values are <typeparamref name="T"/>: bounds are tracked without boxing.</summary>
    private abstract class TypedLeaf<T>(MetricsCollector owner, NestedField field, MetricsMode mode) : Leaf(owner, field, mode)
        where T : notnull
    {
        private T _min = default!;
        private T _max = default!;
        private bool _hasBounds;

        public sealed override object? Lower => Untyped ? LowerObject : _hasBounds ? _min : null;
        public sealed override object? Upper => Untyped ? UpperObject : _hasBounds ? _max : null;

        /// <summary>The order of <see cref="CompareBounds"/> for canonical values.</summary>
        protected abstract int Compare(T a, T b);

        protected virtual bool IsNaN(T value) => false;

        protected sealed override void VisitValue(object value)
        {
            if (value is not T typed || Untyped)
            {
                VisitUntyped(value);
                return;
            }

            if (IsNaN(typed))
            {
                NaNs++;
                return;
            }

            if (!CollectsBounds)
            {
                return;
            }

            if (!_hasBounds)
            {
                _min = _max = typed;
                _hasBounds = true;
            }
            else if (Compare(typed, _min) < 0)
            {
                _min = typed;
            }
            else if (Compare(typed, _max) > 0)
            {
                _max = typed;
            }
        }

        protected sealed override void SwitchToUntyped()
        {
            if (_hasBounds)
            {
                LowerObject = _min;
                UpperObject = _max;
            }
        }
    }

    private sealed class BooleanLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<bool>(owner, field, mode)
    {
        protected override int Compare(bool a, bool b) => a.CompareTo(b);
    }

    private sealed class IntLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<int>(owner, field, mode)
    {
        protected override int Compare(int a, int b) => a.CompareTo(b);
    }

    private sealed class LongLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<long>(owner, field, mode)
    {
        protected override int Compare(long a, long b) => a.CompareTo(b);
    }

    private sealed class FloatLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<float>(owner, field, mode)
    {
        protected override bool IsNaN(float value) => float.IsNaN(value);

        protected override int Compare(float a, float b) => CompareTotal(a, b);
    }

    private sealed class DoubleLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<double>(owner, field, mode)
    {
        protected override bool IsNaN(double value) => double.IsNaN(value);

        protected override int Compare(double a, double b) => CompareTotal(a, b);
    }

    private sealed class StringLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<string>(owner, field, mode)
    {
        protected override int Compare(string a, string b) => Iceberg.Values.CompareStrings(a, b);
    }

    private sealed class DecimalLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<IcebergDecimal>(owner, field, mode)
    {
        protected override int Compare(IcebergDecimal a, IcebergDecimal b) =>
            a.Scale == b.Scale ? a.Unscaled.CompareTo(b.Unscaled) : a.CompareTo(b);
    }

    private sealed class UuidLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<Guid>(owner, field, mode)
    {
        protected override int Compare(Guid a, Guid b)
        {
            Span<byte> x = stackalloc byte[16];
            Span<byte> y = stackalloc byte[16];
            a.TryWriteBytes(x, bigEndian: true, out _);
            b.TryWriteBytes(y, bigEndian: true, out _);
            return x.SequenceCompareTo(y);
        }
    }

    private sealed class BytesLeaf(MetricsCollector owner, NestedField field, MetricsMode mode) : TypedLeaf<byte[]>(owner, field, mode)
    {
        protected override int Compare(byte[] a, byte[] b) => a.AsSpan().SequenceCompareTo(b);
    }

    /// <summary>Total order for bounds: like <see cref="Values.Compare"/>, but -0.0 sorts before +0.0.</summary>
    private static int CompareBounds(IcebergType type, object a, object b)
    {
        if (type.TypeId is TypeId.Float or TypeId.Double)
        {
            return CompareTotal(Convert.ToDouble(a, CultureInfo.InvariantCulture), Convert.ToDouble(b, CultureInfo.InvariantCulture));
        }

        return Iceberg.Values.Compare(type, a, b);
    }

    private static int CompareTotal(double x, double y)
    {
        var c = x.CompareTo(y);
        // CompareTo treats -0.0 == +0.0; IEEE totalOrder puts -0.0 first.
        return c != 0 ? c : double.IsNegative(y).CompareTo(double.IsNegative(x));
    }

    private static bool IsPointLike(Geometry g) => g.Kind switch
    {
        GeometryKind.Point or GeometryKind.MultiPoint => true,
        GeometryKind.GeometryCollection => g.Parts.All(IsPointLike),
        _ => false,
    };

    /// <param name="columnSizes">Format-specific on-disk sizes per column, when the format tracks them.</param>
    public Metrics Build(IReadOnlyDictionary<int, long>? columnSizes = null)
    {
        var valueCounts = new Dictionary<int, long>();
        var nullCounts = new Dictionary<int, long>();
        var nanCounts = new Dictionary<int, long>();
        var lower = new Dictionary<int, byte[]>();
        var upper = new Dictionary<int, byte[]>();

        foreach (var s in _stats)
        {
            var id = s.Id;
            valueCounts[id] = s.Values;
            nullCounts[id] = s.Nulls;
            if (s.Type.TypeId is TypeId.Float or TypeId.Double)
            {
                nanCounts[id] = s.NaNs;
            }

            var mode = _config.ModeFor(id);
            if (s.VariantBounds is not null)
            {
                var (vlo, vhi) = s.VariantBounds.Build();
                if (vlo is not null && vhi is not null)
                {
                    lower[id] = vlo;
                    upper[id] = vhi;
                }

                continue;
            }

            if (s.Box is not null)
            {
                if (!s.GeographyEdges && s.Box.LowerBound() is { } lo && s.Box.UpperBound() is { } hi)
                {
                    lower[id] = lo;
                    upper[id] = hi;
                }

                continue;
            }

            if (s.Lower is not { } lowest || s.Upper is not { } highest)
            {
                continue;
            }

            var truncate = mode.Kind == "truncate" ? mode.TruncateLength : int.MaxValue;
            if (TruncateLower(s.Type, lowest, truncate) is { } lo2)
            {
                lower[id] = lo2;
            }

            if (TruncateUpper(s.Type, highest, truncate) is { } hi2)
            {
                upper[id] = hi2;
            }
        }

        var sizes = columnSizes?.Where(kv => _config.ModeFor(kv.Key).CollectsCounts).ToDictionary(kv => kv.Key, kv => kv.Value);
        return new Metrics
        {
            RecordCount = RecordCount,
            ColumnSizes = sizes is { Count: > 0 } ? sizes : null,
            ValueCounts = valueCounts,
            NullValueCounts = nullCounts,
            NanValueCounts = nanCounts.Count > 0 ? nanCounts : null,
            LowerBounds = lower,
            UpperBounds = upper,
        };
    }

    public static byte[] TruncateLower(IcebergType type, object value, int length) => type.TypeId switch
    {
        TypeId.String when value is Utf8String u => length == int.MaxValue ? u.Bytes : Encoding.UTF8.GetBytes(u.Prefix(length)),
        TypeId.String => Conversions.ToBytes(type, TruncateString((string)value, length)),
        TypeId.Binary => ((byte[])value).Length <= length ? (byte[])value : ((byte[])value)[..length],
        _ => Conversions.ToBytes(type, value),
    };

    /// <summary>Truncates, then increments the last code point/byte so the result is still ≥ the value; null if impossible.</summary>
    public static byte[]? TruncateUpper(IcebergType type, object value, int length)
    {
        switch (type.TypeId)
        {
            case TypeId.String when value is Utf8String u:
                // Only a prefix is ever needed; full-length upper bounds of huge strings are not useful.
                return TruncateUpper(type, u.Prefix(Math.Min(length, 1 << 20) + 1), Math.Min(length, 1 << 20));
            case TypeId.String:
            {
                var s = (string)value;
                var runes = s.EnumerateRunes().ToList();
                if (runes.Count <= length)
                {
                    return Conversions.ToBytes(type, s);
                }

                runes = runes.Take(length).ToList();
                for (var i = runes.Count - 1; i >= 0; i--)
                {
                    var next = runes[i].Value + 1;
                    if (next is >= 0xD800 and <= 0xDFFF)
                    {
                        next = 0xE000;
                    }

                    if (next <= 0x10FFFF)
                    {
                        var sb = new StringBuilder();
                        foreach (var r in runes.Take(i))
                        {
                            sb.Append(r.ToString());
                        }

                        sb.Append(new Rune(next).ToString());
                        return Encoding.UTF8.GetBytes(sb.ToString());
                    }
                }

                return null;
            }

            case TypeId.Binary:
            {
                var b = (byte[])value;
                if (b.Length <= length)
                {
                    return b;
                }

                var t = b[..length];
                for (var i = t.Length - 1; i >= 0; i--)
                {
                    if (t[i] != 0xFF)
                    {
                        t[i]++;
                        return t[..(i + 1)];
                    }
                }

                return null;
            }

            default:
                return Conversions.ToBytes(type, value);
        }
    }

    private static string TruncateString(string s, int length)
    {
        if (length == int.MaxValue)
        {
            return s;
        }

        var sb = new StringBuilder();
        var n = 0;
        foreach (var r in s.EnumerateRunes())
        {
            if (n++ == length)
            {
                break;
            }

            sb.Append(r.ToString());
        }

        return sb.ToString();
    }
}
