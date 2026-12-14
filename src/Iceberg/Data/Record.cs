using System.Collections;
using System.Text;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Data;

/// <summary>
/// A row (or nested struct value) shaped by a <see cref="StructType"/>.
/// <para>
/// Value representation, shared by every file format: primitives follow <see cref="Values"/>
/// (date → int days, time/timestamp → long µs, timestamp_ns → long ns, uuid → Guid,
/// fixed/binary → byte[], decimal → <see cref="IcebergDecimal"/>); struct → <see cref="Record"/>;
/// list → <see cref="List{T}"/> of object?; map → <see cref="List{T}"/> of
/// <see cref="KeyValuePair{TKey,TValue}"/> (object?, object?), preserving order and allowing any key type;
/// variant → <see cref="Variant"/>; geometry/geography → byte[] (WKB); unknown → always null.
/// </para>
/// </summary>
public sealed class Record : IEquatable<Record>
{
    private readonly object?[] _values;

    public Record(StructType type)
    {
        Type = type;
        _values = new object?[type.Fields.Count];
    }

    public Record(StructType type, params object?[] values)
    {
        if (values.Length != type.Fields.Count)
        {
            throw new ValidationException($"Record has {values.Length} values but its type has {type.Fields.Count} fields");
        }

        Type = type;
        _values = values;
    }

    public Record(Schema schema, params object?[] values) : this(schema.AsStruct, values) { }

    public StructType Type { get; }
    public int Count => _values.Length;
    public IReadOnlyList<object?> Values => _values;

    public object? this[int position]
    {
        get => _values[position];
        set => _values[position] = value;
    }

    public object? this[string name]
    {
        get => _values[PositionOf(name)];
        set => _values[PositionOf(name)] = value;
    }

    public int PositionOf(string name)
    {
        for (var i = 0; i < Type.Fields.Count; i++)
        {
            if (Type.Fields[i].Name == name)
            {
                return i;
            }
        }

        throw new KeyNotFoundException($"No field named {name}");
    }

    /// <summary>The value of a direct child field by field id, or null when absent.</summary>
    public object? GetById(int fieldId)
    {
        for (var i = 0; i < Type.Fields.Count; i++)
        {
            if (Type.Fields[i].Id == fieldId)
            {
                return _values[i];
            }
        }

        return null;
    }

    public Record Copy() => new(Type, (object?[])_values.Clone());

    public bool Equals(Record? other) =>
        other is not null && other.Count == Count && Enumerable.Range(0, Count).All(i => DataValues.DeepEquals(_values[i], other._values[i]));

    public override bool Equals(object? obj) => obj is Record r && Equals(r);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        foreach (var v in _values)
        {
            hash.Add(DataValues.DeepHash(v));
        }

        return hash.ToHashCode();
    }

    public override string ToString()
    {
        var sb = new StringBuilder("{");
        for (var i = 0; i < Count; i++)
        {
            if (i > 0)
            {
                sb.Append(", ");
            }

            sb.Append(Type.Fields[i].Name).Append('=').Append(DataValues.ToDisplay(Type.Fields[i].Type, _values[i]));
        }

        return sb.Append('}').ToString();
    }
}

/// <summary>Helpers for comparing and inspecting nested data values.</summary>
public static class DataValues
{
    private const int HashedTextBytes = 128;
    /// <summary>Accepts any map-like value (IDictionary or KeyValuePair sequence) and yields its entries.</summary>
    public static IEnumerable<KeyValuePair<object?, object?>> MapEntries(object map) => map switch
    {
        IEnumerable<KeyValuePair<object?, object?>> kvs => kvs,
        IDictionary dict => EnumerateDictionary(dict),
        _ => throw new ValidationException($"Not a map value: {map.GetType().Name}"),
    };

    // IEnumerable on a generic dictionary yields boxed KeyValuePairs; the IDictionary enumerator yields entries.
    private static IEnumerable<KeyValuePair<object?, object?>> EnumerateDictionary(IDictionary dict)
    {
        var e = dict.GetEnumerator();
        while (e.MoveNext())
        {
            yield return new KeyValuePair<object?, object?>(e.Key, e.Value);
        }
    }

    public static IEnumerable<object?> ListElements(object list) => list switch
    {
        IEnumerable<object?> items when list is not string and not byte[] => items,
        IEnumerable items when list is not string and not byte[] => items.Cast<object?>(),
        _ => throw new ValidationException($"Not a list value: {list.GetType().Name}"),
    };

    public static bool DeepEquals(object? a, object? b)
    {
        switch (a, b)
        {
            case (null, null):
                return true;
            case (null, _) or (_, null):
                return false;
            case (byte[] x, byte[] y):
                return x.AsSpan().SequenceEqual(y);
            case (Utf8String, string) or (string, Utf8String) or (Utf8String, Utf8String):
                return Utf8String.GetBytes(a).AsSpan().SequenceEqual(Utf8String.GetBytes(b));
            case (Record x, Record y):
                return x.Equals(y);
            case (Variant x, Variant y):
                return x.Equals(y);
            case (float x, float y):
                return x.Equals(y);
            case (double x, double y):
                return x.Equals(y);
            case (string, _) or (_, string):
                return a.Equals(b);
        }

        if (IsMap(a) && IsMap(b))
        {
            var ea = MapEntries(a!).ToList();
            var eb = MapEntries(b!).ToList();
            return ea.Count == eb.Count && ea.Zip(eb).All(p => DeepEquals(p.First.Key, p.Second.Key) && DeepEquals(p.First.Value, p.Second.Value));
        }

        if (a is IEnumerable && b is IEnumerable)
        {
            var la = ListElements(a).ToList();
            var lb = ListElements(b).ToList();
            return la.Count == lb.Count && la.Zip(lb).All(p => DeepEquals(p.First, p.Second));
        }

        return a.Equals(b);
    }

    public static int DeepHash(object? value) => value switch
    {
        null => 0,
        byte[] b => Convert.ToHexString(b).GetHashCode(StringComparison.Ordinal),
        string s => HashText(s),
        Utf8String s => HashText(s.Bytes),
        Record r => r.GetHashCode(),
        IEnumerable e => e.Cast<object?>().Aggregate(17, (h, v) => (h * 31) + DeepHash(v is KeyValuePair<object?, object?> kv ? kv.Key : v)),
        _ => value.GetHashCode(),
    };

    private static int HashText(string value)
    {
        const int characters = HashedTextBytes + 1;
        Span<byte> bytes = stackalloc byte[characters * 3 + 3];
        var length = Encoding.UTF8.GetBytes(value.AsSpan(0, Math.Min(value.Length, characters)), bytes);
        if (length <= HashedTextBytes)
        {
            return HashText(bytes[..length]);
        }

        var hash = new HashCode();
        hash.AddBytes(bytes[..HashedTextBytes]);
        length = Encoding.UTF8.GetBytes(value.AsSpan(Math.Max(0, value.Length - characters)), bytes);
        hash.AddBytes(bytes.Slice(length - HashedTextBytes, HashedTextBytes));
        return hash.ToHashCode();
    }

    private static int HashText(ReadOnlySpan<byte> value)
    {
        var hash = new HashCode();
        hash.AddBytes(value[..Math.Min(value.Length, HashedTextBytes)]);
        if (value.Length > HashedTextBytes)
        {
            hash.AddBytes(value[^HashedTextBytes..]);
        }

        return hash.ToHashCode();
    }

    private static bool IsMap(object? v) => v is IDictionary or IEnumerable<KeyValuePair<object?, object?>>;

    public static string ToDisplay(IcebergType type, object? value)
    {
        switch (value)
        {
            case null:
                return "null";
            case Record r:
                return r.ToString();
            case Variant v:
                return v.ToJson();
        }

        return type switch
        {
            ListType l => "[" + string.Join(", ", ListElements(value).Select(e => ToDisplay(l.ElementType, e))) + "]",
            MapType m => "{" + string.Join(", ", MapEntries(value).Select(e => $"{ToDisplay(m.KeyType, e.Key)}: {ToDisplay(m.ValueType, e.Value)}")) + "}",
            _ when type.TypeId is TypeId.Geometry or TypeId.Geography && value is byte[] wkb => Geo.Wkt.FromWkb(wkb),
            _ => Values.ToHumanString(type, value),
        };
    }
}
