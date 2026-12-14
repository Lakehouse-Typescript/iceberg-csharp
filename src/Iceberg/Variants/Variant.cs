using System.Buffers.Binary;
using System.Collections;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Iceberg.Variants;

/// <summary>Physical types of the Variant binary encoding (Parquet VariantEncoding.md).</summary>
public enum VariantType
{
    Null = 0,
    BooleanTrue = 1,
    BooleanFalse = 2,
    Int8 = 3,
    Int16 = 4,
    Int32 = 5,
    Int64 = 6,
    Double = 7,
    Decimal4 = 8,
    Decimal8 = 9,
    Decimal16 = 10,
    Date = 11,
    TimestampTz = 12,
    TimestampNtz = 13,
    Float = 14,
    Binary = 15,
    String = 16,
    Time = 17,
    TimestampTzNanos = 18,
    TimestampNtzNanos = 19,
    Uuid = 20,

    // Not physical primitive ids: the basic types of non-primitive values.
    Object = 100,
    Array = 101,
}

/// <summary>An explicitly typed Variant primitive, for values whose CLR type is ambiguous (e.g. a date as int days).</summary>
public readonly record struct VariantPrimitive(VariantType Type, object? Value);

/// <summary>
/// A Variant value: encoded metadata (the key dictionary) plus the encoded value.
/// Build one with <see cref="Of"/> or <see cref="FromJson"/>; navigate it through <see cref="Root"/>.
/// </summary>
public readonly struct Variant : IEquatable<Variant>
{
    public Variant(byte[] metadata, byte[] value)
    {
        Metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        Value = value ?? throw new ArgumentNullException(nameof(value));
    }

    public byte[] Metadata { get; }
    public byte[] Value { get; }

    public VariantValue Root => new(VariantMetadata.Parse(Metadata), Value, 0);

    /// <summary>Encodes a CLR value tree (null, bool, numbers, string, byte[], Guid, dates/times, dictionaries, lists).</summary>
    public static Variant Of(object? value) => VariantEncoder.Encode(value);

    public static Variant FromJson(string json) => Of(FromJsonNode(JsonNode.Parse(json)));

    public string ToJson() => Root.ToJson();

    /// <summary>The metadata and value concatenated, as used for variant bounds in manifests.</summary>
    public byte[] ToConcatenated() => [.. Metadata, .. Value];

    public static Variant FromConcatenated(ReadOnlySpan<byte> bytes)
    {
        var metadataLength = VariantMetadata.ByteLength(bytes);
        return new Variant(bytes[..metadataLength].ToArray(), bytes[metadataLength..].ToArray());
    }

    public bool Equals(Variant other) =>
        Metadata is not null && other.Metadata is not null
        && Metadata.AsSpan().SequenceEqual(other.Metadata) && Value.AsSpan().SequenceEqual(other.Value);

    public override bool Equals(object? obj) => obj is Variant v && Equals(v);
    public override int GetHashCode() => HashCode.Combine(Convert.ToHexString(Metadata ?? []), Convert.ToHexString(Value ?? []));
    public override string ToString() => Metadata is null ? "<default>" : ToJson();

    public static bool operator ==(Variant a, Variant b) => a.Equals(b);
    public static bool operator !=(Variant a, Variant b) => !a.Equals(b);

    private static object? FromJsonNode(JsonNode? node)
    {
        switch (node)
        {
            case null:
                return null;
            case JsonObject o:
                return o.ToDictionary(kv => kv.Key, kv => FromJsonNode(kv.Value), StringComparer.Ordinal);
            case JsonArray a:
                return a.Select(FromJsonNode).ToList();
        }

        var v = node.AsValue();
        switch (v.GetValueKind())
        {
            case JsonValueKind.True: return true;
            case JsonValueKind.False: return false;
            case JsonValueKind.String: return v.GetValue<string>();
            case JsonValueKind.Number:
            {
                var text = v.ToJsonString();
                if (long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var l))
                {
                    return l;
                }

                if (!text.Contains('e', StringComparison.OrdinalIgnoreCase) && decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d))
                {
                    return d;
                }

                return double.Parse(text, CultureInfo.InvariantCulture);
            }

            default:
                return null;
        }
    }
}

/// <summary>The key dictionary of a Variant.</summary>
public sealed class VariantMetadata
{
    private readonly string[] _keys;
    private Dictionary<string, int>? _index;

    private VariantMetadata(string[] keys, bool sorted)
    {
        _keys = keys;
        SortedStrings = sorted;
    }

    public IReadOnlyList<string> Keys => _keys;
    public bool SortedStrings { get; }

    public static VariantMetadata Parse(ReadOnlySpan<byte> bytes)
    {
        var header = bytes[0];
        var version = header & 0x0F;
        if (version != 1)
        {
            throw new IcebergException($"Unsupported variant metadata version {version}");
        }

        var sorted = (header & 0x10) != 0;
        var offsetSize = ((header >> 6) & 0x3) + 1;
        var count = (int)VariantValue.ReadUnsigned(bytes, 1, offsetSize);
        var offsetsStart = 1 + offsetSize;
        var stringsStart = offsetsStart + ((count + 1) * offsetSize);
        var keys = new string[count];
        for (var i = 0; i < count; i++)
        {
            var start = (int)VariantValue.ReadUnsigned(bytes, offsetsStart + (i * offsetSize), offsetSize);
            var end = (int)VariantValue.ReadUnsigned(bytes, offsetsStart + ((i + 1) * offsetSize), offsetSize);
            keys[i] = Encoding.UTF8.GetString(bytes.Slice(stringsStart + start, end - start));
        }

        return new VariantMetadata(keys, sorted);
    }

    /// <summary>The encoded length of the metadata at the start of <paramref name="bytes"/>.</summary>
    public static int ByteLength(ReadOnlySpan<byte> bytes)
    {
        var offsetSize = ((bytes[0] >> 6) & 0x3) + 1;
        var count = (int)VariantValue.ReadUnsigned(bytes, 1, offsetSize);
        var offsetsStart = 1 + offsetSize;
        var lastOffset = (int)VariantValue.ReadUnsigned(bytes, offsetsStart + (count * offsetSize), offsetSize);
        return offsetsStart + ((count + 1) * offsetSize) + lastOffset;
    }

    public int IdOf(string key)
    {
        _index ??= _keys.Select((k, i) => (k, i)).GroupBy(x => x.k, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.First().i, StringComparer.Ordinal);
        return _index.TryGetValue(key, out var id) ? id : -1;
    }

    public static byte[] Encode(IReadOnlyList<string> keys, bool sorted)
    {
        var encoded = keys.Select(Encoding.UTF8.GetBytes).ToList();
        var total = encoded.Sum(k => k.Length);
        var offsetSize = VariantEncoder.MinBytes(Math.Max(total, keys.Count));
        var output = new List<byte>(1 + offsetSize * (keys.Count + 2) + total)
        {
            (byte)(1 | (sorted ? 0x10 : 0) | ((offsetSize - 1) << 6)),
        };
        VariantEncoder.AppendUnsigned(output, keys.Count, offsetSize);
        var offset = 0;
        VariantEncoder.AppendUnsigned(output, 0, offsetSize);
        foreach (var k in encoded)
        {
            offset += k.Length;
            VariantEncoder.AppendUnsigned(output, offset, offsetSize);
        }

        foreach (var k in encoded)
        {
            output.AddRange(k);
        }

        return [.. output];
    }
}

/// <summary>A view of one encoded value inside a Variant (no copying).</summary>
public readonly struct VariantValue
{
    private readonly byte[] _buffer;
    private readonly int _offset;

    internal VariantValue(VariantMetadata metadata, byte[] buffer, int offset)
    {
        Metadata = metadata;
        _buffer = buffer;
        _offset = offset;
    }

    public VariantMetadata Metadata { get; }

    private byte Header => _buffer[_offset];
    private int BasicType => Header & 0x3;
    private int ValueHeader => Header >> 2;

    public VariantType Type => BasicType switch
    {
        0 => (VariantType)ValueHeader,
        1 => VariantType.String,
        2 => VariantType.Object,
        _ => VariantType.Array,
    };

    public bool IsNull => Type == VariantType.Null;

    /// <summary>The primitive value in this library's representation (see <see cref="Values"/>).</summary>
    public object? GetPrimitive()
    {
        var span = _buffer.AsSpan(_offset + 1);
        if (BasicType == 1)
        {
            return Encoding.UTF8.GetString(span[..ValueHeader]);
        }

        return Type switch
        {
            VariantType.Null => null,
            VariantType.BooleanTrue => true,
            VariantType.BooleanFalse => false,
            VariantType.Int8 => (sbyte)span[0],
            VariantType.Int16 => BinaryPrimitives.ReadInt16LittleEndian(span),
            VariantType.Int32 or VariantType.Date => BinaryPrimitives.ReadInt32LittleEndian(span),
            VariantType.Int64 or VariantType.TimestampTz or VariantType.TimestampNtz or VariantType.Time
                or VariantType.TimestampTzNanos or VariantType.TimestampNtzNanos => BinaryPrimitives.ReadInt64LittleEndian(span),
            VariantType.Double => BinaryPrimitives.ReadDoubleLittleEndian(span),
            VariantType.Float => BinaryPrimitives.ReadSingleLittleEndian(span),
            VariantType.Decimal4 => new IcebergDecimal(BinaryPrimitives.ReadInt32LittleEndian(span[1..]), span[0]),
            VariantType.Decimal8 => new IcebergDecimal(BinaryPrimitives.ReadInt64LittleEndian(span[1..]), span[0]),
            VariantType.Decimal16 => new IcebergDecimal(new BigInteger(span.Slice(1, 16), isUnsigned: false, isBigEndian: false), span[0]),
            VariantType.Binary => span.Slice(4, BinaryPrimitives.ReadInt32LittleEndian(span)).ToArray(),
            VariantType.String => Encoding.UTF8.GetString(span.Slice(4, BinaryPrimitives.ReadInt32LittleEndian(span))),
            VariantType.Uuid => Values.UuidFromBytes(span[..16]),
            _ => throw new InvalidOperationException($"{Type} is not a primitive"),
        };
    }

    // ---- arrays ----

    private (int Count, int OffsetSize, int OffsetsStart, int DataStart) ArrayLayout()
    {
        var isLarge = (ValueHeader & 0x4) != 0;
        var offsetSize = (ValueHeader & 0x3) + 1;
        var countSize = isLarge ? 4 : 1;
        var count = (int)ReadUnsigned(_buffer, _offset + 1, countSize);
        var offsetsStart = _offset + 1 + countSize;
        return (count, offsetSize, offsetsStart, offsetsStart + ((count + 1) * offsetSize));
    }

    private (int Count, int IdSize, int OffsetSize, int IdsStart, int OffsetsStart, int DataStart) ObjectLayout()
    {
        var isLarge = (ValueHeader & 0x10) != 0;
        var idSize = ((ValueHeader >> 2) & 0x3) + 1;
        var offsetSize = (ValueHeader & 0x3) + 1;
        var countSize = isLarge ? 4 : 1;
        var count = (int)ReadUnsigned(_buffer, _offset + 1, countSize);
        var idsStart = _offset + 1 + countSize;
        var offsetsStart = idsStart + (count * idSize);
        return (count, idSize, offsetSize, idsStart, offsetsStart, offsetsStart + ((count + 1) * offsetSize));
    }

    /// <summary>Number of elements (arrays) or fields (objects).</summary>
    public int Count => Type switch
    {
        VariantType.Array => ArrayLayout().Count,
        VariantType.Object => ObjectLayout().Count,
        _ => throw new InvalidOperationException($"{Type} has no elements"),
    };

    public VariantValue this[int index]
    {
        get
        {
            var (count, offsetSize, offsetsStart, dataStart) = ArrayLayout();
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)index, (uint)count);
            return new VariantValue(Metadata, _buffer, dataStart + (int)ReadUnsigned(_buffer, offsetsStart + (index * offsetSize), offsetSize));
        }
    }

    public IEnumerable<VariantValue> Elements
    {
        get
        {
            var self = this;
            return Enumerable.Range(0, Count).Select(i => self[i]);
        }
    }

    public IEnumerable<KeyValuePair<string, VariantValue>> Fields
    {
        get
        {
            var (count, idSize, offsetSize, idsStart, offsetsStart, dataStart) = ObjectLayout();
            var result = new List<KeyValuePair<string, VariantValue>>(count);
            for (var i = 0; i < count; i++)
            {
                var id = (int)ReadUnsigned(_buffer, idsStart + (i * idSize), idSize);
                var offset = (int)ReadUnsigned(_buffer, offsetsStart + (i * offsetSize), offsetSize);
                result.Add(new(Metadata.Keys[id], new VariantValue(Metadata, _buffer, dataStart + offset)));
            }

            return result;
        }
    }

    public bool TryGetField(string name, out VariantValue value)
    {
        foreach (var (key, v) in Fields)
        {
            if (key == name)
            {
                value = v;
                return true;
            }
        }

        value = default;
        return false;
    }

    /// <summary>The bytes of this value alone (it can be paired with the same metadata as a standalone Variant).</summary>
    public byte[] ValueBytes() => _buffer.AsSpan(_offset, ByteSize()).ToArray();

    private int ByteSize()
    {
        switch (BasicType)
        {
            case 1:
                return 1 + ValueHeader;
            case 2:
            {
                var (count, _, offsetSize, _, offsetsStart, dataStart) = ObjectLayout();
                // Field values may be stored in any order; the last offset is not necessarily the end.
                var end = 0;
                for (var i = 0; i < count; i++)
                {
                    var off = (int)ReadUnsigned(_buffer, offsetsStart + (i * offsetSize), offsetSize);
                    end = Math.Max(end, off + new VariantValue(Metadata, _buffer, dataStart + off).ByteSize());
                }

                return dataStart - _offset + end;
            }

            case 3:
            {
                var (count, offsetSize, offsetsStart, dataStart) = ArrayLayout();
                return dataStart - _offset + (int)ReadUnsigned(_buffer, offsetsStart + (count * offsetSize), offsetSize);
            }
        }

        var span = _buffer.AsSpan(_offset + 1);
        return 1 + (Type switch
        {
            VariantType.Null or VariantType.BooleanTrue or VariantType.BooleanFalse => 0,
            VariantType.Int8 => 1,
            VariantType.Int16 => 2,
            VariantType.Int32 or VariantType.Date or VariantType.Float => 4,
            VariantType.Int64 or VariantType.Double or VariantType.TimestampTz or VariantType.TimestampNtz or VariantType.Time
                or VariantType.TimestampTzNanos or VariantType.TimestampNtzNanos => 8,
            VariantType.Decimal4 => 5,
            VariantType.Decimal8 => 9,
            VariantType.Decimal16 => 17,
            VariantType.Uuid => 16,
            VariantType.Binary or VariantType.String => 4 + BinaryPrimitives.ReadInt32LittleEndian(span),
            _ => throw new IcebergException($"Unknown variant type {Type}"),
        });
    }

    /// <summary>Converts to plain CLR values: dictionaries for objects, lists for arrays, primitives otherwise.</summary>
    public object? ToClr() => Type switch
    {
        VariantType.Object => Fields.ToDictionary(f => f.Key, f => f.Value.ToClr(), StringComparer.Ordinal),
        VariantType.Array => Elements.Select(e => e.ToClr()).ToList(),
        _ => GetPrimitive(),
    };

    public string ToJson()
    {
        var sb = new StringBuilder();
        WriteJson(sb);
        return sb.ToString();
    }

    private void WriteJson(StringBuilder sb)
    {
        switch (Type)
        {
            case VariantType.Object:
                sb.Append('{');
                var first = true;
                foreach (var (key, value) in Fields)
                {
                    sb.Append(first ? "" : ",").Append(JsonSerializer.Serialize(key, Json.JsonUtil.SerializerOptions)).Append(':');
                    value.WriteJson(sb);
                    first = false;
                }

                sb.Append('}');
                return;
            case VariantType.Array:
                sb.Append('[');
                for (var i = 0; i < Count; i++)
                {
                    sb.Append(i == 0 ? "" : ",");
                    this[i].WriteJson(sb);
                }

                sb.Append(']');
                return;
        }

        var v = GetPrimitive();
        sb.Append(Type switch
        {
            VariantType.Null => "null",
            VariantType.BooleanTrue => "true",
            VariantType.BooleanFalse => "false",
            VariantType.Float => ((float)v!).ToString("R", CultureInfo.InvariantCulture),
            VariantType.Double => ((double)v!).ToString("R", CultureInfo.InvariantCulture),
            VariantType.Decimal4 or VariantType.Decimal8 or VariantType.Decimal16 => v!.ToString(),
            VariantType.Int8 or VariantType.Int16 or VariantType.Int32 or VariantType.Int64 => Convert.ToString(v, CultureInfo.InvariantCulture),
            VariantType.Date => Quote(Values.DateFromDays((int)v!).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)),
            VariantType.Time => Quote(TimeOnly.FromTimeSpan(TimeSpan.FromTicks((long)v! * 10)).ToString("HH:mm:ss.ffffff", CultureInfo.InvariantCulture)),
            VariantType.TimestampTz => Quote(Values.TimestampFromMicros((long)v!).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'+00:00'", CultureInfo.InvariantCulture)),
            VariantType.TimestampNtz => Quote(Values.TimestampFromMicros((long)v!).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff", CultureInfo.InvariantCulture)),
            VariantType.TimestampTzNanos => Quote(SingleValueJson.FormatNanos((long)v!, utc: true)),
            VariantType.TimestampNtzNanos => Quote(SingleValueJson.FormatNanos((long)v!, utc: false)),
            VariantType.Binary => Quote(Convert.ToBase64String((byte[])v!)),
            VariantType.Uuid => Quote(((Guid)v!).ToString()),
            _ => JsonSerializer.Serialize((string)v!, Json.JsonUtil.SerializerOptions),
        });
    }

    private static string Quote(string s) => JsonSerializer.Serialize(s, Json.JsonUtil.SerializerOptions);

    internal static long ReadUnsigned(ReadOnlySpan<byte> bytes, int offset, int size)
    {
        long v = 0;
        for (var i = 0; i < size; i++)
        {
            v |= (long)bytes[offset + i] << (8 * i);
        }

        return v;
    }
}

/// <summary>Encodes CLR value trees into the Variant binary format.</summary>
public static class VariantEncoder
{
    public static Variant Encode(object? value)
    {
        var keys = new SortedSet<string>(StringComparer.Ordinal);
        CollectKeys(value, keys);
        var keyList = keys.ToList();
        var ids = keyList.Select((k, i) => (k, i)).ToDictionary(x => x.k, x => x.i, StringComparer.Ordinal);
        var output = new List<byte>();
        WriteValue(output, value, ids);
        return new Variant(VariantMetadata.Encode(keyList, sorted: true), [.. output]);
    }

    /// <summary>Encodes a value against existing metadata (all object keys must already be present).</summary>
    public static byte[] EncodeValue(object? value, VariantMetadata metadata)
    {
        var ids = metadata.Keys.Select((k, i) => (k, i)).GroupBy(x => x.k, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.First().i, StringComparer.Ordinal);
        var output = new List<byte>();
        WriteValue(output, value, ids);
        return [.. output];
    }

    private static void CollectKeys(object? value, SortedSet<string> keys)
    {
        switch (value)
        {
            case IDictionary<string, object?> map:
                foreach (var (k, v) in map)
                {
                    keys.Add(k);
                    CollectKeys(v, keys);
                }

                break;
            case VariantValue vv when vv.Type is VariantType.Object or VariantType.Array:
                CollectKeys(vv.ToClr(), keys);
                break;
            case string or byte[]:
                break;
            case IEnumerable list:
                foreach (var v in list)
                {
                    CollectKeys(v, keys);
                }

                break;
        }
    }

    internal static int MinBytes(long max) => max <= 0xFF ? 1 : max <= 0xFFFF ? 2 : max <= 0xFFFFFF ? 3 : 4;

    internal static void AppendUnsigned(List<byte> output, long value, int size)
    {
        for (var i = 0; i < size; i++)
        {
            output.Add((byte)(value >> (8 * i)));
        }
    }

    private static void Primitive(List<byte> output, VariantType type) => output.Add((byte)((int)type << 2));

    private static void AppendLE<T>(List<byte> output, T value, int size, Action<Span<byte>, T> write)
    {
        Span<byte> buf = stackalloc byte[16];
        write(buf, value);
        for (var i = 0; i < size; i++)
        {
            output.Add(buf[i]);
        }
    }

    private static void WriteValue(List<byte> output, object? value, Dictionary<string, int> ids)
    {
        switch (value)
        {
            case null:
                Primitive(output, VariantType.Null);
                return;
            case Variant v:
                WriteValue(output, v.Root.ToClrTyped(), ids);
                return;
            case VariantValue vv:
                WriteValue(output, vv.ToClrTyped(), ids);
                return;
            case VariantPrimitive p:
                WritePrimitive(output, p.Type, p.Value);
                return;
            case bool b:
                Primitive(output, b ? VariantType.BooleanTrue : VariantType.BooleanFalse);
                return;
            case sbyte sb:
                Primitive(output, VariantType.Int8);
                output.Add((byte)sb);
                return;
            case byte ub:
                WriteValue(output, (short)ub, ids);
                return;
            case short s:
                WritePrimitive(output, VariantType.Int16, s);
                return;
            case int i:
                WritePrimitive(output, VariantType.Int32, i);
                return;
            case long l:
                // Integers use the narrowest physical type that holds them.
                if (l is >= sbyte.MinValue and <= sbyte.MaxValue)
                {
                    WriteValue(output, (sbyte)l, ids);
                }
                else if (l is >= short.MinValue and <= short.MaxValue)
                {
                    WritePrimitive(output, VariantType.Int16, (short)l);
                }
                else if (l is >= int.MinValue and <= int.MaxValue)
                {
                    WritePrimitive(output, VariantType.Int32, (int)l);
                }
                else
                {
                    WritePrimitive(output, VariantType.Int64, l);
                }

                return;
            case float f:
                WritePrimitive(output, VariantType.Float, f);
                return;
            case double d:
                WritePrimitive(output, VariantType.Double, d);
                return;
            case decimal m:
                WriteValue(output, IcebergDecimal.FromDecimal(m), ids);
                return;
            case IcebergDecimal dec:
            {
                var digits = BigInteger.Abs(dec.Unscaled).ToString(CultureInfo.InvariantCulture).Length;
                WritePrimitive(output, digits <= 9 ? VariantType.Decimal4 : digits <= 18 ? VariantType.Decimal8 : VariantType.Decimal16, dec);
                return;
            }

            case string str:
            {
                var bytes = Encoding.UTF8.GetBytes(str);
                if (bytes.Length <= 63)
                {
                    output.Add((byte)((bytes.Length << 2) | 1));
                    output.AddRange(bytes);
                }
                else
                {
                    WritePrimitive(output, VariantType.String, str);
                }

                return;
            }

            case byte[] bin:
                WritePrimitive(output, VariantType.Binary, bin);
                return;
            case Guid g:
                WritePrimitive(output, VariantType.Uuid, g);
                return;
            case DateOnly date:
                WritePrimitive(output, VariantType.Date, Values.DaysFromDate(date));
                return;
            case DateTimeOffset dto:
                WritePrimitive(output, VariantType.TimestampTz, Values.MicrosFromTimestamp(dto));
                return;
            case DateTime dt:
                WritePrimitive(output, dt.Kind == DateTimeKind.Utc ? VariantType.TimestampTz : VariantType.TimestampNtz, Values.MicrosFromTimestamp(dt));
                return;
            case TimeOnly t:
                WritePrimitive(output, VariantType.Time, Values.MicrosFromTime(t));
                return;
            case IDictionary<string, object?> map:
                WriteObject(output, map, ids);
                return;
            case IEnumerable list:
                WriteArray(output, list.Cast<object?>().ToList(), ids);
                return;
            default:
                throw new NotSupportedException($"Cannot encode {value.GetType().Name} as a variant");
        }
    }

    private static void WritePrimitive(List<byte> output, VariantType type, object? value)
    {
        Primitive(output, type);
        switch (type)
        {
            case VariantType.Null or VariantType.BooleanTrue or VariantType.BooleanFalse:
                return;
            case VariantType.Int8:
                output.Add((byte)Convert.ToSByte(value, CultureInfo.InvariantCulture));
                return;
            case VariantType.Int16:
                AppendLE(output, Convert.ToInt16(value, CultureInfo.InvariantCulture), 2, BinaryPrimitives.WriteInt16LittleEndian);
                return;
            case VariantType.Int32 or VariantType.Date:
                AppendLE(output, Convert.ToInt32(value, CultureInfo.InvariantCulture), 4, BinaryPrimitives.WriteInt32LittleEndian);
                return;
            case VariantType.Int64 or VariantType.TimestampTz or VariantType.TimestampNtz or VariantType.Time
                or VariantType.TimestampTzNanos or VariantType.TimestampNtzNanos:
                AppendLE(output, Convert.ToInt64(value, CultureInfo.InvariantCulture), 8, BinaryPrimitives.WriteInt64LittleEndian);
                return;
            case VariantType.Float:
                AppendLE(output, Convert.ToSingle(value, CultureInfo.InvariantCulture), 4, BinaryPrimitives.WriteSingleLittleEndian);
                return;
            case VariantType.Double:
                AppendLE(output, Convert.ToDouble(value, CultureInfo.InvariantCulture), 8, BinaryPrimitives.WriteDoubleLittleEndian);
                return;
            case VariantType.Decimal4 or VariantType.Decimal8 or VariantType.Decimal16:
            {
                var dec = value is IcebergDecimal d ? d : IcebergDecimal.FromDecimal(Convert.ToDecimal(value, CultureInfo.InvariantCulture));
                output.Add((byte)dec.Scale);
                var size = type == VariantType.Decimal4 ? 4 : type == VariantType.Decimal8 ? 8 : 16;
                var bytes = dec.Unscaled.ToByteArray(isUnsigned: false, isBigEndian: false);
                var fill = dec.Unscaled.Sign < 0 ? (byte)0xFF : (byte)0;
                for (var i = 0; i < size; i++)
                {
                    output.Add(i < bytes.Length ? bytes[i] : fill);
                }

                return;
            }

            case VariantType.Binary or VariantType.String:
            {
                var bytes = value as byte[] ?? Encoding.UTF8.GetBytes((string)value!);
                AppendLE(output, bytes.Length, 4, BinaryPrimitives.WriteInt32LittleEndian);
                output.AddRange(bytes);
                return;
            }

            case VariantType.Uuid:
                output.AddRange(Values.UuidToBytes((Guid)value!));
                return;
            default:
                throw new NotSupportedException($"Cannot write variant primitive {type}");
        }
    }

    private static void WriteObject(List<byte> output, IDictionary<string, object?> map, Dictionary<string, int> ids)
    {
        // Fields are laid out in key order (byte-wise UTF-8 order equals ordinal code point order).
        var fields = map.OrderBy(kv => kv.Key, Comparer<string>.Create(Values.CompareStrings)).ToList();
        var values = new List<byte>();
        var offsets = new List<int>();
        foreach (var (_, v) in fields)
        {
            offsets.Add(values.Count);
            WriteValue(values, v, ids);
        }

        offsets.Add(values.Count);
        var maxId = fields.Count == 0 ? 0 : fields.Max(f => ids.TryGetValue(f.Key, out var id) ? id : throw new IcebergException($"Key '{f.Key}' missing from variant metadata"));
        var idSize = MinBytes(maxId);
        var offsetSize = MinBytes(values.Count);
        var isLarge = fields.Count > 255;
        output.Add((byte)(2 | ((((isLarge ? 1 : 0) << 4) | ((idSize - 1) << 2) | (offsetSize - 1)) << 2)));
        AppendUnsigned(output, fields.Count, isLarge ? 4 : 1);
        foreach (var (k, _) in fields)
        {
            AppendUnsigned(output, ids[k], idSize);
        }

        foreach (var o in offsets)
        {
            AppendUnsigned(output, o, offsetSize);
        }

        output.AddRange(values);
    }

    private static void WriteArray(List<byte> output, List<object?> items, Dictionary<string, int> ids)
    {
        var values = new List<byte>();
        var offsets = new List<int>();
        foreach (var item in items)
        {
            offsets.Add(values.Count);
            WriteValue(values, item, ids);
        }

        offsets.Add(values.Count);
        var offsetSize = MinBytes(values.Count);
        var isLarge = items.Count > 255;
        output.Add((byte)(3 | ((((isLarge ? 1 : 0) << 2) | (offsetSize - 1)) << 2)));
        AppendUnsigned(output, items.Count, isLarge ? 4 : 1);
        foreach (var o in offsets)
        {
            AppendUnsigned(output, o, offsetSize);
        }

        output.AddRange(values);
    }
}

internal static class VariantValueExtensions
{
    /// <summary>Like ToClr, but keeps exact physical types so re-encoding is lossless.</summary>
    public static object? ToClrTyped(this VariantValue value) => value.Type switch
    {
        VariantType.Object => value.Fields.ToDictionary(f => f.Key, f => f.Value.ToClrTyped(), StringComparer.Ordinal),
        VariantType.Array => value.Elements.Select(e => e.ToClrTyped()).ToList(),
        VariantType.Null or VariantType.BooleanTrue or VariantType.BooleanFalse or VariantType.String => value.GetPrimitive(),
        var t => new VariantPrimitive(t, value.GetPrimitive()),
    };
}
