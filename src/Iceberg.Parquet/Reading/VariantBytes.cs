using System.Buffers.Binary;
using System.Numerics;
using Iceberg.Parquet.Encodings;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Variants;

namespace Iceberg.Parquet.Reading;

/// <summary>Low-level encoders for Variant values, used to rebuild shredded variants.</summary>
internal static class VariantBytes
{
    public static readonly byte[] Null = [0];

    private static byte Header(VariantType type) => (byte)((int)type << 2);

    public static byte[] Boolean(bool value) => [Header(value ? VariantType.BooleanTrue : VariantType.BooleanFalse)];

    public static byte[] Int8(int value) => [Header(VariantType.Int8), (byte)(sbyte)value];

    public static byte[] Int16(int value)
    {
        var b = new byte[3];
        b[0] = Header(VariantType.Int16);
        BinaryPrimitives.WriteInt16LittleEndian(b.AsSpan(1), (short)value);
        return b;
    }

    public static byte[] Int32(VariantType type, int value)
    {
        var b = new byte[5];
        b[0] = Header(type);
        BinaryPrimitives.WriteInt32LittleEndian(b.AsSpan(1), value);
        return b;
    }

    public static byte[] Int64(VariantType type, long value)
    {
        var b = new byte[9];
        b[0] = Header(type);
        BinaryPrimitives.WriteInt64LittleEndian(b.AsSpan(1), value);
        return b;
    }

    public static byte[] Float(float value)
    {
        var b = new byte[5];
        b[0] = Header(VariantType.Float);
        BinaryPrimitives.WriteSingleLittleEndian(b.AsSpan(1), value);
        return b;
    }

    public static byte[] Double(double value)
    {
        var b = new byte[9];
        b[0] = Header(VariantType.Double);
        BinaryPrimitives.WriteDoubleLittleEndian(b.AsSpan(1), value);
        return b;
    }

    public static byte[] Decimal(VariantType type, int scale, BigInteger unscaled)
    {
        var size = type switch
        {
            VariantType.Decimal4 => 4,
            VariantType.Decimal8 => 8,
            _ => 16,
        };
        var b = new byte[2 + size];
        b[0] = Header(type);
        b[1] = (byte)scale;
        var bytes = unscaled.ToByteArray(isUnsigned: false, isBigEndian: false);
        if (bytes.Length > size)
        {
            throw new ParquetException($"Decimal value {unscaled} does not fit in a variant {type}");
        }

        var fill = unscaled.Sign < 0 ? (byte)0xFF : (byte)0;
        for (var i = 0; i < size; i++)
        {
            b[2 + i] = i < bytes.Length ? bytes[i] : fill;
        }

        return b;
    }

    public static byte[] String(byte[] utf8)
    {
        if (utf8.Length <= 63)
        {
            var s = new byte[1 + utf8.Length];
            s[0] = (byte)((utf8.Length << 2) | 1);
            utf8.CopyTo(s, 1);
            return s;
        }

        return LengthPrefixed(VariantType.String, utf8);
    }

    public static byte[] Binary(byte[] value) => LengthPrefixed(VariantType.Binary, value);

    public static byte[] Uuid(byte[] bigEndian)
    {
        var b = new byte[17];
        b[0] = Header(VariantType.Uuid);
        bigEndian.CopyTo(b, 1);
        return b;
    }

    private static byte[] LengthPrefixed(VariantType type, byte[] value)
    {
        var b = new byte[5 + value.Length];
        b[0] = Header(type);
        BinaryPrimitives.WriteInt32LittleEndian(b.AsSpan(1), value.Length);
        value.CopyTo(b, 5);
        return b;
    }

    private static int MinBytes(long max) => max <= 0xFF ? 1 : max <= 0xFFFF ? 2 : max <= 0xFFFFFF ? 3 : 4;

    private static void WriteUnsigned(ByteBuffer output, long value, int size)
    {
        for (var i = 0; i < size; i++)
        {
            output.WriteByte((byte)(value >> (8 * i)));
        }
    }

    /// <summary>Encodes an object; <paramref name="fields"/> must be sorted by name (UTF-8 byte order).</summary>
    public static byte[] Object(IReadOnlyList<(int Id, byte[] Value)> fields)
    {
        var dataSize = fields.Sum(f => (long)f.Value.Length);
        var maxId = fields.Count == 0 ? 0 : fields.Max(f => f.Id);
        var idSize = MinBytes(maxId);
        var offsetSize = MinBytes(dataSize);
        var isLarge = fields.Count > 255;
        var output = new ByteBuffer((int)Math.Min(int.MaxValue, dataSize + 16 + (fields.Count * (idSize + offsetSize))));
        output.WriteByte((byte)(2 | ((((isLarge ? 1 : 0) << 4) | ((idSize - 1) << 2) | (offsetSize - 1)) << 2)));
        WriteUnsigned(output, fields.Count, isLarge ? 4 : 1);
        foreach (var f in fields)
        {
            WriteUnsigned(output, f.Id, idSize);
        }

        long offset = 0;
        foreach (var f in fields)
        {
            WriteUnsigned(output, offset, offsetSize);
            offset += f.Value.Length;
        }

        WriteUnsigned(output, offset, offsetSize);
        foreach (var f in fields)
        {
            output.Write(f.Value);
        }

        return output.ToArray();
    }

    public static byte[] Array(IReadOnlyList<byte[]> elements)
    {
        var dataSize = elements.Sum(e => (long)e.Length);
        var offsetSize = MinBytes(dataSize);
        var isLarge = elements.Count > 255;
        var output = new ByteBuffer((int)Math.Min(int.MaxValue, dataSize + 16 + (elements.Count * offsetSize)));
        output.WriteByte((byte)(3 | ((((isLarge ? 1 : 0) << 2) | (offsetSize - 1)) << 2)));
        WriteUnsigned(output, elements.Count, isLarge ? 4 : 1);
        long offset = 0;
        foreach (var e in elements)
        {
            WriteUnsigned(output, offset, offsetSize);
            offset += e.Length;
        }

        WriteUnsigned(output, offset, offsetSize);
        foreach (var e in elements)
        {
            output.Write(e);
        }

        return output.ToArray();
    }

    /// <summary>
    /// Builds the converter for a shredded <c>typed_value</c> leaf: the Parquet value becomes the
    /// encoded Variant value of the matching Variant primitive type (VariantShredding.md).
    /// </summary>
    public static LeafConverter ShreddedPrimitive(SchemaNode leaf)
    {
        var logical = leaf.Logical;
        ParquetException Unsupported() => new($"Unsupported shredded value type: {Describe(leaf)}");

        if (leaf.Decimal is { } dec)
        {
            return leaf.PhysicalType switch
            {
                PhysicalType.Int32 => new Int32Converter(v => Decimal(VariantType.Decimal4, dec.Scale, v)),
                PhysicalType.Int64 => new Int64Converter(v => Decimal(VariantType.Decimal8, dec.Scale, v)),
                PhysicalType.ByteArray or PhysicalType.FixedLenByteArray => new BinaryConverter(b =>
                    Decimal(VariantType.Decimal16, dec.Scale, b.Length == 0 ? BigInteger.Zero : new BigInteger(b, isUnsigned: false, isBigEndian: true))),
                _ => throw Unsupported(),
            };
        }

        switch (leaf.PhysicalType)
        {
            case PhysicalType.Boolean:
                return new BooleanVariantConverter();
            case PhysicalType.Int32:
                if (logical is { Kind: LogicalKind.Integer } i)
                {
                    if (!i.IsSigned)
                    {
                        throw Unsupported();
                    }

                    return i.BitWidth switch
                    {
                        8 => new Int32Converter(v => Int8(v)),
                        16 => new Int32Converter(v => Int16(v)),
                        32 => new Int32Converter(v => Int32(VariantType.Int32, v)),
                        _ => throw Unsupported(),
                    };
                }

                if (logical?.Kind == LogicalKind.Date)
                {
                    return new Int32Converter(v => Int32(VariantType.Date, v));
                }

                if (logical is not null || leaf.Converted is not null and not ConvertedType.Int32)
                {
                    return leaf.Converted switch
                    {
                        ConvertedType.Int8 => new Int32Converter(v => Int8(v)),
                        ConvertedType.Int16 => new Int32Converter(v => Int16(v)),
                        ConvertedType.Date => new Int32Converter(v => Int32(VariantType.Date, v)),
                        _ => throw Unsupported(),
                    };
                }

                return new Int32Converter(v => Int32(VariantType.Int32, v));
            case PhysicalType.Int64:
                switch (logical)
                {
                    case null when leaf.Converted is null or ConvertedType.Int64:
                    case { Kind: LogicalKind.Integer, IsSigned: true, BitWidth: 64 }:
                        return new Int64Converter(v => Int64(VariantType.Int64, v));
                    case { Kind: LogicalKind.Time, Unit: TimeUnit.Micros, IsAdjustedToUtc: false }:
                        return new Int64Converter(v => Int64(VariantType.Time, v));
                    case { Kind: LogicalKind.Timestamp, Unit: TimeUnit.Micros }:
                        return new Int64Converter(v => Int64(logical.IsAdjustedToUtc ? VariantType.TimestampTz : VariantType.TimestampNtz, v));
                    case { Kind: LogicalKind.Timestamp, Unit: TimeUnit.Nanos }:
                        return new Int64Converter(v => Int64(logical.IsAdjustedToUtc ? VariantType.TimestampTzNanos : VariantType.TimestampNtzNanos, v));
                    default:
                        throw Unsupported();
                }

            case PhysicalType.Float when logical is null:
                return new FloatConverter(v => Float(v));
            case PhysicalType.Double when logical is null:
                return new DoubleConverter(v => Double(v));
            case PhysicalType.ByteArray:
                if (logical?.Kind == LogicalKind.String || leaf.Converted == ConvertedType.Utf8)
                {
                    return new BinaryConverter(String);
                }

                return logical is null && leaf.Converted is null ? new BinaryConverter(Binary) : throw Unsupported();
            case PhysicalType.FixedLenByteArray when logical?.Kind == LogicalKind.Uuid && leaf.TypeLength == 16:
                return new BinaryConverter(Uuid);
            default:
                throw Unsupported();
        }
    }

    private static string Describe(SchemaNode leaf)
    {
        if (leaf.Logical is { } l)
        {
            return l.ToString();
        }

        var physical = leaf.Element.Type?.ToString().ToLowerInvariant() ?? "group";
        if (leaf.Element.Type == PhysicalType.FixedLenByteArray)
        {
            physical = $"fixed_len_byte_array({leaf.TypeLength})";
        }

        return leaf.Converted is { } c ? $"{physical} ({c})" : physical;
    }

    private sealed class BooleanVariantConverter : LeafConverter
    {
        private static readonly byte[] True = Boolean(true);
        private static readonly byte[] False = Boolean(false);

        public override object? Read(ColumnIterator it) => it.NextBoolean() ? True : False;
        public override object? FromDictionary(PageValues dictionary, int index) => dictionary.Bools![index] ? True : False;
    }
}
