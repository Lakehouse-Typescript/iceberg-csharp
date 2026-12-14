using System.Buffers.Binary;
using System.Numerics;
using Iceberg.Data;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Types;
using TextEncoding = System.Text.Encoding;

namespace Iceberg.Parquet.Reading;

/// <summary>Reads one physical value from a column and converts it to its Iceberg representation.</summary>
internal abstract class LeafConverter
{
    /// <summary>Whether converted dictionary entries may be shared between rows (immutable results).</summary>
    public bool Cacheable { get; init; } = true;

    public abstract object? Read(ColumnIterator it);

    public abstract object? FromDictionary(PageValues dictionary, int index);
}

internal sealed class BooleanConverter : LeafConverter
{
    private static readonly object True = true;
    private static readonly object False = false;

    public override object? Read(ColumnIterator it) => it.NextBoolean() ? True : False;
    public override object? FromDictionary(PageValues dictionary, int index) => dictionary.Bools![index] ? True : False;
}

internal sealed class Int32Converter(Func<int, object?> convert) : LeafConverter
{
    public override object? Read(ColumnIterator it) => convert(it.NextInt32());
    public override object? FromDictionary(PageValues dictionary, int index) => convert(dictionary.Ints![index]);
}

internal sealed class Int64Converter(Func<long, object?> convert) : LeafConverter
{
    public override object? Read(ColumnIterator it) => convert(it.NextInt64());
    public override object? FromDictionary(PageValues dictionary, int index) => convert(dictionary.Longs![index]);
}

internal sealed class FloatConverter(Func<float, object?> convert) : LeafConverter
{
    public override object? Read(ColumnIterator it) => convert(it.NextFloat());
    public override object? FromDictionary(PageValues dictionary, int index) => convert(dictionary.Floats![index]);
}

internal sealed class DoubleConverter(Func<double, object?> convert) : LeafConverter
{
    public override object? Read(ColumnIterator it) => convert(it.NextDouble());
    public override object? FromDictionary(PageValues dictionary, int index) => convert(dictionary.Doubles![index]);
}

internal sealed class BinaryConverter(Func<byte[], object?> convert) : LeafConverter
{
    public override object? Read(ColumnIterator it) => convert(it.NextBinary());
    public override object? FromDictionary(PageValues dictionary, int index) => convert(dictionary.Binaries![index]);
}

/// <summary>Raw bytes (fixed/binary/WKB); dictionary entries are copied so rows never share arrays.</summary>
internal sealed class BinaryCopyConverter : LeafConverter
{
    public BinaryCopyConverter()
    {
        Cacheable = false;
    }

    public override object? Read(ColumnIterator it)
    {
        var shared = it.IsDictionaryEncoded;
        var b = it.NextBinary();
        return shared ? b.Clone() : b;
    }

    public override object? FromDictionary(PageValues dictionary, int index) => dictionary.Binaries![index].Clone();
}

/// <summary>Consumes a value of any physical type and returns null (columns of Iceberg type unknown).</summary>
internal sealed class DiscardConverter : LeafConverter
{
    public override object? Read(ColumnIterator it)
    {
        it.SkipValue();
        return null;
    }

    public override object? FromDictionary(PageValues dictionary, int index) => null;
}

/// <summary>Builds converters from a Parquet leaf column to a projected Iceberg type.</summary>
internal static class Converters
{
    private const long JulianEpochDay = 2_440_588;
    private const long NanosPerDay = Values.MicrosPerDay * 1000;

    public static LeafConverter Create(SchemaNode leaf, IcebergType readType)
    {
        var physical = leaf.PhysicalType;
        var fileType = TypeMapping.InferPrimitive(leaf);
        ValidationException Mismatch() => new($"Cannot read Parquet column {leaf.Describe()} as {readType}");

        switch (readType.TypeId)
        {
            case TypeId.Boolean:
                return physical == PhysicalType.Boolean ? new BooleanConverter() : throw Mismatch();

            case TypeId.Int:
                return physical == PhysicalType.Int32 && fileType.TypeId is TypeId.Int or TypeId.Long or TypeId.Date
                    ? new Int32Converter(v => v)
                    : throw Mismatch();

            case TypeId.Long:
                if (physical == PhysicalType.Int32)
                {
                    if (fileType.TypeId == TypeId.Long)
                    {
                        // Unsigned 32-bit integers.
                        return new Int32Converter(v => (long)(uint)v);
                    }

                    return fileType.TypeId == TypeId.Int ? new Int32Converter(v => Projections.Promote(fileType, readType, v)) : throw Mismatch();
                }

                return physical == PhysicalType.Int64 && fileType.TypeId == TypeId.Long ? new Int64Converter(v => v) : throw Mismatch();

            case TypeId.Float:
                if (physical == PhysicalType.Float)
                {
                    return new FloatConverter(v => v);
                }

                return IsFloat16(leaf) ? new BinaryConverter(b => HalfToFloat(b)) : throw Mismatch();

            case TypeId.Double:
                return physical switch
                {
                    PhysicalType.Double => new DoubleConverter(v => v),
                    PhysicalType.Float => new FloatConverter(v => Projections.Promote(IcebergTypes.Float, readType, v)),
                    _ when IsFloat16(leaf) => new BinaryConverter(b => (double)HalfToFloat(b)),
                    _ => throw Mismatch(),
                };

            case TypeId.Decimal:
                return DecimalConverter(leaf, fileType, (DecimalType)readType) ?? throw Mismatch();

            case TypeId.Date:
                return physical == PhysicalType.Int32 && fileType.TypeId == TypeId.Date ? new Int32Converter(v => v) : throw Mismatch();

            case TypeId.Time:
            {
                if (fileType.TypeId != TypeId.Time)
                {
                    throw Mismatch();
                }

                var unit = UnitOf(leaf) ?? (physical == PhysicalType.Int32 ? TimeUnit.Millis : TimeUnit.Micros);
                return physical == PhysicalType.Int32
                    ? new Int32Converter(v => ToUnit(v, unit, TimeUnit.Micros))
                    : new Int64Converter(v => ToUnit(v, unit, TimeUnit.Micros));
            }

            case TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs:
            {
                var target = readType.TypeId is TypeId.TimestampNs or TypeId.TimestampTzNs ? TimeUnit.Nanos : TimeUnit.Micros;
                if (physical == PhysicalType.Int96)
                {
                    return new BinaryConverter(b => Int96(b, target));
                }

                if (physical == PhysicalType.FixedLenByteArray && leaf.TypeLength == 12 && leaf.Logical is { Kind: LogicalKind.Timestamp } flba)
                {
                    return new BinaryConverter(b => Timestamp96(b, flba.Unit, target, leaf));
                }

                if (physical == PhysicalType.Int32 && fileType.TypeId == TypeId.Date)
                {
                    return new Int32Converter(v => Projections.Promote(fileType, readType, v));
                }

                if (physical != PhysicalType.Int64 || fileType.TypeId is not (TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs or TypeId.Long))
                {
                    throw Mismatch();
                }

                var unit = UnitOf(leaf) ?? TimeUnit.Micros;
                return new Int64Converter(v => ToUnit(v, unit, target));
            }

            case TypeId.String:
                return physical is PhysicalType.ByteArray or PhysicalType.FixedLenByteArray
                    ? new BinaryConverter(DecodeString)
                    : throw Mismatch();

            case TypeId.Uuid:
                return physical is PhysicalType.ByteArray or PhysicalType.FixedLenByteArray && fileType.TypeId is TypeId.Uuid or TypeId.Fixed or TypeId.Binary
                    ? new BinaryConverter(b => b.Length == 16 ? Values.UuidFromBytes(b) : throw new ValidationException($"Invalid UUID of {b.Length} bytes in column {leaf.DottedPath}"))
                    : throw Mismatch();

            case TypeId.Fixed or TypeId.Binary or TypeId.Geometry or TypeId.Geography:
                return physical is PhysicalType.ByteArray or PhysicalType.FixedLenByteArray && fileType.TypeId is not TypeId.Decimal
                    ? new BinaryCopyConverter()
                    : throw Mismatch();

            case TypeId.Unknown:
                return new DiscardConverter();

            default:
                throw Mismatch();
        }
    }

    /// <summary>
    /// A string value: a <see cref="string"/>, or a <see cref="Utf8String"/> (the UTF-8 bytes) when it is longer
    /// than .NET's maximum string length.
    /// </summary>
    private static object DecodeString(byte[] utf8) => Utf8String.FromUtf8(utf8);

    private static LeafConverter? DecimalConverter(SchemaNode leaf, IcebergType fileType, DecimalType readType)
    {
        var fileScale = fileType is DecimalType fd ? fd.Scale : 0;
        if (fileType.TypeId is not (TypeId.Decimal or TypeId.Int or TypeId.Long))
        {
            return null;
        }

        var sourceType = fileType as DecimalType ?? new DecimalType(fileType.TypeId == TypeId.Int ? 10 : 19, 0);
        object Finish(IcebergDecimal d) => d.Scale == readType.Scale ? d : Projections.Promote(sourceType, readType, d)!;

        return leaf.PhysicalType switch
        {
            PhysicalType.Int32 => new Int32Converter(v => Finish(new IcebergDecimal(v, fileScale))),
            PhysicalType.Int64 => new Int64Converter(v => Finish(new IcebergDecimal(v, fileScale))),
            PhysicalType.ByteArray or PhysicalType.FixedLenByteArray when fileType is DecimalType =>
                new BinaryConverter(b => Finish(new IcebergDecimal(b.Length == 0 ? BigInteger.Zero : new BigInteger(b, isUnsigned: false, isBigEndian: true), fileScale))),
            _ => null,
        };
    }

    private static bool IsFloat16(SchemaNode leaf) =>
        leaf.PhysicalType == PhysicalType.FixedLenByteArray && leaf.TypeLength == 2 && leaf.Logical?.Kind == LogicalKind.Float16;

    private static float HalfToFloat(byte[] b) => (float)BitConverter.UInt16BitsToHalf(BinaryPrimitives.ReadUInt16LittleEndian(b));

    public static TimeUnit? UnitOf(SchemaNode leaf)
    {
        if (leaf.Logical is { Kind: LogicalKind.Time or LogicalKind.Timestamp } l)
        {
            return l.Unit;
        }

        return leaf.Converted switch
        {
            ConvertedType.TimeMillis or ConvertedType.TimestampMillis => TimeUnit.Millis,
            ConvertedType.TimeMicros or ConvertedType.TimestampMicros => TimeUnit.Micros,
            _ => null,
        };
    }

    public static long ToUnit(long value, TimeUnit from, TimeUnit to) => (from, to) switch
    {
        _ when from == to => value,
        (TimeUnit.Millis, TimeUnit.Micros) => checked(value * 1000),
        (TimeUnit.Millis, TimeUnit.Nanos) => checked(value * 1_000_000),
        (TimeUnit.Micros, TimeUnit.Nanos) => checked(value * 1000),
        (TimeUnit.Micros, TimeUnit.Millis) => Values.FloorDiv(value, 1000),
        (TimeUnit.Nanos, TimeUnit.Micros) => Values.FloorDiv(value, 1000),
        (TimeUnit.Nanos, TimeUnit.Millis) => Values.FloorDiv(value, 1_000_000),
        _ => value,
    };

    /// <summary>
    /// <c>FIXED_LEN_BYTE_ARRAY(12)</c> timestamps: a little-endian two's-complement 96-bit count of
    /// <paramref name="unit"/> since the epoch. Conversion to a coarser unit floors; values outside the 64-bit range
    /// of the target unit are rejected.
    /// </summary>
    public static long Timestamp96(byte[] b, TimeUnit unit, TimeUnit target, SchemaNode leaf)
    {
        if (b.Length != 12)
        {
            throw new ParquetException($"Invalid 12-byte timestamp of {b.Length} bytes in column {leaf.DottedPath}");
        }

        var value = new BigInteger(b, isUnsigned: false, isBigEndian: false);
        BigInteger Scale(BigInteger v, long factor, bool multiply)
        {
            if (multiply)
            {
                return v * factor;
            }

            var q = BigInteger.DivRem(v, factor, out var r);
            return r.Sign < 0 ? q - 1 : q;
        }

        var scaled = (unit, target) switch
        {
            _ when unit == target => value,
            (TimeUnit.Millis, TimeUnit.Micros) => Scale(value, 1000, true),
            (TimeUnit.Millis, TimeUnit.Nanos) => Scale(value, 1_000_000, true),
            (TimeUnit.Micros, TimeUnit.Nanos) => Scale(value, 1000, true),
            (TimeUnit.Nanos, TimeUnit.Micros) => Scale(value, 1000, false),
            _ => throw new ParquetException($"Unsupported timestamp unit conversion {unit} to {target} in column {leaf.DottedPath}"),
        };
        if (scaled < long.MinValue || scaled > long.MaxValue)
        {
            throw new ParquetException($"Timestamp {value} ({unit}) in column {leaf.DottedPath} is outside the 64-bit range of {target}");
        }

        return (long)scaled;
    }

    /// <summary>Legacy INT96 timestamps: 8 bytes of nanoseconds in the day, then the Julian day number.</summary>
    public static long Int96(byte[] b, TimeUnit target)
    {
        if (b.Length != 12)
        {
            throw new ParquetException($"Invalid INT96 value of {b.Length} bytes");
        }

        var nanosOfDay = BinaryPrimitives.ReadInt64LittleEndian(b);
        var julianDay = BinaryPrimitives.ReadInt32LittleEndian(b.AsSpan(8));
        var days = julianDay - JulianEpochDay;

        // Writers (e.g. Spark) produce out-of-range days with 64-bit wrap-around; readers must wrap the same way.
        return unchecked(target == TimeUnit.Nanos
            ? (days * NanosPerDay) + nanosOfDay
            : (days * Values.MicrosPerDay) + Values.FloorDiv(nanosOfDay, 1000));
    }
}
