using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Iceberg.Parquet.Encodings;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Reading;

/// <summary>Decoded non-null values of one page (or a dictionary), stored by physical type.</summary>
internal sealed class PageValues
{
    public bool[]? Bools { get; init; }
    public int[]? Ints { get; init; }
    public long[]? Longs { get; init; }
    public float[]? Floats { get; init; }
    public double[]? Doubles { get; init; }

    /// <summary>BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY and INT96 values.</summary>
    public byte[][]? Binaries { get; init; }

    public int Count { get; init; }

    public static PageValues Decode(PhysicalType type, int typeLength, ParquetEncoding encoding, ReadOnlySpan<byte> data, int count, string column)
    {
        switch (encoding)
        {
            case ParquetEncoding.Plain:
                return DecodePlain(type, typeLength, data, count, column);
            case ParquetEncoding.Rle when type == PhysicalType.Boolean:
            {
                if (data.Length < 4)
                {
                    throw new ParquetException($"Truncated RLE boolean data in column {column}");
                }

                var length = BinaryPrimitives.ReadInt32LittleEndian(data);
                if (length < 0 || length > data.Length - 4)
                {
                    throw new ParquetException($"Invalid RLE boolean data length {length} in column {column}");
                }

                var ints = new int[count];
                RleBitPacked.Decode(data.Slice(4, length), 1, ints, $"RLE boolean data of column {column}");
                var bools = new bool[count];
                for (var i = 0; i < count; i++)
                {
                    bools[i] = ints[i] != 0;
                }

                return new PageValues { Bools = bools, Count = count };
            }

            case ParquetEncoding.DeltaBinaryPacked when type is PhysicalType.Int32 or PhysicalType.Int64:
            {
                var values = DeltaBinaryPacked.Decode(data, out _);
                if (values.Length < count)
                {
                    throw new ParquetException($"DELTA_BINARY_PACKED page of column {column} has {values.Length} values, expected {count}");
                }

                if (type == PhysicalType.Int32)
                {
                    var ints = new int[count];
                    for (var i = 0; i < count; i++)
                    {
                        ints[i] = unchecked((int)values[i]);
                    }

                    return new PageValues { Ints = ints, Count = count };
                }

                return new PageValues { Longs = values.Length == count ? values : values[..count], Count = count };
            }

            case ParquetEncoding.DeltaLengthByteArray when type == PhysicalType.ByteArray:
                return Binary(DeltaByteArrays.DecodeLengthByteArray(data, count, out _), count, column);
            case ParquetEncoding.DeltaByteArray when type is PhysicalType.ByteArray or PhysicalType.FixedLenByteArray:
                return Binary(DeltaByteArrays.DecodeByteArray(data, count), count, column);
            case ParquetEncoding.Alp when type == PhysicalType.Float:
                return new PageValues { Floats = Alp.DecodeFloats(data, count, column), Count = count };
            case ParquetEncoding.Alp when type == PhysicalType.Double:
                return new PageValues { Doubles = Alp.DecodeDoubles(data, count, column), Count = count };
            case ParquetEncoding.ByteStreamSplit:
            {
                var width = type switch
                {
                    PhysicalType.Int32 or PhysicalType.Float => 4,
                    PhysicalType.Int64 or PhysicalType.Double => 8,
                    PhysicalType.FixedLenByteArray => typeLength,
                    _ => throw new ParquetException($"BYTE_STREAM_SPLIT is not valid for {type} column {column}"),
                };
                var plain = ByteStreamSplit.Decode(data, count, width);
                return DecodePlain(type, typeLength, plain, count, column);
            }

            default:
                throw new ParquetException($"Unsupported encoding {encoding} for {type} column {column}");
        }
    }

    private static PageValues Binary(byte[][] values, int count, string column)
    {
        if (values.Length < count)
        {
            throw new ParquetException($"Page of column {column} has {values.Length} values, expected {count}");
        }

        return new PageValues { Binaries = values, Count = count };
    }

    public static PageValues DecodePlain(PhysicalType type, int typeLength, ReadOnlySpan<byte> data, int count, string column)
    {
        var available = data.Length;
        void Require(long bytes)
        {
            if (bytes > available)
            {
                throw new ParquetException($"Truncated PLAIN data in column {column}: need {bytes} bytes, have {available}");
            }
        }

        switch (type)
        {
            case PhysicalType.Boolean:
            {
                Require((count + 7) / 8);
                var bools = new bool[count];
                for (var i = 0; i < count; i++)
                {
                    bools[i] = ((data[i >> 3] >> (i & 7)) & 1) != 0;
                }

                return new PageValues { Bools = bools, Count = count };
            }

            case PhysicalType.Int32:
                Require(4L * count);
                return new PageValues { Ints = ReadArray<int>(data, count), Count = count };
            case PhysicalType.Int64:
                Require(8L * count);
                return new PageValues { Longs = ReadArray<long>(data, count), Count = count };
            case PhysicalType.Float:
                Require(4L * count);
                return new PageValues { Floats = ReadArray<float>(data, count), Count = count };
            case PhysicalType.Double:
                Require(8L * count);
                return new PageValues { Doubles = ReadArray<double>(data, count), Count = count };
            case PhysicalType.Int96 or PhysicalType.FixedLenByteArray:
            {
                var width = type == PhysicalType.Int96 ? 12 : typeLength;
                if (width <= 0 && count > 0)
                {
                    throw new ParquetException($"Column {column} has invalid fixed length {typeLength}");
                }

                Require((long)width * count);
                var values = new byte[count][];
                for (var i = 0; i < count; i++)
                {
                    values[i] = data.Slice(i * width, width).ToArray();
                }

                return new PageValues { Binaries = values, Count = count };
            }

            case PhysicalType.ByteArray:
            {
                var values = new byte[count][];
                var pos = 0;
                for (var i = 0; i < count; i++)
                {
                    if (pos + 4 > data.Length)
                    {
                        throw new ParquetException($"Truncated BYTE_ARRAY data in column {column}");
                    }

                    var length = BinaryPrimitives.ReadInt32LittleEndian(data[pos..]);
                    pos += 4;
                    if (length < 0 || pos + length > data.Length)
                    {
                        throw new ParquetException($"Corrupt BYTE_ARRAY length {length} in column {column}");
                    }

                    values[i] = data.Slice(pos, length).ToArray();
                    pos += length;
                }

                return new PageValues { Binaries = values, Count = count };
            }

            default:
                throw new ParquetException($"Unsupported physical type {type} in column {column}");
        }
    }

    private static T[] ReadArray<T>(ReadOnlySpan<byte> data, int count) where T : unmanaged
    {
        var size = System.Runtime.CompilerServices.Unsafe.SizeOf<T>();
        if (BitConverter.IsLittleEndian)
        {
            return MemoryMarshal.Cast<byte, T>(data[..(count * size)]).ToArray();
        }

        throw new PlatformNotSupportedException("Big-endian platforms are not supported");
    }
}

