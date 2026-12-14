using System.Buffers.Binary;
using System.Text;

namespace Iceberg.Parquet.Reading;

/// <summary>
/// Validates Variant metadata and values (VariantEncoding.md) before they are handed out or parsed, so malformed
/// data (out-of-range sizes, offsets and field ids, unknown types, unsupported versions, excessive nesting) is
/// rejected instead of being read out of bounds. All size arithmetic is done in 64 bits.
/// </summary>
internal static class VariantValidator
{
    /// <summary>Nesting deeper than this is rejected (as Parquet's Java variant parser does).</summary>
    public const int MaxDepth = 500;

    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    public static void Validate(ReadOnlySpan<byte> metadata, ReadOnlySpan<byte> value)
    {
        var dictionarySize = ValidateMetadata(metadata);
        var size = ValidateValue(value, dictionarySize, 0);
        if (size != value.Length)
        {
            throw Invalid($"the value has {value.Length - size} trailing bytes");
        }
    }

    private static ParquetException Invalid(string message) => new($"Invalid variant: {message}");

    private static long ReadUnsigned(ReadOnlySpan<byte> bytes, long offset, int size)
    {
        long v = 0;
        for (var i = 0; i < size; i++)
        {
            v |= (long)bytes[(int)offset + i] << (8 * i);
        }

        return v;
    }

    /// <summary>Validates the metadata and returns its dictionary size.</summary>
    public static long ValidateMetadata(ReadOnlySpan<byte> metadata)
    {
        if (metadata.Length < 1)
        {
            throw Invalid("empty metadata");
        }

        var header = metadata[0];
        if ((header & 0x0F) != 1)
        {
            throw Invalid($"unsupported metadata version {header & 0x0F}");
        }

        var offsetSize = ((header >> 6) & 3) + 1;
        if (metadata.Length < 1 + offsetSize)
        {
            throw Invalid("metadata is too short for its dictionary size");
        }

        var dictionarySize = ReadUnsigned(metadata, 1, offsetSize);
        var stringsStart = 1 + (offsetSize * (dictionarySize + 2));
        if (stringsStart > metadata.Length)
        {
            throw Invalid($"the dictionary declares {dictionarySize} keys, more than the metadata holds");
        }

        var available = metadata.Length - stringsStart;
        long previous = 0;
        for (long i = 0; i <= dictionarySize; i++)
        {
            var offset = ReadUnsigned(metadata, 1 + (offsetSize * (i + 1)), offsetSize);
            if ((i == 0 && offset != 0) || offset < previous || offset > available)
            {
                throw Invalid($"dictionary offset {i} ({offset}) is out of range");
            }

            if (i > 0)
            {
                Utf8(metadata.Slice((int)(stringsStart + previous), (int)(offset - previous)), "dictionary key");
            }

            previous = offset;
        }

        return dictionarySize;
    }

    private static void Utf8(ReadOnlySpan<byte> bytes, string what)
    {
        try
        {
            StrictUtf8.GetCharCount(bytes);
        }
        catch (DecoderFallbackException)
        {
            throw Invalid($"{what} is not valid UTF-8");
        }
    }

    /// <summary>Validates the value at the start of <paramref name="value"/> and returns its size in bytes.</summary>
    public static long ValidateValue(ReadOnlySpan<byte> value, long dictionarySize, int depth)
    {
        if (depth > MaxDepth)
        {
            throw Invalid($"values are nested more than {MaxDepth} levels deep");
        }

        if (value.Length < 1)
        {
            throw Invalid("a value is empty");
        }

        var basic = value[0] & 3;
        var header = value[0] >> 2;
        switch (basic)
        {
            case 0:
                return 1 + PrimitiveSize(value, header);
            case 1:
                if (1 + header > value.Length)
                {
                    throw Invalid($"a short string of {header} bytes exceeds its buffer");
                }

                Utf8(value.Slice(1, header), "a string");
                return 1 + header;
            case 2:
                return ObjectSize(value, header, dictionarySize, depth);
            default:
                return ArraySize(value, header, dictionarySize, depth);
        }
    }

    private static long PrimitiveSize(ReadOnlySpan<byte> value, int type)
    {
        long size = type switch
        {
            0 or 1 or 2 => 0,
            3 => 1,
            4 => 2,
            5 or 11 or 14 => 4,
            6 or 7 or 12 or 13 or 17 or 18 or 19 => 8,
            8 => 5,
            9 => 9,
            10 => 17,
            20 => 16,
            15 or 16 => -1,
            _ => throw Invalid($"unknown primitive type {type}"),
        };
        if (size < 0)
        {
            if (value.Length < 5)
            {
                throw Invalid("a binary or string value is truncated before its length");
            }

            var length = BinaryPrimitives.ReadInt32LittleEndian(value[1..]);
            if (length < 0 || 5L + length > value.Length)
            {
                throw Invalid($"a binary or string value of {length} bytes exceeds its buffer");
            }

            if (type == 16)
            {
                Utf8(value.Slice(5, length), "a string");
            }

            return 4L + length;
        }

        if (1 + size > value.Length)
        {
            throw Invalid($"a primitive of type {type} is truncated");
        }

        if (type is 8 or 9 or 10 && value[1] > 38)
        {
            throw Invalid($"decimal scale {value[1]} exceeds 38");
        }

        return size;
    }

    private static long ObjectSize(ReadOnlySpan<byte> value, int header, long dictionarySize, int depth)
    {
        var countSize = ((header >> 4) & 1) == 1 ? 4 : 1;
        var idSize = ((header >> 2) & 3) + 1;
        var offsetSize = (header & 3) + 1;
        if (1 + countSize > value.Length)
        {
            throw Invalid("an object is truncated before its field count");
        }

        var count = ReadUnsigned(value, 1, countSize);
        var idsStart = 1L + countSize;
        var offsetsStart = idsStart + (count * idSize);
        var dataStart = offsetsStart + ((count + 1) * offsetSize);
        if (dataStart > value.Length)
        {
            throw Invalid($"an object declares {count} fields, more than its buffer holds");
        }

        var dataSize = ReadUnsigned(value, offsetsStart + (count * offsetSize), offsetSize);
        if (dataStart + dataSize > value.Length)
        {
            throw Invalid("an object's data exceeds its buffer");
        }

        var data = value.Slice((int)dataStart, (int)dataSize);
        var seenIds = count > 1 ? new HashSet<long>() : null;
        var seenOffsets = count > 1 ? new HashSet<long>() : null;
        for (long i = 0; i < count; i++)
        {
            var id = ReadUnsigned(value, idsStart + (i * idSize), idSize);
            if (id >= dictionarySize)
            {
                throw Invalid($"field id {id} is outside the dictionary of {dictionarySize} keys");
            }

            if (seenIds is not null && !seenIds.Add(id))
            {
                throw Invalid($"field id {id} appears twice in an object");
            }

            var offset = ReadUnsigned(value, offsetsStart + (i * offsetSize), offsetSize);
            if (offset >= dataSize)
            {
                throw Invalid($"field offset {offset} is outside the object's {dataSize} bytes");
            }

            if (seenOffsets is not null && !seenOffsets.Add(offset))
            {
                throw Invalid($"two fields share the value at offset {offset}");
            }

            var childSize = ValidateValue(data[(int)offset..], dictionarySize, depth + 1);
            if (offset + childSize > dataSize)
            {
                throw Invalid("a field value runs past the object's data");
            }
        }

        return dataStart + dataSize;
    }

    private static long ArraySize(ReadOnlySpan<byte> value, int header, long dictionarySize, int depth)
    {
        var countSize = ((header >> 2) & 1) == 1 ? 4 : 1;
        var offsetSize = (header & 3) + 1;
        if (1 + countSize > value.Length)
        {
            throw Invalid("an array is truncated before its element count");
        }

        var count = ReadUnsigned(value, 1, countSize);
        var offsetsStart = 1L + countSize;
        var dataStart = offsetsStart + ((count + 1) * offsetSize);
        if (dataStart > value.Length)
        {
            throw Invalid($"an array declares {count} elements, more than its buffer holds");
        }

        var dataSize = ReadUnsigned(value, offsetsStart + (count * offsetSize), offsetSize);
        if (dataStart + dataSize > value.Length)
        {
            throw Invalid("an array's data exceeds its buffer");
        }

        var data = value.Slice((int)dataStart, (int)dataSize);
        var previous = ReadUnsigned(value, offsetsStart, offsetSize);
        if (previous != 0)
        {
            throw Invalid("an array's first element offset is not 0");
        }

        for (long i = 0; i < count; i++)
        {
            var next = ReadUnsigned(value, offsetsStart + ((i + 1) * offsetSize), offsetSize);
            if (next < previous || next > dataSize)
            {
                throw Invalid($"array element offset {next} is out of range");
            }

            if (next == previous)
            {
                throw Invalid("an array element is empty");
            }

            var childSize = ValidateValue(data[(int)previous..(int)next], dictionarySize, depth + 1);
            if (childSize != next - previous)
            {
                throw Invalid("an array element's size does not match its offsets");
            }

            previous = next;
        }

        return dataStart + dataSize;
    }
}
