using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using Iceberg.Types;

namespace Iceberg.Transforms;

/// <summary>32-bit Murmur3 (x86 variant, seed 0), as required by the Iceberg bucket transform.</summary>
public static class Murmur3
{
    private const uint C1 = 0xcc9e2d51;
    private const uint C2 = 0x1b873593;

    public static int Hash(ReadOnlySpan<byte> data)
    {
        uint h1 = 0;
        var blocks = data.Length / 4;
        for (var i = 0; i < blocks; i++)
        {
            var k1 = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(i * 4, 4));
            h1 ^= MixK1(k1);
            h1 = BitOperations.RotateLeft(h1, 13);
            h1 = (h1 * 5) + 0xe6546b64;
        }

        var tail = data[(blocks * 4)..];
        uint t = 0;
        switch (tail.Length)
        {
            case 3:
                t ^= (uint)tail[2] << 16;
                goto case 2;
            case 2:
                t ^= (uint)tail[1] << 8;
                goto case 1;
            case 1:
                t ^= tail[0];
                h1 ^= MixK1(t);
                break;
        }

        h1 ^= (uint)data.Length;
        h1 ^= h1 >> 16;
        h1 *= 0x85ebca6b;
        h1 ^= h1 >> 13;
        h1 *= 0xc2b2ae35;
        h1 ^= h1 >> 16;
        return unchecked((int)h1);
    }

    private static uint MixK1(uint k1)
    {
        k1 *= C1;
        k1 = BitOperations.RotateLeft(k1, 15);
        return k1 * C2;
    }

    public static int HashLong(long value)
    {
        Span<byte> buf = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(buf, value);
        return Hash(buf);
    }

    /// <summary>Hashes a value of the given Iceberg type per the spec's "32-bit hash requirements".</summary>
    public static int HashValue(IcebergType type, object value)
    {
        switch (type.TypeId)
        {
            case TypeId.Int or TypeId.Date:
                return HashLong((int)value);
            case TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz:
                return HashLong((long)value);
            case TypeId.TimestampNs or TypeId.TimestampTzNs:
                // Nanosecond timestamps hash identically to the microsecond value they truncate to.
                return HashLong(Values.FloorDiv((long)value, 1000L));
            case TypeId.Float:
                return HashDouble((float)value);
            case TypeId.Double:
                return HashDouble((double)value);
            case TypeId.String:
                return Hash(Utf8String.GetBytes(value));
            case TypeId.Uuid:
                return Hash(Values.UuidToBytes((Guid)value));
            case TypeId.Fixed or TypeId.Binary:
                return Hash((byte[])value);
            case TypeId.Decimal:
                return Hash(((IcebergDecimal)value).Unscaled.ToByteArray(isUnsigned: false, isBigEndian: true));
            default:
                throw new NotSupportedException($"Cannot hash values of type {type}");
        }
    }

    private static int HashDouble(double value)
    {
        // -0.0 and 0.0 hash the same; all NaNs use the canonical NaN bit pattern.
        if (value == 0.0)
        {
            value = 0.0;
        }

        return HashLong(double.IsNaN(value) ? 0x7ff8000000000000L : BitConverter.DoubleToInt64Bits(value));
    }
}
