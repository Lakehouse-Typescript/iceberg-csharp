using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using Iceberg.Orc.Proto;

namespace Iceberg.Orc;

/// <summary>
/// ORC's bloom filter (Hive/ORC <c>BloomFilter</c>/<c>BloomFilterUtf8</c>): Murmur3 64-bit hashes for bytes,
/// Thomas Wang's 64-bit mix for integers, and double hashing over a bit set whose size is a multiple of 64.
/// </summary>
internal sealed class OrcBloomFilter
{
    public const double DefaultFpp = 0.05;
    private const long NullHashCode = 2862933555777941757L;
    private readonly ulong[] _bits;

    public OrcBloomFilter(long expectedEntries, double fpp)
    {
        expectedEntries = Math.Max(expectedEntries, 1);
        if (fpp is <= 0.0 or >= 1.0)
        {
            throw new ArgumentOutOfRangeException(nameof(fpp), "Bloom filter false positive probability must be in (0, 1)");
        }

        var nb = (int)(-expectedEntries * Math.Log(fpp) / (Math.Log(2) * Math.Log(2)));
        var numBits = nb + (64 - (nb % 64));
        NumHashFunctions = Math.Max(1, (int)Math.Round((double)numBits / expectedEntries * Math.Log(2), MidpointRounding.AwayFromZero));
        _bits = new ulong[(numBits + 63) / 64];
    }

    public OrcBloomFilter(ulong[] bits, int numHashFunctions)
    {
        _bits = bits;
        NumHashFunctions = numHashFunctions;
    }

    public int NumHashFunctions { get; }
    private int NumBits => _bits.Length * 64;

    public static OrcBloomFilter? FromProto(BloomFilterProto proto)
    {
        if (proto.Legacy)
        {
            return null;
        }

        ulong[] bits;
        if (proto.Utf8Bitset is { } bytes)
        {
            bits = new ulong[bytes.Length / 8];
            for (var i = 0; i < bits.Length; i++)
            {
                bits[i] = BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(i * 8));
            }
        }
        else
        {
            bits = [.. proto.Bitset];
        }

        return bits.Length == 0 || proto.NumHashFunctions == 0 ? null : new OrcBloomFilter(bits, (int)proto.NumHashFunctions);
    }

    public BloomFilterProto ToProto()
    {
        var bytes = new byte[_bits.Length * 8];
        for (var i = 0; i < _bits.Length; i++)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(i * 8), _bits[i]);
        }

        return new BloomFilterProto { NumHashFunctions = (uint)NumHashFunctions, Utf8Bitset = bytes };
    }

    public void Reset() => Array.Clear(_bits);

    public void AddBytes(ReadOnlySpan<byte> value) => AddHash(Murmur3Hash64(value));

    public void AddLong(long value) => AddHash(LongHash(value));

    public void AddDouble(double value) => AddLong(BitConverter.DoubleToInt64Bits(value));

    public bool TestBytes(ReadOnlySpan<byte> value) => TestHash(Murmur3Hash64(value));

    public bool TestLong(long value) => TestHash(LongHash(value));

    public bool TestDouble(double value) => TestLong(BitConverter.DoubleToInt64Bits(value));

    public bool TestNull() => TestHash(NullHashCode);

    private void AddHash(long hash64)
    {
        var hash1 = (int)hash64;
        var hash2 = (int)((ulong)hash64 >> 32);
        for (var i = 1; i <= NumHashFunctions; i++)
        {
            var combined = unchecked(hash1 + (i * hash2));
            if (combined < 0)
            {
                combined = ~combined;
            }

            var pos = combined % NumBits;
            _bits[pos >> 6] |= 1UL << (pos & 63);
        }
    }

    private bool TestHash(long hash64)
    {
        var hash1 = (int)hash64;
        var hash2 = (int)((ulong)hash64 >> 32);
        for (var i = 1; i <= NumHashFunctions; i++)
        {
            var combined = unchecked(hash1 + (i * hash2));
            if (combined < 0)
            {
                combined = ~combined;
            }

            var pos = combined % NumBits;
            if ((_bits[pos >> 6] & (1UL << (pos & 63))) == 0)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Thomas Wang's 64-bit integer hash (arithmetic shifts, as in Java).</summary>
    internal static long LongHash(long key)
    {
        unchecked
        {
            key = ~key + (key << 21);
            key ^= key >> 24;
            key = key + (key << 3) + (key << 8);
            key ^= key >> 14;
            key = key + (key << 2) + (key << 4);
            key ^= key >> 28;
            key += key << 31;
            return key;
        }
    }

    /// <summary>Hive's Murmur3 64-bit variant (seed 104729).</summary>
    internal static long Murmur3Hash64(ReadOnlySpan<byte> data)
    {
        const ulong c1 = 0x87c37b91114253d5UL;
        const ulong c2 = 0x4cf5ad432745937fUL;
        const int r1 = 31;
        const int r2 = 27;
        const ulong m = 5;
        const ulong n1 = 0x52dce729;
        unchecked
        {
            ulong hash = 104729;
            var blocks = data.Length >> 3;
            for (var i = 0; i < blocks; i++)
            {
                var k = BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(i << 3, 8));
                k *= c1;
                k = BitOperations.RotateLeft(k, r1);
                k *= c2;
                hash ^= k;
                hash = (BitOperations.RotateLeft(hash, r2) * m) + n1;
            }

            ulong k1 = 0;
            var tail = blocks << 3;
            var remaining = data.Length - tail;
            for (var i = remaining - 1; i >= 0; i--)
            {
                k1 ^= (ulong)data[tail + i] << (8 * i);
            }

            if (remaining > 0)
            {
                k1 *= c1;
                k1 = BitOperations.RotateLeft(k1, r1);
                k1 *= c2;
                hash ^= k1;
            }

            hash ^= (ulong)data.Length;
            hash ^= hash >> 33;
            hash *= 0xff51afd7ed558ccdUL;
            hash ^= hash >> 33;
            hash *= 0xc4ceb9fe1a85ec53UL;
            hash ^= hash >> 33;
            return (long)hash;
        }
    }

    /// <summary>The string ORC Java hashes for a decimal (HiveDecimal.toString: no trailing fractional zeros).</summary>
    public static string DecimalKey(IcebergDecimal value)
    {
        var text = value.ToString();
        if (text.Contains('.', StringComparison.Ordinal))
        {
            text = text.TrimEnd('0').TrimEnd('.');
        }

        return text is "-0" or "" ? "0" : text;
    }

    public static byte[] Utf8(string value) => Encoding.UTF8.GetBytes(value);

    public static string Describe(OrcBloomFilter f) => string.Create(CultureInfo.InvariantCulture, $"m: {f.NumBits} k: {f.NumHashFunctions}");
}
