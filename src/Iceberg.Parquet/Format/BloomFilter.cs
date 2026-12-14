using System.Buffers.Binary;
using System.Numerics;

namespace Iceberg.Parquet.Format;

/// <summary>XXH64 (seed 0 by default), the hash of Parquet bloom filters.</summary>
internal static class XxHash64
{
    private const ulong P1 = 0x9E3779B185EBCA87UL;
    private const ulong P2 = 0xC2B2AE3D27D4EB4FUL;
    private const ulong P3 = 0x165667B19E3779F9UL;
    private const ulong P4 = 0x85EBCA77C2B2AE63UL;
    private const ulong P5 = 0x27D4EB2F165667C5UL;

    public static ulong Hash(ReadOnlySpan<byte> data, ulong seed = 0)
    {
        var length = data.Length;
        ulong h;
        var p = 0;
        if (length >= 32)
        {
            var v1 = unchecked(seed + P1 + P2);
            var v2 = unchecked(seed + P2);
            var v3 = seed;
            var v4 = unchecked(seed - P1);
            for (; p + 32 <= length; p += 32)
            {
                v1 = Round(v1, BinaryPrimitives.ReadUInt64LittleEndian(data[p..]));
                v2 = Round(v2, BinaryPrimitives.ReadUInt64LittleEndian(data[(p + 8)..]));
                v3 = Round(v3, BinaryPrimitives.ReadUInt64LittleEndian(data[(p + 16)..]));
                v4 = Round(v4, BinaryPrimitives.ReadUInt64LittleEndian(data[(p + 24)..]));
            }

            h = unchecked(BitOperations.RotateLeft(v1, 1) + BitOperations.RotateLeft(v2, 7) + BitOperations.RotateLeft(v3, 12) + BitOperations.RotateLeft(v4, 18));
            h = Merge(h, v1);
            h = Merge(h, v2);
            h = Merge(h, v3);
            h = Merge(h, v4);
        }
        else
        {
            h = unchecked(seed + P5);
        }

        unchecked
        {
            h += (ulong)length;
            for (; p + 8 <= length; p += 8)
            {
                h ^= Round(0, BinaryPrimitives.ReadUInt64LittleEndian(data[p..]));
                h = (BitOperations.RotateLeft(h, 27) * P1) + P4;
            }

            if (p + 4 <= length)
            {
                h ^= BinaryPrimitives.ReadUInt32LittleEndian(data[p..]) * P1;
                h = (BitOperations.RotateLeft(h, 23) * P2) + P3;
                p += 4;
            }

            for (; p < length; p++)
            {
                h ^= data[p] * P5;
                h = BitOperations.RotateLeft(h, 11) * P1;
            }

            h ^= h >> 33;
            h *= P2;
            h ^= h >> 29;
            h *= P3;
            h ^= h >> 32;
        }

        return h;
    }

    private static ulong Round(ulong acc, ulong input) => unchecked(BitOperations.RotateLeft(acc + (input * P2), 31) * P1);

    private static ulong Merge(ulong acc, ulong value) => unchecked(((acc ^ Round(0, value)) * P1) + P4);
}

/// <summary>The split-block bloom filter (SBBF) of the Parquet spec: 256-bit blocks of eight 32-bit words.</summary>
/// <summary>
/// MurmurHash3 x64_128 (the first 64-bit half, h1), the hash of the pre-release bloom filter format
/// (parquet-format 54839ad, parquet-mr's first BlockSplitBloomFilter and parquet-cpp's port of it).
/// </summary>
internal static class Murmur3
{
    /// <summary>The seed parquet-mr used (a System.nanoTime() value; parquet-cpp copied it).</summary>
    public const uint LegacyBloomSeed = 1361930890;

    private const ulong C1 = 0x87C37B91114253D5UL;
    private const ulong C2 = 0x4CF5AD432745937FUL;

    public static ulong Hash64(ReadOnlySpan<byte> data, uint seed)
    {
        ulong h1 = seed, h2 = seed;
        var blocks = data.Length / 16;
        for (var i = 0; i < blocks; i++)
        {
            var k1 = BinaryPrimitives.ReadUInt64LittleEndian(data[(i * 16)..]);
            var k2 = BinaryPrimitives.ReadUInt64LittleEndian(data[((i * 16) + 8)..]);
            h1 ^= MixK1(k1);
            h1 = unchecked((BitOperations.RotateLeft(h1, 27) + h2) * 5 + 0x52DCE729);
            h2 ^= MixK2(k2);
            h2 = unchecked((BitOperations.RotateLeft(h2, 31) + h1) * 5 + 0x38495AB5);
        }

        var tail = data[(blocks * 16)..];
        ulong t1 = 0, t2 = 0;
        for (var i = tail.Length - 1; i >= 8; i--)
        {
            t2 ^= (ulong)tail[i] << (8 * (i - 8));
        }

        for (var i = Math.Min(tail.Length, 8) - 1; i >= 0; i--)
        {
            t1 ^= (ulong)tail[i] << (8 * i);
        }

        if (tail.Length > 8)
        {
            h2 ^= MixK2(t2);
        }

        if (tail.Length > 0)
        {
            h1 ^= MixK1(t1);
        }

        h1 ^= (ulong)data.Length;
        h2 ^= (ulong)data.Length;
        h1 = unchecked(h1 + h2);
        h2 = unchecked(h2 + h1);
        h1 = FMix(h1);
        h2 = FMix(h2);
        return unchecked(h1 + h2);
    }

    private static ulong MixK1(ulong k) => unchecked(BitOperations.RotateLeft(k * C1, 31) * C2);

    private static ulong MixK2(ulong k) => unchecked(BitOperations.RotateLeft(k * C2, 33) * C1);

    private static ulong FMix(ulong k)
    {
        unchecked
        {
            k ^= k >> 33;
            k *= 0xFF51AFD7ED558CCDUL;
            k ^= k >> 33;
            k *= 0xC4CEB9FE1A85EC53UL;
            k ^= k >> 33;
            return k;
        }
    }
}

/// <summary>
/// The split block bloom filter (SBBF) of the Parquet spec: xxHash64 of a value's plain encoding, the block chosen
/// by multiply-shift. <see cref="FromLegacy"/> reads the pre-release format instead (a 12-byte binary header,
/// Murmur3 with parquet-mr's seed, the block chosen by masking), which differs only in those two choices.
/// </summary>
internal sealed class SplitBlockBloomFilter
{
    /// <summary>Bytes of the pre-release binary header: bitset length, hash strategy and algorithm (int32 LE each).</summary>
    public const int LegacyHeaderSize = 12;

    public const int BytesPerBlock = 32;
    public const int MinimumBytes = 32;

    private static readonly uint[] Salt =
    [
        0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
        0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
    ];

    private readonly uint[] _words;

    public SplitBlockBloomFilter(int numBytes)
    {
        if (numBytes < BytesPerBlock || numBytes % BytesPerBlock != 0)
        {
            throw new ParquetException($"Invalid bloom filter size {numBytes}");
        }

        _words = new uint[numBytes / 4];
    }

    private SplitBlockBloomFilter(uint[] words, bool legacy = false)
    {
        _words = words;
        IsLegacy = legacy;
    }

    /// <summary>True for the pre-release Murmur3 format (<see cref="FromLegacy"/>).</summary>
    public bool IsLegacy { get; }

    public int NumBytes => _words.Length * 4;
    private int NumBlocks => _words.Length / 8;

    /// <summary>The filter size parquet-mr picks for <paramref name="ndv"/> values at false-positive rate <paramref name="fpp"/>.</summary>
    public static int OptimalBytes(long ndv, double fpp, int maxBytes)
    {
        if (fpp is <= 0 or >= 1)
        {
            throw new ValidationException($"Bloom filter FPP must be in (0, 1): {fpp}");
        }

        var upper = Math.Max(MinimumBytes, maxBytes);
        var m = -8.0 * Math.Max(ndv, 1) / Math.Log(1 - Math.Pow(fpp, 1.0 / 8));
        var bits = m < 0 || m > upper * 8.0 ? upper * 8L : (long)m;
        bits = (bits + 255) & ~255L;
        var bytes = Math.Max(MinimumBytes, bits / 8);

        // A power of two, as parquet-mr allocates it, but never above the configured maximum.
        var pow = (long)BitOperations.RoundUpToPowerOf2((ulong)bytes);
        while (pow > upper && pow > MinimumBytes)
        {
            pow /= 2;
        }

        return (int)Math.Max(MinimumBytes, pow);
    }

    public static SplitBlockBloomFilter FromBitset(ReadOnlySpan<byte> bitset) => new(Words(bitset));

    private static uint[] Words(ReadOnlySpan<byte> bitset)
    {
        if (bitset.Length < BytesPerBlock || bitset.Length % BytesPerBlock != 0)
        {
            throw new ParquetException($"Invalid bloom filter bitset of {bitset.Length} bytes");
        }

        var words = new uint[bitset.Length / 4];
        for (var i = 0; i < words.Length; i++)
        {
            words[i] = BinaryPrimitives.ReadUInt32LittleEndian(bitset[(i * 4)..]);
        }

        return words;
    }

    /// <summary>
    /// The bitset length of a pre-release filter header (<see cref="LegacyHeaderSize"/> bytes): null when the bytes
    /// are not one (the hash strategy and algorithm must both be 0, MURMUR3_X64_128 and BLOCK, and the length a
    /// power-of-two number of blocks, as parquet-mr allocated them).
    /// </summary>
    public static int? LegacyBitsetLength(ReadOnlySpan<byte> header)
    {
        if (header.Length < LegacyHeaderSize)
        {
            return null;
        }

        var numBytes = BinaryPrimitives.ReadInt32LittleEndian(header);
        var valid = numBytes >= BytesPerBlock && BitOperations.IsPow2(numBytes)
            && BinaryPrimitives.ReadInt32LittleEndian(header[4..]) == 0
            && BinaryPrimitives.ReadInt32LittleEndian(header[8..]) == 0;
        return valid ? numBytes : null;
    }

    /// <summary>Reads a pre-release filter: its binary header followed by the bitset.</summary>
    public static SplitBlockBloomFilter FromLegacy(ReadOnlySpan<byte> data)
    {
        var numBytes = LegacyBitsetLength(data) ?? throw new ParquetException("Invalid pre-release bloom filter header");
        if (data.Length < LegacyHeaderSize + numBytes)
        {
            throw new ParquetException($"Truncated pre-release bloom filter: {numBytes} bitset bytes declared");
        }

        return new SplitBlockBloomFilter(Words(data.Slice(LegacyHeaderSize, numBytes)), legacy: true);
    }

    public byte[] ToBitset()
    {
        var bytes = new byte[_words.Length * 4];
        for (var i = 0; i < _words.Length; i++)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(i * 4), _words[i]);
        }

        return bytes;
    }

    private int BlockIndex(ulong hash) => IsLegacy
        ? (int)((uint)(hash >> 32) & (uint)(NumBlocks - 1))
        : (int)(((hash >> 32) * (ulong)NumBlocks) >> 32);

    /// <summary>The hash of a value's plain encoding, as this filter's format defines it.</summary>
    public ulong Hash(ReadOnlySpan<byte> plainValue) =>
        IsLegacy ? Murmur3.Hash64(plainValue, Murmur3.LegacyBloomSeed) : XxHash64.Hash(plainValue);

    public void Insert(ulong hash)
    {
        var block = BlockIndex(hash) * 8;
        var key = (uint)hash;
        for (var i = 0; i < 8; i++)
        {
            _words[block + i] |= 1U << (int)((key * Salt[i]) >> 27);
        }
    }

    public bool MightContain(ulong hash)
    {
        var block = BlockIndex(hash) * 8;
        var key = (uint)hash;
        for (var i = 0; i < 8; i++)
        {
            var bit = 1U << (int)((key * Salt[i]) >> 27);
            if ((_words[block + i] & bit) == 0)
            {
                return false;
            }
        }

        return true;
    }

    public bool MightContain(ReadOnlySpan<byte> plainValue) => MightContain(Hash(plainValue));
}
