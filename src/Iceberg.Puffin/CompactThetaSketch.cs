using System.Buffers.Binary;
using System.Numerics;

namespace Iceberg.Puffin;

/// <summary>
/// An immutable, ordered compact theta sketch and its DataSketches serializations: the plain format (serial
/// version 3, written by Java's <c>toByteArray()</c> and used for <c>apache-datasketches-theta-v1</c> blobs) and the
/// compressed format (serial version 4). Reads serial versions 1–4 written by DataSketches Java, C++ or Python.
/// </summary>
public sealed class CompactThetaSketch
{
    private const byte SerialVersion = 3;
    private const byte CompressedSerialVersion = 4;
    private const byte CompactFamilyId = 3;
    private const byte FlagReadOnly = 1 << 1;
    private const byte FlagEmpty = 1 << 2;
    private const byte FlagCompact = 1 << 3;
    private const byte FlagOrdered = 1 << 4;
    private const byte FlagSingleItem = 1 << 5;

    private readonly long[] _hashes;

    internal CompactThetaSketch(long[] sortedHashes, long thetaLong, bool isEmpty, ushort seedHash)
    {
        _hashes = sortedHashes;
        ThetaLong = thetaLong;
        IsEmpty = isEmpty;
        SeedHash = seedHash;
    }

    /// <summary>An empty sketch for <paramref name="seed"/>.</summary>
    public static CompactThetaSketch Empty(long seed = ThetaSketches.DefaultSeed) =>
        new([], ThetaSketches.MaxTheta, true, ThetaSketches.ComputeSeedHash(seed));

    /// <summary>True when no value was ever offered to the source sketch.</summary>
    public bool IsEmpty { get; }

    /// <summary>Theta as a 63-bit fixed-point value.</summary>
    public long ThetaLong { get; }

    /// <summary>Theta as a fraction in (0, 1].</summary>
    public double Theta => ThetaLong / ThetaSketches.LongMaxAsDouble;

    /// <summary>The 16-bit hash of the seed the sketch was built with.</summary>
    public ushort SeedHash { get; }

    /// <summary>The retained hashes in ascending order.</summary>
    public IReadOnlyList<long> Hashes => _hashes;

    /// <summary>Number of retained hashes.</summary>
    public int RetainedEntries => _hashes.Length;

    /// <summary>True when the sketch is sampling (theta &lt; 1).</summary>
    public bool IsEstimationMode => ThetaLong < ThetaSketches.MaxTheta && !IsEmpty;

    /// <summary>Estimated number of distinct values (retained entries / theta).</summary>
    public double Estimate => IsEmpty ? 0.0 : ThetaSketches.Estimate(ThetaLong, _hashes.Length);

    /// <summary>Approximate lower bound of the distinct count at 1, 2 or 3 standard deviations (binomial bounds).</summary>
    public double GetLowerBound(int numStdDevs)
    {
        BinomialBounds.CheckNumStdDevs(numStdDevs);
        return IsEstimationMode ? BinomialBounds.LowerBound(_hashes.Length, Theta, numStdDevs, IsEmpty) : _hashes.Length;
    }

    /// <summary>Approximate upper bound of the distinct count at 1, 2 or 3 standard deviations (binomial bounds).</summary>
    public double GetUpperBound(int numStdDevs)
    {
        BinomialBounds.CheckNumStdDevs(numStdDevs);
        return IsEstimationMode ? BinomialBounds.UpperBound(_hashes.Length, Theta, numStdDevs, IsEmpty) : _hashes.Length;
    }

    /// <summary>
    /// Serializes like DataSketches-java's <c>CompactSketch.toByteArray()</c> (serial version 3): 1 preamble long for
    /// empty and single-item sketches, 2 in exact mode, 3 (adding theta) in estimation mode, then the sorted hashes.
    /// </summary>
    public byte[] Serialize()
    {
        if (IsEmpty)
        {
            // Java's EmptyCompactSketch bytes (the seed hash is not recorded for empty sketches).
            return [1, SerialVersion, CompactFamilyId, 0, 0, FlagReadOnly | FlagEmpty | FlagCompact | FlagOrdered, 0, 0];
        }

        var flags = (byte)(FlagReadOnly | FlagCompact | FlagOrdered);
        int preambleLongs;
        if (IsEstimationMode)
        {
            preambleLongs = 3;
        }
        else if (_hashes.Length == 1)
        {
            preambleLongs = 1;
            flags |= FlagSingleItem;
        }
        else
        {
            preambleLongs = 2;
        }

        var bytes = new byte[(preambleLongs + _hashes.Length) * 8];
        bytes[0] = (byte)preambleLongs;
        bytes[1] = SerialVersion;
        bytes[2] = CompactFamilyId;
        bytes[5] = flags;
        BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(6), SeedHash);
        if (preambleLongs > 1)
        {
            BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(8), _hashes.Length);
            BinaryPrimitives.WriteSingleLittleEndian(bytes.AsSpan(12), 1.0f); // sampling probability p
        }

        if (preambleLongs > 2)
        {
            BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(16), ThetaLong);
        }

        for (var i = 0; i < _hashes.Length; i++)
        {
            BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan((preambleLongs + i) * 8), _hashes[i]);
        }

        return bytes;
    }

    /// <summary>
    /// Serializes in the compressed format (serial version 4) like DataSketches' <c>toByteArrayCompressed()</c> /
    /// <c>serialize(compress=True)</c>: hash deltas bit-packed with the minimal common width. Empty sketches and
    /// single-item exact sketches cannot be compressed and use <see cref="Serialize"/>.
    /// </summary>
    public byte[] SerializeCompressed()
    {
        if (IsEmpty || _hashes.Length == 0 || (_hashes.Length == 1 && !IsEstimationMode))
        {
            return Serialize();
        }

        ulong ored = 0;
        ulong previous = 0;
        foreach (var hash in _hashes)
        {
            ored |= (ulong)hash - previous;
            previous = (ulong)hash;
        }

        var entryBits = 64 - BitOperations.LeadingZeroCount(ored);
        var numEntriesBytes = WholeBytes(32 - BitOperations.LeadingZeroCount((uint)_hashes.Length));
        var preambleLongs = IsEstimationMode ? 2 : 1;
        var dataOffset = (preambleLongs * 8) + numEntriesBytes;
        var bytes = new byte[dataOffset + WholeBytes((long)entryBits * _hashes.Length)];
        bytes[0] = (byte)preambleLongs;
        bytes[1] = CompressedSerialVersion;
        bytes[2] = CompactFamilyId;
        bytes[3] = (byte)entryBits;
        bytes[4] = (byte)numEntriesBytes;
        bytes[5] = FlagReadOnly | FlagCompact | FlagOrdered;
        BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(6), SeedHash);
        if (IsEstimationMode)
        {
            BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(8), ThetaLong);
        }

        var count = (uint)_hashes.Length;
        for (var i = 0; i < numEntriesBytes; i++)
        {
            bytes[(preambleLongs * 8) + i] = (byte)(count >> (8 * i));
        }

        var packed = bytes.AsSpan(dataOffset);
        long bitPosition = 0;
        previous = 0;
        foreach (var hash in _hashes)
        {
            PackBits(packed, ref bitPosition, (ulong)hash - previous, entryBits);
            previous = (ulong)hash;
        }

        return bytes;
    }

    /// <summary>
    /// Deserializes a compact theta sketch (serial versions 1–4) written by DataSketches Java, C++ or Python, or by
    /// <see cref="Serialize"/>/<see cref="SerializeCompressed"/>; checks the seed hash of non-empty sketches against
    /// <paramref name="seed"/> (versions 1 records none and assumes it).
    /// </summary>
    /// <exception cref="IcebergException">The bytes are not a valid compact theta sketch.</exception>
    /// <exception cref="NotSupportedException">The serial version is unknown.</exception>
    public static CompactThetaSketch Deserialize(ReadOnlySpan<byte> data, long seed = ThetaSketches.DefaultSeed)
    {
        if (data.Length < 8)
        {
            throw Invalid($"{data.Length} bytes is shorter than the preamble");
        }

        var preambleLongs = data[0] & 0x3F;
        var serialVersion = data[1];
        var familyId = data[2];
        var flags = data[5];
        var seedHash = BinaryPrimitives.ReadUInt16LittleEndian(data[6..]);
        var expectedSeedHash = ThetaSketches.ComputeSeedHash(seed);
        if (familyId != CompactFamilyId)
        {
            throw Invalid($"family {familyId} is not a compact theta sketch");
        }

        switch (serialVersion)
        {
            case CompressedSerialVersion:
                CheckSeedHash(seedHash, expectedSeedHash, seed);
                return ReadCompressed(data, preambleLongs, seedHash);
            case SerialVersion:
                return ReadVersion3(data, preambleLongs, flags, seedHash, expectedSeedHash, seed);
            case 2:
                CheckSeedHash(seedHash, expectedSeedHash, seed);
                return preambleLongs switch
                {
                    1 => Empty(seed),
                    2 => ReadEntries(data, 2, BinaryPrimitives.ReadInt32LittleEndian(Need(data, 16)[8..]), ThetaSketches.MaxTheta, seedHash, ordered: true),
                    3 => ReadEntries(data, 3, BinaryPrimitives.ReadInt32LittleEndian(Need(data, 24)[8..]),
                        BinaryPrimitives.ReadInt64LittleEndian(data[16..]), seedHash, ordered: true),
                    _ => throw Invalid($"invalid preamble length {preambleLongs}"),
                };
            case 1:
                Need(data, 24);
                return ReadEntries(data, 3, BinaryPrimitives.ReadInt32LittleEndian(data[8..]),
                    BinaryPrimitives.ReadInt64LittleEndian(data[16..]), expectedSeedHash, ordered: true);
            default:
                throw new NotSupportedException($"Theta sketch serial version {serialVersion} is not supported");
        }
    }

    public override string ToString() =>
        $"CompactThetaSketch(estimate={Estimate:0.###}, retained={RetainedEntries}, theta={Theta:0.######}{(IsEmpty ? ", empty" : "")})";

    private static CompactThetaSketch ReadVersion3(ReadOnlySpan<byte> data, int preambleLongs, byte flags, ushort seedHash, ushort expectedSeedHash, long seed)
    {
        if ((flags & FlagCompact) == 0)
        {
            throw Invalid($"flags 0x{flags:X2} do not mark a compact sketch");
        }

        // Older Java versions wrote empty sketches as 8 bytes without the empty flag.
        if ((flags & FlagEmpty) != 0 || (preambleLongs == 1 && data.Length == 8))
        {
            return new CompactThetaSketch([], ThetaSketches.MaxTheta, true, expectedSeedHash);
        }

        CheckSeedHash(seedHash, expectedSeedHash, seed);
        return preambleLongs switch
        {
            1 => ReadEntries(data, 1, 1, ThetaSketches.MaxTheta, seedHash, ordered: true),
            2 => ReadEntries(data, 2, BinaryPrimitives.ReadInt32LittleEndian(Need(data, 16)[8..]), ThetaSketches.MaxTheta, seedHash,
                (flags & FlagOrdered) != 0),
            3 => ReadEntries(data, 3, BinaryPrimitives.ReadInt32LittleEndian(Need(data, 24)[8..]),
                BinaryPrimitives.ReadInt64LittleEndian(data[16..]), seedHash, (flags & FlagOrdered) != 0),
            _ => throw Invalid($"invalid preamble length {preambleLongs}"),
        };
    }

    private static CompactThetaSketch ReadEntries(ReadOnlySpan<byte> data, int preambleLongs, int count, long theta, ushort seedHash, bool ordered)
    {
        if (count == 0 && theta == ThetaSketches.MaxTheta)
        {
            return new CompactThetaSketch([], theta, true, seedHash);
        }

        if (count < 0 || theta <= 0 || count > (data.Length / 8) - preambleLongs)
        {
            throw Invalid($"{count} entries do not fit {data.Length} bytes (theta {theta})");
        }

        var hashes = new long[count];
        for (var i = 0; i < count; i++)
        {
            hashes[i] = BinaryPrimitives.ReadInt64LittleEndian(data[((preambleLongs + i) * 8)..]);
        }

        if (!ordered)
        {
            Array.Sort(hashes);
        }

        return Validated(hashes, theta, seedHash);
    }

    private static CompactThetaSketch ReadCompressed(ReadOnlySpan<byte> data, int preambleLongs, ushort seedHash)
    {
        var entryBits = data[3];
        var numEntriesBytes = data[4];
        if (preambleLongs is < 1 or > 2 || entryBits is < 1 or > 63 || numEntriesBytes is < 1 or > 4)
        {
            throw Invalid($"invalid compressed preamble (longs {preambleLongs}, entry bits {entryBits}, count bytes {numEntriesBytes})");
        }

        var theta = preambleLongs > 1 ? BinaryPrimitives.ReadInt64LittleEndian(Need(data, 16)[8..]) : ThetaSketches.MaxTheta;
        var offset = preambleLongs * 8;
        Need(data, offset + numEntriesBytes);
        uint count = 0;
        for (var i = 0; i < numEntriesBytes; i++)
        {
            count |= (uint)data[offset + i] << (8 * i);
        }

        if (count > int.MaxValue / 8)
        {
            throw Invalid($"{count} entries is too many");
        }

        offset += numEntriesBytes;
        var packed = Need(data, offset + WholeBytes((long)entryBits * count))[offset..];
        var hashes = new long[count];
        long bitPosition = 0;
        ulong previous = 0;
        for (var i = 0; i < count; i++)
        {
            previous += UnpackBits(packed, ref bitPosition, entryBits);
            hashes[i] = (long)previous;
        }

        return Validated(hashes, theta, seedHash);
    }

    private static CompactThetaSketch Validated(long[] hashes, long theta, ushort seedHash)
    {
        if (theta <= 0)
        {
            throw Invalid($"invalid theta {theta}");
        }

        for (var i = 0; i < hashes.Length; i++)
        {
            if (hashes[i] <= 0 || hashes[i] >= theta)
            {
                throw Invalid($"hash {hashes[i]} is outside (0, theta)");
            }

            if (i > 0 && hashes[i] <= hashes[i - 1])
            {
                throw Invalid("hashes are not strictly increasing");
            }
        }

        return new CompactThetaSketch(hashes, theta, false, seedHash);
    }

    private static void PackBits(Span<byte> buffer, ref long bitPosition, ulong value, int bits)
    {
        while (bits > 0)
        {
            var index = (int)(bitPosition >> 3);
            var space = 8 - (int)(bitPosition & 7);
            var take = Math.Min(space, bits);
            var chunk = (byte)((value >> (bits - take)) & ((1u << take) - 1));
            buffer[index] |= (byte)(chunk << (space - take));
            bits -= take;
            bitPosition += take;
        }
    }

    private static ulong UnpackBits(ReadOnlySpan<byte> buffer, ref long bitPosition, int bits)
    {
        ulong value = 0;
        while (bits > 0)
        {
            var index = (int)(bitPosition >> 3);
            var space = 8 - (int)(bitPosition & 7);
            var take = Math.Min(space, bits);
            var chunk = (buffer[index] >> (space - take)) & ((1 << take) - 1);
            value = (value << take) | (uint)chunk;
            bits -= take;
            bitPosition += take;
        }

        return value;
    }

    private static int WholeBytes(int bits) => (bits >> 3) + ((bits & 7) > 0 ? 1 : 0);

    private static long WholeBytes(long bits) => (bits >> 3) + ((bits & 7) > 0 ? 1 : 0);

    private static ReadOnlySpan<byte> Need(ReadOnlySpan<byte> data, long length) =>
        data.Length >= length ? data : throw Invalid($"{data.Length} bytes is shorter than the {length} the sketch needs");

    private static void CheckSeedHash(ushort seedHash, ushort expectedSeedHash, long seed)
    {
        if (seedHash != expectedSeedHash)
        {
            throw Invalid($"seed hash 0x{seedHash:X4} does not match seed {seed} (0x{expectedSeedHash:X4})");
        }
    }

    private static IcebergException Invalid(string message) => new("Invalid theta sketch: " + message);
}
