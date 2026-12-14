using System.Buffers.Binary;
using System.Numerics;

namespace Iceberg.Parquet.Encodings;

/// <summary>
/// ALP (Adaptive Lossless floating-Point, Encoding.ALP = 10) for FLOAT and DOUBLE pages, as in parquet-format's
/// Encodings.md and arrow-go's reference implementation.
/// <para>
/// A page is a 7-byte header (compression mode 0, integer encoding 0 = frame of reference, log2 of the vector
/// size, value count as int32 LE), one uint32 LE offset per vector (counted from the start of the offset array),
/// then the vectors. A vector is: exponent, factor, exception count (uint16), frame of reference (int32 for FLOAT,
/// int64 for DOUBLE), bit width, the bit-packed (LSB first) distances from the frame of reference, the exception
/// positions (uint16 each) and the exception values (raw bits).
/// </para>
/// <para>
/// The scaling arithmetic is normative: a value encodes as <c>round_half_even(v * 10^e * 10^-f)</c> and decodes as
/// <c>(T)int * 10^f * 10^-e</c>, multiplying by tabulated powers in exactly that order; anything that does not
/// survive the round trip bit for bit (NaN payloads, -0.0, infinities, out-of-range values) is an exception.
/// </para>
/// </summary>
internal static class Alp
{
    public const int HeaderSize = 7;
    public const int MinLogVectorSize = 3;
    public const int MaxLogVectorSize = 15;
    public const int DefaultLogVectorSize = 10;

    internal static readonly float[] FloatPow10 = [1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f, 1e6f, 1e7f, 1e8f, 1e9f, 1e10f];
    internal static readonly float[] FloatNegPow10 = [1e0f, 1e-1f, 1e-2f, 1e-3f, 1e-4f, 1e-5f, 1e-6f, 1e-7f, 1e-8f, 1e-9f, 1e-10f];

    internal static readonly double[] DoublePow10 =
        [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18];

    internal static readonly double[] DoubleNegPow10 =
        [1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18];

    /// <summary>The largest magnitudes that convert to an integer of the matching width.</summary>
    internal const float UpperFloat = 2147483520.0f;

    internal const double UpperDouble = 9223372036854774784.0;

    // ---------------------------------------------------------------- decoding

    public static float[] DecodeFloats(ReadOnlySpan<byte> page, int count, string column)
    {
        var output = new float[count];
        Decode(page, count, column, 4, (vector, header, packed, positions, exceptions, first, length) =>
        {
            var exponent = header.Exponent;
            var factor = header.Factor;
            var fac = FloatPow10[factor];
            var exp = FloatNegPow10[exponent];
            var reference = (uint)header.Reference;
            var bitWidth = header.BitWidth;
            for (var i = 0; i < length; i++)
            {
                var delta = bitWidth == 0 ? 0 : (uint)ReadBits(packed, (long)i * bitWidth, bitWidth);
                output[first + i] = (float)(int)(delta + reference) * fac * exp;
            }

            for (var e = 0; e < positions.Length / 2; e++)
            {
                var position = BinaryPrimitives.ReadUInt16LittleEndian(positions[(e * 2)..]);
                if (position >= length)
                {
                    throw new ParquetException($"ALP exception position {position} is outside vector {vector} of column {column}");
                }

                output[first + position] = BitConverter.Int32BitsToSingle(BinaryPrimitives.ReadInt32LittleEndian(exceptions[(e * 4)..]));
            }
        });
        return output;
    }

    public static double[] DecodeDoubles(ReadOnlySpan<byte> page, int count, string column)
    {
        var output = new double[count];
        Decode(page, count, column, 8, (vector, header, packed, positions, exceptions, first, length) =>
        {
            var fac = DoublePow10[header.Factor];
            var exp = DoubleNegPow10[header.Exponent];
            var reference = (ulong)header.Reference;
            var bitWidth = header.BitWidth;
            for (var i = 0; i < length; i++)
            {
                var delta = bitWidth == 0 ? 0 : ReadBits(packed, (long)i * bitWidth, bitWidth);
                output[first + i] = (double)unchecked((long)(delta + reference)) * fac * exp;
            }

            for (var e = 0; e < positions.Length / 2; e++)
            {
                var position = BinaryPrimitives.ReadUInt16LittleEndian(positions[(e * 2)..]);
                if (position >= length)
                {
                    throw new ParquetException($"ALP exception position {position} is outside vector {vector} of column {column}");
                }

                output[first + position] = BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(exceptions[(e * 8)..]));
            }
        });
        return output;
    }

    internal readonly record struct VectorHeader(int Exponent, int Factor, int Exceptions, long Reference, int BitWidth);

    private delegate void VectorDecoder(int vector, VectorHeader header, ReadOnlySpan<byte> packed, ReadOnlySpan<byte> positions,
        ReadOnlySpan<byte> exceptions, int first, int length);

    private static void Decode(ReadOnlySpan<byte> page, int count, string column, int valueBytes, VectorDecoder decodeVector)
    {
        ParquetException Error(string message) => new($"Invalid ALP page in column {column}: {message}");

        if (count == 0 && page.IsEmpty)
        {
            // An all-null page whose writer left out the (empty) ALP header.
            return;
        }

        if (page.Length < HeaderSize)
        {
            throw Error($"{page.Length} bytes is too short for the header");
        }

        if (page[0] != 0)
        {
            throw Error($"unsupported compression mode {page[0]}");
        }

        if (page[1] != 0)
        {
            throw Error($"unsupported integer encoding {page[1]}");
        }

        int logVectorSize = page[2];
        if (logVectorSize is < MinLogVectorSize or > MaxLogVectorSize)
        {
            throw Error($"log vector size {logVectorSize} is outside [{MinLogVectorSize}, {MaxLogVectorSize}]");
        }

        var total = BinaryPrimitives.ReadInt32LittleEndian(page[3..]);
        if (total != count)
        {
            throw Error($"the page holds {total} values but its levels require {count}");
        }

        var vectorSize = 1 << logVectorSize;
        var numVectors = (total / vectorSize) + (total % vectorSize == 0 ? 0 : 1);
        var body = page[HeaderSize..];
        if ((long)numVectors * 4 > body.Length)
        {
            throw Error("the vector offsets are truncated");
        }

        var offsets = new uint[numVectors];
        for (var v = 0; v < numVectors; v++)
        {
            offsets[v] = BinaryPrimitives.ReadUInt32LittleEndian(body[(v * 4)..]);
            if (v == 0 && offsets[0] != (uint)(numVectors * 4))
            {
                throw Error($"vector 0 starts at {offsets[0]}, not after the offset array");
            }

            if (v > 0 && offsets[v] <= offsets[v - 1])
            {
                throw Error($"vector {v} offset {offsets[v]} does not follow {offsets[v - 1]}");
            }
        }

        var vectorHeaderSize = 4 + valueBytes + 1;
        var maxExponent = valueBytes == 4 ? FloatPow10.Length : DoublePow10.Length;
        for (var v = 0; v < numVectors; v++)
        {
            var length = v < numVectors - 1 || total % vectorSize == 0 ? vectorSize : total % vectorSize;
            long pos = offsets[v];
            if (pos > body.Length - vectorHeaderSize)
            {
                throw Error($"vector {v} starts past the end of the page");
            }

            var p = (int)pos;
            var header = new VectorHeader(
                body[p],
                body[p + 1],
                BinaryPrimitives.ReadUInt16LittleEndian(body[(p + 2)..]),
                valueBytes == 4 ? BinaryPrimitives.ReadInt32LittleEndian(body[(p + 4)..]) : BinaryPrimitives.ReadInt64LittleEndian(body[(p + 4)..]),
                body[p + 4 + valueBytes]);
            if (header.Exponent >= maxExponent || header.Factor > header.Exponent)
            {
                throw Error($"vector {v} has exponent {header.Exponent} and factor {header.Factor}");
            }

            if (header.Exceptions > length)
            {
                throw Error($"vector {v} claims {header.Exceptions} exceptions in {length} values");
            }

            if (header.BitWidth > valueBytes * 8)
            {
                throw Error($"vector {v} has bit width {header.BitWidth}");
            }

            var packedSize = (int)(((long)length * header.BitWidth + 7) / 8);
            var start = p + vectorHeaderSize;
            var end = (long)start + packedSize + ((long)header.Exceptions * (2 + valueBytes));
            if (end > body.Length)
            {
                throw Error($"vector {v} runs past the end of the page");
            }

            if (v < numVectors - 1 && end != offsets[v + 1])
            {
                throw Error($"vector {v} ends at {end} but vector {v + 1} starts at {offsets[v + 1]}");
            }

            var packed = body.Slice(start, packedSize);
            var positions = body.Slice(start + packedSize, header.Exceptions * 2);
            var exceptions = body.Slice(start + packedSize + (header.Exceptions * 2), header.Exceptions * valueBytes);
            decodeVector(v, header, packed, positions, exceptions, v * vectorSize, length);
        }
    }

    /// <summary>Reads <paramref name="bitWidth"/> (1..64) bits LSB first at bit position <paramref name="bitPos"/>.</summary>
    private static ulong ReadBits(ReadOnlySpan<byte> src, long bitPos, int bitWidth)
    {
        var index = (int)(bitPos >> 3);
        var shift = (int)(bitPos & 7);
        ulong lo;
        if (index + 8 <= src.Length)
        {
            lo = BinaryPrimitives.ReadUInt64LittleEndian(src[index..]);
        }
        else
        {
            lo = 0;
            for (var k = 0; k < 8 && index + k < src.Length; k++)
            {
                lo |= (ulong)src[index + k] << (8 * k);
            }
        }

        var value = lo >> shift;
        if (shift + bitWidth > 64)
        {
            ulong hi = index + 8 < src.Length ? src[index + 8] : (byte)0;
            value |= hi << (64 - shift);
        }

        return bitWidth == 64 ? value : value & ((1UL << bitWidth) - 1);
    }

    // ---------------------------------------------------------------- encoding

    /// <summary>One value's encoded integer, and whether it decodes back to the same bits.</summary>
    internal static (long Encoded, bool Exact) ScaleDouble(double v, int exponent, int factor)
    {
        var scaled = v * DoublePow10[exponent] * DoubleNegPow10[factor];
        var encoded = Math.Abs(scaled) <= UpperDouble ? (long)Math.Round(scaled, MidpointRounding.ToEven) : (long)UpperDouble;
        var decoded = (double)encoded * DoublePow10[factor] * DoubleNegPow10[exponent];
        return (encoded, BitConverter.DoubleToInt64Bits(decoded) == BitConverter.DoubleToInt64Bits(v));
    }

    internal static (long Encoded, bool Exact) ScaleFloat(float v, int exponent, int factor)
    {
        var scaled = v * FloatPow10[exponent] * FloatNegPow10[factor];
        var encoded = MathF.Abs(scaled) <= UpperFloat ? (long)Math.Round((double)scaled, MidpointRounding.ToEven) : (long)UpperFloat;
        var decoded = (float)encoded * FloatPow10[factor] * FloatNegPow10[exponent];
        return (encoded, BitConverter.SingleToInt32Bits(decoded) == BitConverter.SingleToInt32Bits(v));
    }
}

/// <summary>
/// Encodes FLOAT or DOUBLE pages with ALP. Like arrow-go's encoder it searches every exponent and factor for the
/// first vectors of a column chunk, then only the scalings those vectors chose, falling back to a full search
/// when the shortlist does no better than PLAIN. Values are handled as their original type throughout, so
/// exceptions (NaN payloads included) are stored bit for bit.
/// </summary>
internal sealed class AlpEncoder
{
    private const int SamplerVectors = 8;
    private const int MaxPresets = 5;
    private const int SamplerSamples = 256;
    private const int PresetGiveUpAfter = 4;
    private const int MinResearchWait = 32;
    private const int MaxResearchWait = 512;

    private readonly bool _isFloat;
    private readonly int _valueBytes;
    private readonly Dictionary<(int E, int F), int> _presetCounts = [];
    private List<(int E, int F)>? _presets;
    private int _vectorsProcessed;
    private int _researchWait = MinResearchWait;
    private int _researchSkip;

    // The page being encoded (one of the two).
    private float[] _floats = [];
    private double[] _doubles = [];

    public AlpEncoder(bool isFloat, int logVectorSize = Alp.DefaultLogVectorSize)
    {
        if (logVectorSize is < Alp.MinLogVectorSize or > Alp.MaxLogVectorSize)
        {
            throw new ValidationException("ALP vector size must be a power of two from 8 to 32768");
        }

        _isFloat = isFloat;
        _valueBytes = isFloat ? 4 : 8;
        LogVectorSize = logVectorSize;
    }

    public int LogVectorSize { get; }

    private int MaxExponent => (_isFloat ? Alp.FloatPow10.Length : Alp.DoublePow10.Length) - 1;

    private int ExceptionBits => (8 * _valueBytes) + 16;

    public byte[] EncodePage(ReadOnlySpan<float> values)
    {
        _floats = values.ToArray();
        return EncodePage(values.Length);
    }

    public byte[] EncodePage(ReadOnlySpan<double> values)
    {
        _doubles = values.ToArray();
        return EncodePage(values.Length);
    }

    private byte[] EncodePage(int count)
    {
        var vectorSize = 1 << LogVectorSize;
        var vectors = new List<byte[]>();
        for (var start = 0; start < count; start += vectorSize)
        {
            vectors.Add(EncodeVector(start, Math.Min(vectorSize, count - start)));
        }

        var page = new ByteBuffer(Alp.HeaderSize + (vectors.Count * 4) + vectors.Sum(v => v.Length));
        page.WriteByte(0);
        page.WriteByte(0);
        page.WriteByte((byte)LogVectorSize);
        page.WriteInt32(count);
        var offset = vectors.Count * 4;
        foreach (var v in vectors)
        {
            page.WriteInt32(offset);
            offset += v.Length;
        }

        foreach (var v in vectors)
        {
            page.Write(v);
        }

        _floats = [];
        _doubles = [];
        return page.ToArray();
    }

    private (long Encoded, bool Exact) Scale(int index, int e, int f) =>
        _isFloat ? Alp.ScaleFloat(_floats[index], e, f) : Alp.ScaleDouble(_doubles[index], e, f);

    private byte[] EncodeVector(int start, int n)
    {
        var (exponent, factor) = ChooseParams(start, n);
        var encoded = new long[n];
        var exceptions = new List<int>();
        for (var i = 0; i < n; i++)
        {
            var (e, exact) = Scale(start + i, exponent, factor);
            encoded[i] = e;
            if (!exact)
            {
                exceptions.Add(i);
            }
        }

        // When nothing encodes, the frame of reference is 0 and nothing is packed.
        long min = 0, max = 0;
        if (exceptions.Count < n)
        {
            min = long.MaxValue;
            max = long.MinValue;
            var next = 0;
            for (var i = 0; i < n; i++)
            {
                if (next < exceptions.Count && exceptions[next] == i)
                {
                    next++;
                    continue;
                }

                min = Math.Min(min, encoded[i]);
                max = Math.Max(max, encoded[i]);
            }
        }

        // An exception's slot packs the frame of reference itself (distance 0).
        foreach (var i in exceptions)
        {
            encoded[i] = min;
        }

        var bitWidth = 64 - BitOperations.LeadingZeroCount(unchecked((ulong)max - (ulong)min));
        var output = new ByteBuffer(32 + (n * _valueBytes));
        output.WriteByte((byte)exponent);
        output.WriteByte((byte)factor);
        BinaryPrimitives.WriteUInt16LittleEndian(output.Reserve(2), (ushort)exceptions.Count);
        if (_isFloat)
        {
            output.WriteInt32((int)min);
        }
        else
        {
            output.WriteInt64(min);
        }

        output.WriteByte((byte)bitWidth);
        if (bitWidth > 0)
        {
            var packed = output.Reserve((int)(((long)n * bitWidth + 7) / 8));
            packed.Clear();
            long bitPos = 0;
            foreach (var e in encoded)
            {
                var delta = unchecked((ulong)e - (ulong)min);
                for (var written = 0; written < bitWidth;)
                {
                    var index = (int)(bitPos >> 3);
                    var shift = (int)(bitPos & 7);
                    var take = Math.Min(8 - shift, bitWidth - written);
                    packed[index] |= (byte)(((delta >> written) & ((1UL << take) - 1)) << shift);
                    written += take;
                    bitPos += take;
                }
            }
        }

        foreach (var i in exceptions)
        {
            BinaryPrimitives.WriteUInt16LittleEndian(output.Reserve(2), (ushort)i);
        }

        foreach (var i in exceptions)
        {
            if (_isFloat)
            {
                output.WriteInt32(BitConverter.SingleToInt32Bits(_floats[start + i]));
            }
            else
            {
                output.WriteInt64(BitConverter.DoubleToInt64Bits(_doubles[start + i]));
            }
        }

        return output.ToArray();
    }

    // ---- parameter search (arrow-go alp_params.go)

    private static int SampleStride(int n) => Math.Max(1, (n + SamplerSamples - 1) / SamplerSamples);

    private static int SamplePosition(int i, int stride, int n)
    {
        var block = i * stride;
        var index = block + (i % stride);
        return index < n ? index : block;
    }

    /// <summary>The (page) indexes of the sampled values of a vector.</summary>
    private static int[] Sample(int start, int n)
    {
        var stride = SampleStride(n);
        var sample = new List<int>(SamplerSamples);
        for (var i = 0; i * stride < n; i++)
        {
            sample.Add(start + SamplePosition(i, stride, n));
        }

        return [.. sample];
    }

    /// <summary>Estimated size of a scaling (packed width plus exceptions); stops once above <paramref name="limit"/>.</summary>
    private (long Bits, int Encodable) Estimate(int[] sample, int exponent, int factor, long limit)
    {
        long min = long.MaxValue, max = long.MinValue;
        int exceptions = 0, encodable = 0;
        long bits = 0;
        for (var i = 0; i < sample.Length; i++)
        {
            var (e, exact) = Scale(sample[i], exponent, factor);
            if (exact)
            {
                encodable++;
                min = Math.Min(min, e);
                max = Math.Max(max, e);
            }
            else
            {
                exceptions++;
            }

            if ((i + 1) % 32 == 0 || i == sample.Length - 1)
            {
                bits = (long)exceptions * ExceptionBits;
                if (encodable > 0)
                {
                    bits += (long)sample.Length * (64 - BitOperations.LeadingZeroCount(unchecked((ulong)max - (ulong)min)));
                }

                if (bits > limit)
                {
                    return (bits, 0);
                }
            }
        }

        return (bits, encodable);
    }

    private static bool Better((int E, int F) a, long aBits, (int E, int F) b, long bBits) =>
        aBits != bBits ? aBits < bBits : a.E != b.E ? a.E > b.E : a.F > b.F;

    private ((int E, int F) Params, long Bits) FindBest(int[] sample)
    {
        var best = (MaxExponent, MaxExponent);
        var bestBits = long.MaxValue;
        for (var e = 0; e <= MaxExponent; e++)
        {
            for (var f = 0; f <= e; f++)
            {
                var (bits, encodable) = Estimate(sample, e, f, bestBits);
                if (encodable < 2)
                {
                    continue;
                }

                if (Better((e, f), bits, best, bestBits))
                {
                    best = (e, f);
                    bestBits = bits;
                }
            }
        }

        return (best, bestBits);
    }

    private ((int E, int F) Params, long Bits) FindBestWithPresets(int[] sample, List<(int E, int F)> presets)
    {
        var best = presets[0];
        var bestBits = long.MaxValue;
        var notImproved = 0;
        foreach (var p in presets)
        {
            var (bits, _) = Estimate(sample, p.E, p.F, bestBits - 1);
            if (bits >= bestBits)
            {
                if (++notImproved == PresetGiveUpAfter)
                {
                    break;
                }

                continue;
            }

            best = p;
            bestBits = bits;
            notImproved = 0;
        }

        return (best, bestBits);
    }

    private (int E, int F) ChooseParams(int start, int n)
    {
        var sample = Sample(start, n);
        (int E, int F) chosen;
        if (_presets is not null)
        {
            var (presetParams, presetBits) = FindBestWithPresets(sample, _presets);
            chosen = presetParams;
            var plainBits = (long)sample.Length * 8 * _valueBytes;
            if (presetBits >= plainBits)
            {
                if (_researchSkip > 0)
                {
                    _researchSkip--;
                }
                else
                {
                    var (full, fullBits) = FindBest(sample);
                    if (fullBits < presetBits && fullBits < plainBits)
                    {
                        // The data changed scale: start sampling over with the new winner.
                        _researchWait = MinResearchWait;
                        _presets = null;
                        _presetCounts.Clear();
                        _vectorsProcessed = 0;
                        _presetCounts[full] = 1;
                        chosen = full;
                    }
                    else
                    {
                        _researchSkip = _researchWait;
                        _researchWait = Math.Min(2 * _researchWait, MaxResearchWait);
                    }
                }
            }
        }
        else
        {
            chosen = FindBest(sample).Params;
            _presetCounts[chosen] = _presetCounts.GetValueOrDefault(chosen) + 1;
        }

        if (_presets is null && ++_vectorsProcessed >= SamplerVectors)
        {
            _presets = _presetCounts.OrderByDescending(kv => kv.Value).ThenByDescending(kv => kv.Key.E).ThenByDescending(kv => kv.Key.F)
                .Take(MaxPresets).Select(kv => kv.Key).ToList();
        }

        return chosen;
    }
}
