using System.Buffers.Binary;
using Iceberg.Types;

namespace Iceberg.Puffin;

/// <summary>The DataSketches update-sketch families this library implements.</summary>
public enum ThetaSketchFamily
{
    /// <summary>
    /// QuickSelect: keeps up to 15/16 of 2k hashes and trims to the k smallest when full. The DataSketches default.
    /// </summary>
    QuickSelect,

    /// <summary>
    /// Alpha (TCF): after k distinct values, lowers theta by k/(k+1) on every new value, giving a slightly smaller
    /// error. Iceberg's Spark NDV action (<c>ThetaSketchAgg</c>) builds this family. Requires k ≥ 512.
    /// </summary>
    Alpha,
}

/// <summary>Constants and helpers shared by the theta sketch types.</summary>
public static class ThetaSketches
{
    /// <summary>The DataSketches default update seed.</summary>
    public const long DefaultSeed = 9001;

    /// <summary>log2 of the default nominal entries (4096), the DataSketches and Iceberg default.</summary>
    public const int DefaultLgNominalEntries = 12;

    /// <summary>Smallest supported log2 nominal entries.</summary>
    public const int MinLgNominalEntries = 4;

    /// <summary>Smallest log2 nominal entries of the Alpha family (k = 512).</summary>
    public const int MinAlphaLgNominalEntries = 9;

    /// <summary>Largest supported log2 nominal entries.</summary>
    public const int MaxLgNominalEntries = 26;

    /// <summary>Theta = 1.0, as a 63-bit fixed-point value.</summary>
    public const long MaxTheta = long.MaxValue;

    /// <summary><see cref="long.MaxValue"/> as a double (2^63), the divisor DataSketches uses for theta.</summary>
    internal const double LongMaxAsDouble = 9.223372036854775807E18;

    /// <summary>The 16-bit seed hash stored in serialized sketches: MurmurHash3 of the 8-byte seed with seed 0.</summary>
    public static ushort ComputeSeedHash(long seed)
    {
        Span<byte> bytes = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, seed);
        var seedHash = (ushort)(MurmurHash3.Hash128(bytes, 0).H1 & 0xFFFF);
        return seedHash != 0
            ? seedHash
            : throw new ArgumentException($"Seed {seed} produces a seed hash of zero; choose another seed", nameof(seed));
    }

    /// <summary>The 63-bit hash DataSketches uses for a value: the first MurmurHash3 x64-128 word, shifted right by one.</summary>
    public static long Hash(ReadOnlySpan<byte> data, long seed = DefaultSeed) =>
        (long)(MurmurHash3.Hash128(data, (ulong)seed).H1 >> 1);

    /// <summary>
    /// Approximate lower bound on the number of distinct values for <paramref name="retained"/> hashes at sampling
    /// rate <paramref name="theta"/> (DataSketches' binomial bounds), at 1, 2 or 3 standard deviations.
    /// </summary>
    public static double BinomialLowerBound(long retained, double theta, int numStdDevs) =>
        BinomialBounds.LowerBound(retained, theta, numStdDevs, noDataSeen: false);

    /// <summary>Approximate upper bound counterpart of <see cref="BinomialLowerBound"/>.</summary>
    public static double BinomialUpperBound(long retained, double theta, int numStdDevs) =>
        BinomialBounds.UpperBound(retained, theta, numStdDevs, noDataSeen: false);

    /// <summary>The standard theta estimator, computed as DataSketches-java does: count × (2^63 / theta).</summary>
    internal static double Estimate(long theta, int retained) => retained * (LongMaxAsDouble / theta);

    /// <summary>Java's double-to-long conversion: truncates toward zero, saturates, and maps NaN to 0.</summary>
    internal static long JavaToLong(double value) =>
        double.IsNaN(value) ? 0
        : value >= LongMaxAsDouble ? long.MaxValue
        : value <= -LongMaxAsDouble ? long.MinValue
        : (long)value;

    /// <summary>The initial theta for sampling probability <paramref name="p"/> (float, as in DataSketches).</summary>
    internal static long StartingTheta(float p) => JavaToLong(p * LongMaxAsDouble);

    /// <summary>Hash table rebuild threshold at full size (15/16 of 2k slots).</summary>
    internal static int RebuildThreshold(int lgNominalEntries) => (int)Math.Floor(15.0 / 16.0 * (1 << (lgNominalEntries + 1)));

    internal static void CheckLgNominalEntries(int lgNominalEntries, ThetaSketchFamily family = ThetaSketchFamily.QuickSelect)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(lgNominalEntries,
            family == ThetaSketchFamily.Alpha ? MinAlphaLgNominalEntries : MinLgNominalEntries);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(lgNominalEntries, MaxLgNominalEntries);
    }

    internal static void CheckSamplingProbability(float p)
    {
        if (!(p > 0f && p <= 1f))
        {
            throw new ArgumentOutOfRangeException(nameof(p), p, "The sampling probability must be in (0, 1]");
        }
    }

    /// <summary>
    /// Keeps the <paramref name="k"/> smallest hashes of <paramref name="entries"/> and returns the new theta
    /// (the (k+1)-th smallest hash), like the DataSketches QuickSelect rebuild.
    /// </summary>
    internal static long Rebuild(HashSet<long> entries, int k)
    {
        var sorted = entries.ToArray();
        Array.Sort(sorted);
        var theta = sorted[k];
        entries.Clear();
        for (var i = 0; i < k; i++)
        {
            entries.Add(sorted[i]);
        }

        return theta;
    }
}

/// <summary>
/// An updatable theta sketch for counting distinct values, compatible with the Apache DataSketches update sketches
/// (MurmurHash3 x64-128, default seed 9001, nominal entries k = 2^lgK) of the QuickSelect or Alpha family, with an
/// optional up-front sampling probability p. Its <see cref="Compact"/> form serializes to the
/// <c>apache-datasketches-theta-v1</c> blob format.
/// </summary>
/// <remarks>
/// Values are hashed exactly as given; for Iceberg NDV statistics feed Iceberg's single-value binary serialization
/// (<see cref="Update(IcebergType, object?)"/>). Empty inputs are ignored, as in DataSketches-java. Estimates,
/// bounds and retained hashes match datasketches-java 6.2 (and, for QuickSelect, datasketches-cpp) exactly.
/// </remarks>
public sealed class UpdateThetaSketch
{
    private readonly HashSet<long> _entries = [];
    private readonly int _nominalEntries;
    private readonly int _rebuildThreshold;
    private readonly double _alpha;
    private readonly long _split1;
    private long _theta;
    private bool _dirty; // Alpha only: _entries may hold hashes ≥ theta

    /// <param name="lgNominalEntries">log2 of the nominal entries k (default 12, i.e. k = 4096; at least 9 for Alpha).</param>
    /// <param name="seed">Hash seed (default 9001).</param>
    /// <param name="samplingProbability">Up-front sampling probability p in (0, 1] (default 1).</param>
    /// <param name="family">Sketch family (default QuickSelect, the DataSketches default).</param>
    public UpdateThetaSketch(
        int lgNominalEntries = ThetaSketches.DefaultLgNominalEntries,
        long seed = ThetaSketches.DefaultSeed,
        float samplingProbability = 1f,
        ThetaSketchFamily family = ThetaSketchFamily.QuickSelect)
    {
        if (family is not (ThetaSketchFamily.QuickSelect or ThetaSketchFamily.Alpha))
        {
            throw new ArgumentOutOfRangeException(nameof(family), family, "Unknown theta sketch family");
        }

        ThetaSketches.CheckLgNominalEntries(lgNominalEntries, family);
        ThetaSketches.CheckSamplingProbability(samplingProbability);
        LgNominalEntries = lgNominalEntries;
        Seed = seed;
        SeedHash = ThetaSketches.ComputeSeedHash(seed);
        SamplingProbability = samplingProbability;
        Family = family;
        _nominalEntries = 1 << lgNominalEntries;
        _rebuildThreshold = ThetaSketches.RebuildThreshold(lgNominalEntries);
        _theta = ThetaSketches.StartingTheta(samplingProbability);
        if (family == ThetaSketchFamily.Alpha)
        {
            double nominal = _nominalEntries;
            _alpha = nominal / (nominal + 1.0);
            _split1 = ThetaSketches.JavaToLong(samplingProbability * (_alpha + 1.0) / 2.0 * ThetaSketches.LongMaxAsDouble);
        }
    }

    /// <summary>The sketch family.</summary>
    public ThetaSketchFamily Family { get; }

    /// <summary>log2 of the nominal entries k.</summary>
    public int LgNominalEntries { get; }

    /// <summary>The hash seed.</summary>
    public long Seed { get; }

    /// <summary>The 16-bit seed hash recorded in serialized sketches.</summary>
    public ushort SeedHash { get; }

    /// <summary>The up-front sampling probability p.</summary>
    public float SamplingProbability { get; }

    /// <summary>True until a non-empty value has been offered.</summary>
    public bool IsEmpty { get; private set; } = true;

    /// <summary>Theta as a 63-bit fixed-point value (<see cref="ThetaSketches.MaxTheta"/> = 1.0).</summary>
    public long ThetaLong => Family == ThetaSketchFamily.QuickSelect && IsEmpty ? ThetaSketches.MaxTheta : _theta;

    /// <summary>Theta as a fraction in (0, 1].</summary>
    public double Theta => ThetaLong / ThetaSketches.LongMaxAsDouble;

    /// <summary>True once the sketch is sampling (theta &lt; 1) and has seen data.</summary>
    public bool IsEstimationMode => ThetaLong < ThetaSketches.MaxTheta && !IsEmpty;

    /// <summary>Number of retained hashes (those below theta).</summary>
    public int RetainedEntries => _dirty ? _entries.Count(h => h < _theta) : _entries.Count;

    /// <summary>
    /// Estimated number of distinct values. QuickSelect: retained / theta. Alpha: the same until k distinct values,
    /// then k / theta (the Alpha estimator).
    /// </summary>
    public double Estimate =>
        Family == ThetaSketchFamily.Alpha && _theta <= _split1
            ? _nominalEntries * (ThetaSketches.LongMaxAsDouble / _theta)
            : ThetaSketches.Estimate(_theta, _entries.Count);

    /// <summary>Approximate lower bound of the distinct count at 1, 2 or 3 standard deviations.</summary>
    public double GetLowerBound(int numStdDevs)
    {
        BinomialBounds.CheckNumStdDevs(numStdDevs);
        if (!IsEstimationMode)
        {
            return RetainedEntries;
        }

        if (Family == ThetaSketchFamily.QuickSelect)
        {
            return BinomialBounds.LowerBound(RetainedEntries, Theta, numStdDevs, IsEmpty);
        }

        var valid = RetainedEntries;
        if (valid <= 0)
        {
            return 0.0;
        }

        var lb = Estimate - (numStdDevs * Math.Sqrt(AlphaVariance(valid)));
        return Math.Max(lb, 0.0);
    }

    /// <summary>Approximate upper bound of the distinct count at 1, 2 or 3 standard deviations.</summary>
    public double GetUpperBound(int numStdDevs)
    {
        BinomialBounds.CheckNumStdDevs(numStdDevs);
        if (!IsEstimationMode)
        {
            return RetainedEntries;
        }

        return Family == ThetaSketchFamily.QuickSelect
            ? BinomialBounds.UpperBound(RetainedEntries, Theta, numStdDevs, IsEmpty)
            : Estimate + (numStdDevs * Math.Sqrt(AlphaVariance(RetainedEntries)));
    }

    /// <summary>Offers a value given as bytes; empty spans are ignored.</summary>
    public void Update(ReadOnlySpan<byte> data)
    {
        if (data.IsEmpty)
        {
            return;
        }

        UpdateHash(ThetaSketches.Hash(data, Seed));
    }

    /// <summary>Offers a value of an Iceberg primitive type, hashed as its single-value binary serialization; null is ignored.</summary>
    public void Update(IcebergType type, object? value)
    {
        ArgumentNullException.ThrowIfNull(type);
        if (value is not null)
        {
            Update(Conversions.ToBytes(type, value));
        }
    }

    /// <summary>Returns an immutable, ordered compact copy of the sketch (hashes below theta).</summary>
    public CompactThetaSketch Compact()
    {
        var theta = ThetaLong;
        var hashes = (_dirty ? _entries.Where(h => h < _theta) : _entries).ToArray();
        Array.Sort(hashes);
        var empty = IsEmpty || (hashes.Length == 0 && theta == ThetaSketches.MaxTheta);
        return empty
            ? new CompactThetaSketch([], ThetaSketches.MaxTheta, true, SeedHash)
            : new CompactThetaSketch(hashes, theta, false, SeedHash);
    }

    private void UpdateHash(long hash)
    {
        IsEmpty = false;
        if (hash >= _theta || hash == 0)
        {
            return;
        }

        if (!_entries.Add(hash))
        {
            return;
        }

        if (Family == ThetaSketchFamily.QuickSelect)
        {
            if (_entries.Count > _rebuildThreshold)
            {
                _theta = ThetaSketches.Rebuild(_entries, _nominalEntries);
            }

            return;
        }

        // Alpha: theta shrinks by k/(k+1) for every new value once more than k distinct values were seen.
        if (_theta <= _split1 || _entries.Count > _nominalEntries)
        {
            _theta = ThetaSketches.JavaToLong(_theta * _alpha);
            _dirty = true;
        }

        if (_dirty && _entries.Count > _rebuildThreshold)
        {
            _entries.RemoveWhere(h => h >= _theta);
            _dirty = false;
        }
    }

    // HeapAlphaSketch.getVariance (datasketches-java), evaluated in the same order.
    private double AlphaVariance(int count)
    {
        double k = _nominalEntries;
        double p = SamplingProbability;
        var theta = Theta;
        var kPlus1 = k + 1.0;
        var y = 1.0 / p;
        var ySq = y * y;
        var ySqMinusY = ySq - y;
        var split1 = p * (_alpha + 1.0) / 2.0;
        var r = theta > split1 ? 0 : theta > _alpha * split1 ? 1 : 2;
        double result;
        if (r == 0)
        {
            result = count * ySqMinusY;
        }
        else if (r == 1)
        {
            result = kPlus1 * ySqMinusY;
        }
        else
        {
            var b = 1.0 / _alpha;
            var bSq = b * b;
            var x = p / theta;
            var xSq = x * x;
            var term1 = kPlus1 * ySqMinusY;
            var term2 = y / (1.0 - bSq);
            var term3 = (y * bSq) - (y * xSq) - b - bSq + x + (x * b);
            result = term1 + (term2 * term3);
        }

        var term4 = (1 - theta) / (theta * theta);
        return result + term4;
    }
}

/// <summary>
/// Union of theta sketches (e.g. per-file or per-partition NDV sketches into a table-level sketch), equivalent to the
/// DataSketches theta union with the same nominal entries: theta is the minimum of the inputs' thetas and the
/// result keeps at most k hashes.
/// </summary>
public sealed class ThetaUnion
{
    private readonly HashSet<long> _entries = [];
    private readonly int _nominalEntries;
    private readonly int _rebuildThreshold;
    private long _tableTheta = ThetaSketches.MaxTheta;
    private long _unionTheta = ThetaSketches.MaxTheta;
    private bool _isEmpty = true;

    /// <param name="lgNominalEntries">log2 of the nominal entries k of the result.</param>
    /// <param name="seed">Seed the input sketches must have been built with.</param>
    public ThetaUnion(int lgNominalEntries = ThetaSketches.DefaultLgNominalEntries, long seed = ThetaSketches.DefaultSeed)
    {
        ThetaSketches.CheckLgNominalEntries(lgNominalEntries);
        SeedHash = ThetaSketches.ComputeSeedHash(seed);
        _nominalEntries = 1 << lgNominalEntries;
        _rebuildThreshold = ThetaSketches.RebuildThreshold(lgNominalEntries);
    }

    /// <summary>The seed hash every input must carry.</summary>
    public ushort SeedHash { get; }

    /// <summary>Adds an update sketch to the union.</summary>
    public void Update(UpdateThetaSketch sketch)
    {
        ArgumentNullException.ThrowIfNull(sketch);
        Update(sketch.Compact());
    }

    /// <summary>Adds a compact sketch to the union.</summary>
    /// <exception cref="ArgumentException">The sketch was built with a different seed.</exception>
    public void Update(CompactThetaSketch sketch)
    {
        ArgumentNullException.ThrowIfNull(sketch);
        if (sketch.IsEmpty)
        {
            return;
        }

        if (sketch.SeedHash != SeedHash)
        {
            throw new ArgumentException("The sketch was built with a different seed", nameof(sketch));
        }

        _isEmpty = false;
        _unionTheta = Math.Min(_unionTheta, sketch.ThetaLong);
        foreach (var hash in sketch.Hashes)
        {
            if (hash >= _unionTheta || hash >= _tableTheta)
            {
                break; // hashes are ordered
            }

            if (_entries.Add(hash) && _entries.Count > _rebuildThreshold)
            {
                _tableTheta = ThetaSketches.Rebuild(_entries, _nominalEntries);
            }
        }

        _unionTheta = Math.Min(_unionTheta, _tableTheta);
    }

    /// <summary>The union so far, as an ordered compact sketch with at most k retained hashes.</summary>
    public CompactThetaSketch Result()
    {
        if (_isEmpty)
        {
            return new CompactThetaSketch([], ThetaSketches.MaxTheta, true, SeedHash);
        }

        var theta = Math.Min(_unionTheta, _tableTheta);
        var hashes = _entries.Where(h => h < theta).ToArray();
        Array.Sort(hashes);
        if (hashes.Length > _nominalEntries)
        {
            theta = hashes[_nominalEntries];
            hashes = hashes[.._nominalEntries];
        }

        return new CompactThetaSketch(hashes, theta, false, SeedHash);
    }
}
