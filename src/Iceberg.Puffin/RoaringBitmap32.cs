using System.Buffers.Binary;
using System.Numerics;

namespace Iceberg.Puffin;

/// <summary>How a container is held in memory and serialized.</summary>
internal enum ContainerKind
{
    Array,
    Bitmap,
    Run,
}

/// <summary>
/// One Roaring container: the set of low 16-bit values sharing a 16-bit key, held as a sorted array (at most 4096
/// values), a 65536-bit bitmap, or a list of runs. Container kinds change exactly as in Java's RoaringBitmap
/// (org.roaringbitmap 1.x): single adds grow arrays into bitmaps, range adds create run containers, unions follow
/// the per-kind rules, and <see cref="RunOptimize"/> picks run encoding where it is smaller. Serialization writes the
/// current kind, so a bitmap built by the same operations serializes to the same bytes as in Java.
/// </summary>
internal sealed class RoaringContainer
{
    public const int MaxArrayCardinality = 4096;
    private const int BitmapWords = 1024;
    private const int BitmapBytes = 8192;

    private ushort[] _array = [];
    private ulong[] _bitmap = [];
    private List<(int Start, int Last)> _runs = [];

    private RoaringContainer(ContainerKind kind) => Kind = kind;

    public ContainerKind Kind { get; private set; }

    public int Cardinality { get; private set; }

    public bool IsEmpty => Cardinality == 0;

    /// <summary>A new array container holding one value (Java's <c>new ArrayContainer().add(x)</c>).</summary>
    public static RoaringContainer Single(ushort value) =>
        new(ContainerKind.Array) { _array = [value, 0, 0, 0], Cardinality = 1 };

    /// <summary>Java's <c>Container.rangeOfOnes</c>: an array for up to 2 values, otherwise a run container.</summary>
    public static RoaringContainer RangeOfOnes(int first, int last)
    {
        var count = last - first + 1;
        if (count <= 2)
        {
            var array = new ushort[4];
            for (var i = 0; i < count; i++)
            {
                array[i] = (ushort)(first + i);
            }

            return new RoaringContainer(ContainerKind.Array) { _array = array, Cardinality = count };
        }

        return new RoaringContainer(ContainerKind.Run) { _runs = [(first, last)], Cardinality = count };
    }

    public RoaringContainer Clone() => new(Kind)
    {
        _array = (ushort[])_array.Clone(),
        _bitmap = (ulong[])_bitmap.Clone(),
        _runs = [.. _runs],
        Cardinality = Cardinality,
    };

    public bool Contains(ushort value)
    {
        switch (Kind)
        {
            case ContainerKind.Array:
                return Array.BinarySearch(_array, 0, Cardinality, value) >= 0;
            case ContainerKind.Bitmap:
                return (_bitmap[value >> 6] & (1UL << (value & 63))) != 0;
            default:
                var index = RunIndexAtOrBefore(value);
                return index >= 0 && _runs[index].Last >= value;
        }
    }

    /// <summary>Adds one value (Java <c>Container.add(char)</c>); returns false if it was present.</summary>
    public bool Add(ushort value)
    {
        if (Contains(value))
        {
            return false;
        }

        switch (Kind)
        {
            case ContainerKind.Array:
                if (Cardinality >= MaxArrayCardinality)
                {
                    ToBitmap();
                    SetBit(value);
                    return true;
                }

                var index = ~Array.BinarySearch(_array, 0, Cardinality, value);
                if (Cardinality == _array.Length)
                {
                    Array.Resize(ref _array, Math.Max(4, Math.Min(MaxArrayCardinality, Cardinality * 2)));
                }

                Array.Copy(_array, index, _array, index + 1, Cardinality - index);
                _array[index] = value;
                Cardinality++;
                return true;
            case ContainerKind.Bitmap:
                SetBit(value);
                return true;
            default:
                AddRun(value, value);
                return true;
        }
    }

    /// <summary>Adds every value in [<paramref name="first"/>, <paramref name="last"/>] (Java <c>Container.iadd</c>).</summary>
    public void AddRange(int first, int last)
    {
        switch (Kind)
        {
            case ContainerKind.Array:
                var lo = LowerBound(_array, Cardinality, first);
                var hi = LowerBound(_array, Cardinality, last + 1);
                var newCardinality = Cardinality - (hi - lo) + (last - first + 1);
                if (newCardinality > MaxArrayCardinality)
                {
                    ToBitmap();
                    SetBits(_bitmap, first, last);
                    Cardinality = PopCount(_bitmap);
                    return;
                }

                var merged = new ushort[Math.Max(4, newCardinality)];
                Array.Copy(_array, 0, merged, 0, lo);
                for (var v = first; v <= last; v++)
                {
                    merged[lo + v - first] = (ushort)v;
                }

                Array.Copy(_array, hi, merged, lo + (last - first + 1), Cardinality - hi);
                _array = merged;
                Cardinality = newCardinality;
                return;
            case ContainerKind.Bitmap:
                SetBits(_bitmap, first, last);
                Cardinality = PopCount(_bitmap);
                return;
            default:
                AddRun(first, last);
                return;
        }
    }

    /// <summary>
    /// In-place union with <paramref name="other"/>, following Java's <c>Container.ior</c> for every pair of kinds
    /// (including the conversions to a full run container and back to arrays).
    /// </summary>
    public void Or(RoaringContainer other)
    {
        switch (Kind, other.Kind)
        {
            case (ContainerKind.Array, ContainerKind.Array):
                if (Cardinality + other.Cardinality > MaxArrayCardinality)
                {
                    ToBitmap();
                    foreach (var v in other.Values())
                    {
                        SetBit(v);
                    }

                    if (Cardinality <= MaxArrayCardinality)
                    {
                        ToArray();
                    }
                    else if (IsFull)
                    {
                        MakeFullRun();
                    }

                    return;
                }

                var union = new ushort[Math.Max(4, Cardinality + other.Cardinality)];
                Cardinality = MergeSorted(_array.AsSpan(0, Cardinality), other._array.AsSpan(0, other.Cardinality), union);
                _array = union;
                return;
            case (ContainerKind.Array, ContainerKind.Bitmap):
            {
                var values = _array.AsSpan(0, Cardinality).ToArray();
                CopyFrom(other);
                foreach (var v in values)
                {
                    SetBit(v);
                }

                if (IsFull)
                {
                    MakeFullRun();
                }

                return;
            }

            case (ContainerKind.Array, ContainerKind.Run):
            {
                if (other.IsFull)
                {
                    MakeFullRun();
                    return;
                }

                var values = _array.AsSpan(0, Cardinality).ToArray();
                CopyFrom(other);
                foreach (var v in values)
                {
                    AddRun(v, v);
                }

                ToEfficientContainer();
                return;
            }

            case (ContainerKind.Bitmap, ContainerKind.Array):
                foreach (var v in other._array.AsSpan(0, other.Cardinality))
                {
                    SetBit(v);
                }

                return;
            case (ContainerKind.Bitmap, ContainerKind.Bitmap):
                for (var i = 0; i < BitmapWords; i++)
                {
                    _bitmap[i] |= other._bitmap[i];
                }

                Cardinality = PopCount(_bitmap);
                if (IsFull)
                {
                    MakeFullRun();
                }

                return;
            case (ContainerKind.Bitmap, ContainerKind.Run):
                foreach (var (start, last) in other._runs)
                {
                    SetBits(_bitmap, start, last);
                }

                Cardinality = PopCount(_bitmap);
                if (IsFull)
                {
                    MakeFullRun();
                }

                return;
            case (ContainerKind.Run, ContainerKind.Array):
                if (IsFull)
                {
                    return;
                }

                foreach (var v in other._array.AsSpan(0, other.Cardinality))
                {
                    AddRun(v, v);
                }

                ToEfficientContainer();
                return;
            case (ContainerKind.Run, ContainerKind.Bitmap):
            {
                if (IsFull)
                {
                    return;
                }

                var runs = _runs;
                CopyFrom(other);
                foreach (var (start, last) in runs)
                {
                    SetBits(_bitmap, start, last);
                }

                Cardinality = PopCount(_bitmap);
                if (IsFull)
                {
                    MakeFullRun();
                }

                return;
            }

            default: // Run | Run
                if (IsFull)
                {
                    return;
                }

                foreach (var (start, last) in other._runs)
                {
                    AddRun(start, last);
                }

                ToEfficientContainer();
                return;
        }
    }

    /// <summary>
    /// Java's <c>runOptimize</c>: an array or bitmap becomes a run container when that is strictly smaller
    /// (2 + 4·runs bytes vs 2·cardinality or 8192); a run container becomes an array or bitmap when the run form is
    /// larger than the smaller of the two (an array counted as 2 + 2·cardinality). Returns true when the kind changed.
    /// </summary>
    public bool RunOptimize()
    {
        var before = Kind;
        switch (Kind)
        {
            case ContainerKind.Array:
            case ContainerKind.Bitmap:
                var runs = NumberOfRuns();
                var plainSize = Kind == ContainerKind.Array ? 2 * Cardinality : BitmapBytes;
                if (plainSize > RunSize(runs))
                {
                    _runs = ComputeRuns();
                    _array = [];
                    _bitmap = [];
                    Kind = ContainerKind.Run;
                }

                break;
            default:
                ToEfficientContainer();
                break;
        }

        return Kind != before;
    }

    public IEnumerable<ushort> Values()
    {
        switch (Kind)
        {
            case ContainerKind.Array:
                for (var i = 0; i < Cardinality; i++)
                {
                    yield return _array[i];
                }

                break;
            case ContainerKind.Bitmap:
                for (var i = 0; i < BitmapWords; i++)
                {
                    var word = _bitmap[i];
                    while (word != 0)
                    {
                        yield return (ushort)((i << 6) + BitOperations.TrailingZeroCount(word));
                        word &= word - 1;
                    }
                }

                break;
            default:
                foreach (var (start, last) in _runs)
                {
                    for (var v = start; v <= last; v++)
                    {
                        yield return (ushort)v;
                    }
                }

                break;
        }
    }

    /// <summary>Bytes this container takes in the portable serialization.</summary>
    public int SerializedSize => Kind switch
    {
        ContainerKind.Array => 2 * Cardinality,
        ContainerKind.Bitmap => BitmapBytes,
        _ => RunSize(_runs.Count),
    };

    public int Write(Span<byte> destination)
    {
        switch (Kind)
        {
            case ContainerKind.Array:
                for (var i = 0; i < Cardinality; i++)
                {
                    BinaryPrimitives.WriteUInt16LittleEndian(destination[(2 * i)..], _array[i]);
                }

                return 2 * Cardinality;
            case ContainerKind.Bitmap:
                for (var i = 0; i < BitmapWords; i++)
                {
                    BinaryPrimitives.WriteUInt64LittleEndian(destination[(8 * i)..], _bitmap[i]);
                }

                return BitmapBytes;
            default:
                BinaryPrimitives.WriteUInt16LittleEndian(destination, (ushort)_runs.Count);
                for (var i = 0; i < _runs.Count; i++)
                {
                    BinaryPrimitives.WriteUInt16LittleEndian(destination[(2 + (4 * i))..], (ushort)_runs[i].Start);
                    BinaryPrimitives.WriteUInt16LittleEndian(destination[(4 + (4 * i))..], (ushort)(_runs[i].Last - _runs[i].Start));
                }

                return RunSize(_runs.Count);
        }
    }

    /// <summary>Reads one container body; <paramref name="cardinality"/> comes from the descriptive header.</summary>
    public static RoaringContainer Read(ReadOnlySpan<byte> source, bool isRun, int cardinality, out int consumed)
    {
        if (isRun)
        {
            Need(source, 2);
            int count = BinaryPrimitives.ReadUInt16LittleEndian(source);
            consumed = RunSize(count);
            Need(source, consumed);
            var runs = new List<(int, int)>(count);
            var total = 0;
            var previousLast = -1;
            for (var i = 0; i < count; i++)
            {
                int start = BinaryPrimitives.ReadUInt16LittleEndian(source[(2 + (4 * i))..]);
                int length = BinaryPrimitives.ReadUInt16LittleEndian(source[(4 + (4 * i))..]);
                if (start <= previousLast || start + length > ushort.MaxValue)
                {
                    throw Corrupt("run container runs overlap, are unsorted, or overflow");
                }

                previousLast = start + length;
                total += length + 1;
                runs.Add((start, previousLast));
            }

            if (total != cardinality)
            {
                throw Corrupt($"run container holds {total} values but its header says {cardinality}");
            }

            return new RoaringContainer(ContainerKind.Run) { _runs = runs, Cardinality = total };
        }

        if (cardinality > MaxArrayCardinality)
        {
            consumed = BitmapBytes;
            Need(source, consumed);
            var bitmap = new ulong[BitmapWords];
            for (var i = 0; i < BitmapWords; i++)
            {
                bitmap[i] = BinaryPrimitives.ReadUInt64LittleEndian(source[(8 * i)..]);
            }

            if (PopCount(bitmap) != cardinality)
            {
                throw Corrupt($"bitmap container cardinality does not match its header ({cardinality})");
            }

            return new RoaringContainer(ContainerKind.Bitmap) { _bitmap = bitmap, Cardinality = cardinality };
        }

        consumed = 2 * cardinality;
        Need(source, consumed);
        var values = new ushort[Math.Max(cardinality, 4)];
        for (var i = 0; i < cardinality; i++)
        {
            values[i] = BinaryPrimitives.ReadUInt16LittleEndian(source[(2 * i)..]);
            if (i > 0 && values[i] <= values[i - 1])
            {
                throw Corrupt("array container values are not strictly increasing");
            }
        }

        return new RoaringContainer(ContainerKind.Array) { _array = values, Cardinality = cardinality };
    }

    internal static IcebergException Corrupt(string message) => new("Invalid Roaring bitmap: " + message);

    private bool IsFull => Cardinality == 65536;

    private static int RunSize(int runs) => 2 + (4 * runs);

    private int NumberOfRuns()
    {
        switch (Kind)
        {
            case ContainerKind.Array:
                var runs = 0;
                for (var i = 0; i < Cardinality; i++)
                {
                    if (i == 0 || _array[i] != _array[i - 1] + 1)
                    {
                        runs++;
                    }
                }

                return runs;
            case ContainerKind.Bitmap:
                var count = 0;
                for (var i = 0; i < BitmapWords - 1; i++)
                {
                    var word = _bitmap[i];
                    count += BitOperations.PopCount(~word & (word << 1)) + (int)((word >> 63) & ~_bitmap[i + 1] & 1);
                }

                var lastWord = _bitmap[BitmapWords - 1];
                return count + BitOperations.PopCount(~lastWord & (lastWord << 1)) + (int)(lastWord >> 63);
            default:
                return _runs.Count;
        }
    }

    private List<(int Start, int Last)> ComputeRuns()
    {
        var runs = new List<(int, int)>();
        var start = -1;
        var previous = -2;
        foreach (int v in Values())
        {
            if (v != previous + 1)
            {
                if (start >= 0)
                {
                    runs.Add((start, previous));
                }

                start = v;
            }

            previous = v;
        }

        if (start >= 0)
        {
            runs.Add((start, previous));
        }

        return runs;
    }

    // RunContainer.toEfficientContainer: keep runs unless an array (2 + 2·card bytes) or a bitmap is smaller.
    private void ToEfficientContainer()
    {
        var runSize = RunSize(_runs.Count);
        if (runSize <= Math.Min(BitmapBytes, (2 * Cardinality) + 2))
        {
            return;
        }

        if (Cardinality <= MaxArrayCardinality)
        {
            ToArray();
        }
        else
        {
            ToBitmap();
        }
    }

    private void ToBitmap()
    {
        var bitmap = new ulong[BitmapWords];
        foreach (var v in Values())
        {
            bitmap[v >> 6] |= 1UL << (v & 63);
        }

        _bitmap = bitmap;
        _array = [];
        _runs = [];
        Kind = ContainerKind.Bitmap;
    }

    private void ToArray()
    {
        var array = new ushort[Math.Max(4, Cardinality)];
        var i = 0;
        foreach (var v in Values())
        {
            array[i++] = v;
        }

        _array = array;
        _bitmap = [];
        _runs = [];
        Kind = ContainerKind.Array;
    }

    private void MakeFullRun()
    {
        _runs = [(0, 65535)];
        _array = [];
        _bitmap = [];
        Cardinality = 65536;
        Kind = ContainerKind.Run;
    }

    private void CopyFrom(RoaringContainer other)
    {
        Kind = other.Kind;
        _array = (ushort[])other._array.Clone();
        _bitmap = (ulong[])other._bitmap.Clone();
        _runs = [.. other._runs];
        Cardinality = other.Cardinality;
    }

    private void SetBit(ushort value)
    {
        ref var word = ref _bitmap[value >> 6];
        var mask = 1UL << (value & 63);
        if ((word & mask) == 0)
        {
            word |= mask;
            Cardinality++;
        }
    }

    /// <summary>Index of the last run starting at or before <paramref name="value"/>, or -1.</summary>
    private int RunIndexAtOrBefore(int value)
    {
        int lo = 0, hi = _runs.Count - 1, result = -1;
        while (lo <= hi)
        {
            var mid = (lo + hi) >>> 1;
            if (_runs[mid].Start <= value)
            {
                result = mid;
                lo = mid + 1;
            }
            else
            {
                hi = mid - 1;
            }
        }

        return result;
    }

    /// <summary>Adds [first, last] to the run list, merging overlapping and adjacent runs.</summary>
    private void AddRun(int first, int last)
    {
        // Runs that overlap or touch [first, last] form the contiguous block [from, to).
        var from = RunIndexAtOrBefore(first);
        if (from < 0 || _runs[from].Last < first - 1)
        {
            from++;
        }

        var to = from;
        var start = first;
        var end = last;
        while (to < _runs.Count && _runs[to].Start <= last + 1)
        {
            start = Math.Min(start, _runs[to].Start);
            end = Math.Max(end, _runs[to].Last);
            Cardinality -= _runs[to].Last - _runs[to].Start + 1;
            to++;
        }

        _runs.RemoveRange(from, to - from);
        _runs.Insert(from, (start, end));
        Cardinality += end - start + 1;
    }

    private static int LowerBound(ushort[] array, int count, int value)
    {
        int lo = 0, hi = count;
        while (lo < hi)
        {
            var mid = (lo + hi) >>> 1;
            if (array[mid] < value)
            {
                lo = mid + 1;
            }
            else
            {
                hi = mid;
            }
        }

        return lo;
    }

    private static int MergeSorted(ReadOnlySpan<ushort> a, ReadOnlySpan<ushort> b, Span<ushort> output)
    {
        int i = 0, j = 0, n = 0;
        while (i < a.Length && j < b.Length)
        {
            if (a[i] < b[j])
            {
                output[n++] = a[i++];
            }
            else if (a[i] > b[j])
            {
                output[n++] = b[j++];
            }
            else
            {
                output[n++] = a[i++];
                j++;
            }
        }

        while (i < a.Length)
        {
            output[n++] = a[i++];
        }

        while (j < b.Length)
        {
            output[n++] = b[j++];
        }

        return n;
    }

    private static void SetBits(ulong[] bitmap, int first, int last)
    {
        var firstWord = first >> 6;
        var lastWord = last >> 6;
        var firstMask = ~0UL << (first & 63);
        var lastMask = ~0UL >> (63 - (last & 63));
        if (firstWord == lastWord)
        {
            bitmap[firstWord] |= firstMask & lastMask;
            return;
        }

        bitmap[firstWord] |= firstMask;
        for (var i = firstWord + 1; i < lastWord; i++)
        {
            bitmap[i] = ~0UL;
        }

        bitmap[lastWord] |= lastMask;
    }

    private static int PopCount(ulong[] bitmap)
    {
        var count = 0;
        foreach (var word in bitmap)
        {
            count += BitOperations.PopCount(word);
        }

        return count;
    }

    private static void Need(ReadOnlySpan<byte> source, int length)
    {
        if (source.Length < length)
        {
            throw Corrupt("truncated container");
        }
    }
}

/// <summary>
/// A 32-bit Roaring bitmap with the standard portable serialization
/// (https://github.com/RoaringBitmap/RoaringFormatSpec), mirroring Java's <c>org.roaringbitmap.RoaringBitmap</c> for
/// <c>add(int)</c>, <c>add(long, long)</c>, <c>or</c> and <c>runOptimize</c>.
/// </summary>
internal sealed class RoaringBitmap32
{
    private const int SerialCookieNoRunContainer = 12346;
    private const int SerialCookie = 12347;
    private const int NoOffsetThreshold = 4;

    private readonly List<ushort> _keys = [];
    private readonly List<RoaringContainer> _containers = [];

    public bool IsEmpty => _containers.Count == 0;

    public long Cardinality
    {
        get
        {
            long total = 0;
            foreach (var c in _containers)
            {
                total += c.Cardinality;
            }

            return total;
        }
    }

    public RoaringBitmap32 Clone()
    {
        var copy = new RoaringBitmap32();
        copy._keys.AddRange(_keys);
        copy._containers.AddRange(_containers.Select(c => c.Clone()));
        return copy;
    }

    public bool Add(uint value)
    {
        var key = (ushort)(value >> 16);
        var index = _keys.BinarySearch(key);
        if (index >= 0)
        {
            return _containers[index].Add((ushort)value);
        }

        _keys.Insert(~index, key);
        _containers.Insert(~index, RoaringContainer.Single((ushort)value));
        return true;
    }

    /// <summary>Adds every value in [<paramref name="first"/>, <paramref name="last"/>] (Java <c>add(long, long)</c>).</summary>
    public void AddRange(uint first, uint last)
    {
        var firstKey = first >> 16;
        var lastKey = last >> 16;
        for (var key = firstKey; key <= lastKey; key++)
        {
            var lo = key == firstKey ? (int)(first & 0xFFFF) : 0;
            var hi = key == lastKey ? (int)(last & 0xFFFF) : 0xFFFF;
            var index = _keys.BinarySearch((ushort)key);
            if (index >= 0)
            {
                _containers[index].AddRange(lo, hi);
            }
            else
            {
                _keys.Insert(~index, (ushort)key);
                _containers.Insert(~index, RoaringContainer.RangeOfOnes(lo, hi));
            }
        }
    }

    public bool Contains(uint value)
    {
        var index = _keys.BinarySearch((ushort)(value >> 16));
        return index >= 0 && _containers[index].Contains((ushort)value);
    }

    public void Or(RoaringBitmap32 other)
    {
        for (var i = 0; i < other._keys.Count; i++)
        {
            var index = _keys.BinarySearch(other._keys[i]);
            if (index >= 0)
            {
                _containers[index].Or(other._containers[i]);
            }
            else
            {
                _keys.Insert(~index, other._keys[i]);
                _containers.Insert(~index, other._containers[i].Clone());
            }
        }
    }

    /// <summary>Java's <c>runOptimize()</c> over every container; true when any container changed kind.</summary>
    public bool RunOptimize()
    {
        var changed = false;
        foreach (var container in _containers)
        {
            changed |= container.RunOptimize();
        }

        return changed;
    }

    public IEnumerable<uint> Values()
    {
        for (var i = 0; i < _keys.Count; i++)
        {
            var high = (uint)_keys[i] << 16;
            foreach (var low in _containers[i].Values())
            {
                yield return high | low;
            }
        }
    }

    internal IEnumerable<ContainerKind> ContainerKinds => _containers.Select(c => c.Kind);

    private bool HasRun => _containers.Any(c => c.Kind == ContainerKind.Run);

    private int HeaderSize
    {
        get
        {
            var n = _containers.Count;
            return HasRun
                ? 4 + ((n + 7) / 8) + (4 * n) + (n >= NoOffsetThreshold ? 4 * n : 0)
                : 8 + (8 * n);
        }
    }

    /// <summary>The serialized size with the containers as they are (no run optimization).</summary>
    public int SerializedSize => HeaderSize + _containers.Sum(c => c.SerializedSize);

    public int Serialize(Span<byte> destination)
    {
        var n = _containers.Count;
        var hasRun = HasRun;
        var pos = 0;
        if (hasRun)
        {
            BinaryPrimitives.WriteInt32LittleEndian(destination, SerialCookie | ((n - 1) << 16));
            pos = 4;
            var flags = destination.Slice(pos, (n + 7) / 8);
            flags.Clear();
            for (var i = 0; i < n; i++)
            {
                if (_containers[i].Kind == ContainerKind.Run)
                {
                    flags[i / 8] |= (byte)(1 << (i % 8));
                }
            }

            pos += flags.Length;
        }
        else
        {
            BinaryPrimitives.WriteInt32LittleEndian(destination, SerialCookieNoRunContainer);
            BinaryPrimitives.WriteInt32LittleEndian(destination[4..], n);
            pos = 8;
        }

        for (var i = 0; i < n; i++)
        {
            BinaryPrimitives.WriteUInt16LittleEndian(destination[pos..], _keys[i]);
            BinaryPrimitives.WriteUInt16LittleEndian(destination[(pos + 2)..], (ushort)(_containers[i].Cardinality - 1));
            pos += 4;
        }

        if (!hasRun || n >= NoOffsetThreshold)
        {
            var offset = HeaderSize;
            for (var i = 0; i < n; i++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(destination[pos..], offset);
                pos += 4;
                offset += _containers[i].SerializedSize;
            }
        }

        for (var i = 0; i < n; i++)
        {
            pos += _containers[i].Write(destination[pos..]);
        }

        return pos;
    }

    /// <summary>Reads one portable-format bitmap from the start of <paramref name="source"/>.</summary>
    public static RoaringBitmap32 Deserialize(ReadOnlySpan<byte> source, out int consumed)
    {
        if (source.Length < 4)
        {
            throw RoaringContainer.Corrupt("truncated cookie");
        }

        var cookie = BinaryPrimitives.ReadInt32LittleEndian(source);
        int n;
        var pos = 4;
        ReadOnlySpan<byte> runFlags = default;
        bool hasRunCookie;
        if ((cookie & 0xFFFF) == SerialCookie)
        {
            hasRunCookie = true;
            n = (int)((uint)cookie >> 16) + 1;
            var flagBytes = (n + 7) / 8;
            Need(source, pos + flagBytes);
            runFlags = source.Slice(pos, flagBytes);
            pos += flagBytes;
        }
        else if (cookie == SerialCookieNoRunContainer)
        {
            hasRunCookie = false;
            Need(source, 8);
            n = BinaryPrimitives.ReadInt32LittleEndian(source[4..]);
            if (n < 0 || n > 65536)
            {
                throw RoaringContainer.Corrupt($"invalid container count {n}");
            }

            pos = 8;
        }
        else
        {
            throw RoaringContainer.Corrupt($"unknown cookie 0x{cookie:X8}");
        }

        Need(source, pos + (4 * n));
        var headers = source.Slice(pos, 4 * n);
        pos += 4 * n;
        if (!hasRunCookie || n >= NoOffsetThreshold)
        {
            Need(source, pos + (4 * n));
            pos += 4 * n; // container offsets: containers are contiguous, so they are not needed
        }

        var bitmap = new RoaringBitmap32();
        var previousKey = -1;
        for (var i = 0; i < n; i++)
        {
            int key = BinaryPrimitives.ReadUInt16LittleEndian(headers[(4 * i)..]);
            var cardinality = BinaryPrimitives.ReadUInt16LittleEndian(headers[((4 * i) + 2)..]) + 1;
            if (key <= previousKey)
            {
                throw RoaringContainer.Corrupt("container keys are not strictly increasing");
            }

            previousKey = key;
            var isRun = hasRunCookie && (runFlags[i / 8] & (1 << (i % 8))) != 0;
            var container = RoaringContainer.Read(source[pos..], isRun, cardinality, out var size);
            pos += size;
            bitmap._keys.Add((ushort)key);
            bitmap._containers.Add(container);
        }

        consumed = pos;
        return bitmap;
    }

    private static void Need(ReadOnlySpan<byte> source, int length)
    {
        if (source.Length < length)
        {
            throw RoaringContainer.Corrupt("truncated header");
        }
    }
}
