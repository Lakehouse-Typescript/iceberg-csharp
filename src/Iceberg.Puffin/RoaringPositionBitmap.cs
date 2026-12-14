using System.Buffers.Binary;
using System.Collections;

namespace Iceberg.Puffin;

/// <summary>How <see cref="RoaringPositionBitmap.Serialize(RoaringBucketLayout)"/> writes the 32-bit buckets.</summary>
public enum RoaringBucketLayout
{
    /// <summary>
    /// Like Iceberg Java's <c>RoaringPositionBitmap</c>: one bucket for every key from 0 up to the highest allocated
    /// key, empty ones included. The default; byte-identical with Java.
    /// </summary>
    Java,

    /// <summary>Only non-empty buckets, like CRoaring's portable 64-bit format (pyroaring <c>BitMap64</c>).</summary>
    Sparse,
}

/// <summary>
/// A set of non-negative 64-bit row positions, stored as 32-bit Roaring bitmaps keyed by the upper 32 bits of the
/// position, compatible with Iceberg Java's <c>RoaringPositionBitmap</c> and the Roaring 64-bit "portable"
/// serialization used by deletion vectors: an 8-byte little-endian bucket count, then per bucket (ascending key) a
/// 4-byte little-endian key followed by a standard 32-bit Roaring bitmap.
/// </summary>
/// <remarks>
/// Containers behave exactly like Java's RoaringBitmap: single positions go to array containers (bitmaps beyond 4096
/// values), ranges become run containers, unions and <see cref="RunLengthEncode"/> convert between kinds by the same
/// rules. So a bitmap built with the same <see cref="Add"/>, <see cref="AddRange"/>, <see cref="Or"/> calls as a Java
/// one serializes to identical bytes. Not thread-safe.
/// </remarks>
public sealed class RoaringPositionBitmap : IEnumerable<long>
{
    /// <summary>The largest key the portable format allows for positive positions.</summary>
    private const uint MaxKey = int.MaxValue;

    private readonly List<uint> _keys = [];
    private readonly List<RoaringBitmap32> _bitmaps = [];

    /// <summary>Number of buckets Java would hold (its bitmap array length), possibly beyond the last non-empty one.</summary>
    private long _allocatedBuckets;

    /// <summary>Creates an empty bitmap.</summary>
    public RoaringPositionBitmap()
    {
    }

    /// <summary>Creates a bitmap holding <paramref name="positions"/>, added one by one.</summary>
    public RoaringPositionBitmap(IEnumerable<long> positions)
    {
        ArgumentNullException.ThrowIfNull(positions);
        foreach (var position in positions)
        {
            Add(position);
        }
    }

    /// <summary>The number of positions in the set.</summary>
    public long Cardinality
    {
        get
        {
            long total = 0;
            foreach (var bitmap in _bitmaps)
            {
                total += bitmap.Cardinality;
            }

            return total;
        }
    }

    /// <summary>True when no position is set.</summary>
    public bool IsEmpty => _bitmaps.All(b => b.IsEmpty);

    /// <summary>Adds a position; returns false if it was already present.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The position is negative.</exception>
    public bool Add(long position)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(position);
        var key = (uint)(position >>> 32);
        Allocate(key + 1L);
        return GetOrCreate(key).Add((uint)position);
    }

    /// <summary>Adds every position in [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) as runs.</summary>
    public void AddRange(long startInclusive, long endExclusive)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(startInclusive);
        ArgumentOutOfRangeException.ThrowIfLessThan(endExclusive, startInclusive);
        if (startInclusive == endExclusive)
        {
            return;
        }

        var last = endExclusive - 1;
        var firstKey = (uint)(startInclusive >>> 32);
        var lastKey = (uint)(last >>> 32);
        Allocate(lastKey + 1L);
        for (var key = firstKey; key <= lastKey; key++)
        {
            var lo = key == firstKey ? (uint)startInclusive : 0u;
            var hi = key == lastKey ? (uint)last : uint.MaxValue;
            GetOrCreate(key).AddRange(lo, hi);
        }
    }

    /// <summary>True when <paramref name="position"/> is in the set.</summary>
    public bool Contains(long position)
    {
        if (position < 0)
        {
            return false;
        }

        var index = _keys.BinarySearch((uint)(position >>> 32));
        return index >= 0 && _bitmaps[index].Contains((uint)position);
    }

    /// <summary>Adds every position of <paramref name="other"/> to this set (in-place union, Java <c>setAll</c>).</summary>
    public void Or(RoaringPositionBitmap other)
    {
        ArgumentNullException.ThrowIfNull(other);
        Allocate(other._allocatedBuckets);
        for (var i = 0; i < other._keys.Count; i++)
        {
            var index = _keys.BinarySearch(other._keys[i]);
            if (index >= 0)
            {
                _bitmaps[index].Or(other._bitmaps[i]);
            }
            else
            {
                _keys.Insert(~index, other._keys[i]);
                _bitmaps.Insert(~index, other._bitmaps[i].Clone());
            }
        }
    }

    /// <summary>Returns a new set holding the positions of both inputs.</summary>
    public static RoaringPositionBitmap Union(RoaringPositionBitmap a, RoaringPositionBitmap b)
    {
        ArgumentNullException.ThrowIfNull(a);
        var result = a.Clone();
        result.Or(b);
        return result;
    }

    /// <summary>
    /// Converts containers to run encoding where that is smaller, and back where it is not (Java's
    /// <c>runLengthEncode()</c>/<c>runOptimize()</c>). Deletion vectors are run-length encoded before they are written.
    /// Returns true when any container changed.
    /// </summary>
    public bool RunLengthEncode()
    {
        var changed = false;
        foreach (var bitmap in _bitmaps)
        {
            changed |= bitmap.RunOptimize();
        }

        return changed;
    }

    /// <summary>A deep copy.</summary>
    public RoaringPositionBitmap Clone()
    {
        var copy = new RoaringPositionBitmap { _allocatedBuckets = _allocatedBuckets };
        copy._keys.AddRange(_keys);
        copy._bitmaps.AddRange(_bitmaps.Select(b => b.Clone()));
        return copy;
    }

    /// <summary>Enumerates the positions in ascending order.</summary>
    public IEnumerator<long> GetEnumerator()
    {
        for (var i = 0; i < _keys.Count; i++)
        {
            var high = (long)_keys[i] << 32;
            foreach (var low in _bitmaps[i].Values())
            {
                yield return high | low;
            }
        }
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <summary>The size of <see cref="Serialize(RoaringBucketLayout)"/>'s output.</summary>
    public long SerializedSizeInBytes(RoaringBucketLayout layout = RoaringBucketLayout.Java)
    {
        var nonEmpty = _bitmaps.Where(b => !b.IsEmpty).ToList();
        var bucketBytes = nonEmpty.Sum(b => 4L + b.SerializedSize);
        return layout == RoaringBucketLayout.Sparse
            ? 8 + bucketBytes
            : 8 + bucketBytes + ((_allocatedBuckets - nonEmpty.Count) * (4L + EmptyBitmapSize));
    }

    /// <summary>
    /// Serializes in the Roaring 64-bit portable format with the containers as they are; call
    /// <see cref="RunLengthEncode"/> first for the smallest output (as deletion vectors do).
    /// </summary>
    public byte[] Serialize(RoaringBucketLayout layout = RoaringBucketLayout.Java)
    {
        var size = SerializedSizeInBytes(layout);
        if (size > Array.MaxLength)
        {
            throw new InvalidOperationException(
                $"The serialized bitmap would take {size} bytes, more than an array can hold"
                + (layout == RoaringBucketLayout.Java ? "; positions this large need the sparse bucket layout" : ""));
        }

        var buffer = new byte[size];
        Serialize(buffer, layout);
        return buffer;
    }

    /// <summary>Serializes into <paramref name="destination"/>; returns the number of bytes written.</summary>
    /// <exception cref="ArgumentException">The destination is smaller than <see cref="SerializedSizeInBytes"/>.</exception>
    public int Serialize(Span<byte> destination, RoaringBucketLayout layout = RoaringBucketLayout.Java)
    {
        var size = SerializedSizeInBytes(layout);
        if (destination.Length < size)
        {
            throw new ArgumentException($"The destination needs {size} bytes", nameof(destination));
        }

        var buckets = Buckets(layout).ToList();
        BinaryPrimitives.WriteInt64LittleEndian(destination, buckets.Count);
        var pos = 8;
        foreach (var (key, bitmap) in buckets)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(destination[pos..], key);
            pos += 4;
            if (bitmap is null)
            {
                BinaryPrimitives.WriteInt32LittleEndian(destination[pos..], 12346); // no-run cookie, zero containers
                BinaryPrimitives.WriteInt32LittleEndian(destination[(pos + 4)..], 0);
                pos += EmptyBitmapSize;
            }
            else
            {
                pos += bitmap.Serialize(destination[pos..]);
            }
        }

        return pos;
    }

    /// <summary>Deserializes the Roaring 64-bit portable format; <paramref name="data"/> must hold exactly one bitmap.</summary>
    /// <exception cref="IcebergException">The data is truncated, has trailing bytes, or is otherwise invalid.</exception>
    public static RoaringPositionBitmap Deserialize(ReadOnlySpan<byte> data)
    {
        var bitmap = Deserialize(data, out var consumed);
        if (consumed != data.Length)
        {
            throw RoaringContainer.Corrupt($"{data.Length - consumed} unexpected trailing bytes");
        }

        return bitmap;
    }

    /// <summary>Deserializes one bitmap from the start of <paramref name="data"/>, reporting the bytes consumed.</summary>
    public static RoaringPositionBitmap Deserialize(ReadOnlySpan<byte> data, out int consumed)
    {
        if (data.Length < 8)
        {
            throw RoaringContainer.Corrupt("truncated bitmap count");
        }

        var count = BinaryPrimitives.ReadInt64LittleEndian(data);
        if (count < 0 || count > MaxKey + 1L)
        {
            throw RoaringContainer.Corrupt($"invalid bitmap count {count}");
        }

        var result = new RoaringPositionBitmap();
        var pos = 8;
        long previousKey = -1;
        for (long i = 0; i < count; i++)
        {
            if (data.Length - pos < 4)
            {
                throw RoaringContainer.Corrupt("truncated bitmap key");
            }

            var key = BinaryPrimitives.ReadUInt32LittleEndian(data[pos..]);
            pos += 4;
            if (key > MaxKey)
            {
                throw RoaringContainer.Corrupt($"key {key} would produce negative positions");
            }

            if (key <= previousKey)
            {
                throw RoaringContainer.Corrupt("keys must be strictly increasing");
            }

            previousKey = key;
            var bitmap = RoaringBitmap32.Deserialize(data[pos..], out var size);
            pos += size;
            if (!bitmap.IsEmpty)
            {
                result._keys.Add(key);
                result._bitmaps.Add(bitmap);
            }
        }

        // Java keeps a bucket for every key up to the last one read, empty or not.
        result._allocatedBuckets = previousKey + 1;
        consumed = pos;
        return result;
    }

    public override string ToString() =>
        Cardinality <= 32 ? "{" + string.Join(", ", this) + "}" : $"{{{Cardinality} positions}}";

    internal IEnumerable<ContainerKind> ContainerKinds => _bitmaps.SelectMany(b => b.ContainerKinds);

    private const int EmptyBitmapSize = 8;

    private IEnumerable<(uint Key, RoaringBitmap32? Bitmap)> Buckets(RoaringBucketLayout layout)
    {
        if (layout == RoaringBucketLayout.Sparse)
        {
            for (var i = 0; i < _keys.Count; i++)
            {
                if (!_bitmaps[i].IsEmpty)
                {
                    yield return (_keys[i], _bitmaps[i]);
                }
            }

            yield break;
        }

        var next = 0;
        for (long key = 0; key < _allocatedBuckets; key++)
        {
            if (next < _keys.Count && _keys[next] == key)
            {
                yield return ((uint)key, _bitmaps[next++]);
            }
            else
            {
                yield return ((uint)key, null);
            }
        }
    }

    private void Allocate(long buckets)
    {
        if (buckets > _allocatedBuckets)
        {
            _allocatedBuckets = buckets;
        }
    }

    private RoaringBitmap32 GetOrCreate(uint key)
    {
        var index = _keys.BinarySearch(key);
        if (index >= 0)
        {
            return _bitmaps[index];
        }

        var bitmap = new RoaringBitmap32();
        _keys.Insert(~index, key);
        _bitmaps.Insert(~index, bitmap);
        return bitmap;
    }
}
