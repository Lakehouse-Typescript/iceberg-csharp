using System.Buffers.Binary;

namespace Iceberg.Puffin.Tests;

public class RoaringPositionBitmapTests
{
    public static IEnumerable<object[]> PyRoaringCases() => FixtureInputs.CaseNames("roaring");

    [Theory]
    [MemberData(nameof(PyRoaringCases))]
    public void SerializationMatchesPyRoaring(string name)
    {
        var c = FixtureInputs.Case("roaring", name);
        var expected = FixtureInputs.RoaringPositions(c);
        var bitmap = new RoaringPositionBitmap(expected);
        var reference = FixtureInputs.Bytes("roaring", name + ".bin");

        Assert.Equal(c.GetProperty("cardinality").GetInt64(), bitmap.Cardinality);
        bitmap.RunLengthEncode();
        Assert.Equal(reference.Length, bitmap.SerializedSizeInBytes(RoaringBucketLayout.Sparse));
        Assert.Equal(reference, bitmap.Serialize(RoaringBucketLayout.Sparse));
        if (expected.Count == 0 || expected.Min < (1L << 32) && expected.Max < (1L << 32))
        {
            Assert.Equal(reference, bitmap.Serialize()); // a single bucket: both layouts agree
        }
    }

    [Theory]
    [MemberData(nameof(PyRoaringCases))]
    public void DeserializesPyRoaring(string name)
    {
        var expected = FixtureInputs.RoaringPositions(FixtureInputs.Case("roaring", name));
        var bitmap = RoaringPositionBitmap.Deserialize(FixtureInputs.Bytes("roaring", name + ".bin"));
        Assert.Equal(expected.Count, bitmap.Cardinality);
        Assert.Equal(expected, bitmap);
        Assert.All(expected.Take(100), p => Assert.True(bitmap.Contains(p)));
    }

    [Fact]
    public void BuildingWithRangesMatchesBuildingWithValues()
    {
        var c = FixtureInputs.Case("roaring", "runs");
        var bitmap = new RoaringPositionBitmap();
        foreach (var r in c.GetProperty("ranges").EnumerateArray())
        {
            bitmap.AddRange(r[0].GetInt64(), r[1].GetInt64());
        }

        Assert.All(bitmap.ContainerKinds.Take(2), k => Assert.Equal(ContainerKind.Run, k)); // ranges are runs in memory
        bitmap.RunLengthEncode();
        Assert.Equal(FixtureInputs.Bytes("roaring", "runs.bin"), bitmap.Serialize());
    }

    [Fact]
    public void JavaDeletionVectorPayloadBitmap()
    {
        var payload = FixtureInputs.Bytes("reference", "deletion-vector-v1-payload.bin");
        var bitmapBytes = payload.AsSpan(8, payload.Length - 12);
        var bitmap = RoaringPositionBitmap.Deserialize(bitmapBytes);
        Assert.Equal([1L, 3, 5, 7, 9], bitmap);
        Assert.Equal(bitmapBytes.ToArray(), new RoaringPositionBitmap([1, 3, 5, 7, 9]).Serialize());
    }

    [Fact]
    public void AddContainsAndCardinality()
    {
        var bitmap = new RoaringPositionBitmap();
        Assert.True(bitmap.IsEmpty);
        Assert.True(bitmap.Add(10));
        Assert.False(bitmap.Add(10));
        Assert.True(bitmap.Add(long.MaxValue));
        Assert.True(bitmap.Add(1L << 32));
        Assert.True(bitmap.Contains(10));
        Assert.True(bitmap.Contains(long.MaxValue));
        Assert.False(bitmap.Contains(11));
        Assert.False(bitmap.Contains(-1));
        Assert.Equal(3, bitmap.Cardinality);
        Assert.Equal([10L, 1L << 32, long.MaxValue], bitmap);
        Assert.Throws<ArgumentOutOfRangeException>(() => bitmap.Add(-5));
        Assert.Equal(bitmap, RoaringPositionBitmap.Deserialize(bitmap.Serialize(RoaringBucketLayout.Sparse)));
        Assert.Equal(8 + (3 * 4) + (3 * 18), bitmap.SerializedSizeInBytes(RoaringBucketLayout.Sparse));
        Assert.Contains("sparse", Assert.Throws<InvalidOperationException>(() => bitmap.Serialize()).Message);
    }

    [Fact]
    public void AddRangeAcrossKeysAndContainers()
    {
        var bitmap = new RoaringPositionBitmap();
        var start = (1L << 32) - 70_000;
        var end = (1L << 32) + 70_000;
        bitmap.AddRange(start, end);
        bitmap.AddRange(5, 5); // empty range
        Assert.Equal(140_000, bitmap.Cardinality);
        Assert.True(bitmap.Contains(start));
        Assert.True(bitmap.Contains(end - 1));
        Assert.False(bitmap.Contains(end));
        Assert.False(bitmap.Contains(start - 1));
        Assert.Equal(Enumerable.Range(0, 140_000).Select(i => start + i), bitmap);
        Assert.Throws<ArgumentOutOfRangeException>(() => bitmap.AddRange(10, 5));
        var roundTrip = RoaringPositionBitmap.Deserialize(bitmap.Serialize());
        Assert.Equal(bitmap, roundTrip);

        // Runs serialize compactly: 2 keys, each with a couple of run containers.
        Assert.True(bitmap.SerializedSizeInBytes() < 200);
    }

    [Fact]
    public void ArrayContainerBecomesBitmapPastFourThousandValues()
    {
        var bitmap = new RoaringPositionBitmap();
        for (var i = 0; i < 4097; i++)
        {
            bitmap.Add(i * 2L);
        }

        Assert.Equal(4097, bitmap.Cardinality);
        var bytes = bitmap.Serialize();
        Assert.Equal(8 + 4 + 8 + 8 + 8192, bytes.Length); // count, key, cookie+size, header+offset, bitmap
        Assert.Equal(bitmap, RoaringPositionBitmap.Deserialize(bytes));

        var array = new RoaringPositionBitmap(Enumerable.Range(0, 4096).Select(i => i * 2L));
        Assert.Equal(8 + 4 + 8 + 8 + 8192, array.Serialize().Length); // 4096 values: array container
    }

    [Fact]
    public void OrMergesAllContainerCombinations()
    {
        var model = new SortedSet<long>();
        var a = new RoaringPositionBitmap();
        var b = new RoaringPositionBitmap();
        void AddTo(RoaringPositionBitmap target, IEnumerable<long> positions)
        {
            foreach (var p in positions)
            {
                target.Add(p);
                model.Add(p);
            }
        }

        AddTo(a, Enumerable.Range(0, 100).Select(i => i * 3L)); // array | array
        AddTo(b, Enumerable.Range(0, 100).Select(i => i * 5L));
        AddTo(a, Enumerable.Range(0, 5000).Select(i => 65536 + (i * 7L))); // bitmap | array
        AddTo(b, Enumerable.Range(0, 300).Select(i => 65536 + (i * 11L)));
        AddTo(a, Enumerable.Range(0, 20).Select(i => 131072 + i * 2L)); // array | bitmap
        AddTo(b, Enumerable.Range(0, 6000).Select(i => 131072 + i * 9L));
        AddTo(a, Enumerable.Range(0, 5000).Select(i => 196608 + (i * 3L))); // bitmap | bitmap
        AddTo(b, Enumerable.Range(0, 5000).Select(i => 196608 + (i * 4L)));
        AddTo(a, Enumerable.Range(0, 3000).Select(i => 262144 + i * 2L)); // array | array overflowing to bitmap
        AddTo(b, Enumerable.Range(0, 3000).Select(i => 262145 + i * 2L));
        AddTo(b, [(5L << 32) + 1, (6L << 32) + 2]); // keys only in b

        var union = RoaringPositionBitmap.Union(a, b);
        Assert.Equal(model, union);
        Assert.Equal(model.Count, union.Cardinality);
        Assert.NotEqual(model.Count, a.Cardinality); // inputs unchanged

        a.Or(b);
        Assert.Equal(model, a);
        Assert.Equal(model, RoaringPositionBitmap.Deserialize(a.Serialize()));

        b.Add(999_999_999);
        Assert.False(a.Contains(999_999_999)); // containers were copied, not shared
    }

    [Fact]
    public void RandomizedRoundTripsAgreeWithModel()
    {
        var random = new Random(1234);
        for (var round = 0; round < 20; round++)
        {
            var model = new SortedSet<long>();
            var bitmap = new RoaringPositionBitmap();
            var span = round % 3 == 0 ? 1L << 34 : 300_000;
            for (var i = random.Next(0, 12000); i > 0; i--)
            {
                var p = random.NextInt64(span);
                if (random.Next(20) == 0)
                {
                    var len = random.Next(1, 700);
                    bitmap.AddRange(p, p + len);
                    for (var q = p; q < p + len; q++)
                    {
                        model.Add(q);
                    }
                }
                else
                {
                    Assert.Equal(model.Add(p), bitmap.Add(p));
                }
            }

            Assert.Equal(model.Count, bitmap.Cardinality);
            var copy = RoaringPositionBitmap.Deserialize(bitmap.Serialize());
            Assert.Equal(model, copy);
            Assert.Equal(bitmap.Serialize(), copy.Serialize());
        }
    }

    [Fact]
    public void ReadsJavaStyleEmptyBucketsAndDropsThemOnWrite()
    {
        // Java's RoaringPositionBitmap writes a (possibly empty) bitmap for every key below the largest one.
        var stream = new MemoryStream();
        var w = new BinaryWriter(stream);
        w.Write(2L);
        w.Write(0);
        w.Write(12346);
        w.Write(0); // key 0: empty 32-bit bitmap
        w.Write(1);
        w.Write(12346);
        w.Write(1);
        w.Write((ushort)0);
        w.Write((ushort)0); // one container, key 0, cardinality 1
        w.Write(16); // offset
        w.Write((ushort)7);
        var bitmap = RoaringPositionBitmap.Deserialize(stream.ToArray());
        Assert.Equal([(1L << 32) + 7], bitmap);
        Assert.Equal(stream.ToArray(), bitmap.Serialize()); // Java writes the empty bucket for key 0 too
        Assert.Equal(new RoaringPositionBitmap([(1L << 32) + 7]).Serialize(), bitmap.Serialize());
        Assert.Equal(1L, BinaryPrimitives.ReadInt64LittleEndian(bitmap.Serialize(RoaringBucketLayout.Sparse)));
        Assert.Equal(2L, BinaryPrimitives.ReadInt64LittleEndian(bitmap.Serialize()));
    }

    [Fact]
    public void RejectsInvalidSerializations()
    {
        var valid = new RoaringPositionBitmap([1, 2, 3, 100, 1L << 33]).Serialize();
        Invalid(valid[..5]);
        Invalid(valid[..^1]);
        Invalid([.. valid, 0]);

        var negativeCount = (byte[])valid.Clone();
        BinaryPrimitives.WriteInt64LittleEndian(negativeCount, -1);
        Invalid(negativeCount);

        var badCookie = (byte[])valid.Clone();
        badCookie[12] = 0x99;
        Invalid(badCookie);

        var hugeKey = new RoaringPositionBitmap([5]).Serialize();
        BinaryPrimitives.WriteUInt32LittleEndian(hugeKey.AsSpan(8), 0x80000000);
        Invalid(hugeKey);

        // keys out of order: swap the two buckets' keys
        var twoKeys = new RoaringPositionBitmap([1, (1L << 32) + 1]).Serialize();
        var unordered = (byte[])twoKeys.Clone();
        BinaryPrimitives.WriteUInt32LittleEndian(unordered.AsSpan(8), 1);
        Invalid(unordered);

        // array values not increasing: {1, 3, 5, 7, 9} -> {1, 3, 3, 7, 9}
        var payload = FixtureInputs.Bytes("reference", "deletion-vector-v1-payload.bin")[8..^4];
        var unsorted = (byte[])payload.Clone();
        unsorted[^6] = 3;
        Invalid(unsorted);

        // run container whose header cardinality disagrees with its runs
        var runs = new RoaringPositionBitmap();
        runs.AddRange(0, 100);
        var runBytes = runs.Serialize();
        runBytes[12 + 4 + 1 + 2] = 50; // cardinality-1 low byte in the descriptive header
        Invalid(runBytes);

        // bitmap container whose popcount disagrees with its header
        var dense = new RoaringPositionBitmap(Enumerable.Range(0, 5000).Select(i => i * 2L)).Serialize();
        dense[^1] ^= 0x80;
        Invalid(dense);
    }

    private static void Invalid(byte[] bytes) =>
        Assert.Throws<IcebergException>(() => RoaringPositionBitmap.Deserialize(bytes));
}
