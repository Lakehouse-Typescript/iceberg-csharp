using System.Buffers.Binary;
using System.Text.Json;
using Iceberg.Data;
using Record = Iceberg.Data.Record;
using Iceberg.Types;

namespace Iceberg.Puffin.Tests;

public class ThetaSketchTests
{
    public static IEnumerable<object[]> SketchCases() =>
        FixtureInputs.Cases("theta").Where(c => c.GetProperty("kind").GetString() != "union")
            .Select(c => new object[] { c.GetProperty("name").GetString()! });

    public static IEnumerable<object[]> UnionCases() =>
        FixtureInputs.Cases("theta").Where(c => c.GetProperty("kind").GetString() == "union")
            .Select(c => new object[] { c.GetProperty("name").GetString()! });

    [Fact]
    public void DefaultSeedHash()
    {
        Assert.Equal(0x93CC, ThetaSketches.ComputeSeedHash(9001));
        Assert.Equal(0x93CC, new UpdateThetaSketch().SeedHash);
    }

    [Theory]
    [MemberData(nameof(SketchCases))]
    public void MatchesDataSketchesCpp(string name)
    {
        var c = FixtureInputs.Case("theta", name);
        var sketch = new UpdateThetaSketch(
            c.TryGetProperty("lg_k", out var lgK) ? lgK.GetInt32() : 12,
            samplingProbability: c.TryGetProperty("p", out var p) ? p.GetSingle() : 1f);
        FixtureInputs.FeedTheta(sketch, c);
        var compact = sketch.Compact();

        AssertMatches(c, compact);
        Assert.Equal(sketch.RetainedEntries, compact.RetainedEntries);
        Assert.Equal(sketch.IsEstimationMode, compact.IsEstimationMode);
        for (var sd = 1; sd <= 3; sd++)
        {
            Assert.Equal(compact.GetLowerBound(sd), sketch.GetLowerBound(sd));
            Assert.Equal(compact.GetUpperBound(sd), sketch.GetUpperBound(sd));
        }

        var reference = FixtureInputs.Bytes("theta", name + ".bin");
        Assert.Equal(JavaLayout(reference), compact.Serialize());
        var compressed = FixtureInputs.Bytes("theta", name + ".v4.bin");
        Assert.Equal(compressed[1] == 4 ? compressed : JavaLayout(compressed), compact.SerializeCompressed());
    }

    [Theory]
    [MemberData(nameof(SketchCases))]
    [MemberData(nameof(UnionCases))]
    public void DeserializesDataSketchesCpp(string name)
    {
        var c = FixtureInputs.Case("theta", name);
        var reference = FixtureInputs.Bytes("theta", name + ".bin");
        var sketch = CompactThetaSketch.Deserialize(reference);
        AssertMatches(c, sketch);
        var compressed = CompactThetaSketch.Deserialize(FixtureInputs.Bytes("theta", name + ".v4.bin"));
        AssertMatches(c, compressed);
        Assert.Equal(sketch.Hashes, compressed.Hashes);

        // Our (Java-layout) serialization reads back to the same sketch.
        var again = CompactThetaSketch.Deserialize(sketch.Serialize());
        Assert.Equal(sketch.Hashes, again.Hashes);
        Assert.Equal(sketch.ThetaLong, again.ThetaLong);
        Assert.Equal(sketch.IsEmpty, again.IsEmpty);
    }

    [Theory]
    [MemberData(nameof(UnionCases))]
    public void UnionMatchesDataSketchesCpp(string name)
    {
        var c = FixtureInputs.Case("theta", name);
        var union = new ThetaUnion();
        foreach (var input in c.GetProperty("inputs").EnumerateArray())
        {
            var sketch = new UpdateThetaSketch();
            FixtureInputs.FeedTheta(sketch, input);
            union.Update(sketch);
        }

        var result = union.Result();
        AssertMatches(c, result);
        Assert.Equal(JavaLayout(FixtureInputs.Bytes("theta", name + ".bin")), result.Serialize());
    }

    [Fact]
    public void UnionOfEmptyAndExactSketches()
    {
        var union = new ThetaUnion();
        Assert.True(union.Result().IsEmpty);
        union.Update(new UpdateThetaSketch());
        Assert.True(union.Result().IsEmpty);

        var a = new UpdateThetaSketch();
        var b = new UpdateThetaSketch();
        for (var i = 0; i < 100; i++)
        {
            a.Update(IcebergTypes.Int, i);
            b.Update(IcebergTypes.Int, i + 50);
        }

        union.Update(a);
        union.Update(b.Compact());
        Assert.Equal(150, union.Result().Estimate);
        Assert.Throws<ArgumentException>(() => union.Update(new UpdateThetaSketch(seed: 1234).Also(s => s.Update([1]))));
    }

    [Fact]
    public void JavaSerializationLayout()
    {
        Assert.Equal(new byte[] { 1, 3, 3, 0, 0, 0x1E, 0, 0 }, new UpdateThetaSketch().Compact().Serialize());

        var single = new UpdateThetaSketch();
        single.Update("x"u8);
        var bytes = single.Compact().Serialize();
        Assert.Equal(16, bytes.Length);
        Assert.Equal(new byte[] { 1, 3, 3, 0, 0, 0x3A, 0xCC, 0x93 }, bytes[..8]);

        var exact = new UpdateThetaSketch();
        exact.Update("x"u8);
        exact.Update("y"u8);
        bytes = exact.Compact().Serialize();
        Assert.Equal(32, bytes.Length);
        Assert.Equal(new byte[] { 2, 3, 3, 0, 0, 0x1A, 0xCC, 0x93, 2, 0, 0, 0 }, bytes[..12]);
        Assert.Equal(1.0f, BinaryPrimitives.ReadSingleLittleEndian(bytes.AsSpan(12)));
        Assert.True(BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(16)) < BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(24)));
    }

    [Fact]
    public void IgnoresNullsAndEmptyValues()
    {
        var sketch = new UpdateThetaSketch();
        sketch.Update(IcebergTypes.String, null);
        sketch.Update(IcebergTypes.String, "");
        sketch.Update(ReadOnlySpan<byte>.Empty);
        Assert.True(sketch.IsEmpty);
        Assert.Equal(0, sketch.Estimate);
    }

    [Fact]
    public void ValuesAreHashedAsIcebergSingleValueSerialization()
    {
        var asInt = new UpdateThetaSketch();
        asInt.Update(IcebergTypes.Int, 42);
        var asBytes = new UpdateThetaSketch();
        asBytes.Update([42, 0, 0, 0]);
        Assert.Equal(asInt.Compact().Hashes, asBytes.Compact().Hashes);

        var asLong = new UpdateThetaSketch();
        asLong.Update(IcebergTypes.Long, 42L);
        Assert.NotEqual(asInt.Compact().Hashes, asLong.Compact().Hashes);

        var dec = new UpdateThetaSketch();
        dec.Update(new DecimalType(9, 2), new IcebergDecimal(new System.Numerics.BigInteger(12345), 2));
        var decBytes = new UpdateThetaSketch();
        decBytes.Update([0x30, 0x39]);
        Assert.Equal(dec.Compact().Hashes, decBytes.Compact().Hashes);
    }

    [Fact]
    public void EstimatesLargeCardinalitiesAccurately()
    {
        var sketch = new UpdateThetaSketch();
        for (var i = 0; i < 1_000_000; i++)
        {
            sketch.Update(IcebergTypes.Long, (long)i);
            sketch.Update(IcebergTypes.Long, (long)i); // duplicates do not count
        }

        Assert.True(sketch.IsEstimationMode);
        Assert.InRange(sketch.RetainedEntries, 4096, 7680);
        Assert.InRange(sketch.Estimate, 950_000, 1_050_000);
    }

    [Theory]
    [InlineData("empty")]
    [InlineData("single")]
    [InlineData("strings-1000")]
    [InlineData("strings-100000")]
    [InlineData("p01-single")]
    public void ReadsLegacySerialVersions(string name)
    {
        var sketch = CompactThetaSketch.Deserialize(FixtureInputs.Bytes("theta", name + ".bin"));
        foreach (var version in new[] { 1, 2 })
        {
            var legacy = CompactThetaSketch.Deserialize(FixtureInputs.LegacyThetaBytes(sketch, version));
            Assert.Equal(sketch.Hashes, legacy.Hashes);
            Assert.Equal(sketch.ThetaLong, legacy.ThetaLong);
            Assert.Equal(sketch.IsEmpty, legacy.IsEmpty);
            Assert.Equal(sketch.Estimate, legacy.Estimate);
        }

        var v2 = FixtureInputs.LegacyThetaBytes(sketch, 2);
        if (!sketch.IsEmpty)
        {
            Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(v2, seed: 1234)); // v2 records the seed hash
        }
    }

    [Fact]
    public void RejectsInvalidSketches()
    {
        var valid = FixtureInputs.Bytes("theta", "strings-100000.bin");
        Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(valid[..7]));
        Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(valid[..100]));
        Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(valid, seed: 1234));

        var wrongFamily = (byte[])valid.Clone();
        wrongFamily[2] = 2;
        Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(wrongFamily));

        var unknownVersion = (byte[])valid.Clone();
        unknownVersion[1] = 7;
        Assert.Throws<NotSupportedException>(() => CompactThetaSketch.Deserialize(unknownVersion));

        var compressed = FixtureInputs.Bytes("theta", "strings-100000.v4.bin");
        Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(compressed[..^1]));
        var badEntryBits = (byte[])compressed.Clone();
        badEntryBits[3] = 64;
        Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(badEntryBits));
        var notIncreasing = (byte[])compressed.Clone();
        notIncreasing[3] = 8; // re-read as 8-bit deltas, some of which are zero
        Assert.Contains("increasing", Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(notIncreasing)).Message);

        var aboveTheta = (byte[])valid.Clone();
        BinaryPrimitives.WriteInt64LittleEndian(aboveTheta.AsSpan(aboveTheta.Length - 8), long.MaxValue);
        Assert.Throws<IcebergException>(() => CompactThetaSketch.Deserialize(aboveTheta));

        Assert.Throws<ArgumentOutOfRangeException>(() => new UpdateThetaSketch(3));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UpdateThetaSketch(27));
    }

    [Fact]
    public void NdvBlobsRoundTripThroughPuffin()
    {
        var schema = new Schema(
            new NestedField(1, "id", IcebergTypes.Long, true),
            new NestedField(2, "category", IcebergTypes.String, false),
            new NestedField(3, "location", new StructType(
                new NestedField(4, "city", IcebergTypes.String, false),
                new NestedField(5, "zip", IcebergTypes.Int, false)), false),
            new NestedField(6, "tags", new ListType(7, IcebergTypes.String, false), false));
        var collector = new NdvSketchCollector(schema, [1, 2, 4, 5]);
        var rows = Enumerable.Range(0, 10_000).Select(i => new Record(schema,
            (long)i,
            i % 3 == 0 ? null : "cat-" + (i % 10),
            i % 7 == 0 ? null : new Record((StructType)schema.FindField(3)!.Type, "city-" + (i % 100), i % 1000),
            null));
        collector.AddAll(rows);

        Assert.Equal([1, 2, 4, 5], collector.FieldIds);
        Assert.True(collector[1].IsEstimationMode);
        Assert.Equal(10, collector[2].Estimate);
        Assert.Equal(100, collector[4].Estimate);
        Assert.Equal(1000, collector[5].Estimate);

        var output = new MemoryStream();
        var result = collector.WriteTo(output, snapshotId: 42, sequenceNumber: 7, PuffinCompressionCodec.Zstd, leaveOpen: true);
        Assert.Equal(4, result.Blobs.Count);

        using var reader = new PuffinReader(new MemoryStream(output.ToArray()));
        foreach (var (blob, fieldId) in reader.Blobs.Zip([1, 2, 4, 5]))
        {
            Assert.Equal(StandardBlobTypes.ApacheDataSketchesThetaV1, blob.Type);
            Assert.Equal([fieldId], blob.Fields);
            Assert.Equal((42L, 7L), (blob.SnapshotId, blob.SequenceNumber));
            Assert.Equal("zstd", blob.CompressionCodec);
            var sketch = NdvSketches.ReadSketch(reader, blob);
            Assert.Equal(collector.Result(fieldId).Hashes, sketch.Hashes);
            Assert.Equal(NdvSketches.NdvEstimate(sketch).ToString(System.Globalization.CultureInfo.InvariantCulture), blob.Properties["ndv"]);
        }

        Assert.Throws<NotSupportedException>(() => new NdvSketchCollector(schema, [7]));
        Assert.Throws<NotSupportedException>(() => new NdvSketchCollector(schema, [3]));
        Assert.Throws<ArgumentException>(() => new NdvSketchCollector(schema, [99]));
        Assert.Throws<KeyNotFoundException>(() => collector[3]);
    }

    [Fact]
    public void ComputeAndNdvProperty()
    {
        var sketch = NdvSketches.Compute(IcebergTypes.Date, [1, 2, 2, null, 3]);
        Assert.Equal(3, sketch.Estimate);
        var blob = NdvSketches.ToBlob(sketch.Compact(), 9, 1, 2);
        Assert.Equal("3", blob.Properties!["ndv"]);
        Assert.Equal(PuffinCompressionCodec.Zstd, blob.Compression);
        Assert.Throws<NotSupportedException>(() => NdvSketches.Compute(new ListType(1, IcebergTypes.Int, true), []));
    }

    /// <summary>
    /// Converts DataSketches C++ serialization to DataSketches Java's, which this library writes: Java sets the
    /// single-item flag, writes p = 1.0f in the second preamble word, and records no seed hash for empty sketches.
    /// </summary>
    private static byte[] JavaLayout(byte[] cpp)
    {
        var bytes = (byte[])cpp.Clone();
        var flags = bytes[5];
        if ((flags & 0x04) != 0)
        {
            bytes[6] = 0;
            bytes[7] = 0;
        }
        else if (bytes[0] == 1)
        {
            bytes[5] |= 0x20;
        }
        else
        {
            BinaryPrimitives.WriteSingleLittleEndian(bytes.AsSpan(12), 1.0f);
        }

        return bytes;
    }

    private static void AssertMatches(JsonElement expected, CompactThetaSketch actual)
    {
        Assert.Equal(expected.GetProperty("retained").GetInt32(), actual.RetainedEntries);
        Assert.Equal(expected.GetProperty("theta64").GetInt64(), actual.ThetaLong);
        Assert.Equal(expected.GetProperty("estimation_mode").GetBoolean(), actual.IsEstimationMode);
        var estimate = expected.GetProperty("estimate").GetDouble();
        Assert.Equal(estimate, actual.Estimate, Math.Max(1e-9, estimate * 1e-12));
        for (var sd = 1; sd <= 3; sd++)
        {
            Assert.Equal(expected.GetProperty($"lb{sd}").GetDouble(), actual.GetLowerBound(sd));
            Assert.Equal(expected.GetProperty($"ub{sd}").GetDouble(), actual.GetUpperBound(sd));
        }
    }
}

internal static class TestExtensions
{
    public static T Also<T>(this T value, Action<T> action)
    {
        action(value);
        return value;
    }
}
