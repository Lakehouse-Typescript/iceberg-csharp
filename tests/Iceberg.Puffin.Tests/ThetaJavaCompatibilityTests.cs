using System.Text.Json;
using Iceberg.Types;

namespace Iceberg.Puffin.Tests;

/// <summary>
/// Exact agreement with datasketches-java 6.2.0 (the version Iceberg uses), from fixtures written by
/// tools/puffin/java/puffin/ThetaFixtures.java: QuickSelect and Alpha sketches with and without sampling, their
/// estimates and bounds, v3 and v4 serializations, and Iceberg's Spark NDV merge.
/// </summary>
public class ThetaJavaCompatibilityTests
{
    private static readonly Lazy<JsonElement> Cases = new(() =>
    {
        using var doc = JsonDocument.Parse(File.ReadAllBytes(FixtureInputs.Path("java", "theta", "cases.json")));
        return doc.RootElement.Clone();
    });

    public static IEnumerable<object[]> SketchNames() =>
        Cases.Value.GetProperty("sketches").EnumerateArray().Select(c => new object[] { c.GetProperty("name").GetString()! });

    public static IEnumerable<object[]> NdvNames() =>
        Cases.Value.GetProperty("ndv").EnumerateArray().Select(c => new object[] { c.GetProperty("name").GetString()! });

    [Theory]
    [MemberData(nameof(SketchNames))]
    public void UpdateSketchMatchesJava(string name)
    {
        var c = Find("sketches", name);
        var sketch = new UpdateThetaSketch(
            c.GetProperty("lg_k").GetInt32(),
            samplingProbability: c.GetProperty("p").GetSingle(),
            family: c.GetProperty("family").GetString() == "ALPHA" ? ThetaSketchFamily.Alpha : ThetaSketchFamily.QuickSelect);
        Feed(sketch, c.GetProperty("input"));

        var expected = c.GetProperty("update");
        Assert.Equal(expected.GetProperty("estimate").GetDouble(), sketch.Estimate);
        Assert.Equal(expected.GetProperty("theta64").GetInt64(), sketch.ThetaLong);
        Assert.Equal(expected.GetProperty("retained").GetInt32(), sketch.RetainedEntries);
        Assert.Equal(expected.GetProperty("empty").GetBoolean(), sketch.IsEmpty);
        Assert.Equal(expected.GetProperty("estimation_mode").GetBoolean(), sketch.IsEstimationMode);
        for (var sd = 1; sd <= 3; sd++)
        {
            Assert.Equal(expected.GetProperty($"lb{sd}").GetDouble(), sketch.GetLowerBound(sd));
            Assert.Equal(expected.GetProperty($"ub{sd}").GetDouble(), sketch.GetUpperBound(sd));
        }

        var compact = sketch.Compact();
        AssertStats(c.GetProperty("compact"), compact);
        Assert.Equal(FixtureInputs.Bytes("java", "theta", name + ".bin"), compact.Serialize());
        Assert.Equal(FixtureInputs.Bytes("java", "theta", name + ".v4.bin"), compact.SerializeCompressed());
    }

    [Theory]
    [MemberData(nameof(SketchNames))]
    public void DeserializesJavaSketches(string name)
    {
        var c = Find("sketches", name);
        var v3 = CompactThetaSketch.Deserialize(FixtureInputs.Bytes("java", "theta", name + ".bin"));
        var v4 = CompactThetaSketch.Deserialize(FixtureInputs.Bytes("java", "theta", name + ".v4.bin"));
        AssertStats(c.GetProperty("compact"), v3);
        AssertStats(c.GetProperty("compact"), v4);
        Assert.Equal(v3.Hashes, v4.Hashes);
        Assert.Equal(v3.ThetaLong, v4.ThetaLong);
    }

    [Theory]
    [MemberData(nameof(NdvNames))]
    public void NdvMatchesIcebergSparkAction(string name)
    {
        var c = Find("ndv", name);
        var partials = c.GetProperty("partitions").EnumerateArray().Select(input =>
        {
            var sketch = NdvSketches.NewSketch();
            Feed(sketch, input);
            return sketch.Compact();
        }).ToList();
        var result = NdvSketches.Merge(partials);
        AssertStats(c.GetProperty("result"), result);
        Assert.Equal(FixtureInputs.Bytes("java", "theta", name + ".bin"), result.Serialize());
        Assert.Equal(c.GetProperty("ndv").GetInt64(), NdvSketches.NdvEstimate(result));

        var blob = NdvSketches.ToBlob(result, 1, 2, 3);
        Assert.Equal(PuffinCompressionCodec.Zstd, blob.Compression);
        Assert.Equal(c.GetProperty("ndv").GetInt64().ToString(System.Globalization.CultureInfo.InvariantCulture), blob.Properties!["ndv"]);
        if (partials.Count == 1)
        {
            var single = NdvSketches.NewSketch();
            Feed(single, c.GetProperty("partitions")[0]);
            Assert.Equal(result.Serialize(), NdvSketches.Finish(single).Serialize());
        }
    }

    [Fact]
    public void BinomialBoundsMatchJava()
    {
        foreach (var row in Cases.Value.GetProperty("binomial").EnumerateArray())
        {
            var n = row[0].GetInt64();
            var theta = row[1].GetDouble();
            var sd = row[2].GetInt32();
            Assert.Equal(row[3].GetDouble(), ThetaSketches.BinomialLowerBound(n, theta, sd));
            Assert.Equal(row[4].GetDouble(), ThetaSketches.BinomialUpperBound(n, theta, sd));
        }

        Assert.Equal(Cases.Value.GetProperty("lb_equiv").EnumerateArray().Select(e => e.GetDouble()), BinomialBounds.LowerEquivalents);
        Assert.Equal(Cases.Value.GetProperty("ub_equiv").EnumerateArray().Select(e => e.GetDouble()), BinomialBounds.UpperEquivalents);
        Assert.Throws<ArgumentOutOfRangeException>(() => ThetaSketches.BinomialLowerBound(5, 0.5, 4));
        Assert.Throws<ArgumentOutOfRangeException>(() => ThetaSketches.BinomialUpperBound(5, 0, 1));
    }

    [Fact]
    public void AlphaRequiresAtLeast512NominalEntries()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new UpdateThetaSketch(8, family: ThetaSketchFamily.Alpha));
        Assert.Equal(ThetaSketchFamily.Alpha, new UpdateThetaSketch(9, family: ThetaSketchFamily.Alpha).Family);
        Assert.Throws<ArgumentOutOfRangeException>(() => new UpdateThetaSketch(samplingProbability: 0f));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UpdateThetaSketch(samplingProbability: 1.5f));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UpdateThetaSketch().GetLowerBound(0));
    }

    private static JsonElement Find(string list, string name) =>
        Cases.Value.GetProperty(list).EnumerateArray().Single(c => c.GetProperty("name").GetString() == name);

    private static void Feed(UpdateThetaSketch sketch, JsonElement input)
    {
        var count = input.GetProperty("count").GetInt32();
        if (input.GetProperty("kind").GetString() == "strings")
        {
            var prefix = input.GetProperty("prefix").GetString();
            for (var i = 0; i < count; i++)
            {
                sketch.Update(IcebergTypes.String, prefix + i.ToString(System.Globalization.CultureInfo.InvariantCulture));
            }
        }
        else
        {
            var step = input.GetProperty("step").GetInt64();
            for (var i = 0; i < count; i++)
            {
                sketch.Update(IcebergTypes.Long, i * step);
            }
        }
    }

    private static void AssertStats(JsonElement expected, CompactThetaSketch sketch)
    {
        Assert.Equal(expected.GetProperty("estimate").GetDouble(), sketch.Estimate);
        Assert.Equal(expected.GetProperty("theta64").GetInt64(), sketch.ThetaLong);
        Assert.Equal(expected.GetProperty("retained").GetInt32(), sketch.RetainedEntries);
        Assert.Equal(expected.GetProperty("empty").GetBoolean(), sketch.IsEmpty);
        Assert.Equal(expected.GetProperty("estimation_mode").GetBoolean(), sketch.IsEstimationMode);
        for (var sd = 1; sd <= 3; sd++)
        {
            Assert.Equal(expected.GetProperty($"lb{sd}").GetDouble(), sketch.GetLowerBound(sd));
            Assert.Equal(expected.GetProperty($"ub{sd}").GetDouble(), sketch.GetUpperBound(sd));
        }
    }
}
