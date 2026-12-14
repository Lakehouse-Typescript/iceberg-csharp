using System.Text.Json;

namespace Iceberg.Puffin.Tests;

/// <summary>
/// Replays the operations of tools/puffin/java/org/apache/iceberg/deletes/RoaringFixtures.java (iceberg-core 1.12.0
/// with RoaringBitmap 1.6.23) and requires byte-identical deletion vectors: same container kinds after adds, range
/// adds, merges, run-length encoding and reloads, and a bucket for every key up to the largest.
/// </summary>
public class RoaringJavaCompatibilityTests
{
    public static IEnumerable<object[]> CaseNames() => FixtureInputs.CaseNames(Path.Combine("java", "roaring"));

    [Theory]
    [MemberData(nameof(CaseNames))]
    public void DeletionVectorIsByteIdenticalWithJava(string name)
    {
        var c = FixtureInputs.Case(Path.Combine("java", "roaring"), name);
        var bitmap = new RoaringPositionBitmap();
        foreach (var op in c.GetProperty("ops").EnumerateArray())
        {
            bitmap = Apply(bitmap, op);
        }

        var expected = FixtureInputs.Bytes("java", "roaring", name + ".bin");
        Assert.Equal(c.GetProperty("cardinality").GetInt64(), bitmap.Cardinality);
        Assert.Equal(expected, DeletionVector.Serialize(bitmap));
    }

    [Theory]
    [MemberData(nameof(CaseNames))]
    public void ReadsJavaDeletionVectorsAndRewritesThemIdentically(string name)
    {
        var c = FixtureInputs.Case(Path.Combine("java", "roaring"), name);
        var expected = FixtureInputs.Bytes("java", "roaring", name + ".bin");
        var positions = DeletionVector.Deserialize(expected, c.GetProperty("cardinality").GetInt64());

        var model = new RoaringPositionBitmap();
        foreach (var op in c.GetProperty("ops").EnumerateArray())
        {
            model = Apply(model, op);
        }

        Assert.Equal(model, positions);
        Assert.Equal(expected, DeletionVector.Serialize(positions));
    }

    private static RoaringPositionBitmap Apply(RoaringPositionBitmap bitmap, JsonElement op)
    {
        switch (op[0].GetString())
        {
            case "set":
                bitmap.Add(op[1].GetInt64());
                return bitmap;
            case "range":
                bitmap.AddRange(op[1].GetInt64(), op[2].GetInt64());
                return bitmap;
            case "merge":
                var other = new RoaringPositionBitmap();
                foreach (var inner in op[1].EnumerateArray())
                {
                    other = Apply(other, inner);
                }

                bitmap.Or(other);
                return bitmap;
            case "rle":
                bitmap.RunLengthEncode();
                return bitmap;
            case "reload":
                return RoaringPositionBitmap.Deserialize(bitmap.Serialize());
            default:
                throw new InvalidOperationException("Unknown operation " + op[0].GetString());
        }
    }
}
