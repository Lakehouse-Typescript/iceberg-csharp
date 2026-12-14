using System.Globalization;
using System.Text;
using System.Text.Json;
using Iceberg.Types;

namespace Iceberg.Puffin.Tests;

/// <summary>
/// Fixture access plus C# ports of the deterministic input generators in tools/puffin/generate_fixtures.py.
/// </summary>
internal static class FixtureInputs
{
    public static string Path(params string[] parts) =>
        System.IO.Path.Combine([AppContext.BaseDirectory, "Fixtures", .. parts]);

    public static byte[] Bytes(params string[] parts) => File.ReadAllBytes(Path(parts));

    public static JsonElement[] Cases(string directory)
    {
        using var doc = JsonDocument.Parse(File.ReadAllBytes(Path(directory, "cases.json")));
        return doc.RootElement.EnumerateArray().Select(e => e.Clone()).ToArray();
    }

    public static IEnumerable<object[]> CaseNames(string directory) =>
        Cases(directory).Select(c => new object[] { c.GetProperty("name").GetString()! });

    public static JsonElement Case(string directory, string name) =>
        Cases(directory).Single(c => c.GetProperty("name").GetString() == name);

    /// <summary>64-bit LCG with Knuth's MMIX constants; yields (state &gt;&gt; 33) % modulus.</summary>
    public static IEnumerable<long> Lcg(ulong seed, int count, long modulus)
    {
        var state = seed;
        for (var i = 0; i < count; i++)
        {
            state = unchecked((state * 6364136223846793005UL) + 1442695040888963407UL);
            yield return (long)((state >> 33) % (ulong)modulus);
        }
    }

    /// <summary>The position set a roaring case describes (values, [start, end) ranges, LCG values).</summary>
    public static SortedSet<long> RoaringPositions(JsonElement c)
    {
        var set = new SortedSet<long>();
        if (c.TryGetProperty("values", out var values))
        {
            foreach (var v in values.EnumerateArray())
            {
                set.Add(v.GetInt64());
            }
        }

        if (c.TryGetProperty("ranges", out var ranges))
        {
            foreach (var r in ranges.EnumerateArray())
            {
                for (var p = r[0].GetInt64(); p < r[1].GetInt64(); p++)
                {
                    set.Add(p);
                }
            }
        }

        if (c.TryGetProperty("lcg", out var lcg))
        {
            var offset = lcg.GetProperty("offset").GetInt64();
            foreach (var v in Lcg(lcg.GetProperty("seed").GetUInt64(), lcg.GetProperty("count").GetInt32(), lcg.GetProperty("mod").GetInt64()))
            {
                set.Add(offset + v);
            }
        }

        return set;
    }

    /// <summary>Feeds the inputs of a theta case (strings as UTF-8, longs as 8-byte little-endian) to a sketch.</summary>
    public static void FeedTheta(UpdateThetaSketch sketch, JsonElement c)
    {
        switch (c.GetProperty("kind").GetString())
        {
            case "none":
                break;
            case "strings":
            {
                var prefix = c.GetProperty("prefix").GetString();
                var count = c.GetProperty("count").GetInt32();
                for (var i = 0; i < count; i++)
                {
                    sketch.Update(IcebergTypes.String, prefix + i.ToString(CultureInfo.InvariantCulture));
                }

                break;
            }

            case "unicode":
            {
                var count = c.GetProperty("count").GetInt32();
                for (var i = 0; i < count; i++)
                {
                    sketch.Update(IcebergTypes.String, UnicodeValue(i));
                }

                break;
            }

            case "longs":
            {
                var step = c.GetProperty("step").GetInt64();
                var count = c.GetProperty("count").GetInt32();
                for (var i = 0; i < count; i++)
                {
                    sketch.Update(IcebergTypes.Long, i * step);
                }

                break;
            }

            default:
                throw new InvalidOperationException("Unknown theta case kind");
        }
    }

    public static string UnicodeValue(int i) =>
        new string('ü', i % 17) + new string('€', i % 5) + i.ToString(CultureInfo.InvariantCulture);

    public static byte[] TextData(int lines)
    {
        var sb = new StringBuilder();
        for (var i = 0; i < lines; i++)
        {
            sb.Append(CultureInfo.InvariantCulture, $"line {i}: the quick brown fox jumps over {i * i % 97} lazy dogs\n");
        }

        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    public static byte[] RandomData(int size) => Lcg(99, size, 256).Select(v => (byte)v).ToArray();

    public static byte[] Lz4Data(JsonElement data) =>
        data.TryGetProperty("text", out var lines) ? TextData(lines.GetInt32()) : RandomData(data.GetProperty("random").GetInt32());

    /// <summary>
    /// The pre-2016 DataSketches serial versions 1 and 2 of a compact sketch (no current library writes them):
    /// v1 always has 3 preamble longs and no seed hash; v2 has 1 (empty), 2 (exact) or 3 (estimation) and a seed hash.
    /// </summary>
    public static byte[] LegacyThetaBytes(CompactThetaSketch sketch, int serialVersion)
    {
        var preambleLongs = serialVersion == 1 ? 3 : sketch.IsEmpty ? 1 : sketch.IsEstimationMode ? 3 : 2;
        var bytes = new byte[(preambleLongs + sketch.RetainedEntries) * 8];
        bytes[0] = (byte)preambleLongs;
        bytes[1] = (byte)serialVersion;
        bytes[2] = 3; // compact family
        if (serialVersion == 2)
        {
            System.Buffers.Binary.BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(6), sketch.SeedHash);
        }

        if (preambleLongs > 1)
        {
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(8), sketch.RetainedEntries);
        }

        if (preambleLongs > 2)
        {
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(16), sketch.ThetaLong);
        }

        for (var i = 0; i < sketch.RetainedEntries; i++)
        {
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan((preambleLongs + i) * 8), sketch.Hashes[i]);
        }

        return bytes;
    }

    public static string Sha256(ReadOnlySpan<byte> data) => Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(data));
}
