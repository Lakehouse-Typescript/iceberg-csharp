using Iceberg.IO;

namespace Iceberg.Tests;

public class LzoTests
{
    private static string Dir => Path.Combine(Fixtures.Root, "lzo");

    public static TheoryData<string> Inputs() => ["empty", "tiny", "text", "random", "runs", "mixed"];

    [Theory]
    [MemberData(nameof(Inputs))]
    public void Decodes_liblzo2_blocks_and_round_trips(string name)
    {
        var original = File.ReadAllBytes(Path.Combine(Dir, name + ".bin"));
        foreach (var level in new[] { "lzo1", "lzo999" })
        {
            var block = File.ReadAllBytes(Path.Combine(Dir, $"{name}.{level}"));
            Assert.Equal(original, Lzo.Decompress(block, original.Length));
        }

        var compressed = Compression.Compress(CompressionCodec.Lzo, original);
        Assert.Equal(original, Compression.Decompress(CompressionCodec.Lzo, compressed, original.Length));

        // Export for verification by liblzo2: tools/lzo/lzo_reference.py verify <dir>
        if (Environment.GetEnvironmentVariable("ICEBERG_LZO_DUMP") is { Length: > 0 } dump)
        {
            Directory.CreateDirectory(dump);
            File.WriteAllBytes(Path.Combine(dump, name + ".bin"), original);
            File.WriteAllBytes(Path.Combine(dump, name + ".cs.lzo"), compressed);
        }
    }

    [Fact]
    public void Rejects_corrupt_blocks()
    {
        var block = File.ReadAllBytes(Path.Combine(Dir, "text.lzo1"));
        Assert.Throws<IcebergException>(() => Lzo.Decompress(block.AsSpan(0, block.Length / 2), 20000));
        Assert.Throws<IcebergException>(() => Lzo.Decompress(block, 100)); // output too small
    }
}
