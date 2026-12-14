using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;

namespace Iceberg.Parquet.Tests;

/// <summary>The Parquet LZO codec: Hadoop block framing over LZO1X, checked against liblzo2 (tools/parquet/lzo_hadoop.py).</summary>
public class LzoTests
{
    public static TheoryData<string> Inputs() => ["text", "random", "runs", "small"];

    [Theory]
    [MemberData(nameof(Inputs))]
    public void DecodesLiblzo2Frames(string name)
    {
        var plain = File.ReadAllBytes(Fixtures.Path("lzo", name + ".bin"));
        foreach (var variant in new[] { ".hadoop", ".hadoop2", ".raw" })
        {
            var compressed = File.ReadAllBytes(Fixtures.Path("lzo", name + variant));
            Assert.Equal(plain, Codecs.Decompress(CompressionCodecKind.Lzo, compressed, plain.Length));
        }
    }

    [Theory]
    [MemberData(nameof(Inputs))]
    public void FramesRoundTrip(string name)
    {
        var plain = File.ReadAllBytes(Fixtures.Path("lzo", name + ".bin"));
        var framed = Codecs.Compress(CompressionCodecKind.Lzo, plain, -1);
        Assert.Equal(Math.Min(plain.Length, 256 * 1024), System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(framed));
        Assert.Equal(plain, Codecs.Decompress(CompressionCodecKind.Lzo, framed, plain.Length));
    }

    [Fact]
    public void CorruptFramesFail() =>
        Assert.Throws<ParquetException>(() => Codecs.Decompress(CompressionCodecKind.Lzo, [0, 0, 0, 9, 0, 0, 0, 2, 0xFF, 0xFF], 9));

    private static readonly Dictionary<string, string> Lzo = new() { [ParquetFormat.CompressionCodecProperty] = "lzo" };

    [Fact]
    public void WritesAndReadsLzoParquet()
    {
        var rows = SampleData.Rows(200);
        var file = TestIO.Write(SampleData.AllTypes, rows, Lzo);
        using (var s = new MemoryStream(file.Bytes))
        {
            Assert.All(ParquetFileReader.Open(s).Metadata.RowGroups[0].Columns, c => Assert.Equal(CompressionCodecKind.Lzo, c.MetaData!.Codec));
        }

        Assert.Equal(rows, TestIO.Read(file.Bytes, SampleData.AllTypes).Select(r => r.Row));
    }

    /// <summary>
    /// The committed LZO file is what the writer produces today; liblzo2 decompressed every one of its pages to
    /// exactly the pages of the same file written uncompressed (ICEBERG_PARQUET_REGENERATE=1, then
    /// tools/parquet/lzo_hadoop.py verify).
    /// </summary>
    [Fact]
    public void Liblzo2DecodesPagesWrittenHere()
    {
        var rows = SampleData.Rows(150);
        var lzo = TestIO.Write(SampleData.AllTypes, rows, Lzo).Bytes;
        var plain = TestIO.Write(SampleData.AllTypes, rows, new Dictionary<string, string> { [ParquetFormat.CompressionCodecProperty] = "uncompressed" }).Bytes;
        if (Environment.GetEnvironmentVariable("ICEBERG_PARQUET_REGENERATE") == "1")
        {
            Directory.CreateDirectory(Path.Combine(Fixtures.SourceRoot, "csharp"));
            File.WriteAllBytes(Path.Combine(Fixtures.SourceRoot, "csharp", "lzo.parquet"), lzo);
            File.WriteAllBytes(Path.Combine(Fixtures.SourceRoot, "csharp", "lzo_uncompressed.parquet"), plain);
            return;
        }

        Assert.Equal(File.ReadAllBytes(Fixtures.Path("csharp", "lzo.parquet")), lzo);
        Assert.Equal(File.ReadAllBytes(Fixtures.Path("csharp", "lzo_uncompressed.parquet")), plain);
        var verified = JsonNode.Parse(File.ReadAllText(Fixtures.Path("csharp", "lzo.parquet.liblzo2.json")))!;
        Assert.True(verified["verified"]!.GetValue<bool>());
        Assert.True(verified["pages"]!.GetValue<int>() > 20);
    }
}
