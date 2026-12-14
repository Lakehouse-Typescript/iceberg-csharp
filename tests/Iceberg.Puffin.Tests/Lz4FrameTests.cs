using System.Buffers.Binary;
using System.Text.Json;

namespace Iceberg.Puffin.Tests;

public class Lz4FrameTests
{
    private static readonly byte[] Dictionary = FixtureInputs.Bytes("lz4", "dictionary.bin");

    public static IEnumerable<object[]> ReferenceFrames() =>
        FixtureInputs.Cases("lz4").Where(c => !c.GetProperty("name").GetString()!.EndsWith(".puffin", StringComparison.Ordinal))
            .Select(c => new object[] { c.GetProperty("name").GetString()! });

    /// <summary>Every option combination the encoder supports.</summary>
    public static IEnumerable<object[]> EncoderOptions()
    {
        foreach (var blockSize in Enum.GetValues<Lz4BlockSize>())
        {
            foreach (var linked in new[] { false, true })
            {
                foreach (var dictionary in new[] { "none", "id", "no-id" })
                {
                    yield return [blockSize, linked, dictionary];
                }
            }
        }
    }

    [Theory]
    [MemberData(nameof(ReferenceFrames))]
    public void DecodesReferenceFrames(string name)
    {
        var c = FixtureInputs.Case("lz4", name);
        var frame = FixtureInputs.Bytes("lz4", name + ".lz4");
        var options = OptionsFor(c);
        var decoded = Lz4Frame.Decompress(frame, options);
        Assert.Equal(c.GetProperty("length").GetInt32(), decoded.Length);
        Assert.Equal(c.GetProperty("sha256").GetString(), FixtureInputs.Sha256(decoded));
        if (c.TryGetProperty("data", out var data))
        {
            Assert.Equal(FixtureInputs.Lz4Data(data), decoded);
        }

        var isStream = c.TryGetProperty("stream", out _);
        if (!isStream)
        {
            Assert.Equal(decoded, PuffinCompression.Decompress(PuffinCompressionCodec.Lz4, frame, options));
        }
        else
        {
            // Puffin allows exactly one LZ4 frame.
            Assert.Throws<IcebergException>(() => PuffinCompression.Decompress(PuffinCompressionCodec.Lz4, frame));
        }
    }

    [Theory]
    [MemberData(nameof(ReferenceFrames))]
    public void ReportsMissingDictionaries(string name)
    {
        var c = FixtureInputs.Case("lz4", name);
        if (!c.TryGetProperty("dictionary", out _))
        {
            return;
        }

        var frame = FixtureInputs.Bytes("lz4", name + ".lz4");
        var error = Assert.Throws<IcebergException>(() => Lz4Frame.Decompress(frame));
        var dictId = c.GetProperty("dict_id").GetUInt32();
        if (dictId != 0)
        {
            Assert.Contains($"dictionary ID {dictId}", error.Message, StringComparison.Ordinal);
            Assert.Throws<IcebergException>(() => Lz4Frame.Decompress(frame, new Lz4DecompressOptions
            {
                Dictionaries = new Dictionary<uint, ReadOnlyMemory<byte>> { [dictId + 1] = Dictionary },
            }));
        }
    }

    [Theory]
    [MemberData(nameof(EncoderOptions))]
    public void EncodesEveryFrameOptionCombination(Lz4BlockSize blockSize, bool linked, string dictionary)
    {
        var data = FixtureInputs.TextData(30_000); // ~1.6 MB: several blocks for all but 4 MiB
        foreach (var checksums in new[] { (false, false), (true, true) })
        {
            foreach (var contentSize in new[] { true, false })
            {
                var options = new Lz4FrameOptions
                {
                    BlockSize = blockSize,
                    BlockLinked = linked,
                    BlockChecksum = checksums.Item1,
                    ContentChecksum = checksums.Item2,
                    ContentSize = contentSize,
                    Dictionary = dictionary == "none" ? null : Dictionary,
                    DictionaryId = dictionary == "id" ? 0xC0FFEEu : null,
                };
                var frame = Lz4Frame.Compress(data, options);
                var flg = frame[4];
                Assert.Equal(linked, (flg & 0x20) == 0);
                Assert.Equal(checksums.Item1, (flg & 0x10) != 0);
                Assert.Equal(contentSize, (flg & 0x08) != 0);
                Assert.Equal(checksums.Item2, (flg & 0x04) != 0);
                Assert.Equal(dictionary == "id", (flg & 0x01) != 0);
                Assert.Equal((int)blockSize << 4, frame[5]);
                Assert.True(frame.Length < data.Length / 3);

                var decode = new Lz4DecompressOptions
                {
                    Dictionaries = new Dictionary<uint, ReadOnlyMemory<byte>> { [0xC0FFEE] = Dictionary },
                    Dictionary = dictionary == "no-id" ? Dictionary : null,
                };
                Assert.Equal(data, Lz4Frame.Decompress(frame, decode));
            }
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(15)]
    [InlineData(100)]
    [InlineData(70_000)]
    [InlineData(5_000_000)]
    public void PuffinCodecRoundTrips(int size)
    {
        var text = FixtureInputs.TextData((size / 40) + 1)[..size];
        var random = FixtureInputs.RandomData(Math.Min(size, 200_000));
        foreach (var data in new[] { text, random })
        {
            var frame = PuffinCompression.Compress(PuffinCompressionCodec.Lz4, data);
            Assert.Equal(0x184D2204u, BinaryPrimitives.ReadUInt32LittleEndian(frame));
            Assert.Equal((ulong)data.Length, BinaryPrimitives.ReadUInt64LittleEndian(frame.AsSpan(6))); // content size present
            Assert.Equal(data, PuffinCompression.Decompress(PuffinCompressionCodec.Lz4, frame));
        }
    }

    [Fact]
    public void SkippableLegacyAndConcatenatedFrames()
    {
        var a = FixtureInputs.TextData(100);
        var b = FixtureInputs.RandomData(1000);
        var big = FixtureInputs.TextData(170_000); // > 8 MiB: two legacy blocks
        byte[] stream =
        [
            .. Lz4Frame.SkippableFrame(3, "metadata"u8),
            .. Lz4Frame.Compress(a),
            .. Lz4Frame.CompressLegacy(big),
            .. Lz4Frame.SkippableFrame(15, []),
            .. Lz4Frame.Compress(b, new Lz4FrameOptions { BlockLinked = true, ContentSize = false }),
        ];
        Assert.Equal([.. a, .. big, .. b], Lz4Frame.Decompress(stream));
        Assert.Throws<IcebergException>(() => Lz4Frame.Decompress(stream, new Lz4DecompressOptions { SingleFrame = true }));
        Assert.Equal(big, Lz4Frame.Decompress(Lz4Frame.CompressLegacy(big)));
        Assert.Empty(Lz4Frame.Decompress(Lz4Frame.SkippableFrame(0, [1, 2, 3])));
        Assert.Throws<ArgumentOutOfRangeException>(() => Lz4Frame.SkippableFrame(16, []));
    }

    [Fact]
    public void XxHash32KnownValues()
    {
        Assert.Equal(0x02CC5D05u, XxHash32.Hash([]));
        Assert.Equal(0x32D153FFu, XxHash32.Hash("abc"u8));
        // Header checksum byte of the lz4 CLI frame in the reference fixture: FLG=0x68, BD=0x40, content size 47.
        Assert.Equal(0x30, (byte)(XxHash32.Hash([0x68, 0x40, 0x2F, 0, 0, 0, 0, 0, 0, 0]) >> 8));
    }

    [Fact]
    public void DetectsCorruption()
    {
        var data = FixtureInputs.TextData(500);
        var frame = PuffinCompression.Compress(PuffinCompressionCodec.Lz4, data);

        var badHeaderChecksum = (byte[])frame.Clone();
        badHeaderChecksum[14] ^= 0xFF;
        Assert.Contains("descriptor checksum", Decode(badHeaderChecksum).Message);

        var badContentChecksum = (byte[])frame.Clone();
        badContentChecksum[^1] ^= 0xFF;
        Assert.Contains("content checksum", Decode(badContentChecksum).Message);

        var badContentSize = (byte[])frame.Clone();
        badContentSize[6] ^= 0x01;
        badContentSize[14] = (byte)(XxHash32.Hash(badContentSize.AsSpan(4, 10)) >> 8);
        Decode(badContentSize);

        Decode(frame[..^6]);
        Decode([.. frame, 0]);
        Decode(frame[..5]);

        var badMagic = (byte[])frame.Clone();
        badMagic[0] = 0;
        Assert.Contains("magic", Decode(badMagic).Message);

        var reserved = (byte[])frame.Clone();
        reserved[4] |= 0x02;
        reserved[14] = (byte)(XxHash32.Hash(reserved.AsSpan(4, 10)) >> 8);
        Assert.Contains("reserved", Decode(reserved).Message);

        var blockChecksum = FixtureInputs.Bytes("lz4", "independent-block-checksum.lz4");
        var flipped = (byte[])blockChecksum.Clone();
        flipped[20] ^= 0x55; // inside the first block
        Assert.Contains("block checksum", Decode(flipped).Message);

        Assert.Throws<IcebergException>(() => Lz4Frame.Decompress([0x50, 0x2A, 0x4D, 0x18, 9, 0, 0, 0, 1]));
    }

    [Fact]
    public void RejectsOutOfRangeMatchOffsets()
    {
        // token: 1 literal, then a match at offset 5 (only 1 byte of history exists)
        byte[] block = [0x10, (byte)'a', 0x05, 0x00, 0x00];
        var output = new byte[100];
        Assert.Throws<IcebergException>(() => Lz4Block.Decompress(block, output, 0, 100, 0, default));
        Assert.Equal(5, Lz4Block.Decompress(block, output, 0, 100, 0, "xyzw"u8)); // the dictionary supplies the history
    }

    private static Lz4DecompressOptions OptionsFor(JsonElement c)
    {
        if (!c.TryGetProperty("dictionary", out _))
        {
            return Lz4DecompressOptions.Default;
        }

        var dictId = c.GetProperty("dict_id").GetUInt32();
        return dictId == 0
            ? new Lz4DecompressOptions { Dictionary = Dictionary }
            : new Lz4DecompressOptions { Dictionaries = new Dictionary<uint, ReadOnlyMemory<byte>> { [dictId] = Dictionary } };
    }

    private static IcebergException Decode(byte[] frame) =>
        Assert.Throws<IcebergException>(() => PuffinCompression.Decompress(PuffinCompressionCodec.Lz4, frame));
}
