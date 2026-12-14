using System.Buffers.Binary;
using System.Text;
using Iceberg.IO;

namespace Iceberg.Puffin.Tests;

public class PuffinFileTests
{
    private static readonly byte[] SampleBlob1 = "abcdefghi"u8.ToArray();

    private static readonly byte[] SampleBlob2 =
        Encoding.UTF8.GetBytes("some blob \0 binary data 🤯 that is not very very very very very very long, is it?");

    private static PuffinReader Open(byte[] bytes) => new(new MemoryStream(bytes));

    [Fact]
    public void ReadsJavaEmptyFile()
    {
        var bytes = FixtureInputs.Bytes("reference", "empty-puffin-uncompressed.bin");
        using var reader = Open(bytes);
        Assert.Empty(reader.Blobs);
        Assert.Empty(reader.Properties);
        Assert.Equal(32, reader.FileSize);
        Assert.Equal(28, reader.FooterSize);
    }

    [Theory]
    [InlineData("sample-metric-data-uncompressed.bin", null, 9, 83)]
    [InlineData("sample-metric-data-compressed-zstd.bin", "zstd", 22, 77)]
    public void ReadsJavaSampleMetricData(string file, string? codec, long length1, long length2)
    {
        using var reader = Open(FixtureInputs.Bytes("reference", file));
        Assert.Equal(new Dictionary<string, string> { ["created-by"] = "Test 1234" }, reader.Properties);
        Assert.Equal(2, reader.Blobs.Count);

        var first = reader.Blobs[0];
        Assert.Equal("some-blob", first.Type);
        Assert.Equal([1], first.Fields);
        Assert.Equal(2, first.SnapshotId);
        Assert.Equal(1, first.SequenceNumber);
        Assert.Equal(4, first.Offset);
        Assert.Equal(length1, first.Length);
        Assert.Equal(codec, first.CompressionCodec);
        Assert.Empty(first.Properties);

        var second = reader.Blobs[1];
        Assert.Equal("some-other-blob", second.Type);
        Assert.Equal([2], second.Fields);
        Assert.Equal(4 + length1, second.Offset);
        Assert.Equal(length2, second.Length);

        Assert.Equal(SampleBlob1, reader.ReadBlob(first));
        Assert.Equal(SampleBlob2, reader.ReadBlob(second));
        var all = reader.ReadAll().ToList();
        Assert.Equal(SampleBlob2, all[1].Data);
    }

    [Fact]
    public void WriterIsBitIdenticalWithJavaUncompressed()
    {
        var output = new MemoryStream();
        using (var writer = new PuffinWriter(output, new PuffinWriterOptions { CreatedBy = "Test 1234" }, leaveOpen: true))
        {
            var m1 = writer.Write("some-blob", SampleBlob1, [1], 2, 1);
            var m2 = writer.Write(new PuffinBlob { Type = "some-other-blob", Fields = [2], SnapshotId = 2, SequenceNumber = 1, Data = SampleBlob2 });
            Assert.Equal((4L, 9L), (m1.Offset, m1.Length));
            Assert.Equal((13L, 83L), (m2.Offset, m2.Length));
        }

        Assert.Equal(FixtureInputs.Bytes("reference", "sample-metric-data-uncompressed.bin"), output.ToArray());
    }

    [Fact]
    public void WriterIsBitIdenticalWithJavaForEmptyFile()
    {
        var output = new MemoryStream();
        var result = new PuffinWriter(output, new PuffinWriterOptions { CreatedBy = null }, leaveOpen: true).Finish();
        Assert.Equal(FixtureInputs.Bytes("reference", "empty-puffin-uncompressed.bin"), output.ToArray());
        Assert.Equal(32, result.FileSize);
        Assert.Equal(28, result.FooterSize);
    }

    [Fact]
    public void ZstdBlobsRoundTripWithContentSize()
    {
        var output = new MemoryStream();
        using (var writer = new PuffinWriter(output, new PuffinWriterOptions { CreatedBy = "Test 1234", DefaultBlobCompression = PuffinCompressionCodec.Zstd }, leaveOpen: true))
        {
            writer.Write(new PuffinBlob { Type = "some-blob", Fields = [1], SnapshotId = 2, SequenceNumber = 1, Data = SampleBlob1 });
            writer.Write(new PuffinBlob { Type = "some-other-blob", Fields = [2], SnapshotId = 2, SequenceNumber = 1, Data = SampleBlob2, Compression = PuffinCompressionCodec.None });
        }

        using var reader = Open(output.ToArray());
        Assert.Equal("zstd", reader.Blobs[0].CompressionCodec);
        Assert.Null(reader.Blobs[1].CompressionCodec);
        var raw = reader.ReadRawBlob(reader.Blobs[0]);
        Assert.Equal(0xFD2FB528u, BinaryPrimitives.ReadUInt32LittleEndian(raw));
        Assert.NotEqual(0, raw[4] & 0xC0 | raw[4] & 0x20); // frame content size present (FCS flag or single segment)
        Assert.Equal(SampleBlob1, reader.ReadBlob(reader.Blobs[0]));
        Assert.Equal(SampleBlob2, reader.ReadBlob(reader.Blobs[1]));
    }

    [Fact]
    public void Lz4BlobsRoundTrip()
    {
        var data = FixtureInputs.TextData(2000);
        var output = new MemoryStream();
        using (var writer = new PuffinWriter(output, leaveOpen: true))
        {
            var meta = writer.Write("lz4-blob", data, [7], 10, 3, PuffinCompressionCodec.Lz4);
            Assert.True(meta.Length < data.Length);
        }

        using var reader = Open(output.ToArray());
        Assert.Equal("lz4", reader.Blobs[0].CompressionCodec);
        Assert.Equal(data, reader.ReadBlob(reader.Blobs[0]));
    }

    [Fact]
    public void ReadsLz4CliCompressedFooter()
    {
        using var reader = Open(FixtureInputs.Bytes("reference", "compressed-footer-lz4-cli.puffin"));
        Assert.Empty(reader.Blobs);
        Assert.Equal(new Dictionary<string, string> { ["source"] = "lz4-cli" }, reader.Properties);
    }

    [Fact]
    public void ReadsBlockLinkedMultiBlockCompressedFooter()
    {
        var expected = FixtureInputs.Case("lz4", "compressed-footer-linked.puffin");
        using var reader = Open(FixtureInputs.Bytes("lz4", "compressed-footer-linked.puffin"));
        Assert.Equal("lz4 python fixture", reader.Properties["created-by"]);
        Assert.Equal(Encoding.UTF8.GetString(FixtureInputs.TextData(4000)), reader.Properties["padding"]);
        Assert.Equal(SampleBlob1, reader.ReadBlob(Assert.Single(reader.Blobs)));
        Assert.Equal(expected.GetProperty("length").GetInt32(), reader.FileMetadata.ToJsonUtf8().Length);
    }

    [Fact]
    public void CompressedFooterRoundTrip()
    {
        var output = new MemoryStream();
        PuffinWriteResult result;
        using (var writer = new PuffinWriter(output, new PuffinWriterOptions
        {
            CompressFooter = true,
            CreatedBy = "unit test",
            Properties = new Dictionary<string, string> { ["k"] = "v" },
        }, leaveOpen: true))
        {
            writer.Write("t", SampleBlob1, [1, 2], 5, 6);
            result = writer.Finish();
        }

        var bytes = output.ToArray();
        Assert.Equal(bytes.Length, result.FileSize);
        Assert.Equal(1, bytes[^8]); // flags byte 0: compressed
        var payloadLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(bytes.Length - 12));
        Assert.Equal(payloadLength + 16, result.FooterSize);
        Assert.Equal(0x184D2204u, BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan((int)(bytes.Length - result.FooterSize + 4))));

        using var reader = new PuffinReader(new MemoryStream(bytes), footerSize: result.FooterSize);
        Assert.Equal(["created-by", "k"], reader.Properties.Keys);
        Assert.Equal([1, 2], reader.Blobs[0].Fields);
        Assert.Equal(SampleBlob1, reader.ReadBlob(reader.Blobs[0]));
    }

    [Fact]
    public void WriterTracksPositionsAndIsSingleUse()
    {
        var output = new MemoryStream();
        var writer = new PuffinWriter(output, new PuffinWriterOptions { CreatedBy = null }, leaveOpen: true);
        Assert.Equal(4, writer.Position);
        writer.Write("a", new byte[10], [], -1, -1);
        Assert.Equal(14, writer.Position);
        var first = writer.Finish();
        Assert.Same(first, writer.Finish());
        Assert.True(writer.IsFinished);
        Assert.Throws<InvalidOperationException>(() => writer.Write("b", new byte[1], [], -1, -1));
        writer.Dispose();
        Assert.Equal(output.Length, first.FileSize);
        Assert.Throws<ObjectDisposedException>(() => writer.Write("b", new byte[1], [], -1, -1));
    }

    [Fact]
    public void DisposeWritesFooterAndClosesStream()
    {
        var io = new InMemoryFileIO();
        using (var writer = PuffinWriter.Create(io, "mem://stats.puffin"))
        {
            writer.Write("blob", SampleBlob1, [3], 1, 1, properties: new Dictionary<string, string> { ["x"] = "y" });
        }

        using var reader = PuffinReader.Open(io, "mem://stats.puffin");
        Assert.Equal(PuffinFormat.DefaultCreatedBy, reader.Properties[PuffinFormat.CreatedByProperty]);
        Assert.StartsWith("iceberg-csharp ", PuffinFormat.DefaultCreatedBy, StringComparison.Ordinal);
        Assert.Equal("y", reader.Blobs[0].Properties["x"]);
    }

    [Fact]
    public void BlobPropertiesKeepInsertionOrderInJson()
    {
        var metadata = new PuffinFileMetadata(
            [new BlobMetadata("t", [1], 1, 2, 4, 5, "zstd", new OrderedDictionary<string, string> { ["z"] = "1", ["a"] = "2" })],
            new OrderedDictionary<string, string> { ["created-by"] = "x" });
        Assert.Equal(
            """{"blobs":[{"type":"t","fields":[1],"snapshot-id":1,"sequence-number":2,"offset":4,"length":5,"compression-codec":"zstd","properties":{"z":"1","a":"2"}}],"properties":{"created-by":"x"}}""",
            metadata.ToJson());
        var parsed = PuffinFileMetadata.FromJson(metadata.ToJson());
        Assert.Equal(["z", "a"], parsed.Blobs[0].Properties.Keys);
        Assert.Equal(PuffinCompressionCodec.Zstd, parsed.Blobs[0].Codec);
    }

    [Fact]
    public void FooterJsonEscapesLikeJackson()
    {
        // Jackson (Iceberg Java) escapes only quotes, backslashes and control characters; everything else is raw UTF-8.
        const string value = "a\"b\\c\td\u0001\u001f/é\u2028🤯\u007f";
        var metadata = new PuffinFileMetadata([], new Dictionary<string, string> { ["k\n"] = value });
        var expected = "{\"blobs\":[],\"properties\":{\"k\\n\":\"a\\\"b\\\\c\\td\\u0001\\u001F/é\u2028🤯\u007f\"}}";
        Assert.Equal(Encoding.UTF8.GetBytes(expected), metadata.ToJsonUtf8());
        Assert.Equal(value, PuffinFileMetadata.FromJson(metadata.ToJsonUtf8()).Properties["k\n"]);

        var loneSurrogate = new PuffinFileMetadata([], new Dictionary<string, string> { ["x"] = "\ud800" });
        Assert.Equal("{\"blobs\":[],\"properties\":{\"x\":\"\\uD800\"}}", loneSurrogate.ToJson());
    }

    [Fact]
    public void WriterIsBitIdenticalWithJavaForSpecialCharacters()
    {
        // tools/puffin/java/puffin/PuffinFixtures.java (iceberg-core 1.12.0 PuffinWriter)
        const string value = "a\"b\\c\td\u0001\u001f/é\u2028🤯\u007f";
        var output = new MemoryStream();
        using (var writer = new PuffinWriter(output, new PuffinWriterOptions
        {
            CreatedBy = "Test 1234",
            Properties = new Dictionary<string, string> { ["k\n"] = value },
        }, leaveOpen: true))
        {
            writer.Write("some-blob", SampleBlob1, [1, 7], 2, 1, properties: new Dictionary<string, string> { ["pé"] = value });
        }

        var java = FixtureInputs.Bytes("java", "puffin", "special-properties.puffin");
        Assert.Equal(java, output.ToArray());
        using var reader = Open(java);
        Assert.Equal(value, reader.Properties["k\n"]);
        Assert.Equal(value, reader.Blobs[0].Properties["pé"]);
    }

    [Fact]
    public void StatisticsFileForTableMetadata()
    {
        var output = new MemoryStream();
        PuffinWriteResult result;
        using (var writer = new PuffinWriter(output, leaveOpen: true))
        {
            writer.Write("apache-datasketches-theta-v1", new byte[8], [4], 77, 3, properties: new Dictionary<string, string> { ["ndv"] = "0" });
            result = writer.Finish();
        }

        var stats = result.ToStatisticsFile(77, "s3://bucket/stats.puffin");
        Assert.Equal(77, stats.SnapshotId);
        Assert.Equal("s3://bucket/stats.puffin", stats.StatisticsPath);
        Assert.Equal(output.Length, stats.FileSizeInBytes);
        Assert.Equal(result.FooterSize, stats.FileFooterSizeInBytes);
        var blob = Assert.Single(stats.BlobMetadata);
        Assert.Equal("apache-datasketches-theta-v1", blob.Type);
        Assert.Equal([4], blob.Fields);
        Assert.Equal((77L, 3L), (blob.SnapshotId, blob.SequenceNumber));
        Assert.Equal("0", blob.Properties["ndv"]);
    }

    [Fact]
    public void RejectsBadMagic()
    {
        var bytes = FixtureInputs.Bytes("reference", "sample-metric-data-uncompressed.bin");
        var badHeader = (byte[])bytes.Clone();
        badHeader[0] = (byte)'X';
        Assert.Contains("start of the file", Assert.Throws<IcebergException>(() => Open(badHeader).FileMetadata).Message);

        var badTail = (byte[])bytes.Clone();
        badTail[^1] = (byte)'X';
        Assert.Contains("end of the footer", Assert.Throws<IcebergException>(() => Open(badTail).FileMetadata).Message);

        var badFooterStart = (byte[])bytes.Clone();
        badFooterStart[bytes.Length - 16 - BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(bytes.Length - 12))] = (byte)'X';
        Assert.Contains("start of the footer", Assert.Throws<IcebergException>(() => Open(badFooterStart).FileMetadata).Message);
    }

    [Fact]
    public void RejectsMalformedFooters()
    {
        var bytes = FixtureInputs.Bytes("reference", "sample-metric-data-uncompressed.bin");
        Assert.Throws<IcebergException>(() => Open(bytes[..10]).FileMetadata);

        var hugePayload = (byte[])bytes.Clone();
        BinaryPrimitives.WriteInt32LittleEndian(hugePayload.AsSpan(bytes.Length - 12), bytes.Length);
        Assert.Throws<IcebergException>(() => Open(hugePayload).FileMetadata);

        var negativePayload = (byte[])bytes.Clone();
        BinaryPrimitives.WriteInt32LittleEndian(negativePayload.AsSpan(bytes.Length - 12), -1);
        Assert.Throws<IcebergException>(() => Open(negativePayload).FileMetadata);

        Assert.Throws<IcebergException>(() => new PuffinReader(new MemoryStream(bytes), footerSize: 99).FileMetadata);
        Assert.Throws<IcebergException>(() => Open(BuildFile("""{"blobs":[{"type":"t","fields":[1]}]}""")).FileMetadata);
        Assert.Throws<IcebergException>(() => Open(BuildFile("""{"properties":{}}""")).FileMetadata);
        Assert.Throws<IcebergException>(() => Open(BuildFile("""{"blobs":[}""")).FileMetadata);
        Assert.Throws<IcebergException>(() => Open(BuildFile("""{"blobs":[],"properties":{"a":1}}""")).FileMetadata);
        Assert.Throws<IcebergException>(() => Open(BuildFile(
            """{"blobs":[{"type":"t","fields":[1],"snapshot-id":1,"sequence-number":1,"offset":4,"length":1000}]}""")).FileMetadata);
    }

    [Fact]
    public void UnknownCodecIsRejectedWhenReadingTheBlob()
    {
        using var reader = Open(BuildFile(
            """{"blobs":[{"type":"t","fields":[],"snapshot-id":1,"sequence-number":1,"offset":4,"length":0,"compression-codec":"snappy"}]}"""));
        Assert.Equal("snappy", reader.Blobs[0].CompressionCodec);
        Assert.Throws<NotSupportedException>(() => reader.ReadBlob(reader.Blobs[0]));
    }

    [Fact]
    public void ReservedFlagBitsAreIgnored()
    {
        var bytes = FixtureInputs.Bytes("reference", "empty-puffin-uncompressed.bin");
        bytes[^7] = 0xFF; // flags byte 1
        using var reader = Open(bytes);
        Assert.Empty(reader.Blobs);
    }

    [Fact]
    public void CodecNames()
    {
        Assert.Null(PuffinCompression.ToName(PuffinCompressionCodec.None));
        Assert.Equal("lz4", PuffinCompression.ToName(PuffinCompressionCodec.Lz4));
        Assert.Equal(PuffinCompressionCodec.Zstd, PuffinCompression.FromName("ZSTD"));
        Assert.Equal(PuffinCompressionCodec.None, PuffinCompression.FromName(null));
        Assert.Throws<NotSupportedException>(() => PuffinCompression.FromName("gzip"));
    }

    private static byte[] BuildFile(string footerJson)
    {
        var payload = Encoding.UTF8.GetBytes(footerJson);
        var file = new MemoryStream();
        file.Write("PFA1"u8);
        file.Write("PFA1"u8);
        file.Write(payload);
        Span<byte> tail = stackalloc byte[12];
        BinaryPrimitives.WriteInt32LittleEndian(tail, payload.Length);
        "PFA1"u8.CopyTo(tail[8..]);
        file.Write(tail);
        return file.ToArray();
    }
}
