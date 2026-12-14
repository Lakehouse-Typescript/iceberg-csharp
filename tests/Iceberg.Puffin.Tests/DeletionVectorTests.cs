using System.Buffers.Binary;
using Iceberg.IO;
using Iceberg.Manifests;

namespace Iceberg.Puffin.Tests;

public class DeletionVectorTests
{
    [Fact]
    public void SerializationIsBitIdenticalWithJava()
    {
        var payload = FixtureInputs.Bytes("reference", "deletion-vector-v1-payload.bin");
        var positions = DeletionVector.Deserialize(payload, expectedCardinality: 5);
        Assert.Equal([1L, 3, 5, 7, 9], positions);
        Assert.Equal(payload, DeletionVector.Serialize(new RoaringPositionBitmap([1, 3, 5, 7, 9])));
    }

    [Fact]
    public void ReadsGoWrittenDeletionVectorPuffin()
    {
        var bytes = FixtureInputs.Bytes("reference", "deletion-vector-v1.puffin");
        using var reader = new PuffinReader(new MemoryStream(bytes));
        var blob = Assert.Single(reader.Blobs);
        Assert.Equal(StandardBlobTypes.DeletionVectorV1, blob.Type);
        Assert.Equal([DeletionVector.RowPositionFieldId], blob.Fields);
        Assert.Equal(2147483645, DeletionVector.RowPositionFieldId);
        Assert.Equal((-1L, -1L), (blob.SnapshotId, blob.SequenceNumber));
        Assert.Equal("data/test.parquet", blob.Properties["referenced-data-file"]);
        Assert.Equal("5", blob.Properties["cardinality"]);

        Assert.Equal([1L, 3, 5, 7, 9], DeletionVector.Deserialize(reader.ReadBlob(blob)));
        Assert.Equal([1L, 3, 5, 7, 9], DeletionVector.Read(new MemoryStream(bytes), blob.Offset, blob.Length, 5));
    }

    [Fact]
    public void PuffinEnvelopeMatchesGoFixtureByteForByte()
    {
        // The Go fixture orders blob properties alphabetically; Iceberg Java (and DeletionVectorWriter) write
        // referenced-data-file first. With the same order the envelope is identical.
        var output = new MemoryStream();
        using (var writer = new PuffinWriter(output, new PuffinWriterOptions { CreatedBy = "iceberg-go test fixture" }, leaveOpen: true))
        {
            var blob = DeletionVector.ToBlob("data/test.parquet", new RoaringPositionBitmap([1, 3, 5, 7, 9]));
            writer.Write(new PuffinBlob
            {
                Type = blob.Type,
                Fields = blob.Fields,
                Data = blob.Data,
                Properties = new OrderedDictionary<string, string>
                {
                    ["cardinality"] = "5",
                    ["referenced-data-file"] = "data/test.parquet",
                },
            });
        }

        Assert.Equal(FixtureInputs.Bytes("reference", "deletion-vector-v1.puffin"), output.ToArray());
    }

    [Fact]
    public void WriterIsBitIdenticalWithJavaDeletionVectorFile()
    {
        // tools/puffin/java/.../RoaringFixtures.java builds the file as BaseDVFileWriter does.
        var output = new MemoryStream();
        IReadOnlyList<DeletionVectorFile> files;
        using (var writer = new DeletionVectorWriter(output, "dv-file.puffin",
                   new PuffinWriterOptions { CreatedBy = "Apache Iceberg 1.12.0 (fixture)" }, leaveOpen: true))
        {
            writer.DeleteRange("s3://bucket/data/a.parquet", 0, 1000);
            writer.Delete("s3://bucket/data/a.parquet", 5000);
            foreach (var position in new[] { 1L, 3, 5, (1L << 32) + 7 })
            {
                writer.Delete("s3://bucket/data/b.parquet", position);
            }

            files = writer.Close();
        }

        var java = FixtureInputs.Bytes("java", "roaring", "dv-file.puffin");
        Assert.Equal(java, output.ToArray());
        Assert.Equal([1001L, 4], files.Select(f => f.Cardinality));
        Assert.Equal([1L, 3, 5, (1L << 32) + 7], DeletionVector.Read(new MemoryStream(java), files[1].ContentOffset, files[1].ContentSizeInBytes, 4));
    }

    [Fact]
    public void RejectsCorruptBlobs()
    {
        var payload = FixtureInputs.Bytes("reference", "deletion-vector-v1-payload.bin");

        var badCrc = (byte[])payload.Clone();
        badCrc[^1] ^= 1;
        Assert.Contains("CRC", Assert.Throws<IcebergException>(() => DeletionVector.Deserialize(badCrc)).Message);

        var badMagic = (byte[])payload.Clone();
        badMagic[4] = 0;
        Assert.Contains("magic", Assert.Throws<IcebergException>(() => DeletionVector.Deserialize(badMagic)).Message);

        var badLength = (byte[])payload.Clone();
        BinaryPrimitives.WriteInt32BigEndian(badLength, 41);
        Assert.Contains("length", Assert.Throws<IcebergException>(() => DeletionVector.Deserialize(badLength)).Message);

        Assert.Throws<IcebergException>(() => DeletionVector.Deserialize(payload[..10]));
        Assert.Contains("cardinality", Assert.Throws<IcebergException>(() => DeletionVector.Deserialize(payload, 6)).Message);

        // A corrupted bitmap with a recomputed CRC is still rejected by the bitmap parser.
        var badBitmap = (byte[])payload.Clone();
        badBitmap[12] = 0x99;
        BinaryPrimitives.WriteUInt32BigEndian(badBitmap.AsSpan(46), Crc32.Compute(badBitmap.AsSpan(4, 42)));
        Assert.Throws<IcebergException>(() => DeletionVector.Deserialize(badBitmap));
    }

    [Fact]
    public void WriterProducesOneVectorPerDataFile()
    {
        var output = new MemoryStream();
        IReadOnlyList<DeletionVectorFile> files;
        using (var writer = new DeletionVectorWriter(output, "s3://bucket/data/deletes-1.puffin", leaveOpen: true))
        {
            writer.Delete("s3://bucket/data/b.parquet", 7);
            writer.DeleteRange("s3://bucket/data/a.parquet", 100, 200);
            writer.Delete("s3://bucket/data/b.parquet", 3);
            writer.Delete("s3://bucket/data/b.parquet", 3);
            writer.Delete("s3://bucket/data/a.parquet", new RoaringPositionBitmap([5, 150, 1L << 35]));
            files = writer.Close();
            Assert.Same(files, writer.Close());
            Assert.Same(files, writer.Result);
            Assert.Throws<InvalidOperationException>(() => writer.Delete("x", 1));
        }

        var bytes = output.ToArray();
        Assert.Equal(2, files.Count);
        var b = files[0];
        var a = files[1];
        Assert.Equal("s3://bucket/data/b.parquet", b.ReferencedDataFile);
        Assert.Equal(2, b.Cardinality);
        Assert.Equal(4, b.ContentOffset);
        Assert.Equal("s3://bucket/data/a.parquet", a.ReferencedDataFile);
        Assert.Equal(102, a.Cardinality);
        Assert.Equal(b.ContentOffset + b.ContentSizeInBytes, a.ContentOffset);
        Assert.All(files, f => Assert.Equal(bytes.Length, f.FileSizeInBytes));
        Assert.All(files, f => Assert.Equal("s3://bucket/data/deletes-1.puffin", f.Location));

        using var reader = new PuffinReader(new MemoryStream(bytes));
        Assert.Equal(PuffinFormat.DefaultCreatedBy, reader.Properties["created-by"]);
        for (var i = 0; i < files.Count; i++)
        {
            var blob = reader.Blobs[i];
            Assert.Equal(StandardBlobTypes.DeletionVectorV1, blob.Type);
            Assert.Equal([2147483645], blob.Fields);
            Assert.Equal(-1, blob.SnapshotId);
            Assert.Equal(-1, blob.SequenceNumber);
            Assert.Null(blob.CompressionCodec);
            Assert.Equal(["referenced-data-file", "cardinality"], blob.Properties.Keys);
            Assert.Equal(files[i].ReferencedDataFile, blob.Properties["referenced-data-file"]);
            Assert.Equal(files[i].Cardinality.ToString(System.Globalization.CultureInfo.InvariantCulture), blob.Properties["cardinality"]);
            Assert.Equal((files[i].ContentOffset, files[i].ContentSizeInBytes), (blob.Offset, blob.Length));
        }

        Assert.Equal([3L, 7], DeletionVector.Read(new MemoryStream(bytes), b.ContentOffset, b.ContentSizeInBytes, b.Cardinality));
        var expectedA = Enumerable.Range(100, 100).Select(i => (long)i).Prepend(5).Append(1L << 35);
        Assert.Equal(expectedA, DeletionVector.Read(new MemoryStream(bytes), a.ContentOffset, a.ContentSizeInBytes));
    }

    [Fact]
    public void ManifestEntryAndFileIoRoundTrip()
    {
        var io = new InMemoryFileIO();
        var writer = DeletionVectorWriter.Create(io, "mem://table/data/dv.puffin");
        writer.DeleteRange("mem://table/data/f1.parquet", 0, 10);
        var file = Assert.Single(writer.Close());

        var dataFile = file.ToDataFile(specId: 3);
        Assert.Equal(FileContent.PositionDeletes, dataFile.Content);
        Assert.Equal("PUFFIN", dataFile.FileFormat);
        Assert.True(dataFile.IsDeletionVector);
        Assert.Equal("mem://table/data/dv.puffin", dataFile.FilePath);
        Assert.Equal("mem://table/data/f1.parquet", dataFile.ReferencedDataFile);
        Assert.Equal(10, dataFile.RecordCount);
        Assert.Equal(3, dataFile.SpecId);
        Assert.Equal(file.ContentOffset, dataFile.ContentOffset);
        Assert.Equal(file.ContentSizeInBytes, dataFile.ContentSizeInBytes);
        Assert.Equal(io.GetLength("mem://table/data/dv.puffin"), dataFile.FileSizeInBytes);
        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i), DeletionVector.Read(io, dataFile));

        var notDv = new DataFile
        {
            FilePath = "mem://x.parquet",
            FileFormat = "PARQUET",
            SpecId = 0,
            Partition = PartitionData.Empty,
            RecordCount = 1,
            FileSizeInBytes = 1,
        };
        Assert.Throws<ArgumentException>(() => DeletionVector.Read(io, notDv));
    }

    [Fact]
    public void FileIoWriterSkipsTheFileWithoutDeletes()
    {
        var io = new InMemoryFileIO();
        using (var writer = DeletionVectorWriter.Create(io, "mem://none.puffin"))
        {
            writer.Delete("f", new RoaringPositionBitmap());
            Assert.Empty(writer.Close());
        }

        Assert.False(io.Exists("mem://none.puffin"));
    }

    [Fact]
    public void StreamWriterWritesAnEmptyPuffinFileWithoutDeletes()
    {
        var output = new MemoryStream();
        new DeletionVectorWriter(output, "x", new PuffinWriterOptions { CreatedBy = null }, leaveOpen: true).Dispose();
        Assert.Equal(FixtureInputs.Bytes("reference", "empty-puffin-uncompressed.bin"), output.ToArray());
    }
}
