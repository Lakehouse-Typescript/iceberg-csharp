using System.Globalization;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Types;
using Record = Iceberg.Data.Record;

namespace Iceberg.Puffin.Tests;

/// <summary>The core integration points: <see cref="TableStatisticsWriter"/> and the deletion-vector codec.</summary>
public class IntegrationTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "category", IcebergTypes.String),
        NestedField.Optional(3, "location", new StructType(NestedField.Optional(4, "city", IcebergTypes.String))),
        NestedField.Optional(5, "tags", new ListType(6, IcebergTypes.String, false)));

    private static Table NewTable()
    {
        PuffinModule.Register();
        var catalog = new InMemoryCatalog("puffin", new InMemoryFileIO(), "mem://wh");
        catalog.CreateNamespace(["db"]);
        return catalog.CreateTable(TableIdentifier.Of("db", "t"), Schema, properties: new Dictionary<string, string>
        {
            ["format-version"] = "3",
            ["write.format.default"] = "avro",
        });
    }

    private static IReadOnlyList<DataFile> Append(Table table, IEnumerable<Record> rows)
    {
        using var writer = new TableWriter(table);
        foreach (var row in rows)
        {
            writer.Write(row);
        }

        var files = writer.Complete();
        var append = table.NewAppend();
        foreach (var file in files)
        {
            append.AppendFile(file);
        }

        append.Commit();
        return files;
    }

    private static Record Row(long id, string? category, string city) =>
        new(Schema, id, category, new Record((StructType)Schema.FindField(3)!.Type, city), null);

    [Fact]
    public void TableStatisticsMatchIcebergJava()
    {
        var table = NewTable();
        var rows = Enumerable.Range(0, 20_000).Select(i => Row(i, i % 5 == 0 ? null : "c" + (i % 37), "city-" + (i % 11))).ToList();
        Append(table, rows);

        var stats = TableStatisticsWriter.Write(table);
        table.UpdateStatistics().SetStatistics(stats).Commit();

        // Iceberg Java sketches every top-level primitive column by default (not struct fields or lists).
        Assert.Equal([1, 2], stats.BlobMetadata.Select(b => b.Fields.Single()));
        var snapshot = table.CurrentSnapshot!;
        Assert.Equal(snapshot.SnapshotId, stats.SnapshotId);

        using var reader = PuffinReader.Open(table.IO, stats.StatisticsPath);
        Assert.Equal(stats.FileSizeInBytes, reader.FileSize);
        Assert.Equal(stats.FileFooterSizeInBytes, reader.FooterSize);
        Assert.StartsWith("iceberg-csharp", reader.Properties[PuffinFormat.CreatedByProperty], StringComparison.Ordinal);

        var expected = new Dictionary<int, CompactThetaSketch>
        {
            [1] = NdvSketches.Finish(NdvSketches.Compute(IcebergTypes.Long, rows.Select(r => r[0]))),
            [2] = NdvSketches.Finish(NdvSketches.Compute(IcebergTypes.String, rows.Select(r => r[1]))),
        };
        foreach (var blob in reader.Blobs)
        {
            var fieldId = blob.Fields.Single();
            Assert.Equal("zstd", blob.CompressionCodec);
            Assert.Equal((snapshot.SnapshotId, snapshot.SequenceNumber), (blob.SnapshotId, blob.SequenceNumber));
            var sketch = NdvSketches.ReadSketch(reader, blob);
            Assert.Equal(expected[fieldId].Serialize(), sketch.Serialize());
            Assert.Equal(((long)sketch.Estimate).ToString(CultureInfo.InvariantCulture), blob.Properties["ndv"]);
        }

        Assert.True(expected[1].IsEstimationMode); // 20000 distinct ids: an Alpha sketch trimmed to k by the union
        Assert.Equal(4096, expected[1].RetainedEntries);
        Assert.Equal("37", reader.Blobs[1].Properties["ndv"]); // every residue of i % 37 occurs

        var explicitColumns = TableStatisticsWriter.Write(table, columns: ["location.city"]);
        Assert.Equal(table.Schema.FindFieldId("location.city"), explicitColumns.BlobMetadata.Single().Fields.Single());
        Assert.Equal("11", explicitColumns.BlobMetadata.Single().Properties["ndv"]);
        Assert.Throws<ValidationException>(() => TableStatisticsWriter.Write(table, columns: ["missing"]));
    }

    [Fact]
    public void DeletionVectorCodecRoundTrips()
    {
        var table = NewTable();
        var files = Append(table, Enumerable.Range(0, 10).Select(i => Row(i, "a", "x")));
        var dataFile = files.Single();
        var codec = PuffinDeletionVectorCodec.Instance;
        Assert.Same(codec, DeletionVectors.Codec);

        var location = "mem://wh/db/t/data/dv-test.puffin";
        var written = codec.Write(table.IO, location, new Dictionary<DataFile, IReadOnlySet<long>>
        {
            [dataFile] = new HashSet<long> { 1, 3, 5 },
        });
        var dv = Assert.Single(written);
        Assert.True(dv.IsDeletionVector);
        Assert.Equal(dataFile.FilePath, dv.ReferencedDataFile);
        Assert.Equal(3, dv.RecordCount);
        Assert.Equal(new HashSet<long> { 1, 3, 5 }, codec.Read(table.IO, dv));
    }
}
