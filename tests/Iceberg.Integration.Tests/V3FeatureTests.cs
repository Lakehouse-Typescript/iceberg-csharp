using System.Globalization;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.Encryption;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Puffin;
using Iceberg.Transforms;
using Iceberg.Types;
using Record = Iceberg.Data.Record;

namespace Iceberg.Integration.Tests;

internal static class T
{
    static T() => PuffinModule.Register();

    public static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "category", IcebergTypes.String),
        NestedField.Optional(3, "amount", IcebergTypes.Decimal(10, 2)));

    public static readonly PartitionSpec ByCategory = new(0, [new PartitionField(2, 1000, "category", Transform.Identity)]);

    public static (InMemoryCatalog Catalog, Table Table) NewTable(int version, Dictionary<string, string>? props = null, string format = "avro")
    {
        var catalog = new InMemoryCatalog("it", new InMemoryFileIO(), "mem://wh");
        catalog.CreateNamespace(["db"]);
        var properties = new Dictionary<string, string>(props ?? [])
        {
            ["format-version"] = version.ToString(CultureInfo.InvariantCulture),
            ["write.format.default"] = format,
        };
        return (catalog, catalog.CreateTable(TableIdentifier.Of("db", "t"), Schema, ByCategory, properties: properties));
    }

    public static IReadOnlyList<DataFile> Append(Table table, params (long Id, string Category)[] rows)
    {
        using var writer = new TableWriter(table);
        foreach (var (id, category) in rows)
        {
            writer.Write(new Record(table.Schema, id, category, new IcebergDecimal(id * 100, 2)));
        }

        var files = writer.Complete();
        var append = table.NewAppend();
        foreach (var f in files)
        {
            append.AppendFile(f);
        }

        append.Commit();
        return files;
    }

    public static List<long> Ids(Table table) => table.ReadRows(columns: ["id"]).Select(r => (long)r[0]!).Order().ToList();
}

public class DeletionVectorTests
{
    [Fact]
    public void Deletion_vectors_delete_rows_and_are_merged_per_data_file()
    {
        var (_, table) = T.NewTable(3);
        var file = T.Append(table, (1, "a"), (2, "a"), (3, "a"), (4, "a")).Single();

        table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [file.FilePath] = [1] }).Commit();
        Assert.Equal([1L, 3L, 4L], T.Ids(table));
        Assert.Equal("1", table.CurrentSnapshot!.Summary["added-dvs"]);

        table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [file.FilePath] = [3] }).Commit();
        Assert.Equal([1L, 3L], T.Ids(table));
        var task = Assert.Single(table.NewScan().PlanFiles());
        var dv = Assert.Single(task.Deletes);
        Assert.True(dv.IsDeletionVector);
        Assert.Equal(2, dv.RecordCount); // merged {1, 3}
        Assert.Equal(file.FilePath, dv.ReferencedDataFile);
        Assert.Equal("1", table.CurrentSnapshot!.Summary["removed-dvs"]);

        // Row lineage survives deletes: remaining rows keep their ids.
        var rowIds = table.ReadRows(columns: ["id", "_row_id"]).ToDictionary(r => (long)r[0]!, r => (long)r[1]!);
        Assert.Equal(0L, rowIds[1]);
        Assert.Equal(2L, rowIds[3]);
    }

    [Fact]
    public void Two_dvs_for_one_data_file_are_rejected()
    {
        var (_, table) = T.NewTable(3);
        var file = T.Append(table, (1, "a"), (2, "a")).Single();
        var dvs = DeletionVectors.Codec!.Write(table.IO, "mem://wh/db.db/t/data/x.puffin", new Dictionary<DataFile, IReadOnlySet<long>> { [file] = new HashSet<long> { 0 } });
        table.NewRowDelta().AddDeletes(dvs[0]).Commit();

        var again = DeletionVectors.Codec!.Write(table.IO, "mem://wh/db.db/t/data/y.puffin", new Dictionary<DataFile, IReadOnlySet<long>> { [file] = new HashSet<long> { 1 } });
        Assert.Throws<ValidationException>(() => table.NewRowDelta().AddDeletes(again[0]).Commit());
    }

    [Fact]
    public void Upgraded_v2_position_deletes_are_merged_into_the_dv()
    {
        var (_, table) = T.NewTable(2);
        var file = T.Append(table, (1, "a"), (2, "a"), (3, "a")).Single();
        var positions = new PositionDeleteWriter(table);
        positions.Delete(file.FilePath, 0);
        var posFile = positions.Write(table.Spec, file.Partition, "avro");
        table.NewRowDelta().AddDeletes(posFile).Commit();
        Assert.Equal([2L, 3L], T.Ids(table));

        table.UpgradeFormatVersion(3).Commit();
        table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [file.FilePath] = [2] }).Commit();

        var task = Assert.Single(table.NewScan().PlanFiles());
        var dv = Assert.Single(task.Deletes); // the v2 file was replaced by the merged DV
        Assert.True(dv.IsDeletionVector);
        Assert.Equal(2, dv.RecordCount);
        Assert.Equal([2L], T.Ids(table));
    }
}

public class StatisticsTests
{
    [Fact]
    public void Table_statistics_are_written_as_puffin_ndv_sketches()
    {
        var (_, table) = T.NewTable(2);
        T.Append(table, (1, "a"), (2, "a"), (3, "b"), (3, "b"));
        var stats = TableStatisticsWriter.Write(table);
        table.UpdateStatistics().SetStatistics(stats).Commit();

        var registered = Assert.Single(table.Metadata.Statistics);
        Assert.Equal(table.CurrentSnapshot!.SnapshotId, registered.SnapshotId);
        var byField = registered.BlobMetadata.ToDictionary(b => b.Fields.Single());
        Assert.Equal("apache-datasketches-theta-v1", byField[1].Type);
        Assert.Equal("3", byField[1].Properties["ndv"]);
        Assert.Equal("2", byField[2].Properties["ndv"]);

        using var reader = PuffinReader.Open(table.IO, registered.StatisticsPath);
        Assert.Equal(registered.BlobMetadata.Count, reader.Blobs.Count);

        // Metadata JSON round trip keeps the statistics entry.
        var reparsed = TableMetadataParser.Parse(TableMetadataParser.ToJson(table.Metadata));
        Assert.Equal(registered.StatisticsPath, reparsed.Statistics.Single().StatisticsPath);

        // Expiring the snapshot removes its statistics.
        T.Append(table, (9, "z"));
        table.ExpireSnapshots().ExpireSnapshotId(registered.SnapshotId).Commit();
        Assert.Empty(table.Metadata.Statistics);
        Assert.False(table.IO.Exists(registered.StatisticsPath));
    }

    [Fact]
    public void Partition_statistics_count_files_rows_and_deletes()
    {
        var (_, table) = T.NewTable(3);
        var files = T.Append(table, (1, "a"), (2, "a"), (3, "b"));
        var fileA = files.Single(f => (string?)f.Partition[0] == "a");
        table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [fileA.FilePath] = [0] }).Commit();

        var snapshot = table.CurrentSnapshot!;
        var file = PartitionStatistics.Write(table, snapshot, "avro");
        table.UpdatePartitionStatistics().SetPartitionStatistics(file).Commit();
        Assert.Equal(file, Assert.Single(table.Metadata.PartitionStatistics));

        var rows = PartitionStatistics.Read(table, file).ToList();
        Assert.Equal(["a", "b"], rows.Select(r => (string)((Record)r["partition"]!)[0]!));
        var a = rows[0];
        Assert.Equal(2L, a["data_record_count"]);
        Assert.Equal(1, a["data_file_count"]);
        Assert.Equal(1, a["dv_count"]);
        Assert.Equal(1L, a["position_delete_record_count"]);
        Assert.Equal(0, a["position_delete_file_count"]);
        Assert.Equal(1L, a["total_record_count"]); // only DVs: exact from metadata
        Assert.Equal(snapshot.SnapshotId, a["last_updated_snapshot_id"]);
    }
}

/// <summary>One process-wide KMS for all encryption tests (the KMS client is a global setting).</summary>
internal static class TestKms
{
    private static readonly InMemoryKms Shared = CreateShared();

    private static InMemoryKms CreateShared()
    {
        var kms = new InMemoryKms();
        kms.AddMasterKey("master-1");
        kms.AddMasterKey("mk");
        return kms;
    }

    public static InMemoryKms Configure()
    {
        TableEncryption.KeyManagementClient = Shared;
        return Shared;
    }
}

[Collection("encryption")]
public class EncryptionTests
{
    private static InMemoryKms Kms() => TestKms.Configure();

    [Fact]
    public void Aes_gcm_stream_round_trips_and_detects_tampering()
    {
        var key = new byte[16];
        var data = Enumerable.Range(0, 10_000).Select(i => (byte)i).ToArray();
        var encrypted = AesGcmStream.Encrypt(data, key, "file-1"u8, blockLength: 4096);
        Assert.Equal("AGS1"u8.ToArray(), encrypted[..4]);
        Assert.Equal(8 + data.Length + (3 * 28), encrypted.Length);
        Assert.Equal(data, AesGcmStream.Decrypt(encrypted, key, "file-1"u8));

        Assert.ThrowsAny<System.Security.Cryptography.CryptographicException>(() => AesGcmStream.Decrypt(encrypted, key, "file-2"u8));
        var tampered = (byte[])encrypted.Clone();
        tampered[100] ^= 1;
        Assert.ThrowsAny<System.Security.Cryptography.CryptographicException>(() => AesGcmStream.Decrypt(tampered, key, "file-1"u8));
        Assert.Throws<IcebergException>(() => AesGcmStream.Decrypt(encrypted[..^28], key, "file-1"u8, encrypted.Length));

        var km = new StandardKeyMetadata(key, [1, 2, 3], 42);
        Assert.Equal(km, StandardKeyMetadata.Parse(km.Serialize()));
    }

    [Fact]
    public void Encrypted_tables_encrypt_data_manifests_and_manifest_lists()
    {
        Kms();
        var (catalog, table) = T.NewTable(3, new() { [TableEncryption.KeyIdProperty] = "master-1" });
        var file = T.Append(table, (1, "a"), (2, "b")).First();
        T.Append(table, (3, "a"));

        var metadata = table.Metadata;
        var snapshot = metadata.CurrentSnapshot!;
        Assert.NotNull(snapshot.KeyId);
        Assert.Contains(metadata.EncryptionKeys, k => k.KeyId == snapshot.KeyId && k.EncryptedById == "master-1");
        Assert.NotNull(file.KeyMetadata);

        static byte[] Head(IFileIO io, string path)
        {
            using var s = io.OpenRead(path);
            var b = new byte[4];
            s.ReadExactly(b);
            return b;
        }

        Assert.Equal("AGS1"u8.ToArray(), Head(table.IO, snapshot.ManifestList!));
        Assert.Equal("AGS1"u8.ToArray(), Head(table.IO, file.FilePath));
        Assert.All(table.Manifests(snapshot), m => Assert.NotNull(m.KeyMetadata));

        var reloaded = catalog.LoadTable(TableIdentifier.Of("db", "t"));
        Assert.Equal([1L, 2L, 3L], T.Ids(reloaded));
        Assert.Equal(2, reloaded.NewScan().Where(Expressions.Expr.Equal("category", "a")).ReadRows(reloaded).Count());

        // Encryption keys survive metadata serialization.
        var json = TableMetadataParser.ToJson(metadata);
        Assert.Equal(metadata.EncryptionKeys, TableMetadataParser.Parse(json).EncryptionKeys);
    }

    [Fact]
    public void Encryption_requires_v3_and_a_kms()
    {
        Kms();
        var (_, v2) = T.NewTable(2, new() { [TableEncryption.KeyIdProperty] = "master-1" });
        Assert.Throws<ValidationException>(() => T.Append(v2, (1, "a")));
    }
}

public class CompactionTests
{
    [Fact]
    public void Compaction_preserves_row_lineage_and_applies_deletes()
    {
        var (_, table) = T.NewTable(3);
        var first = T.Append(table, (1, "a"), (2, "a")).Single();
        T.Append(table, (3, "a"));
        table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [first.FilePath] = [1] }).Commit();
        var before = table.ReadRows(columns: ["id", "_row_id", "_last_updated_sequence_number"])
            .ToDictionary(r => (long)r[0]!, r => ((long)r[1]!, (long)r[2]!));

        var result = Compaction.RewriteDataFiles(table);

        Assert.Equal(2, result.RewrittenFiles);
        Assert.Equal(2, result.Rows);
        Assert.Equal("replace", table.CurrentSnapshot!.Operation);
        var task = Assert.Single(table.NewScan().PlanFiles());
        Assert.Empty(task.Deletes); // the DV for the rewritten file was dropped with it
        var after = table.ReadRows(columns: ["id", "_row_id", "_last_updated_sequence_number"])
            .ToDictionary(r => (long)r[0]!, r => ((long)r[1]!, (long)r[2]!));
        Assert.Equal(before, after);
        Assert.Equal([1L, 3L], T.Ids(table));
    }
}

public class NameMappingTableTests
{
    [Fact]
    public void Files_without_field_ids_are_read_through_the_table_name_mapping()
    {
        var (_, table) = T.NewTable(2);
        // An Avro file from a non-Iceberg writer: no field-id attributes, and an old column name.
        const string avroSchema = """
            {"type":"record","name":"legacy","fields":[
              {"name":"record_id","type":"long"},
              {"name":"category","type":["null","string"],"default":null},
              {"name":"amount","type":["null",{"type":"fixed","name":"dec","size":5,"logicalType":"decimal","precision":10,"scale":2}],"default":null}]}
            """;
        var location = "mem://wh/db.db/t/data/category=a/imported.avro";
        var schema = (Avro.AvroRecordSchema)Avro.AvroSchema.Parse(avroSchema);
        using (var output = table.IO.Create(location))
        using (var writer = new Avro.AvroFileWriter(output, avroSchema, "null"))
        {
            writer.Append(new Avro.AvroRecord(schema, [7L, "a", new byte[] { 0, 0, 0, 0x02, 0xBC }]));
        }

        table.UpdateProperties().Set(Mapping.NameMapping.DefaultMappingProperty, """
            [{"field-id":1,"names":["id","record_id"]},{"field-id":2,"names":["category"]},{"field-id":3,"names":["amount"]}]
            """).Commit();
        var partitionType = Manifests.ManifestSchemas.PartitionType(table.Spec, table.Metadata.Schemas);
        table.NewAppend().AppendFile(new DataFile
        {
            FilePath = location,
            FileFormat = "AVRO",
            SpecId = table.Spec.SpecId,
            Partition = new PartitionData(partitionType, ["a"]),
            RecordCount = 1,
            FileSizeInBytes = table.IO.GetLength(location),
        }).Commit();

        var row = Assert.Single(table.ReadRows());
        Assert.Equal(7L, row["id"]);
        Assert.Equal("a", row["category"]);
        Assert.Equal("7.00", row["amount"]!.ToString());
    }
}
