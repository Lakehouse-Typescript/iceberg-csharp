using Iceberg.Manifests;
using Iceberg.Types;

namespace Iceberg.Tests;

public class DeleteFileIndexTests
{
    private static readonly TableMetadata Metadata = TableMetadataParser.Parse("""
        {"format-version": 2, "table-uuid": "6f3b8c5e-0000-4000-8000-000000000001", "location": "mem://t",
         "last-sequence-number": 5, "last-updated-ms": 0, "last-column-id": 1,
         "current-schema-id": 0,
         "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "cat", "required": false, "type": "string"}]}],
         "default-spec-id": 0,
         "partition-specs": [
           {"spec-id": 0, "fields": [{"name": "cat", "transform": "identity", "source-id": 1, "field-id": 1000}]},
           {"spec-id": 1, "fields": []}],
         "last-partition-id": 1000, "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}]}
        """);

    private static readonly StructType PartitionType = Metadata.Spec.PartitionType(Metadata.CurrentSchema);

    private static DataFile File(string path, FileContent content, int specId, string? cat, long seq, string? referenced = null) => new()
    {
        FilePath = path,
        FileFormat = referenced is null ? "PARQUET" : "PUFFIN",
        Content = content,
        SpecId = specId,
        Partition = specId == 0 ? new PartitionData(PartitionType, [cat]) : PartitionData.Empty,
        RecordCount = 1,
        FileSizeInBytes = 1,
        DataSequenceNumber = seq,
        ReferencedDataFile = referenced,
    };

    [Fact]
    public void Matches_deletes_by_partition_sequence_number_and_reference()
    {
        var dataA = File("a.parquet", FileContent.Data, 0, "a", 3);
        var dataB = File("b.parquet", FileContent.Data, 0, "b", 3);

        var posSameSeq = File("pos-a-3", FileContent.PositionDeletes, 0, "a", 3);
        var posOlder = File("pos-a-2", FileContent.PositionDeletes, 0, "a", 2);
        var eqSameSeq = File("eq-a-3", FileContent.EqualityDeletes, 0, "a", 3);
        var eqNewer = File("eq-a-4", FileContent.EqualityDeletes, 0, "a", 4);
        var eqGlobal = File("eq-global-5", FileContent.EqualityDeletes, 1, null, 5);
        var dvForB = File("dv-b", FileContent.PositionDeletes, 0, "b", 3, referenced: "b.parquet");

        var index = new DeleteFileIndex([posSameSeq, posOlder, eqSameSeq, eqNewer, eqGlobal, dvForB], Metadata);

        Assert.Equal(["eq-a-4", "eq-global-5", "pos-a-3"], index.For(dataA).Select(d => d.FilePath).Order());
        Assert.Equal(["dv-b", "eq-global-5"], index.For(dataB).Select(d => d.FilePath).Order());
        Assert.True(dvForB.IsDeletionVector);
    }

    [Fact]
    public void A_vector_supersedes_both_kinds_of_position_deletes_but_not_equality_deletes()
    {
        var data = File("a", FileContent.Data, 0, "a", 3);
        var vector = File("dv", FileContent.PositionDeletes, 0, "a", 5, "a");
        var scoped = File("pos", FileContent.PositionDeletes, 0, "a", 4, "a") with { FileFormat = "AVRO" };
        var shared = File("shared", FileContent.PositionDeletes, 0, "a", 4);
        var eq = File("eq", FileContent.EqualityDeletes, 0, "a", 4);
        var index = new DeleteFileIndex([scoped, vector, shared, eq], Metadata);

        Assert.Equal(["dv", "eq"], index.For(data).Select(d => d.FilePath).Order());
        Assert.Equal(["eq", "shared"], index.For(data with { FilePath = "b" }).Select(d => d.FilePath).Order());
    }

    [Theory]
    [InlineData("AVRO")]
    [InlineData("PUFFIN")]
    public void Path_scoped_deletes_require_the_same_spec_and_partition(string format)
    {
        var data = File("a", FileContent.Data, 0, "a", 3);
        var delete = File("delete", FileContent.PositionDeletes, 0, "a", 3, "a") with { FileFormat = format };
        var index = new DeleteFileIndex([delete], Metadata);
        Assert.Same(delete, Assert.Single(index.For(data)));
        Assert.Throws<ValidationException>(() => index.For(data with { SpecId = 1 }));
        Assert.Throws<ValidationException>(() => index.For(data with { Partition = new PartitionData(PartitionType, ["b"]) }));
    }

    [Fact]
    public void Rejects_duplicate_and_stale_vectors_but_skips_older_position_delete_files()
    {
        var data = File("a", FileContent.Data, 0, "a", 4);
        var vector = File("dv", FileContent.PositionDeletes, 0, "a", 3, "a");
        Assert.Throws<ValidationException>(() => new DeleteFileIndex([vector, vector with { FilePath = "dv2" }], Metadata));
        Assert.Throws<ValidationException>(() => new DeleteFileIndex([vector], Metadata).For(data));
        var old = vector with { FileFormat = "AVRO" };
        Assert.Empty(new DeleteFileIndex([old, old with { ReferencedDataFile = null }], Metadata).For(data));
    }

    [Fact]
    public void Partition_tuples_compare_by_value()
    {
        var a1 = new PartitionData(PartitionType, ["a"]);
        var a2 = new PartitionData(PartitionType, [new string('a', 1)]);
        var nul = new PartitionData(PartitionType, [null]);

        Assert.Equal(a1, a2);
        Assert.Equal(a1.GetHashCode(), a2.GetHashCode());
        Assert.NotEqual(a1, nul);
        Assert.Throws<ValidationException>(() => new PartitionData(PartitionType, []));
    }
}
