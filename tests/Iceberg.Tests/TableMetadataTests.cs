using System.IO.Compression;
using System.Text.Json.Nodes;
using Iceberg.Transforms;

namespace Iceberg.Tests;

public class TableMetadataTests
{
    private static TableMetadata Load(string name)
    {
        using var stream = File.OpenRead(Fixtures.Spec(name));
        return TableMetadataParser.Read(stream);
    }

    [Fact]
    public void Parses_v2_valid_metadata()
    {
        var m = Load("TableMetadataV2Valid.json");

        Assert.Equal(2, m.FormatVersion);
        Assert.Equal(Guid.Parse("9c12d441-03fe-4693-9a96-a0705ddf69c1"), m.TableUuid);
        Assert.Equal("s3://bucket/test/location", m.Location);
        Assert.Equal(34, m.LastSequenceNumber);
        Assert.Equal(1602638573590, m.LastUpdatedMs);
        Assert.Equal(3, m.LastColumnId);

        Assert.Equal(2, m.Schemas.Count);
        Assert.Equal(1, m.CurrentSchema.SchemaId);
        Assert.Equal([1, 2], m.CurrentSchema.IdentifierFieldIds);
        Assert.Equal("comment", m.CurrentSchema.FindField("y")!.Doc);

        var spec = Assert.Single(m.PartitionSpecs);
        var field = Assert.Single(spec.Fields);
        Assert.Equal((1, 1000, "x"), (field.SourceId, field.FieldId, field.Name));
        Assert.True(field.Transform.IsIdentity);
        Assert.Equal(1000, m.LastPartitionId);

        Assert.Equal(3, m.SortOrder.OrderId);
        Assert.Equal(2, m.SortOrder.Fields.Count);
        Assert.Equal(Transform.Bucket(4), m.SortOrder.Fields[1].Transform);
        Assert.Equal(SortDirection.Desc, m.SortOrder.Fields[1].Direction);
        Assert.Equal(NullOrder.NullsLast, m.SortOrder.Fields[1].NullOrder);

        Assert.Equal(2, m.Snapshots.Count);
        var current = m.CurrentSnapshot!;
        Assert.Equal(3055729675574597004, current.SnapshotId);
        Assert.Equal(3051729675574597004, current.ParentSnapshotId);
        Assert.Equal(1, current.SequenceNumber);
        Assert.Equal("append", current.Operation);
        Assert.Equal("s3://a/b/2.avro", current.ManifestList);
        Assert.Equal(1, current.SchemaId);
        Assert.Equal(2, m.Ancestors(current).Count());

        // No refs in the file: main is derived from current-snapshot-id.
        Assert.Equal(current.SnapshotId, m.Refs[SnapshotRef.MainBranch].SnapshotId);
        Assert.Equal(3051729675574597004, m.SnapshotAsOf(1515100955770)!.SnapshotId);
        Assert.Null(m.SnapshotAsOf(1515100955769));
    }

    [Fact]
    public void Parses_v2_minimal_and_v3_metadata()
    {
        var minimal = Load("TableMetadataV2ValidMinimal.json");
        Assert.Null(minimal.CurrentSnapshot);
        Assert.True(minimal.Spec.IsUnpartitioned);
        Assert.True(minimal.SortOrder.IsUnsorted);

        var v3 = Load("TableMetadataV3WithPartitionStatistics.json");
        Assert.Equal(3, v3.FormatVersion);
        Assert.Equal(3000, v3.NextRowId);
        Assert.NotEmpty(v3.PartitionStatistics);
        Assert.All(v3.PartitionStatistics, p => Assert.True(p.FileSizeInBytes > 0));
    }

    [Fact]
    public void V1_infers_defaults_like_the_reference_implementations()
    {
        var specs = Load("TableMetadataV1PartitionSpecsWithoutDefaultId.json");
        Assert.Equal(1, specs.FormatVersion);
        Assert.Equal(2, specs.DefaultSpecId);
        Assert.Equal(2, specs.PartitionSpecs.Count);
        Assert.Equal("y", Assert.Single(specs.Spec.Fields).Name);
        Assert.True(specs.SortOrder.IsUnsorted);
        Assert.Equal(1001, specs.LastPartitionId);

        var schemas = Load("TableMetadataV1SchemasWithoutCurrentId.json");
        Assert.Equal(["x", "y", "z"], schemas.CurrentSchema.Columns.Select(c => c.Name));
    }

    [Theory]
    [InlineData("TableMetadataV1NoValidSchema.json", "no valid schema configuration found in table metadata")]
    [InlineData("TableMetadataV2MissingSchemas.json", "no valid schema configuration found in table metadata")]
    [InlineData("TableMetadataV2CurrentSchemaNotFound.json", "current-schema-id 2 can't be found in any schema")]
    [InlineData("TableMetadataV2MissingPartitionSpecs.json", "missing partition-specs")]
    [InlineData("TableMetadataV2MissingLastPartitionId.json", "last-partition-id must be set for FormatVersion > 1")]
    [InlineData("TableMetadataV2MissingSortOrder.json", "missing sort-orders")]
    public void Rejects_invalid_metadata(string fixture, string message)
    {
        var e = Assert.Throws<ValidationException>(() => Load(fixture));
        Assert.Contains("invalid metadata: " + message, e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("TableMetadataV2Valid.json")]
    [InlineData("TableMetadataV2ValidMinimal.json")]
    [InlineData("TableMetadataV3WithPartitionStatistics.json")]
    [InlineData("TableMetadataV1PartitionSpecsWithoutDefaultId.json")]
    public void Serialization_round_trips(string fixture)
    {
        var original = Load(fixture);
        var json = TableMetadataParser.ToJson(original);
        var reparsed = TableMetadataParser.Parse(json);

        Assert.Equal(json, TableMetadataParser.ToJson(reparsed));
        Assert.Equal(original.FormatVersion, reparsed.FormatVersion);
        Assert.Equal(original.CurrentSchemaId, reparsed.CurrentSchemaId);
        Assert.True(original.CurrentSchema.SameSchema(reparsed.CurrentSchema));
        Assert.Equal(original.Snapshots.Select(s => s.SnapshotId), reparsed.Snapshots.Select(s => s.SnapshotId));
        Assert.Equal(original.Refs.Keys.Order(), reparsed.Refs.Keys.Order());
        Assert.Equal(original.PartitionStatistics, reparsed.PartitionStatistics);
        Assert.Equal(original.Statistics.Count, reparsed.Statistics.Count);
    }

    [Fact]
    public void Reads_gzip_compressed_metadata()
    {
        using var compressed = new MemoryStream();
        using (var gz = new GZipStream(compressed, CompressionLevel.Fastest, leaveOpen: true))
        {
            using var source = File.OpenRead(Fixtures.Spec("TableMetadataV2Valid.json"));
            source.CopyTo(gz);
        }

        compressed.Position = 0;
        Assert.Equal(34, TableMetadataParser.Read(compressed).LastSequenceNumber);
    }

    [Theory]
    [InlineData("""{"format-version": 4}""", "unsupported format-version 4")]
    [InlineData("not json", "not valid JSON")]
    public void Rejects_unsupported_or_malformed_input(string json, string message)
    {
        var e = Assert.Throws<ValidationException>(() => TableMetadataParser.Parse(json));
        Assert.Contains(message, e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Rejects_dangling_current_snapshot()
    {
        var node = JsonNode.Parse(File.ReadAllText(Fixtures.Spec("TableMetadataV2Valid.json")))!.AsObject();
        node["current-snapshot-id"] = 42;
        var e = Assert.Throws<ValidationException>(() => TableMetadataParser.FromJson(node));
        Assert.Contains("current-snapshot-id 42", e.Message, StringComparison.Ordinal);
    }
}
