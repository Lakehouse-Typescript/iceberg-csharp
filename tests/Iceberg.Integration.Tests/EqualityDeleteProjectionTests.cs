using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Types;
using Iceberg.Updates;
using Record = Iceberg.Data.Record;

namespace Iceberg.Integration.Tests;

public class EqualityDeleteProjectionTests
{
    [Theory]
    [InlineData("avro", "parquet")]
    [InlineData("parquet", "orc")]
    [InlineData("orc", "avro")]
    public void Nested_keys_match_across_formats_including_null_parents(string dataFormat, string deleteFormat)
    {
        var table = NewTable(2);
        Append(table, dataFormat, (1, 10), (2, 20), (3, null));
        var original = table.CurrentSnapshot!.SnapshotId;
        var scoreId = table.Schema.FindField("payload.score")!.Id;
        var payloadId = table.Schema.FindField("payload")!.Id;
        var writer = new EqualityDeleteWriter(table, "payload.score", "id");
        writer.Delete(20, 2L);
        writer.Delete(null, 3L);
        Assert.Equal(payloadId, writer.DeleteSchema.ParentId(scoreId));
        var file = writer.Write(table.Spec, PartitionData.Empty, deleteFormat);

        using (var stream = table.IO.OpenRead(file.FilePath))
        {
            var physical = FileFormats.Get(file.FileFormat).ReadFileSchema(stream, ReadOptions.Default)!;
            Assert.Equal(payloadId, physical.ParentId(scoreId));
        }

        table.NewRowDelta().AddDeletes(file).Commit();

        Assert.Equal([1L], Ids(table));
        Assert.Equal([1L, 2L, 3L], table.ReadRows(table.NewScan().UseSnapshot(original), ["id"]).Select(row => (long)row[0]!).Order());
        var deleted = new TableReader(table, columns: ["id", "_deleted"], includeDeleted: true).Read()
            .Where(row => (bool)row[1]!).Select(row => (long)row[0]!).Order();
        Assert.Equal([2L, 3L], deleted);

        Append(table, dataFormat, (2, 20));
        Assert.Equal([1L, 2L], Ids(table));
    }

    [Theory]
    [InlineData("avro")]
    [InlineData("parquet")]
    [InlineData("orc")]
    public void Legacy_flattened_delete_files_still_match_nested_data(string formatName)
    {
        var table = NewTable(2);
        Append(table, formatName, (1, 10), (2, 20));
        var leaf = table.Schema.FindField("payload.score")!;
        var schema = new Schema(leaf);
        var location = "mem://warehouse/legacy-" + formatName;
        var format = FileFormats.Get(formatName);
        DataFile delete;
        using (var output = table.IO.Create(location))
        using (var appender = format.CreateAppender(output, schema, new WriteOptions()))
        {
            appender.Add(new Record(schema, 20));
            appender.Close();
            delete = DataFiles.FromMetrics(location, format.Name, table.Spec.SpecId, PartitionData.Empty,
                appender.Length, appender.Metrics, content: FileContent.EqualityDeletes, equalityIds: [leaf.Id]);
        }

        table.NewRowDelta().AddDeletes(delete).Commit();

        Assert.Equal([1L], Ids(table));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Dropped_nested_fields_match_by_id_without_exposing_historical_fields(bool removeHistory)
    {
        var table = NewTable(2);
        Append(table, "parquet", (1, 10), (2, 20), (3, null));
        var historical = table.Schema.SchemaId;
        var oldField = table.Schema.FindField("payload.score")!.Id;
        var writer = new EqualityDeleteWriter(table, "payload.score");
        writer.Delete(20);
        table.NewRowDelta().AddDeletes(writer.Write(table.Spec, PartitionData.Empty, "orc")).Commit();
        table.UpdateSchema().DeleteColumn("payload.score").Commit();
        table.UpdateSchema().AddColumn("payload", "score", IcebergTypes.String).Commit();

        if (removeHistory)
        {
            var current = table.Metadata;
            var pruned = TableMetadataBuilder.From(current, table.MetadataLocation).RemoveSchemas([historical]).Build();
            table.Operations.Commit(current, pruned);
            Assert.Null(table.Metadata.SchemaById(historical));
        }

        Assert.NotEqual(oldField, table.Schema.FindField("payload.score")!.Id);
        var rows = table.ReadRows().OrderBy(row => (long)row[0]!).ToArray();
        Assert.Equal([1L, 3L], rows.Select(row => (long)row[0]!));
        var payload = Assert.IsType<Record>(rows[0][1]);
        Assert.Null(payload.Type.Field(oldField));
        Assert.Equal(["label", "score"], payload.Type.Fields.Select(f => f.Name));
        Assert.Null(payload["score"]);
    }

    [Fact]
    public void Expiring_schema_history_preserves_initial_defaults_used_by_live_deletes()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "payload", new StructType([NestedField.Optional(3, "label", IcebergTypes.String)])));
        var table = NewTable(3, schema);
        using (var old = new TableWriter(table, "parquet"))
        {
            old.Write(new Record(table.Schema, 1L, new Record((StructType)table.Schema.Columns[1].Type, "before")));
            table.NewAppend().AppendFile(Assert.Single(old.Complete())).Commit();
        }

        table.UpdateSchema().AddColumn("payload", "score", IcebergTypes.Int, defaultValue: 20).Commit();
        var schemaWithKey = table.Schema.SchemaId;
        var writer = new EqualityDeleteWriter(table, "payload.score");
        writer.Delete(20);
        table.NewRowDelta().AddDeletes(writer.Write(table.Spec, PartitionData.Empty, "avro")).Commit();
        table.UpdateSchema().DeleteColumn("payload.score").Commit();
        using (var after = new TableWriter(table, "parquet"))
        {
            after.Write(new Record(table.Schema, 2L, new Record((StructType)table.Schema.Columns[1].Type, "after")));
            table.NewAppend().AppendFile(Assert.Single(after.Complete())).Commit();
        }

        table.ExpireSnapshots().ExpireOlderThan(long.MaxValue).CleanExpiredMetadata(true).Commit();

        Assert.Single(table.Metadata.Snapshots);
        Assert.NotNull(table.Metadata.SchemaById(schemaWithKey));
        Assert.Equal([2L], Ids(table));
    }

    [Fact]
    public void Writer_reports_bad_arity_and_repeated_fields()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "scores", new ListType(3, IcebergTypes.Int, false)));
        var table = NewTable(2, schema);

        Assert.Throws<ValidationException>(() => new EqualityDeleteWriter(table));
        Assert.Throws<ValidationException>(() => new EqualityDeleteWriter(table, "id", "id"));
        Assert.Throws<ValidationException>(() => new EqualityDeleteWriter(table, "scores.element"));
        Assert.Throws<ValidationException>(() => new EqualityDeleteWriter(table, "id").Delete());
    }

    [Fact]
    public void Native_and_utf8_representations_have_equal_key_hashes()
    {
        var keyType = new StructType(NestedField.Required(1, "key", IcebergTypes.String));
        foreach (var text in new[] { "青海", new string('a', 127) + "🌊" + new string('b', 127), new string('é', 150) })
        {
            var native = new Record(keyType, text);
            var utf8 = new Record(keyType, new Utf8String(System.Text.Encoding.UTF8.GetBytes(text)));
            Assert.Equal(native, utf8);
            Assert.Equal(native.GetHashCode(), utf8.GetHashCode());
            Assert.Contains(utf8, new HashSet<Record> { native });
        }
    }

    private static Table NewTable(int version, Schema? schema = null)
    {
        schema ??= new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "payload", new StructType(
                [NestedField.Required(3, "score", IcebergTypes.Int), NestedField.Optional(4, "label", IcebergTypes.String)])));
        return Table.Create("mem://warehouse/events", schema, properties: new Dictionary<string, string>
        {
            ["format-version"] = version.ToString(System.Globalization.CultureInfo.InvariantCulture),
        }, io: new InMemoryFileIO());
    }

    private static void Append(Table table, string format, params (long Id, int? Score)[] rows)
    {
        using var writer = new TableWriter(table, format);
        var payload = (StructType)table.Schema.Columns[1].Type;
        foreach (var (id, score) in rows)
        {
            writer.Write(new Record(table.Schema, id, score is { } s ? new Record(payload, s, "sample") : null));
        }

        table.NewAppend().AppendFile(Assert.Single(writer.Complete())).Commit();
    }

    private static long[] Ids(Table table) => table.ReadRows(columns: ["id"]).Select(row => (long)row[0]!).Order().ToArray();
}
