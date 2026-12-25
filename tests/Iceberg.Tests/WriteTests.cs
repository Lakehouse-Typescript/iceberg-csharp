using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Transforms;
using Iceberg.Types;
using Record = Iceberg.Data.Record;

namespace Iceberg.Tests;

internal static class W
{
    public static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "category", IcebergTypes.String),
        NestedField.Optional(3, "ts", IcebergTypes.Timestamp),
        NestedField.Optional(4, "score", IcebergTypes.Double));

    public static readonly PartitionSpec ByCategory = new(0, [new PartitionField(2, 1000, "category", Transform.Identity)]);

    public static (InMemoryCatalog Catalog, Table Table) NewTable(int version, PartitionSpec? spec = null, Schema? schema = null,
        Dictionary<string, string>? props = null, string name = "t")
    {
        var catalog = new InMemoryCatalog("test", new InMemoryFileIO(), "mem://warehouse");
        catalog.CreateNamespace(["db"]);
        var properties = new Dictionary<string, string>(props ?? []) { ["format-version"] = version.ToString(System.Globalization.CultureInfo.InvariantCulture), ["write.format.default"] = "avro" };
        var table = catalog.CreateTable(TableIdentifier.Of("db", name), schema ?? Schema, spec ?? ByCategory, properties: properties);
        return (catalog, table);
    }

    public static List<DataFile> Write(Table table, params object?[][] rows)
    {
        using var writer = new TableWriter(table, "avro");
        foreach (var r in rows)
        {
            writer.Write(new Record(table.Schema, r));
        }

        return writer.Complete().ToList();
    }

    public static void Append(Table table, params object?[][] rows)
    {
        var append = table.NewAppend();
        foreach (var f in Write(table, rows))
        {
            append.AppendFile(f);
        }

        append.Commit();
    }

    public static long Ts(int day) => Values.MicrosFromTimestamp(new DateTime(2024, 1, day, 0, 0, 0, DateTimeKind.Utc));

    public static List<long> Ids(Table table, Expression? filter = null) =>
        table.ReadRows(filter is null ? null : table.NewScan().Where(filter), ["id"]).Select(r => (long)r[0]!).Order().ToList();
}

public class WriteTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void Appends_commit_snapshots_readable_rows_and_summaries(int version)
    {
        var (catalog, table) = W.NewTable(version);
        W.Append(table, [1L, "a", W.Ts(1), 1.5], [2L, "b", W.Ts(2), 2.5]);
        W.Append(table, [3L, "a", W.Ts(3), null]);

        var reloaded = catalog.LoadTable(TableIdentifier.Of("db", "t"));
        var m = reloaded.Metadata;
        Assert.Equal(version, m.FormatVersion);
        Assert.Equal(2, m.Snapshots.Count);
        Assert.Equal([1L, 2L, 3L], W.Ids(reloaded));

        var current = m.CurrentSnapshot!;
        Assert.Equal("append", current.Operation);
        Assert.Equal("3", current.Summary["total-records"]);
        Assert.Equal("3", current.Summary["total-data-files"]);
        Assert.Equal("1", current.Summary["added-data-files"]);
        Assert.Equal(version == 1 ? 0 : 2, current.SequenceNumber);
        Assert.Equal(version == 1 ? 0 : 2, m.LastSequenceNumber);
        Assert.Equal(2, m.SnapshotLog.Count);
        Assert.Single(m.MetadataLog.Skip(1)); // create + 2 commits → 2 previous files

        // Manifest entries inherit the commit's sequence number.
        var entries = reloaded.Manifests(current).SelectMany(reloaded.ReadManifest).ToList();
        Assert.All(entries, e => Assert.Equal(version == 1 ? 0 : e.SnapshotId == current.SnapshotId ? 2 : 1, e.SequenceNumber));

        if (version == 3)
        {
            // Row lineage: each commit gets a fresh range; row ids are first_row_id + position.
            Assert.Equal(0, m.Snapshots[0].FirstRowId);
            Assert.Equal(2, m.Snapshots[0].AddedRows);
            Assert.Equal(2, m.Snapshots[1].FirstRowId);
            Assert.Equal(3, m.NextRowId);
            var lineage = reloaded.ReadRows(columns: ["id", "_row_id", "_last_updated_sequence_number"]).OrderBy(r => (long)r[0]!).ToList();
            Assert.Equal([0L, 1L, 2L], lineage.Select(r => (long)r[1]!).Order());
            Assert.Equal(2L, lineage.Single(r => (long)r[0]! == 3)[2]);
        }
        else
        {
            Assert.Null(m.NextRowId);
            Assert.Null(current.FirstRowId);
        }
    }

    [Fact]
    public void Case_insensitive_scan_filters_both_files_and_rows()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "a", W.Ts(1), 2.0]);

        var scan = table.NewScan().CaseSensitive(false).Where(Expr.Equal("ID", 2L));

        Assert.Single(scan.PlanFiles());
        Assert.Equal(2L, Assert.Single(table.ReadRows(scan, ["id"]))[0]);
        Assert.Throws<ValidationException>(() => table.ReadRows(scan.CaseSensitive(true)).ToList());
    }

    [Fact]
    public void Row_projection_preserves_column_order_and_reads_hidden_nested_filters()
    {
        var payload = new StructType([NestedField.Optional(4, "score", IcebergTypes.Int)]);
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "category", IcebergTypes.String),
            NestedField.Optional(3, "payload", payload));
        var (_, table) = W.NewTable(2, spec: PartitionSpec.Unpartitioned, schema: schema);
        W.Append(table, [1L, "first", null], [2L, "second", new Record(payload, 40)]);
        string[] columns = ["category", "id"];

        var projected = table.ReadRows(columns: columns).ToList();
        Assert.Collection(projected,
            row => Assert.Equal(new object?[] { "first", 1L }, row.Values),
            row => Assert.Equal(new object?[] { "second", 2L }, row.Values));

        var scan = table.NewScan().Where(Expr.Equal("payload.score", 40));
        Assert.Equal(new object?[] { "second", 2L }, Assert.Single(table.ReadRows(scan, columns)).Values);
    }

    [Fact]
    public void File_planning_can_stop_between_tasks()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "b", W.Ts(2), 2.0]);
        var scan = table.NewScan();
        Assert.Equal(scan.PlanFiles().Select(t => t.File.FilePath), scan.EnumerateFiles().Select(t => t.File.FilePath));
        using var source = new CancellationTokenSource();
        using var iterator = scan.EnumerateFiles(source.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        source.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        Assert.Throws<OperationCanceledException>(() => scan.EnumerateFiles(source.Token).ToList());
    }

    [Fact]
    public void Scans_prune_written_partitions_and_metadata_columns_are_filled()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "b", W.Ts(2), 2.0], [3L, "a", W.Ts(3), 3.0]);

        Assert.Single(table.NewScan().Where(Expr.Equal("category", "a")).PlanFiles());
        Assert.Equal([1L, 3L], W.Ids(table, Expr.Equal("category", "a")));
        Assert.Equal([2L, 3L], W.Ids(table, Expr.GreaterThan("score", 1.5)));

        var rows = table.ReadRows(columns: ["id", "_file", "_pos", "_spec_id", "_partition"]).OrderBy(r => (long)r[0]!).ToList();
        Assert.Equal(0L, rows[0][2]);
        Assert.Equal(1L, rows[2][2]);
        Assert.Equal(0, rows[0][3]);
        Assert.Equal("a", ((Record)rows[2][4]!)[0]);
        Assert.Contains("/data/category=a/", (string)rows[0][1]!, StringComparison.Ordinal);
    }

    [Fact]
    public void Schema_evolution_reads_old_files_by_field_id()
    {
        var (_, table) = W.NewTable(3);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);

        table.UpdateSchema()
            .AddColumn("note", IcebergTypes.String, "free text")
            .AddRequiredColumn("level", IcebergTypes.Int, defaultValue: 7)
            .RenameColumn("score", "rating")
            .MoveFirst("note")
            .Commit();
        table.UpdateSchema().UpdateColumn("level", IcebergTypes.Long).DeleteColumn("ts").Commit();

        var schema = table.Schema;
        Assert.Equal(["note", "id", "category", "rating", "level"], schema.Columns.Select(c => c.Name));
        Assert.Equal(4, schema.FindField("rating")!.Id);
        Assert.Equal(IcebergTypes.Long, schema.FindField("level")!.Type);
        Assert.Equal(6, table.Metadata.LastColumnId);

        var old = Assert.Single(table.ReadRows());
        Assert.Null(old["note"]);
        Assert.Equal(1.0, old["rating"]);
        Assert.Equal(7L, old["level"]); // initial-default fills the missing column, promoted int → long

        W.Append(table, ["hi", 2L, "b", 2.0, 9L]);
        Assert.Equal(2, table.ReadRows().Count());
    }

    [Fact]
    public void Schema_evolution_enforces_spec_rules()
    {
        var (_, v2) = W.NewTable(2);
        Assert.Throws<ValidationException>(() => v2.UpdateSchema().UpdateColumn("id", IcebergTypes.Int).Commit());
        Assert.Throws<ValidationException>(() => v2.UpdateSchema().AddRequiredColumn("x", IcebergTypes.Int).Commit());
        Assert.Throws<ValidationException>(() => v2.UpdateSchema().AddColumn("x", IcebergTypes.Int, defaultValue: 1).Commit());
        Assert.Throws<ValidationException>(() => v2.UpdateSchema().AddColumn("v", IcebergTypes.Variant).Commit());
        Assert.Throws<ValidationException>(() => v2.UpdateSchema().AddColumn("id", IcebergTypes.Int).Commit());
        Assert.Throws<ValidationException>(() => v2.UpdateSchema().DeleteColumn("category").Commit()); // partition source

        v2.UpdateSchema().AddColumn("loc", new StructType(NestedField.Optional(100, "lat", IcebergTypes.Double))).Commit();
        v2.UpdateSchema().AddColumn("loc", "lon", IcebergTypes.Double).SetIdentifierFields("id").Commit();
        Assert.Equal(["lat", "lon"], ((StructType)v2.Schema.FindField("loc")!.Type).Fields.Select(f => f.Name));
        Assert.Equal([1], v2.Schema.IdentifierFieldIds);
        Assert.Throws<ValidationException>(() => v2.UpdateSchema().SetIdentifierFields("score").Commit());

        var (_, v3) = W.NewTable(3);
        v3.UpdateSchema().AddColumn("v", IcebergTypes.Variant).AddColumn("ns", IcebergTypes.TimestampNs).Commit();
        Assert.Equal(TypeId.Variant, v3.Schema.FindField("v")!.Type.TypeId);
    }

    [Fact]
    public void Partition_evolution_differs_between_v1_and_v2()
    {
        var (_, v1) = W.NewTable(1);
        v1.UpdateSpec().AddField("ts", Transform.Day).Commit();
        v1.UpdateSpec().RemoveField("category").Commit();
        var spec1 = v1.Spec;
        Assert.Equal(["category", "ts_day"], spec1.Fields.Select(f => f.Name));
        Assert.IsType<VoidTransform>(spec1.Fields[0].Transform);
        Assert.Equal([1000, 1001], spec1.Fields.Select(f => f.FieldId));

        var (_, v2) = W.NewTable(2);
        W.Append(v2, [1L, "a", W.Ts(1), 1.0]);
        v2.UpdateSpec().AddField("id", Transform.Bucket(8)).RemoveField("category").Commit();
        Assert.Equal(["id_bucket_8"], v2.Spec.Fields.Select(f => f.Name));
        Assert.Equal(1001, v2.Spec.Fields[0].FieldId);
        v2.UpdateSpec().AddField("category").Commit();
        Assert.Equal(1000, v2.Spec.Fields.Single(f => f.Name == "category").FieldId); // id reused from spec 0

        W.Append(v2, [2L, "b", W.Ts(2), 2.0]);
        Assert.Equal([1L, 2L], W.Ids(v2));
        Assert.Equal(2, v2.NewScan().PlanFiles().Select(t => t.File.SpecId).Distinct().Count());
        Assert.Equal([2L], W.Ids(v2, Expr.Equal("id", 2L)));
    }

    [Fact]
    public void Deletes_and_overwrites_by_filter()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "b", W.Ts(1), 2.0], [3L, "c", W.Ts(1), 3.0]);

        table.NewDelete().DeleteFromRowFilter(Expr.Equal("category", "a")).Commit();
        Assert.Equal([2L, 3L], W.Ids(table));
        Assert.Equal("delete", table.CurrentSnapshot!.Operation);
        Assert.Equal("1", table.CurrentSnapshot.Summary["deleted-data-files"]);

        // A filter that matches only some rows of a file cannot be applied by dropping files.
        W.Append(table, [4L, "d", W.Ts(1), 1.0], [5L, "d", W.Ts(1), 9.0]);
        Assert.Throws<ValidationException>(() => table.NewDelete().DeleteFromRowFilter(Expr.Equal("id", 4L)).Commit());

        var replacement = W.Write(table, [6L, "b", W.Ts(1), 6.0]);
        var overwrite = table.NewOverwrite().OverwriteByRowFilter(Expr.Equal("category", "b"));
        replacement.ForEach(f => overwrite.AddFile(f));
        overwrite.Commit();
        Assert.Equal([3L, 4L, 5L, 6L], W.Ids(table));
        Assert.Equal("overwrite", table.CurrentSnapshot!.Operation);

        var dynamic = table.NewReplacePartitions();
        W.Write(table, [7L, "d", W.Ts(1), 7.0]).ForEach(f => dynamic.AddFile(f));
        dynamic.Commit();
        Assert.Equal([3L, 6L, 7L], W.Ids(table));
    }

    [Fact]
    public void Position_and_equality_deletes_apply_by_sequence_number()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "a", W.Ts(1), 2.0], [3L, "a", W.Ts(1), 3.0]);
        var dataFile = table.NewScan().PlanFiles().Single().File;

        var positions = new PositionDeleteWriter(table);
        positions.Delete(dataFile.FilePath, 1); // id 2
        var posFile = positions.Write(table.Spec, dataFile.Partition, "avro");
        table.NewRowDelta().AddDeletes(posFile).ValidateDataFilesExist([dataFile.FilePath]).Commit();
        Assert.Equal([1L, 3L], W.Ids(table));
        Assert.Equal("delete", table.CurrentSnapshot!.Operation);

        var equality = new EqualityDeleteWriter(table, "id");
        equality.Delete(3L);
        var eqFile = equality.Write(table.Spec, dataFile.Partition, "avro");
        table.NewRowDelta().AddDeletes(eqFile).Commit();
        Assert.Equal([1L], W.Ids(table));

        // Rows added after the equality delete are not affected by it.
        W.Append(table, [3L, "a", W.Ts(1), 3.0]);
        Assert.Equal([1L, 3L], W.Ids(table));
        Assert.Equal(2, table.NewScan().PlanFiles().First(t => t.File.FilePath == dataFile.FilePath).Deletes.Count);

        var deleted = new TableReader(table, columns: ["id", "_deleted"], includeDeleted: true).Read().Where(r => (bool)r[1]!).Select(r => (long)r[0]!).Order();
        Assert.Equal([2L, 3L], deleted);
    }

    [Fact]
    public void Delete_file_kinds_are_gated_by_format_version()
    {
        var (_, v1) = W.NewTable(1);
        W.Append(v1, [1L, "a", W.Ts(1), 1.0]);
        Assert.Throws<ValidationException>(() => new EqualityDeleteWriter(v1, "id").Write(v1.Spec, v1.NewScan().PlanFiles()[0].File.Partition, "avro"));

        var (_, v3) = W.NewTable(3);
        W.Append(v3, [1L, "a", W.Ts(1), 1.0]);
        var file = v3.NewScan().PlanFiles()[0].File;
        Assert.Throws<ValidationException>(() => new PositionDeleteWriter(v3).Write(v3.Spec, file.Partition, "avro"));
        var fakePositionDeletes = file with { Content = FileContent.PositionDeletes, FilePath = "mem://x.avro" };
        Assert.Throws<ValidationException>(() => v3.NewRowDelta().AddDeletes(fakePositionDeletes).Commit());

        var (_, v2) = W.NewTable(2);
        var dv = file with { Content = FileContent.PositionDeletes, FileFormat = "PUFFIN", ReferencedDataFile = "x", ContentOffset = 4, ContentSizeInBytes = 10 };
        Assert.Throws<ValidationException>(() => v2.NewRowDelta().AddDeletes(dv with { Partition = new PartitionData(file.Partition.Type, ["a"]) }).Commit());
    }

    [Fact]
    public void Rewrite_keeps_rows_and_can_keep_the_data_sequence_number()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        W.Append(table, [2L, "a", W.Ts(1), 2.0]);
        var old = table.NewScan().PlanFiles().Select(t => t.File).ToList();
        var compacted = W.Write(table, [1L, "a", W.Ts(1), 1.0], [2L, "a", W.Ts(1), 2.0]);

        var rewrite = table.NewRewrite().RewriteFilesWith(old, compacted).DataSequenceNumber(1);
        rewrite.Commit();

        Assert.Equal("replace", table.CurrentSnapshot!.Operation);
        Assert.Equal([1L, 2L], W.Ids(table));
        var task = Assert.Single(table.NewScan().PlanFiles());
        Assert.Equal(1, task.File.DataSequenceNumber);
        Assert.Equal(3, task.File.FileSequenceNumber);

        Assert.Throws<ValidationException>(() => table.NewRewrite().RewriteFilesWith(old, compacted).Commit());
    }

    [Fact]
    public void Rewrite_retried_over_a_concurrent_delete_fails_instead_of_dropping_it()
    {
        var (catalog, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "a", W.Ts(1), 2.0]);
        var other = catalog.LoadTable(TableIdentifier.Of("db", "t"));
        var old = table.NewScan().PlanFiles().Select(t => t.File).ToList();
        var compacted = W.Write(table, [1L, "a", W.Ts(1), 1.0], [2L, "a", W.Ts(1), 2.0]);
        var rewrite = table.NewRewrite().RewriteFilesWith(old, compacted);

        // Another writer deletes id 1 from the file being rewritten and commits first.
        var positions = new PositionDeleteWriter(other);
        positions.Delete(old[0].FilePath, 0);
        other.NewRowDelta().AddDeletes(positions.Write(other.Spec, old[0].Partition, "avro")).Commit();

        // The rewritten file still holds id 1, so committing it would bring the deleted row back.
        Assert.Throws<ValidationException>(() => rewrite.Commit());
        Assert.Equal([2L], W.Ids(table.Refresh()));
    }

    [Fact]
    public void Rewrite_retries_over_a_concurrent_delete_for_another_file()
    {
        var (catalog, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        W.Append(table, [2L, "a", W.Ts(1), 2.0], [3L, "a", W.Ts(1), 3.0]);
        var other = catalog.LoadTable(TableIdentifier.Of("db", "t"));
        var files = table.NewScan().PlanFiles().Select(t => t.File).OrderBy(f => f.RecordCount).ToList();
        var rewrite = table.NewRewrite().RewriteFilesWith([files[0]], W.Write(table, [1L, "a", W.Ts(1), 1.0]));

        // The delete names the other file of the same partition, so the rewritten file is unaffected.
        var positions = new PositionDeleteWriter(other);
        positions.Delete(files[1].FilePath, 0);
        var deletes = positions.Write(other.Spec, files[1].Partition, "avro");
        Assert.Equal(files[1].FilePath, deletes.ReferencedDataFile);
        other.NewRowDelta().AddDeletes(deletes).Commit();

        rewrite.Commit();
        Assert.Equal([1L, 3L], W.Ids(table.Refresh()));
        Assert.Equal("replace", table.CurrentSnapshot!.Operation);
    }

    [Fact]
    public void Null_checks_on_a_required_field_in_an_optional_struct_see_null_structs()
    {
        var payload = new StructType([NestedField.Required(4, "score", IcebergTypes.Int)]);
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "category", IcebergTypes.String),
            NestedField.Optional(3, "payload", payload));
        var (_, table) = W.NewTable(2, spec: PartitionSpec.Unpartitioned, schema: schema);
        W.Append(table, [1L, "first", null], [2L, "second", new Record(payload, 40)]);

        Assert.Equal([1L], W.Ids(table, Expr.IsNull("payload.score")));
        Assert.Equal([2L], W.Ids(table, Expr.NotNull("payload.score")));

        // The file holds a row the filter does not match, so it cannot be dropped whole.
        Assert.Throws<ValidationException>(() => table.NewDelete().DeleteFromRowFilter(Expr.NotNull("payload.score")).Commit());
        Assert.Equal([1L, 2L], W.Ids(table.Refresh()));
    }

    [Fact]
    public void Delete_by_filter_never_removes_rows_a_scan_with_that_filter_would_not_return()
    {
        var notA = Expr.NotEqual("category", "a");

        // Partition values: the null partition does not match category != 'a'.
        var (_, partitioned) = W.NewTable(2);
        W.Append(partitioned, [1L, null, W.Ts(1), 1.0], [2L, "a", W.Ts(1), 2.0], [3L, "b", W.Ts(1), 3.0]);
        Assert.Equal([3L], W.Ids(partitioned, notA));
        partitioned.NewDelete().DeleteFromRowFilter(notA).Commit();
        Assert.Equal([1L, 2L], W.Ids(partitioned));

        // Column metrics: an all-null file is left alone, a file with only 'b' is dropped.
        var (_, plain) = W.NewTable(2, spec: PartitionSpec.Unpartitioned);
        W.Append(plain, [1L, null, W.Ts(1), 1.0]);
        W.Append(plain, [2L, "b", W.Ts(1), 2.0]);
        Assert.Equal([2L], W.Ids(plain, notA));
        plain.NewDelete().DeleteFromRowFilter(notA).Commit();
        Assert.Equal([1L], W.Ids(plain));

        // A file mixing nulls with matching rows matches only partially.
        W.Append(plain, [3L, null, W.Ts(1), 3.0], [4L, "b", W.Ts(1), 4.0]);
        Assert.Throws<ValidationException>(() => plain.NewDelete().DeleteFromRowFilter(notA).Commit());
        Assert.Equal([1L, 3L, 4L], W.Ids(plain.Refresh()));
    }

    [Fact]
    public void Float_comparisons_skip_NaN_rows_whatever_file_they_are_in()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), double.NaN], [2L, "a", W.Ts(1), double.NaN]); // a file holding only NaN
        W.Append(table, [3L, "a", W.Ts(1), double.NaN], [4L, "a", W.Ts(1), 1.0], [5L, "a", W.Ts(1), 9.0]);

        Assert.Equal([4L], W.Ids(table, Expr.LessThan("score", 5.0)));
        Assert.Equal([4L, 5L], W.Ids(table, Expr.LessThanOrEqual("score", 9.0)));
        Assert.Equal([5L], W.Ids(table, Expr.GreaterThan("score", 5.0)));
        Assert.Equal([5L], W.Ids(table, Expr.Not(Expr.LessThan("score", 5.0))));
        Assert.Equal([1L, 2L, 3L, 5L], W.Ids(table, Expr.NotEqual("score", 1.0)));
        Assert.Equal([1L, 2L, 3L], W.Ids(table, Expr.IsNaN("score")));
        Assert.Equal([4L, 5L], W.Ids(table, Expr.NotNaN("score")));
    }

    [Fact]
    public void Partition_values_stay_comparable_after_the_source_column_is_promoted()
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "region", IcebergTypes.Int));
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "region", Transform.Identity)]);
        var (_, table) = W.NewTable(2, spec: spec, schema: schema);
        W.Append(table, [1L, 7]); // this manifest records region as an int
        table.UpdateSchema().UpdateColumn("region", IcebergTypes.Long).Commit();
        W.Append(table, [2L, 7L], [3L, 8L]);

        // Both files of region 7 carry the same partition tuple, whichever manifest they were read from.
        var files = table.NewScan().PlanFiles().Select(t => t.File).ToList();
        Assert.All(files, f => Assert.IsType<long>(f.Partition[0]));
        var region7 = files.Where(f => f.Partition[0] is 7L).ToList();
        Assert.Equal(2, region7.Count);
        Assert.Single(region7.Select(f => f.Partition).Distinct());

        // An equality delete scoped to region 7 reaches the file written before the promotion.
        var equality = new EqualityDeleteWriter(table, "id");
        equality.Delete(1L);
        table.NewRowDelta().AddDeletes(equality.Write(table.Spec, region7[0].Partition, "avro")).Commit();
        Assert.Equal([2L, 3L], W.Ids(table));

        // Replacing region 7 removes both of its files.
        var replace = table.NewReplacePartitions();
        W.Write(table, [4L, 7L]).ForEach(f => replace.AddFile(f));
        replace.Commit();
        Assert.Equal([3L, 4L], W.Ids(table));
    }

    [Fact]
    public void Catalogs_reject_names_that_would_leave_the_warehouse()
    {
        var root = Path.Combine(Path.GetTempPath(), "iceberg-cs-" + Guid.NewGuid().ToString("N"));
        var warehouse = Path.Combine(root, "warehouse");
        try
        {
            var catalog = new FileSystemCatalog("fs", LocalFileIO.Instance, warehouse);
            catalog.CreateNamespace(["db"]);
            var outside = Table.Create(Path.Combine(root, "outside"), W.Schema);

            foreach (var name in new[] { "..", ".", "", "a/b", "a\\b", "../outside", "a\0b" })
            {
                Assert.Throws<ValidationException>(() => catalog.CreateNamespace([name]));
                Assert.Throws<ValidationException>(() => catalog.ListTables([name]));
                Assert.Throws<ValidationException>(() => catalog.DropNamespace(["db", name]));
                Assert.Throws<ValidationException>(() => catalog.CreateTable(new TableIdentifier(["db"], name), W.Schema));
                Assert.Throws<ValidationException>(() => catalog.LoadTable(new TableIdentifier([name], "t")));
            }

            // "../outside" used to resolve to the table next to the warehouse, and a purge deleted its files.
            Assert.Throws<ValidationException>(() => catalog.DropTable(new TableIdentifier([".."], "outside"), purge: true));
            Assert.Throws<ValidationException>(() => catalog.TableExists(TableIdentifier.Of("..", "outside")));
            Assert.True(File.Exists(LocalFileIO.ToPath(outside.MetadataLocation)));
            Assert.Equal(["outside", "warehouse"], Directory.GetDirectories(root).Select(Path.GetFileName).Order());

            var memory = new InMemoryCatalog("mem", new InMemoryFileIO(), "mem://warehouse");
            memory.CreateNamespace(["db"]);
            Assert.Throws<ValidationException>(() => memory.CreateTable(new TableIdentifier(["db"], "../t"), W.Schema));
            Assert.Equal("mem://elsewhere/t", memory.CreateTable(new TableIdentifier(["db"], "x/y"), W.Schema, location: "mem://elsewhere/t").Location);
        }
        finally
        {
            if (Directory.Exists(root))
            {
                Directory.Delete(root, recursive: true);
            }
        }
    }

    [Fact]
    public void Branches_tags_rollback_and_cherry_pick()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        var first = table.CurrentSnapshot!.SnapshotId;
        W.Append(table, [2L, "a", W.Ts(1), 1.0]);

        table.ManageSnapshots().CreateTag("v1", first).CreateBranch("dev", first).Commit();
        var devAppend = table.NewAppend().ToBranch("dev");
        W.Write(table, [10L, "z", W.Ts(1), 0.0]).ForEach(f => devAppend.AppendFile(f));
        devAppend.Commit();

        Assert.Equal([1L, 2L], W.Ids(table));
        Assert.Equal([1L, 10L], table.ReadRows(table.NewScan().UseRef("dev"), ["id"]).Select(r => (long)r[0]!).Order());
        Assert.Equal([1L], table.ReadRows(table.NewScan().UseRef("v1"), ["id"]).Select(r => (long)r[0]!));

        Assert.Throws<ValidationException>(() => table.ManageSnapshots().RollbackTo(table.Metadata.Refs["dev"].SnapshotId).Commit());
        table.ManageSnapshots().RollbackTo(first).Commit();
        Assert.Equal([1L], W.Ids(table));
        table.ManageSnapshots().FastForwardBranch("main", "dev").Commit();
        Assert.Equal([1L, 10L], W.Ids(table));

        // Write-audit-publish: stage, then cherry-pick onto main.
        var staged = table.NewAppend().StageOnly().Set("wap.id", "job-7");
        W.Write(table, [20L, "w", W.Ts(1), 0.0]).ForEach(f => staged.AppendFile(f));
        staged.Commit();
        var stagedId = staged.SnapshotId;
        Assert.DoesNotContain(20L, W.Ids(table));
        W.Append(table, [30L, "q", W.Ts(1), 0.0]);
        table.NewCherryPick().Cherrypick(stagedId).Commit();
        Assert.Contains(20L, W.Ids(table));
        Assert.Equal("job-7", table.CurrentSnapshot!.Summary["published-wap-id"]);

        table.ManageSnapshots().RemoveTag("v1").RenameBranch("dev", "feature").SetMinSnapshotsToKeep("feature", 3).Commit();
        Assert.Equal(["feature", "main"], table.Metadata.Refs.Keys.Order());
        Assert.Equal(3, table.Metadata.Refs["feature"].MinSnapshotsToKeep);
    }

    [Fact]
    public void Expire_snapshots_removes_unreachable_files()
    {
        var (_, table) = W.NewTable(2, props: new() { ["history.expire.max-snapshot-age-ms"] = "0" });
        var io = (InMemoryFileIO)table.IO;
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        var firstFiles = table.NewScan().PlanFiles().Select(t => t.File.FilePath).ToList();
        table.NewDelete().DeleteFromRowFilter(Expr.Equal("category", "a")).Commit();
        W.Append(table, [2L, "b", W.Ts(1), 1.0]);
        var expiredList = table.Metadata.Snapshots[0].ManifestList!;

        table.ExpireSnapshots().ExpireOlderThan(long.MaxValue).Commit();

        Assert.Single(table.Metadata.Snapshots);
        Assert.Equal([2L], W.Ids(table));
        Assert.DoesNotContain(firstFiles[0], io.Locations);
        Assert.DoesNotContain(expiredList, io.Locations);
        Assert.Contains(table.CurrentSnapshot!.ManifestList!, io.Locations);
    }

    [Fact]
    public void Concurrent_commits_retry_appends_but_reject_stale_schema_changes()
    {
        var (catalog, table) = W.NewTable(2);
        var other = catalog.LoadTable(TableIdentifier.Of("db", "t"));

        var txn = table.NewTransaction();
        var append = txn.NewAppend();
        W.Write(table, [1L, "a", W.Ts(1), 1.0]).ForEach(f => append.AppendFile(f));
        append.Commit();

        W.Append(other, [2L, "b", W.Ts(1), 1.0]); // wins the race
        txn.CommitTransaction();                  // retried on top
        Assert.Equal([1L, 2L], W.Ids(table.Refresh()));
        Assert.Equal(2, table.Metadata.Snapshots.Count);

        var schemaTxn = table.NewTransaction();
        schemaTxn.UpdateSchema().AddColumn("x", IcebergTypes.Int).Commit();
        other.Refresh().UpdateSchema().AddColumn("y", IcebergTypes.Int).Commit();
        Assert.Throws<ValidationException>(() => schemaTxn.CommitTransaction());
    }

    [Fact]
    public void Upgrading_to_v3_assigns_row_ids_to_existing_files()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "b", W.Ts(1), 2.0]);
        table.UpgradeFormatVersion(3).Commit();
        Assert.Equal(3, table.Metadata.FormatVersion);
        Assert.Equal(0, table.Metadata.NextRowId);
        Assert.Throws<ValidationException>(() => table.UpgradeFormatVersion(2).Commit());

        W.Append(table, [3L, "a", W.Ts(1), 3.0]);
        var rowIds = table.ReadRows(columns: ["_row_id"]).Select(r => (long?)r[0]).ToList();
        Assert.Equal(3, rowIds.Count);
        Assert.All(rowIds, id => Assert.NotNull(id));
        Assert.Equal(3, rowIds.Distinct().Count());
    }

    [Fact]
    public void File_system_tables_commit_by_atomic_rename()
    {
        var dir = Path.Combine(Path.GetTempPath(), "iceberg-cs-" + Guid.NewGuid().ToString("N"));
        try
        {
            var catalog = new FileSystemCatalog("fs", LocalFileIO.Instance, dir);
            catalog.CreateNamespace(["db"]);
            var table = catalog.CreateTable(TableIdentifier.Of("db", "events"), W.Schema, W.ByCategory,
                properties: new Dictionary<string, string>
                {
                    ["write.format.default"] = "avro",
                    ["write.metadata.previous-versions-max"] = "1",
                    ["write.metadata.delete-after-commit.enabled"] = "true",
                });
            W.Append(table, [1L, "a", W.Ts(1), 1.0]);
            W.Append(table, [2L, "b", W.Ts(1), 1.0]);

            var metadataDir = Path.Combine(dir, "db", "events", "metadata");
            Assert.Equal("2", File.ReadAllText(Path.Combine(metadataDir, "version-hint.text")));
            Assert.True(File.Exists(Path.Combine(metadataDir, "v2.metadata.json")));
            Assert.False(File.Exists(Path.Combine(metadataDir, "v0.metadata.json"))); // pruned from the metadata log

            var reopened = Table.FromLocation(Path.Combine(dir, "db", "events"));
            Assert.Equal([1L, 2L], W.Ids(reopened));
            Assert.Equal([TableIdentifier.Of("db", "events")], catalog.ListTables(["db"]));

            // A stale writer loses the rename race and retries.
            var stale = catalog.LoadTable(TableIdentifier.Of("db", "events"));
            W.Append(reopened, [3L, "c", W.Ts(1), 1.0]);
            W.Append(stale, [4L, "d", W.Ts(1), 1.0]);
            Assert.Equal([1L, 2L, 3L, 4L], W.Ids(catalog.LoadTable(TableIdentifier.Of("db", "events"))));
        }
        finally
        {
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, recursive: true);
            }
        }
    }

    [Fact]
    public void Catalog_lists_renames_and_drops_tables()
    {
        var (catalog, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        catalog.RenameTable(TableIdentifier.Of("db", "t"), TableIdentifier.Of("db", "u"));
        Assert.False(catalog.TableExists(TableIdentifier.Of("db", "t")));
        Assert.Equal([1L], W.Ids(catalog.LoadTable(TableIdentifier.Of("db", "u"))));
        Assert.Throws<IcebergException>(() => catalog.DropNamespace(["db"]));
        Assert.True(catalog.DropTable(TableIdentifier.Of("db", "u"), purge: true));
        Assert.DoesNotContain(((InMemoryFileIO)catalog.IO).Locations, l => l.Contains("/data/", StringComparison.Ordinal));
        Assert.True(catalog.DropNamespace(["db"]));
        Assert.Throws<NoSuchTableException>(() => catalog.LoadTable(TableIdentifier.Of("db", "u")));
    }

    [Fact]
    public void Object_storage_layout_and_metadata_compression()
    {
        var (_, table) = W.NewTable(2, props: new()
        {
            ["write.object-storage.enabled"] = "true",
            ["write.metadata.compression-codec"] = "gzip",
        });
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        var path = table.NewScan().PlanFiles().Single().File.FilePath;
        Assert.Matches(@"/data/[01]{4}/[01]{4}/[01]{4}/[01]{8}/category=a/", path);
        Assert.EndsWith(".gz.metadata.json", table.MetadataLocation, StringComparison.Ordinal);
        Assert.Equal([1L], W.Ids(table));
    }
}

public class SortedWriteTests
{
    [Fact]
    public void Writers_sort_rows_by_the_table_order_and_record_it()
    {
        var (_, table) = W.NewTable(2, spec: PartitionSpec.Unpartitioned);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        Assert.Equal(0, table.NewScan().PlanFiles().Single().File.SortOrderId);

        table.ReplaceSortOrder().Desc("score", NullOrder.NullsFirst).Asc("id").Commit();
        var files = W.Write(table, [1L, "a", W.Ts(1), 2.0], [2L, "a", W.Ts(1), null], [3L, "a", W.Ts(1), 5.0], [4L, "a", W.Ts(1), 2.0]);
        var file = Assert.Single(files);
        Assert.Equal(table.SortOrder.OrderId, file.SortOrderId);

        using var stream = table.IO.OpenRead(file.FilePath);
        var ids = Avro.AvroFormat.Instance.Read(stream, table.Schema, ReadOptions.Default).Select(r => (long)r.Row[0]!).ToList();
        Assert.Equal([2L, 3L, 1L, 4L], ids); // null first, then score desc, ties by id asc
    }
}
