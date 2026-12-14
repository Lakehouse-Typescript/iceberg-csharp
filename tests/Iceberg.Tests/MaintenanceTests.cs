using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Types;
using Iceberg.Updates;

namespace Iceberg.Tests;

public class MaintenanceTests
{
    [Fact]
    public void Merge_append_compacts_small_manifests()
    {
        var (_, table) = W.NewTable(2, props: new() { ["commit.manifest.min-count-to-merge"] = "3" });
        for (var i = 1; i <= 5; i++)
        {
            W.Append(table, [(long)i, "a", W.Ts(1), 1.0]);
        }

        var manifests = table.Manifests(table.CurrentSnapshot!);
        Assert.True(manifests.Count < 5, $"expected merged manifests, got {manifests.Count}");
        Assert.Equal([1L, 2L, 3L, 4L, 5L], W.Ids(table));

        var entries = manifests.SelectMany(table.ReadManifest).ToList();
        Assert.Equal(5, entries.Count);
        // Files from earlier commits keep their original sequence numbers when carried into a merged manifest.
        Assert.Equal([1L, 2L, 3L, 4L, 5L], entries.Select(e => e.SequenceNumber!.Value).Order());
        Assert.Contains(entries, e => e.Status == ManifestEntryStatus.Existing);
        Assert.NotEqual("0", table.CurrentSnapshot!.Summary["manifests-replaced"]);

        // A merged manifest holding the commit's new file and older files reports the oldest live entry.
        foreach (var manifest in manifests)
        {
            var live = table.ReadManifest(manifest).Where(e => e.IsLive).ToList();
            Assert.Equal(live.Min(e => e.SequenceNumber!.Value), manifest.MinSequenceNumber);
        }

        Assert.Contains(manifests, m => m.AddedFilesCount > 0 && m.ExistingFilesCount > 0 && m.MinSequenceNumber < m.SequenceNumber);

        var (_, fast) = W.NewTable(2, props: new() { ["commit.manifest.min-count-to-merge"] = "3" });
        for (var i = 1; i <= 4; i++)
        {
            var append = fast.NewFastAppend();
            W.Write(fast, [(long)i, "a", W.Ts(1), 1.0]).ForEach(f => append.AppendFile(f));
            append.Commit();
        }

        Assert.Equal(4, fast.Manifests(fast.CurrentSnapshot!).Count);
    }

    [Fact]
    public void Expiration_follows_ref_retention_settings()
    {
        var (_, table) = W.NewTable(2);
        for (var i = 1; i <= 4; i++)
        {
            W.Append(table, [(long)i, "a", W.Ts(1), 1.0]);
        }

        var ids = table.Metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        table.ManageSnapshots()
            .CreateBranch("audit", ids[1])
            .CreateTag("old", ids[0])
            .SetMinSnapshotsToKeep("main", 2)
            .SetMaxRefAgeMs("old", 1)
            .Commit();
        Thread.Sleep(5);

        // Everything is older than the cutoff: main keeps its last 2, audit keeps its head, the expired tag is dropped.
        table.ExpireSnapshots().ExpireOlderThan(long.MaxValue).Commit();
        var kept = table.Metadata.Snapshots.Select(s => s.SnapshotId).ToHashSet();
        Assert.Equal(new[] { ids[1], ids[2], ids[3] }.Order(), kept.Order());
        Assert.False(table.Metadata.Refs.ContainsKey("old"));
        Assert.True(table.Metadata.Refs.ContainsKey("audit"));
        Assert.Equal([1L, 2L, 3L, 4L], W.Ids(table));

        Assert.Throws<ValidationException>(() => table.ExpireSnapshots().ExpireSnapshotId(ids[1]).Commit());
        table.ExpireSnapshots().RetainLast(1).ExpireOlderThan(long.MaxValue).CleanExpiredMetadata(true).Commit();
        Assert.Equal(new[] { ids[1], ids[3] }.Order(), table.Metadata.Snapshots.Select(s => s.SnapshotId).Order());
    }

    [Fact]
    public void Builder_enforces_sequence_numbers_row_ids_and_logs()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long));
        var v3 = TableMetadataBuilder.NewTable(schema, null, null, "mem://t", new Dictionary<string, string> { ["format-version"] = "3" });
        Assert.Equal(0, v3.NextRowId);
        Assert.Equal(3, v3.FormatVersion);
        Assert.Null(TableMetadataParser.Parse(TableMetadataParser.ToJson(v3)).CurrentSnapshotId);
        Assert.DoesNotContain("current-snapshot-id", TableMetadataParser.ToJson(v3), StringComparison.Ordinal);

        Snapshot Snap(long id, long seq, long? parent, long firstRowId, long added) => new()
        {
            SnapshotId = id, SequenceNumber = seq, ParentSnapshotId = parent, TimestampMs = 1000 + id,
            ManifestList = $"mem://t/metadata/snap-{id}.avro", Summary = new Dictionary<string, string> { ["operation"] = "append" },
            FirstRowId = firstRowId, AddedRows = added,
        };

        var m1 = TableMetadataBuilder.From(v3, "mem://t/metadata/v1.metadata.json").AddSnapshot(Snap(1, 1, null, 0, 10)).SetBranchSnapshot(1).Build();
        Assert.Equal(10, m1.NextRowId);
        Assert.Single(m1.MetadataLog);
        Assert.Single(m1.SnapshotLog);

        Assert.Throws<ValidationException>(() => TableMetadataBuilder.From(m1).AddSnapshot(Snap(2, 1, 1, 10, 5)));  // stale sequence number
        Assert.Throws<ValidationException>(() => TableMetadataBuilder.From(m1).AddSnapshot(Snap(2, 2, 1, 5, 5)));   // first-row-id behind next-row-id
        var m2 = TableMetadataBuilder.From(m1).AddSnapshot(Snap(2, 2, 1, 10, 5)).SetBranchSnapshot(2).Build();
        Assert.Equal(15, m2.NextRowId);

        // Removing a snapshot drops older snapshot-log history before it and refs that point to it.
        var m3 = TableMetadataBuilder.From(m2).RemoveSnapshots([1]).Build();
        Assert.Equal([2L], m3.SnapshotLog.Select(e => e.SnapshotId));
        Assert.Throws<ValidationException>(() => TableMetadataBuilder.From(m3).RemoveSchemas([m3.CurrentSchemaId]));
        Assert.Throws<ValidationException>(() => TableMetadataBuilder.From(m3).RemovePartitionSpecs([m3.DefaultSpecId]));

        // Metadata log is trimmed to write.metadata.previous-versions-max.
        var m = TableMetadataBuilder.From(m3).SetProperties(new Dictionary<string, string> { ["write.metadata.previous-versions-max"] = "2" }).Build();
        for (var i = 0; i < 4; i++)
        {
            m = TableMetadataBuilder.From(m, $"mem://t/metadata/{i}.json").SetProperties(new Dictionary<string, string> { ["k"] = i.ToString(System.Globalization.CultureInfo.InvariantCulture) }).Build();
        }

        Assert.Equal(["mem://t/metadata/2.json", "mem://t/metadata/3.json"], m.MetadataLog.Select(e => e.MetadataFile));

        // v1/v2 cannot hold v3-only types or defaults.
        var v2 = TableMetadataBuilder.NewTable(schema, null, null, "mem://t2");
        Assert.Throws<ValidationException>(() => TableMetadataBuilder.From(v2).AddSchema(new Schema(1, [NestedField.Optional(2, "v", IcebergTypes.Variant)])));
        Assert.Throws<ValidationException>(() => TableMetadataBuilder.From(v2).UpgradeFormatVersion(1));
        Assert.Throws<ValidationException>(() => TableMetadataBuilder.From(v2).AddSchema(new Schema(1, [NestedField.Optional(int.MaxValue - 1, "_file", IcebergTypes.String)])));
    }

    [Fact]
    public void Metadata_updates_replay_through_the_update_model()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Optional(2, "s", IcebergTypes.String));
        var base0 = TableMetadataBuilder.NewTable(schema, null, null, "mem://t");
        var builder = TableMetadataBuilder.From(base0)
            .AddSchema(new Schema(0, [.. schema.Columns, NestedField.Optional(3, "x", IcebergTypes.Int)]))
            .SetCurrentSchema(TableMetadataBuilder.LastAddedId)
            .AddPartitionSpec(new PartitionSpec(0, [new PartitionField(2, 1000, "s", Transforms.Transform.Identity)]))
            .SetDefaultPartitionSpec(TableMetadataBuilder.LastAddedId)
            .SetProperties(new Dictionary<string, string> { ["a"] = "1" })
            .SetLocation("mem://moved");
        var direct = builder.Build();

        // Replaying the recorded changes on the base produces the same metadata.
        var replay = TableMetadataBuilder.From(base0);
        foreach (var change in builder.Changes)
        {
            replay.Apply(change);
        }

        var replayed = replay.Build();
        Assert.Equal(direct.CurrentSchemaId, replayed.CurrentSchemaId);
        Assert.Equal(direct.DefaultSpecId, replayed.DefaultSpecId);
        Assert.Equal(direct.LastColumnId, replayed.LastColumnId);
        Assert.Equal(direct.LastPartitionId, replayed.LastPartitionId);
        Assert.Equal("mem://moved", replayed.Location);
        Assert.Equal(6, builder.Changes.Count);
    }
}
