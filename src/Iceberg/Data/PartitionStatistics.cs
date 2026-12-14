using Iceberg.Catalog;
using Iceberg.Manifests;
using Iceberg.Types;

namespace Iceberg.Data;

/// <summary>
/// Partition statistics files (spec "Partition Statistics"): one row per partition tuple of the unified partition
/// type, sorted by partition (nulls first), stored in a table data format and registered in table metadata.
/// </summary>
public static class PartitionStatistics
{
    /// <summary>The partition statistics file schema for a table (v3 makes the delete counters required).</summary>
    public static Schema FileSchema(TableMetadata metadata)
    {
        var v3 = metadata.FormatVersion >= 3;
        NestedField Counter(int id, string name, IcebergType type) => v3 ? NestedField.Required(id, name, type) : NestedField.Optional(id, name, type);
        var fields = new List<NestedField>
        {
            NestedField.Required(1, "partition", MetadataColumns.UnifiedPartitionType(metadata)),
            NestedField.Required(2, "spec_id", IcebergTypes.Int),
            NestedField.Required(3, "data_record_count", IcebergTypes.Long),
            NestedField.Required(4, "data_file_count", IcebergTypes.Int),
            NestedField.Required(5, "total_data_file_size_in_bytes", IcebergTypes.Long),
            Counter(6, "position_delete_record_count", IcebergTypes.Long),
            Counter(7, "position_delete_file_count", IcebergTypes.Int),
        };
        if (v3)
        {
            fields.Add(NestedField.Required(13, "dv_count", IcebergTypes.Int));
        }

        fields.AddRange([
            Counter(8, "equality_delete_record_count", IcebergTypes.Long),
            Counter(9, "equality_delete_file_count", IcebergTypes.Int),
            NestedField.Optional(10, "total_record_count", IcebergTypes.Long),
            NestedField.Optional(11, "last_updated_at", IcebergTypes.Long),
            NestedField.Optional(12, "last_updated_snapshot_id", IcebergTypes.Long),
        ]);
        return new Schema(0, fields);
    }

    private sealed class Stats
    {
        public int SpecId;
        public long DataRecords, DataSize, PosDeleteRecords, EqDeleteRecords, DvRecords;
        public int DataFiles, PosDeleteFiles, EqDeleteFiles, Dvs;
        public long? LastUpdatedAt, LastUpdatedSnapshot;
    }

    /// <summary>Computes the rows of a snapshot's partition statistics.</summary>
    public static List<Record> Compute(Table table, Snapshot snapshot)
    {
        var metadata = table.Metadata;
        var schema = FileSchema(metadata);
        var unified = (StructType)schema.Columns[0].Type;
        var byPartition = new Dictionary<Record, Stats>();

        foreach (var manifest in table.Manifests(snapshot))
        {
            foreach (var e in table.ReadManifest(manifest).Where(e => e.IsLive))
            {
                var f = e.DataFile;
                var key = new Record(unified, unified.Fields.Select(u => f.Partition.Type.Field(u.Id) is null ? null : f.Partition.GetByFieldId(u.Id)).ToArray());
                if (!byPartition.TryGetValue(key, out var s))
                {
                    byPartition[key] = s = new Stats { SpecId = f.SpecId };
                }

                s.SpecId = Math.Max(s.SpecId, f.SpecId);
                switch (f.Content)
                {
                    case FileContent.Data:
                        s.DataRecords += f.RecordCount;
                        s.DataFiles++;
                        s.DataSize += f.FileSizeInBytes;
                        break;
                    case FileContent.PositionDeletes when f.IsDeletionVector:
                        s.Dvs++;
                        s.DvRecords += f.RecordCount;
                        break;
                    case FileContent.PositionDeletes:
                        s.PosDeleteFiles++;
                        s.PosDeleteRecords += f.RecordCount;
                        break;
                    default:
                        s.EqDeleteFiles++;
                        s.EqDeleteRecords += f.RecordCount;
                        break;
                }

                if (e.SnapshotId is { } sid && metadata.SnapshotById(sid) is { } added && (s.LastUpdatedAt is null || added.TimestampMs > s.LastUpdatedAt))
                {
                    s.LastUpdatedAt = added.TimestampMs;
                    s.LastUpdatedSnapshot = sid;
                }
            }
        }

        var v3 = metadata.FormatVersion >= 3;
        var rows = byPartition.Select(kv =>
        {
            var s = kv.Value;
            // Exact only when no deletes need data reads (none, or only DVs whose cardinality is known).
            long? total = s.EqDeleteFiles == 0 && s.PosDeleteFiles == 0 ? s.DataRecords - s.DvRecords : null;
            var values = new List<object?> { kv.Key, s.SpecId, s.DataRecords, s.DataFiles, s.DataSize, s.PosDeleteRecords + s.DvRecords, s.PosDeleteFiles };
            if (v3)
            {
                values.Add(s.Dvs);
            }

            values.AddRange([s.EqDeleteRecords, s.EqDeleteFiles, total, s.LastUpdatedAt, s.LastUpdatedSnapshot]);
            return new Record(schema, [.. values]);
        }).ToList();

        rows.Sort((a, b) => ComparePartitions(unified, (Record)a[0]!, (Record)b[0]!));
        return rows;
    }

    /// <summary>Ascending, nulls first, field by field.</summary>
    internal static int ComparePartitions(StructType type, Record a, Record b)
    {
        for (var i = 0; i < type.Fields.Count; i++)
        {
            var (x, y) = (a[i], b[i]);
            var c = (x, y) switch
            {
                (null, null) => 0,
                (null, _) => -1,
                (_, null) => 1,
                _ => Values.Compare(type.Fields[i].Type, x, y),
            };
            if (c != 0)
            {
                return c;
            }
        }

        return 0;
    }

    /// <summary>Computes and writes the statistics file for <paramref name="snapshot"/>; register it with <see cref="Table.UpdatePartitionStatistics"/>.</summary>
    public static PartitionStatisticsFile Write(Table table, Snapshot snapshot, string? format = null)
    {
        var metadata = table.Metadata;
        var fmt = FileFormats.Get(format ?? metadata.Properties.GetValueOrDefault("write.format.default", "parquet"));
        var schema = FileSchema(metadata);
        var location = new LocationProvider(metadata).NewMetadataLocation($"partition-stats-{snapshot.SnapshotId}-{Guid.NewGuid()}.{fmt.Name.ToLowerInvariant()}");
        long length;
        using (var stream = table.IO.Create(location))
        {
            using var appender = fmt.CreateAppender(stream, schema, new WriteOptions { Properties = metadata.Properties });
            foreach (var row in Compute(table, snapshot))
            {
                appender.Add(row);
            }

            appender.Close();
            stream.Flush();
            length = stream.Length;
        }

        return new PartitionStatisticsFile(snapshot.SnapshotId, location, length);
    }

    public static IEnumerable<Record> Read(Table table, PartitionStatisticsFile file)
    {
        var schema = FileSchema(table.Metadata);
        using var stream = table.IO.OpenRead(file.StatisticsPath);
        return FileFormats.Get(FileFormats.FromPath(file.StatisticsPath)).Read(stream, schema, ReadOptions.Default).Select(r => r.Row).ToList();
    }
}
