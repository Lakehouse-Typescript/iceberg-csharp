using Iceberg.Expressions;
using Iceberg.Manifests;

namespace Iceberg.Data;

/// <summary>Result of a data file rewrite.</summary>
public sealed record RewriteResult(int RewrittenFiles, int AddedFiles, long Rows);

/// <summary>
/// Compaction: rewrites the data files of each partition (deletes applied) into new files and commits a
/// <c>replace</c> snapshot. In v3 tables every rewritten row keeps its <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c> (spec "Row Lineage"); new files keep the starting snapshot's data
/// sequence number so equality deletes committed later still apply.
/// </summary>
public static class Compaction
{
    public static RewriteResult RewriteDataFiles(Table table, Expression? filter = null, string? format = null)
    {
        var metadata = table.Metadata;
        var start = metadata.CurrentSnapshot;
        if (start is null)
        {
            return new RewriteResult(0, 0, 0);
        }

        var scan = table.NewScan().UseSnapshot(start.SnapshotId);
        if (filter is not null)
        {
            scan = scan.Where(filter);
        }

        var tasks = scan.PlanFiles();
        var lineage = metadata.FormatVersion >= 3;
        var columns = metadata.CurrentSchema.Columns.Select(c => c.Name).ToList();
        if (lineage)
        {
            columns.AddRange([MetadataColumns.RowId.Name, MetadataColumns.LastUpdatedSequenceNumber.Name]);
        }

        // Read the full files (the filter only selects which files to rewrite), with deletes applied.
        var reader = new TableReader(table, table.NewScan().UseSnapshot(start.SnapshotId), columns);
        var schema = metadata.CurrentSchema;
        long rows = 0;
        using var writer = new TableWriter(table, format, writeLineage: lineage);
        foreach (var task in tasks)
        {
            foreach (var row in reader.ReadTask(task with { }, schema, Expr.AlwaysTrue))
            {
                writer.Write(row);
                rows++;
            }
        }

        var added = writer.Complete();
        // Deletes that targeted only the rewritten files are now applied; drop them with the files.
        var obsoleteDeletes = tasks.SelectMany(t => t.Deletes.Where(d => d.ReferencedDataFile == t.File.FilePath)).DistinctBy(d => d.FilePath + "#" + d.ContentOffset);
        var rewrite = table.NewRewrite()
            .RewriteFilesWith(tasks.Select(t => t.File).Concat(obsoleteDeletes), added)
            .DataSequenceNumber(start.SequenceNumber)
            .ValidateFromSnapshot(start.SnapshotId);
        rewrite.Commit();
        return new RewriteResult(tasks.Count, added.Count, rows);
    }
}
