using System.Text.Json;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.IO;
using Iceberg.Transforms;
using Iceberg.Types;
using Record = Iceberg.Data.Record;

namespace Iceberg.Integration.Tests;

/// <summary>
/// Writes tables for cross-implementation checks (tools/interop/verify_csharp_tables.py). Runs only when
/// ICEBERG_INTEROP_OUT names an output directory; ICEBERG_INTEROP_FORMAT picks the data format (default avro).
/// </summary>
public class InteropExport
{
    [Fact]
    public void Export_tables_for_pyiceberg()
    {
        var output = Environment.GetEnvironmentVariable("ICEBERG_INTEROP_OUT");
        if (string.IsNullOrEmpty(output))
        {
            return;
        }

        var format = Environment.GetEnvironmentVariable("ICEBERG_INTEROP_FORMAT") ?? "avro";
        if (Directory.Exists(output))
        {
            Directory.Delete(output, recursive: true);
        }

        var catalog = new FileSystemCatalog("interop", LocalFileIO.Instance, output);
        catalog.CreateNamespace(["db"]);
        var expected = new Dictionary<string, object>();
        foreach (var version in new[] { 1, 2, 3 })
        {
            expected[$"v{version}"] = WriteTable(catalog, version, format);
        }

        File.WriteAllText(Path.Combine(output, "expected.json"), JsonSerializer.Serialize(expected, new JsonSerializerOptions { WriteIndented = true }));
    }

    private static Dictionary<string, object> WriteTable(FileSystemCatalog catalog, int version, string format)
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "category", IcebergTypes.String),
            NestedField.Optional(3, "ts", IcebergTypes.Timestamp),
            NestedField.Optional(4, "amount", IcebergTypes.Decimal(10, 2)));
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "category", Transform.Identity)]);
        var table = catalog.CreateTable(TableIdentifier.Of("db", $"t{version}"), schema, version == 1 ? null : spec,
            properties: new Dictionary<string, string> { ["format-version"] = version.ToString(System.Globalization.CultureInfo.InvariantCulture), ["write.format.default"] = format });

        void Append(params long[] ids)
        {
            using var w = new TableWriter(table);
            foreach (var id in ids)
            {
                w.Write(new Record(table.Schema, [id, id % 2 == 0 ? "even" : "odd", Values.MicrosFromTimestamp(new DateTime(2024, 1, (int)id, 0, 0, 0, DateTimeKind.Utc)), new IcebergDecimal(id * 125, 2), .. Enumerable.Repeat<object?>(null, table.Schema.Columns.Count - 4)]));
            }

            var append = table.NewAppend();
            w.Complete().ToList().ForEach(f => append.AppendFile(f));
            append.Commit();
        }

        Append(1, 2, 3);
        Append(4, 5);
        table.UpdateSchema().AddColumn("note", IcebergTypes.String).Commit();
        Append(6);
        if (version >= 2)
        {
            table.NewDelete().DeleteFromRowFilter(Expr.Equal("category", "odd")).Commit();
            Append(7, 9);
            var target = table.NewScan().PlanFiles().First(t => t.File.RecordCount > 1).File;
            if (version == 2)
            {
                var pos = new PositionDeleteWriter(table);
                pos.Delete(target.FilePath, 0);
                table.NewRowDelta().AddDeletes(pos.Write(table.Spec, target.Partition)).Commit();
            }
            else
            {
                table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [target.FilePath] = [0] }).Commit();
            }
        }

        var metadata = table.Metadata;
        return new Dictionary<string, object>
        {
            ["metadata"] = table.MetadataLocation,
            ["format_version"] = version,
            ["current_snapshot_id"] = metadata.CurrentSnapshotId!,
            ["schema"] = table.Schema.Columns.Select(c => new object[] { c.Id, c.Name }).ToList(),
            ["snapshots"] = metadata.Snapshots.Select(s => new Dictionary<string, object?>
            {
                ["id"] = s.SnapshotId,
                ["sequence_number"] = s.SequenceNumber,
                ["operation"] = s.Operation,
                ["first_row_id"] = s.FirstRowId,
                ["files"] = table.NewScan().UseSnapshot(s.SnapshotId).PlanFiles().Select(t => t.File.FilePath).Order().ToList(),
                ["delete_files"] = table.NewScan().UseSnapshot(s.SnapshotId).PlanFiles().SelectMany(t => t.Deletes.Select(d => d.FilePath)).Distinct().Order().ToList(),
            }).ToList(),
            ["rows"] = table.ReadRows(columns: ["id"]).Select(r => (long)r[0]!).Order().ToList(),
        };
    }
}
