using System.Text.Json.Nodes;
using Iceberg.Expressions;
using Iceberg.Manifests;

namespace Iceberg.Tests;

/// <summary>
/// Reads tables written by PyIceberg (see tools/generate_pyiceberg_fixtures.py) and checks that
/// this library plans exactly the files PyIceberg plans, for every snapshot and filter recorded.
/// </summary>
public class PyIcebergInteropTests
{
    private static readonly JsonObject Expected =
        JsonNode.Parse(File.ReadAllText(Path.Combine(Fixtures.PyIceberg, "expected.json")))!.AsObject();

    private static string WarehouseUri => Expected["warehouse"]!.GetValue<string>();

    private static PrefixRewritingFileIO IO =>
        new(WarehouseUri, new Uri(Path.Combine(Fixtures.PyIceberg, "warehouse")).AbsoluteUri);

    private static JsonObject TableInfo(string name) => Expected["tables"]![name]!.AsObject();

    private static Table Load(string name) =>
        Table.FromMetadataFile(Path.Combine(Fixtures.PyIceberg, TableInfo(name)["metadata"]!.GetValue<string>()), IO);

    private static string Relative(string location) =>
        location.StartsWith(WarehouseUri, StringComparison.Ordinal) ? "warehouse" + location[WarehouseUri.Length..] : location;

    public static TheoryData<string, int, string> ScanCases()
    {
        var data = new TheoryData<string, int, string>();
        foreach (var (name, info) in Expected["tables"]!.AsObject())
        {
            var scans = info!["scans"]!.AsArray();
            for (var i = 0; i < scans.Count; i++)
            {
                data.Add(name, i, $"snapshot {scans[i]!["snapshot_id"]} where {scans[i]!["filter"]!.ToJsonString()}");
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(ScanCases))]
    public void Plans_the_same_files_as_pyiceberg(string table, int caseIndex, string description)
    {
        var scanCase = TableInfo(table)["scans"]![caseIndex]!.AsObject();
        var scan = Load(table).NewScan()
            .UseSnapshot(scanCase["snapshot_id"]!.GetValue<long>())
            .Where(ToFilter(scanCase["filter"]!.AsArray()));

        var tasks = scan.PlanFiles();
        var planned = tasks.Select(t => Relative(t.File.FilePath)).Order(StringComparer.Ordinal).ToList();
        var expected = scanCase["files"]!.AsArray().Select(f => f!.GetValue<string>()).Order(StringComparer.Ordinal).ToList();

        Assert.True(expected.SequenceEqual(planned),
            $"{description}\nexpected: {string.Join(", ", expected)}\nplanned:  {string.Join(", ", planned)}");
        Assert.True(tasks.Sum(t => t.RecordCount) >= scanCase["matching_rows"]!.GetValue<int>());
        Assert.All(tasks, t => Assert.Empty(t.Deletes));
    }

    private static Expression ToFilter(JsonArray conditions)
    {
        var filter = Expr.AlwaysTrue;
        foreach (var c in conditions)
        {
            var column = c![0]!.GetValue<string>();
            var op = c[1]!.GetValue<string>();
            var predicate = op switch
            {
                "is_null" => Expr.IsNull(column),
                "in" => Expr.In(column, c[2]!.AsArray().Select(v => Literal(v)).ToArray()),
                "=" => Expr.Equal(column, Literal(c[2])),
                "!=" => Expr.NotEqual(column, Literal(c[2])),
                "<" => Expr.LessThan(column, Literal(c[2])),
                ">" => Expr.GreaterThan(column, Literal(c[2])),
                ">=" => Expr.GreaterThanOrEqual(column, Literal(c[2])),
                "^=" => Expr.StartsWith(column, c[2]!.GetValue<string>()),
                _ => throw new NotSupportedException(op),
            };
            filter = Expr.And(filter, predicate);
        }

        return filter;
    }

    private static object Literal(JsonNode? node) => node!.GetValueKind() switch
    {
        System.Text.Json.JsonValueKind.String => node.GetValue<string>(),
        _ when node.AsValue().TryGetValue<long>(out var l) => l,
        _ => node.GetValue<double>(),
    };

    [Fact]
    public void Reads_table_metadata_written_by_pyiceberg()
    {
        var info = TableInfo("events");
        var table = Load("events");
        var m = table.Metadata;

        Assert.Equal(2, m.FormatVersion);
        Assert.Equal(info["current_snapshot_id"]!.GetValue<long>(), m.CurrentSnapshotId);
        Assert.Equal(info["snapshots"]!.AsArray().Select(s => s!.GetValue<long>()), m.Snapshots.Select(s => s.SnapshotId));
        Assert.Equal(info["schema_ids"]!.AsArray().Select(s => s!.GetValue<int>()), m.Schemas.Select(s => s.SchemaId));
        Assert.Equal(["id", "category", "event_ts", "amount", "score", "note"], table.Schema.Columns.Select(c => c.Name));
        Assert.Equal(["category", "event_ts_day"], table.Spec.Fields.Select(f => f.Name));
        Assert.Equal("identity(1) asc nulls-first", Assert.Single(table.SortOrder.Fields).ToString());

        foreach (var (name, id) in info["refs"]!.AsObject())
        {
            Assert.Equal(id!.GetValue<long>(), m.Refs[name].SnapshotId);
        }

        var json = TableMetadataParser.ToJson(m);
        Assert.Equal(json, TableMetadataParser.ToJson(TableMetadataParser.Parse(json)));
    }

    [Fact]
    public void Time_travel_by_ref_and_schema()
    {
        var table = Load("events");
        var refs = TableInfo("events")["refs"]!.AsObject();

        var tagged = table.NewScan().UseRef("before-deletes");
        Assert.Equal(refs["before-deletes"]!.GetValue<long>(), tagged.Snapshot!.SnapshotId);
        Assert.Equal(9, tagged.PlanFiles().Sum(t => t.RecordCount));

        var audit = table.NewScan().UseRef("audit");
        Assert.Equal(table.Metadata.Snapshots[0].SnapshotId, audit.Snapshot!.SnapshotId);
        Assert.Equal(5, audit.PlanFiles().Sum(t => t.RecordCount));

        // The first snapshot predates the "note" column.
        Assert.DoesNotContain("note", audit.Schema.Columns.Select(c => c.Name));
        Assert.Throws<ValidationException>(() => audit.Where(Expr.Equal("note", "x")).PlanFiles());
        Assert.Throws<IcebergException>(() => table.NewScan().UseRef("nope"));
    }

    [Fact]
    public void Current_snapshot_totals_match_the_summary()
    {
        var table = Load("events");
        var tasks = table.NewScan().PlanFiles();
        Assert.Equal(TableInfo("events")["total_records"]!.GetValue<long>(), tasks.Sum(t => t.RecordCount));
        Assert.Equal("9", table.CurrentSnapshot!.Summary["total-records"]);
    }

    [Fact]
    public void Manifest_entries_inherit_sequence_numbers()
    {
        var table = Load("events");
        var current = table.CurrentSnapshot!;
        var manifests = table.Manifests(current);
        Assert.All(manifests, mf => Assert.Equal(ManifestContent.Data, mf.Content));

        var entries = manifests.SelectMany(table.ReadManifest).Where(e => e.IsLive).ToList();
        Assert.All(entries, e =>
        {
            Assert.InRange(e.DataFile.DataSequenceNumber!.Value, 1, current.SequenceNumber);
            Assert.NotNull(e.SnapshotId);
            Assert.Equal("PARQUET", e.DataFile.FileFormat);
            Assert.NotNull(e.DataFile.LowerBounds);
        });

        // Files appended by the latest commit carry its sequence number.
        var latest = entries.Where(e => e.SnapshotId == current.SnapshotId).ToList();
        Assert.Equal(2, latest.Count);
        Assert.All(latest, e => Assert.Equal(current.SequenceNumber, e.DataFile.DataSequenceNumber));

        // Partition tuples are typed: identity string + day (int days since epoch).
        var epsilon = latest.Single(e => (string?)e.DataFile.Partition[0] == "epsilon");
        Assert.Equal(Values.DaysFromDate(new DateOnly(2024, 1, 5)), epsilon.DataFile.Partition[1]);
        Assert.Equal("{category=epsilon, event_ts_day=2024-01-05}", epsilon.DataFile.Partition.ToString());

        // Column bounds decode to typed values (decimal amount is field 4).
        var amount = Conversions.FromBytes(table.Schema.FindType(4)!, epsilon.DataFile.LowerBounds![4]);
        Assert.Equal("12.34", amount.ToString());
    }

    [Fact]
    public void Reads_v1_tables()
    {
        var table = Load("legacy");
        Assert.Equal(1, table.Metadata.FormatVersion);
        Assert.True(table.Spec.IsUnpartitioned);

        var entries = table.Manifests(table.CurrentSnapshot!).SelectMany(table.ReadManifest).ToList();
        Assert.Equal(2, entries.Count);
        Assert.All(entries, e => Assert.Equal(0, e.DataFile.DataSequenceNumber));
        Assert.Equal(5, table.NewScan().PlanFiles().Sum(t => t.RecordCount));
    }

    [Fact]
    public void Finds_latest_metadata_from_the_table_directory()
    {
        var table = Table.FromLocation(Path.Combine(Fixtures.PyIceberg, "warehouse", "db", "events"), IO);
        Assert.EndsWith(TableInfo("events")["metadata"]!.GetValue<string>(), table.MetadataLocation.Replace(Path.DirectorySeparatorChar, '/'), StringComparison.Ordinal);
        Assert.Equal("events", table.Name);
    }
}
