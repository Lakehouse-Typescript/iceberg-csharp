using System.Globalization;
using System.Reflection;
using System.Text.RegularExpressions;
using Iceberg;
using Iceberg.Data;
using Iceberg.Expressions;

return Cli.Run(args);

internal static partial class Cli
{
    private const string Usage = """
        Inspect Apache Iceberg tables and read their rows.

        Usage: iceberg-cs <command> <table> [options]

          <table>   a metadata file (…/metadata/v3.metadata.json) or a table directory

        commands:
          describe    format, location, schema, partitioning, sort order, current snapshot
          schema      the current schema
          snapshots   snapshot history
          manifests   manifests of a snapshot
          files       planned data files (with matching delete files)
          read        rows (deletes applied); --columns a,b,_row_id  --limit N

        options:
          -h, --help              show this help
          --version               print the installed version
          --snapshot <id>         read a specific snapshot
          --ref <name>            read a branch or tag
          --where "<col> <op> <value>"   filter (ops: = != < <= > >= ^= for startsWith); repeatable
          --columns <a,b,...>     columns for read (metadata columns like _file, _pos, _row_id allowed)
          --limit <n>             maximum rows for read (default 100)

        Example:
          iceberg-cs read ./warehouse/orders --columns id,total --limit 10
        """;

    public static int Run(string[] args)
    {
        if (args.Length == 0 || args[0] is "-h" or "--help")
        {
            Console.WriteLine(Usage);
            return 0;
        }

        if (args is ["--version"])
        {
            var assembly = typeof(Cli).Assembly;
            Console.WriteLine(assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
                ?? assembly.GetName().Version?.ToString());
            return 0;
        }

        if (args[0] is not ("describe" or "schema" or "snapshots" or "manifests" or "files" or "read"))
        {
            Console.Error.WriteLine($"iceberg-cs: unknown command '{args[0]}'. Run iceberg-cs --help for usage.");
            return 1;
        }

        if (args.Length < 2)
        {
            Console.Error.WriteLine($"iceberg-cs: {args[0]} requires a table. Run iceberg-cs --help for usage.");
            return 1;
        }

        if (args[1] is "-h" or "--help")
        {
            Console.WriteLine(Usage);
            return 0;
        }

        try
        {
            Modules.EnsureLoaded();
            var table = Load(args[1]);
            var (scan, columns, limit) = ApplyOptions(table.NewScan(), args.AsSpan(2));
            switch (args[0])
            {
                case "describe": Describe(table); break;
                case "schema": Console.WriteLine(table.Schema); break;
                case "snapshots": Snapshots(table); break;
                case "manifests": Manifests(table, scan); break;
                case "files": Files(scan); break;
                case "read": Read(table, scan, columns, limit); break;
            }

            return 0;
        }
        catch (Exception e) when (e is IcebergException or IOException or NotSupportedException or FormatException or ArgumentException)
        {
            Console.Error.WriteLine($"error: {e.Message}");
            return 2;
        }
    }

    private static Table Load(string location) =>
        location.EndsWith(".metadata.json", StringComparison.Ordinal) || location.EndsWith(".metadata.json.gz", StringComparison.Ordinal)
            ? Table.FromMetadataFile(location)
            : Table.FromLocation(location);

    private static (TableScan Scan, IReadOnlyList<string>? Columns, int Limit) ApplyOptions(TableScan scan, ReadOnlySpan<string> options)
    {
        IReadOnlyList<string>? columns = null;
        var limit = 100;
        for (var i = 0; i < options.Length; i++)
        {
            var value = i + 1 < options.Length ? options[i + 1] : throw new ArgumentException($"{options[i]} needs a value");
            switch (options[i])
            {
                case "--snapshot": scan = scan.UseSnapshot(long.Parse(value, CultureInfo.InvariantCulture)); break;
                case "--ref": scan = scan.UseRef(value); break;
                case "--where": scan = scan.Where(ParseFilter(value)); break;
                case "--columns": columns = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries); break;
                case "--limit":
                    if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out limit) || limit < 0)
                    {
                        throw new ArgumentException("--limit requires a non-negative integer");
                    }

                    break;
                default: throw new ArgumentException($"unknown option: {options[i]}");
            }

            i++;
        }

        return (scan, columns, limit);
    }

    private static void Read(Table table, TableScan scan, IReadOnlyList<string>? columns, int limit)
    {
        var reader = new TableReader(table, scan, columns);
        var fields = reader.Schema.Columns;
        Console.WriteLine(string.Join(" | ", fields.Select(f => f.Name)));
        var count = 0;
        foreach (var row in reader.Read().Take(limit))
        {
            Console.WriteLine(string.Join(" | ", fields.Select((f, i) => DataValues.ToDisplay(f.Type, row[i]))));
            count++;
        }

        Console.WriteLine($"({count} row(s){(count == limit ? ", limit reached" : "")})");
    }

    [GeneratedRegex(@"^\s*([\w.]+)\s*(<=|>=|!=|\^=|=|<|>)\s*(.+?)\s*$")]
    private static partial Regex FilterPattern();

    private static Expression ParseFilter(string text)
    {
        var m = FilterPattern().Match(text);
        if (!m.Success)
        {
            throw new ArgumentException($"cannot parse filter: {text}");
        }

        var (column, op, raw) = (m.Groups[1].Value, m.Groups[2].Value, m.Groups[3].Value);
        var quoted = raw.Length >= 2 && raw[0] is '\'' or '"' && raw[^1] == raw[0];
        if (quoted)
        {
            raw = raw[1..^1];
        }

        object value = quoted ? raw
            : long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l) ? l
            : double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d
            : raw;
        return op switch
        {
            "=" => Expr.Equal(column, value),
            "!=" => Expr.NotEqual(column, value),
            "<" => Expr.LessThan(column, value),
            "<=" => Expr.LessThanOrEqual(column, value),
            ">" => Expr.GreaterThan(column, value),
            ">=" => Expr.GreaterThanOrEqual(column, value),
            "^=" => Expr.StartsWith(column, raw),
            _ => throw new ArgumentException($"unknown operator {op}"),
        };
    }

    private static void Describe(Table table)
    {
        var m = table.Metadata;
        Console.WriteLine($"table:           {table.Name}");
        Console.WriteLine($"metadata:        {table.MetadataLocation}");
        Console.WriteLine($"format version:  {m.FormatVersion}");
        Console.WriteLine($"uuid:            {m.TableUuid?.ToString() ?? "-"}");
        Console.WriteLine($"location:        {m.Location}");
        Console.WriteLine($"last updated:    {DateTimeOffset.FromUnixTimeMilliseconds(m.LastUpdatedMs):O}");
        Console.WriteLine($"schema (id {m.CurrentSchemaId}):\n{Indent(table.Schema.ToString())}");
        Console.WriteLine($"partition spec (id {m.DefaultSpecId}): {table.Spec}");
        Console.WriteLine($"sort order (id {m.DefaultSortOrderId}): {table.SortOrder}");
        Console.WriteLine($"current snapshot: {table.CurrentSnapshot?.ToString() ?? "none"}");
        Console.WriteLine($"snapshots:       {m.Snapshots.Count}");
        Console.WriteLine($"refs:            {string.Join(", ", m.Refs.Select(r => $"{r.Key}→{r.Value.SnapshotId} ({r.Value.Type.ToString().ToLowerInvariant()})"))}");
        if (m.Properties.Count > 0)
        {
            Console.WriteLine("properties:");
            foreach (var (k, v) in m.Properties.OrderBy(p => p.Key, StringComparer.Ordinal))
            {
                Console.WriteLine($"  {k} = {v}");
            }
        }
    }

    private static void Snapshots(Table table)
    {
        foreach (var s in table.Metadata.Snapshots.OrderBy(s => s.TimestampMs))
        {
            var marker = s.SnapshotId == table.Metadata.CurrentSnapshotId ? "*" : " ";
            var added = s.Summary.GetValueOrDefault("added-records", "?");
            var total = s.Summary.GetValueOrDefault("total-records", "?");
            Console.WriteLine($"{marker} {s.SnapshotId,20}  seq={s.SequenceNumber,-3} {s.Timestamp:u}  {s.Operation,-9} +{added} rows (total {total})");
        }
    }

    private static void Manifests(Table table, TableScan scan)
    {
        var snapshot = scan.Snapshot ?? throw new IcebergException("table has no snapshots");
        foreach (var mf in table.Manifests(snapshot))
        {
            Console.WriteLine($"{mf.Content,-7} spec={mf.PartitionSpecId} seq={mf.SequenceNumber} added={mf.AddedFilesCount} existing={mf.ExistingFilesCount} deleted={mf.DeletedFilesCount}  {mf.ManifestPath}");
        }
    }

    private static void Files(TableScan scan)
    {
        var tasks = scan.PlanFiles();
        foreach (var t in tasks)
        {
            Console.WriteLine($"{t.File.FileFormat,-7} {t.File.RecordCount,8} rows  {t.File.Partition}  {t.File.FilePath}");
            foreach (var d in t.Deletes)
            {
                Console.WriteLine($"        └ {d.Content} {d.FilePath}");
            }
        }

        Console.WriteLine($"{tasks.Count} file(s), {tasks.Sum(t => t.RecordCount)} row(s), {tasks.Sum(t => t.Deletes.Count)} delete file(s)");
    }

    private static string Indent(string text) => string.Join("\n", text.Split('\n').Select(l => "  " + l));
}
