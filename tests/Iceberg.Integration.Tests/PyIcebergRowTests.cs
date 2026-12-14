using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.IO;

namespace Iceberg.Integration.Tests;

/// <summary>Reads rows of PyIceberg-written Parquet tables and compares with PyIceberg's own scan results.</summary>
public class PyIcebergRowTests
{
    private static string Root => Path.Combine(AppContext.BaseDirectory, "Fixtures", "pyiceberg");

    private static readonly JsonObject Expected = JsonNode.Parse(File.ReadAllText(Path.Combine(Root, "expected.json")))!.AsObject();

    private sealed class Rewrite(string from, string to) : IFileIO
    {
        private string R(string l) => l.StartsWith(from, StringComparison.Ordinal) ? to + l[from.Length..] : l;
        public Stream OpenRead(string location) => LocalFileIO.Instance.OpenRead(R(location));
        public Stream Create(string location, bool overwrite = false) => throw new NotSupportedException();
        public bool Exists(string location) => LocalFileIO.Instance.Exists(R(location));
        public long GetLength(string location) => LocalFileIO.Instance.GetLength(R(location));
        public void Delete(string location) => throw new NotSupportedException();
        public bool RenameIfAbsent(string source, string target) => throw new NotSupportedException();
        public IEnumerable<string> List(string directoryLocation) => LocalFileIO.Instance.List(R(directoryLocation));
    }

    public static TheoryData<string, int> Cases()
    {
        var data = new TheoryData<string, int>();
        foreach (var (name, info) in Expected["tables"]!.AsObject())
        {
            for (var i = 0; i < info!["scans"]!.AsArray().Count; i++)
            {
                data.Add(name, i);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Reads_the_same_rows_as_pyiceberg(string table, int index)
    {
        Modules.EnsureLoaded();
        var info = Expected["tables"]![table]!;
        var io = new Rewrite(Expected["warehouse"]!.GetValue<string>(), new Uri(Path.Combine(Root, "warehouse")).AbsoluteUri);
        var t = Table.FromMetadataFile(Path.Combine(Root, info["metadata"]!.GetValue<string>()), io);
        var scanCase = info["scans"]![index]!;
        var scan = t.NewScan().UseSnapshot(scanCase["snapshot_id"]!.GetValue<long>());
        foreach (var c in scanCase["filter"]!.AsArray())
        {
            var column = c![0]!.GetValue<string>();
            object Lit(JsonNode? n) => n!.GetValueKind() == System.Text.Json.JsonValueKind.String ? n.GetValue<string>()
                : n.AsValue().TryGetValue<long>(out var l) ? (object)l : n.GetValue<double>();
            scan = scan.Where(c[1]!.GetValue<string>() switch
            {
                "is_null" => Expr.IsNull(column),
                "in" => Expr.In(column, c[2]!.AsArray().Select(Lit).ToArray()),
                "=" => Expr.Equal(column, Lit(c[2])),
                "!=" => Expr.NotEqual(column, Lit(c[2])),
                "<" => Expr.LessThan(column, Lit(c[2])),
                ">" => Expr.GreaterThan(column, Lit(c[2])),
                ">=" => Expr.GreaterThanOrEqual(column, Lit(c[2])),
                "^=" => Expr.StartsWith(column, c[2]!.GetValue<string>()),
                var op => throw new NotSupportedException(op),
            });
        }

        var rows = new TableReader(t, scan).Read().ToList();
        Assert.Equal(scanCase["matching_rows"]!.GetValue<int>(), rows.Count);
    }
}
