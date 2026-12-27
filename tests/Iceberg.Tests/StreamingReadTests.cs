using Iceberg.Data;
using Iceberg.Expressions;

namespace Iceberg.Tests;

public class StreamingReadTests
{
    [Fact]
    public void Reading_one_row_only_opens_the_first_data_manifest()
    {
        var (_, table) = W.NewTable(2);
        foreach (var id in new[] { 1L, 2L })
        {
            var file = Assert.Single(W.Write(table, [id, "a", W.Ts(1), 1.0]));
            table.NewFastAppend().AppendFile(file).Commit();
        }

        var manifests = table.Manifests(table.CurrentSnapshot!);
        Assert.Equal(2, manifests.Count);
        var firstFile = Assert.Single(table.ReadManifest(manifests[0])).DataFile.FilePath;
        table.IO.Delete(manifests[1].ManifestPath);

        Assert.Equal(firstFile, table.ReadRows(columns: ["_file"]).First()[0]);
        Assert.Throws<FileNotFoundException>(() => table.ReadRows().ToList());
    }

    [Fact]
    public void Cancelling_within_a_file_stops_the_reader_and_preserves_the_token()
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0], [2L, "a", W.Ts(2), 2.0]);
        var scan = table.NewScan().Where(Expr.Equal("category", "a"));
        using var source = new CancellationTokenSource();
        using var rows = scan.ReadRows(table, source.Token, ["id"]).GetEnumerator();
        Assert.True(rows.MoveNext());
        Assert.Equal(1L, rows.Current[0]);
        source.Cancel();
        var error = Assert.Throws<OperationCanceledException>(() => rows.MoveNext());
        Assert.Equal(source.Token, error.CancellationToken);
        Assert.Throws<OperationCanceledException>(() => table.ReadRows(source.Token).ToList());
        Assert.Equal([1L, 2L], W.Ids(table));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_single_task_checks_cancellation_before_advancing_the_file(bool projectMetadata)
    {
        var (_, table) = W.NewTable(2);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        var scan = table.NewScan();
        var task = Assert.Single(scan.PlanFiles());
        var reader = new TableReader(table, scan, projectMetadata ? ["id", "_pos"] : null);
        using var source = new CancellationTokenSource();
        using var rows = reader.ReadTask(task, scan.Schema, Expr.AlwaysTrue, source.Token).GetEnumerator();
        Assert.True(rows.MoveNext());
        source.Cancel();
        var error = Assert.Throws<OperationCanceledException>(() => rows.MoveNext());
        Assert.Equal(source.Token, error.CancellationToken);
    }
}
