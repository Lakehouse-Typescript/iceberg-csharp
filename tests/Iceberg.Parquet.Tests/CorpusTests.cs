using System.Text.Json.Nodes;
using Iceberg.Data;

namespace Iceberg.Parquet.Tests;

/// <summary>Reads the apache/parquet-testing corpus and compares every row with what pyarrow reads.</summary>
public class CorpusTests
{
    public static TheoryData<string> CorpusFiles()
    {
        var data = new TheoryData<string>();
        var manifest = JsonNode.Parse(File.ReadAllText(Fixtures.Path("corpus", "manifest.json")))!.AsArray();
        foreach (var entry in manifest)
        {
            if (entry!["expected"] is not null)
            {
                data.Add(entry["file"]!.GetValue<string>());
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(CorpusFiles))]
    public void ReadsLikePyArrow(string file)
    {
        var path = Fixtures.Path("corpus", file);
        var expected = JsonNode.Parse(File.ReadAllText(path + ".expected.json"))!["rows"]!.AsArray();
        Schema schema;
        using (var s = File.OpenRead(path))
        {
            schema = ParquetFormat.InferSchema(s);
        }

        using var input = File.OpenRead(path);
        var rows = ParquetFormat.Instance.Read(input, schema, ReadOptions.Default).ToList();
        Assert.Equal(expected.Count, rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.Equal(i, rows[i].Position);
            var diff = Canonical.Diff(expected[i], Canonical.Row(rows[i].Row), $"row[{i}]");
            Assert.True(diff is null, $"{file}: {diff}");
        }
    }

    [Theory]
    [InlineData("uniform_encryption.parquet.encrypted")]
    [InlineData("encrypt_columns_plaintext_footer.parquet.encrypted")]
    public void EncryptedFilesNeedKeys(string file)
    {
        Assert.ThrowsAny<IcebergException>(() =>
        {
            using var s = File.OpenRead(Fixtures.Path("corpus", file));
            var schema = ParquetFormat.InferSchema(s);
            s.Position = 0;
            _ = ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).Count();
        });
    }
}
