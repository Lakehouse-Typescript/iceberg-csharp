using System.Globalization;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.IO;
using Iceberg.Transforms;
using Iceberg.Types;
using Record = Iceberg.Data.Record;

namespace Iceberg.Integration.Tests;

public class RestCatalogIntegrationTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void Rest_catalog_commits_and_rebases_against_apache(int formatVersion)
    {
        var endpoint = Environment.GetEnvironmentVariable("ICEBERG_REST_TEST_ENDPOINT");
        if (string.IsNullOrEmpty(endpoint))
        {
            return;
        }

        using var client = new HttpClient();
        using var s3 = S3TestStorage.FromEnvironment();
        var catalog = new RestCatalog("apache-fixture", new Uri(endpoint), client, s3?.IO ?? (IFileIO)LocalFileIO.Instance);
        var fileFormat = s3 is null ? "avro" : "parquet";
        var ns = new[] { "dotnet_" + Guid.NewGuid().ToString("N") };
        var id = new TableIdentifier(ns, "events");
        var renamed = new TableIdentifier(ns, "renamed_events");
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long));
        catalog.CreateNamespace(ns, new Dictionary<string, string> { ["owner"] = "dotnet" });
        try
        {
            Assert.Contains(catalog.ListNamespaces(), name => name.SequenceEqual(ns));
            Assert.Equal("dotnet", catalog.LoadNamespaceProperties(ns)["owner"]);
            var left = catalog.CreateTable(id, schema, properties: new Dictionary<string, string>
            {
                ["format-version"] = formatVersion.ToString(CultureInfo.InvariantCulture),
                ["write.format.default"] = fileFormat,
                ["commit.retry.min-wait-ms"] = "0",
            });
            Assert.Equal(formatVersion, left.Metadata.FormatVersion);
            Assert.Equal(id, Assert.Single(catalog.ListTables(ns)));
            Assert.True(catalog.TableExists(id));

            var right = catalog.LoadTable(id);
            var transaction = right.NewTransaction();
            var competingAppend = transaction.NewAppend().AppendFile(Write(right, 2L, fileFormat));
            competingAppend.Commit();
            transaction.UpdateProperties().Set("verified", "true").Commit();

            left.NewAppend().AppendFile(Write(left, 1L, fileFormat)).Commit();
            transaction.CommitTransaction();

            var reloaded = catalog.LoadTable(id);
            if (s3 is not null)
            {
                Assert.StartsWith(s3.Root, reloaded.MetadataLocation, StringComparison.Ordinal);
                Assert.All(reloaded.NewScan().PlanFiles(), task => Assert.StartsWith(s3.Root, task.File.FilePath, StringComparison.Ordinal));
            }

            Assert.Equal([1L, 2L], reloaded.ReadRows().Select(row => (long)row[0]!).Order());
            Assert.Equal("true", reloaded.Properties["verified"]);
            Assert.Equal(2, reloaded.Metadata.Snapshots.Count);
            Assert.Equal(competingAppend.SnapshotId, reloaded.CurrentSnapshot!.SnapshotId);
            if (formatVersion == 3)
            {
                Assert.Equal(2, reloaded.Metadata.NextRowId);
                Assert.Equal([0L, 1L], reloaded.ReadRows(columns: ["_row_id"]).Select(row => (long)row[0]!).Order());
            }

            reloaded.UpdateSchema().AddColumn("label", IcebergTypes.String).Commit();
            reloaded.UpdateSpec().AddField("id", Transform.Bucket(4)).Commit();
            reloaded.ManageSnapshots().CreateTag("verified_release", reloaded.CurrentSnapshot!.SnapshotId).Commit();
            catalog.RenameTable(id, renamed);
            Assert.False(catalog.TableExists(id));
            var renamedTable = catalog.LoadTable(renamed);
            Assert.NotNull(renamedTable.Schema.FindField("label"));
            Assert.Single(renamedTable.Spec.Fields);
            Assert.NotNull(renamedTable.Metadata.SnapshotByRef("verified_release"));
            Assert.True(catalog.DropTable(renamed, purge: true));
            Assert.False(catalog.DropTable(renamed));
        }
        finally
        {
            catalog.DropTable(renamed, purge: true);
            catalog.DropTable(id, purge: true);
            catalog.DropNamespace(ns);
        }
    }

    private static Iceberg.Manifests.DataFile Write(Table table, long id, string format)
    {
        using var writer = new TableWriter(table, format);
        writer.Write(new Record(table.Schema, id));
        return Assert.Single(writer.Complete());
    }

    [Fact]
    public void Rest_catalog_will_not_rebase_onto_a_recreated_table()
    {
        var endpoint = Environment.GetEnvironmentVariable("ICEBERG_REST_TEST_ENDPOINT");
        if (string.IsNullOrEmpty(endpoint))
        {
            return;
        }

        using var client = new HttpClient();
        using var s3 = S3TestStorage.FromEnvironment();
        var catalog = new RestCatalog("apache-fixture", new Uri(endpoint), client, s3?.IO ?? (IFileIO)LocalFileIO.Instance);
        var ns = new[] { "dotnet_" + Guid.NewGuid().ToString("N") };
        var id = new TableIdentifier(ns, "recreated");
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long));
        catalog.CreateNamespace(ns);
        try
        {
            var old = catalog.CreateTable(id, schema, properties: new Dictionary<string, string> { ["commit.retry.min-wait-ms"] = "0" });
            var transaction = old.NewTransaction();
            var data = Write(old, 2L, "avro");
            try
            {
                transaction.NewAppend().AppendFile(data).Commit();
                Assert.True(catalog.DropTable(id, purge: true));
                var replacement = catalog.CreateTable(id, schema);
                Assert.NotEqual(old.Metadata.TableUuid, replacement.Metadata.TableUuid);

                var error = Assert.Throws<CommitFailedException>(transaction.CommitTransaction);
                Assert.Contains("replaced", error.Message, StringComparison.Ordinal);
                Assert.Empty(catalog.LoadTable(id).NewScan().PlanFiles());
            }
            finally
            {
                old.IO.Delete(data.FilePath);
            }
        }
        finally
        {
            catalog.DropTable(id, purge: true);
            catalog.DropNamespace(ns);
        }
    }
}
