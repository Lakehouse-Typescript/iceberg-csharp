using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json.Nodes;
using Iceberg.Catalog;
using Iceberg.IO;
using Iceberg.Updates;

namespace Iceberg.Tests;

public class RestCatalogTests
{
    [Fact]
    public void Discovers_prefix_and_namespace_separator_and_reads_all_pages()
    {
        var requests = new Queue<string>(
        [
            "/gateway/v1/config?warehouse=s3%3A%2F%2Fbucket%2Fa%20b",
            "/gateway/v1/catalog/namespaces/data%3Areports/tables?pageToken=",
            "/gateway/v1/catalog/namespaces/data%3Areports/tables?pageToken=x%2B%2Fy",
        ]);
        using var client = Client((request, _) =>
        {
            Assert.Equal(requests.Dequeue(), request.RequestUri!.PathAndQuery);
            Assert.Equal("catalog-token", request.Headers.Authorization?.Parameter);
            return requests.Count switch
            {
                2 => Reply("""{"defaults":{"prefix":"default"},"overrides":{"prefix":"catalog","namespace-separator":"%3A"}}"""),
                1 => Reply("""{"identifiers":[{"namespace":["data","reports"],"name":"first"}],"next-page-token":"x+/y"}"""),
                _ => Reply("""{"identifiers":[{"namespace":["data","reports"],"name":"second"}]}"""),
            };
        });
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "catalog-token");
        var catalog = new RestCatalog("test", new Uri("https://catalog.example/gateway/"), client, new InMemoryFileIO(), "s3://bucket/a b");

        var tables = catalog.ListTables(["data", "reports"]);

        Assert.Equal([TableIdentifier.Of("data", "reports", "first"), TableIdentifier.Of("data", "reports", "second")], tables);
        Assert.Empty(requests);
    }

    [Theory]
    [InlineData("unavailable")]
    [InlineData("unavailable-with-malformed-error")]
    [InlineData("missing-metadata")]
    [InlineData("stale-metadata")]
    [InlineData("invalid-uuid")]
    [InlineData("wrong-table")]
    [InlineData("wrong-manifest")]
    [InlineData("wrong-first-row-id")]
    public void Unconfirmed_rest_commit_preserves_the_staged_snapshot(string responseKind)
    {
        var io = new InMemoryFileIO();
        var original = TableMetadataBuilder.NewTable(W.Schema, W.ByCategory, null, "mem://warehouse/table", formatVersion: 3);
        var originalResponse = TableReply(original);
        TableMetadata? stagedMetadata = null;
        var commits = 0;
        using var client = Client((request, body) =>
        {
            if (request.RequestUri!.AbsolutePath == "/v1/config")
            {
                return Reply("{}");
            }

            if (request.Method == HttpMethod.Get)
            {
                return Reply(originalResponse);
            }

            commits++;
            Assert.Equal("table-token", request.Headers.Authorization?.Parameter);
            var payload = JsonNode.Parse(body!)!;
            Assert.Contains(payload["requirements"]!.AsArray(), item =>
                item!["type"]!.GetValue<string>() == "assert-ref-snapshot-id" &&
                item["ref"]!.GetValue<string>() == "main" &&
                item.AsObject().ContainsKey("snapshot-id") && item["snapshot-id"] is null);
            if (responseKind is "unavailable" or "unavailable-with-malformed-error")
            {
                return Reply(responseKind == "unavailable"
                    ? """{"error":{"message":"try again later","type":"ServiceUnavailableException","code":503}}"""
                    : """{"error":{},"error":{}}""", HttpStatusCode.ServiceUnavailable);
            }

            if (responseKind == "missing-metadata")
            {
                return Reply("{}");
            }

            if (responseKind == "stale-metadata")
            {
                return Reply(originalResponse);
            }

            var response = JsonNode.Parse(TableReply(stagedMetadata!))!;
            var metadata = response["metadata"]!;
            var snapshot = metadata["snapshots"]![0]!;
            switch (responseKind)
            {
                case "invalid-uuid": metadata["table-uuid"] = "invalid"; break;
                case "wrong-table": metadata["table-uuid"] = Guid.NewGuid().ToString(); break;
                case "wrong-manifest": snapshot["manifest-list"] = "mem://another-manifest.avro"; break;
                case "wrong-first-row-id": snapshot["first-row-id"] = 100; break;
                default: throw new ArgumentException($"Unexpected response kind {responseKind}");
            }

            return Reply(response.ToJsonString());
        });
        var catalog = new RestCatalog("test", new Uri("https://catalog.example/"), client, io);
        var table = catalog.LoadTable(TableIdentifier.Of("db", "table"));
        var transaction = table.NewTransaction();
        var append = transaction.NewAppend().AppendFile(Assert.Single(W.Write(table, [1L, "a", W.Ts(1), 1.0])));
        append.Commit();
        stagedMetadata = transaction.Current;
        var staged = stagedMetadata.CurrentSnapshot!;

        Assert.Throws<CommitStateUnknownException>(transaction.CommitTransaction);

        Assert.Equal(1, commits);
        Assert.Null(table.CurrentSnapshot);
        Assert.Equal(original.TableUuid, table.Metadata.TableUuid);
        Assert.True(io.Exists(staged.ManifestList!));
        Assert.All(table.Manifests(staged), manifest => Assert.True(io.Exists(manifest.ManifestPath)));
    }

    [Fact]
    public void Restricted_tables_fail_before_file_access()
    {
        var original = TableMetadataBuilder.NewTable(W.Schema, null, null, "mem://warehouse/table");
        var restricted = JsonNode.Parse(TableReply(original))!.AsObject();
        restricted["read-restrictions"] = new JsonArray();
        using var client = Client((request, _) => request.RequestUri!.AbsolutePath == "/v1/config"
            ? Reply("{}")
            : Reply(restricted.ToJsonString()));
        var catalog = new RestCatalog("test", new Uri("https://catalog.example/"), client, new InMemoryFileIO());

        Assert.Throws<NotSupportedException>(() => catalog.LoadTable(TableIdentifier.Of("db", "table")));
    }

    private static string TableReply(TableMetadata metadata) => new JsonObject
    {
        ["metadata-location"] = metadata.Location + "/metadata/initial.metadata.json",
        ["metadata"] = JsonNode.Parse(TableMetadataParser.ToJson(metadata)),
        ["config"] = new JsonObject { ["token"] = "table-token" },
    }.ToJsonString();

    private static HttpClient Client(Func<HttpRequestMessage, string?, HttpResponseMessage> handle) =>
        new(new Handler(handle));

    private static HttpResponseMessage Reply(string json, HttpStatusCode status = HttpStatusCode.OK) =>
        new(status) { Content = new StringContent(json, Encoding.UTF8, "application/json") };

    private sealed class Handler(Func<HttpRequestMessage, string?, HttpResponseMessage> handle) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var body = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken);
            return handle(request, body);
        }
    }
}
