using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.IO;
using Iceberg.Json;
using Iceberg.Updates;

namespace Iceberg.Catalog;

/// <summary>An Apache Iceberg REST catalog with caller-managed HTTP transport and file storage.</summary>
public sealed class RestCatalog : ICatalog
{
    private const string ResponseName = "REST catalog response";
    private readonly HttpClient _client;
    private readonly Uri _apiRoot;
    private readonly string _prefix;
    private readonly string _namespaceSeparator;
    private readonly string? _planningMode;

    /// <summary>
    /// Connects to <paramref name="endpoint"/> and loads its catalog configuration.
    /// The caller owns <paramref name="client"/> and supplies an <paramref name="io"/> for table files.
    /// </summary>
    public RestCatalog(string name, Uri endpoint, HttpClient client, IFileIO io, string? warehouse = null)
    {
        if (!endpoint.IsAbsoluteUri || endpoint.Scheme is not ("http" or "https") ||
            endpoint.UserInfo.Length != 0 || endpoint.Query.Length != 0 || endpoint.Fragment.Length != 0)
        {
            throw new ArgumentException("Use an absolute HTTP or HTTPS REST catalog endpoint", nameof(endpoint));
        }

        Name = name;
        IO = io;
        _client = client;
        _apiRoot = new Uri(endpoint.AbsoluteUri.TrimEnd('/') + "/v1/");
        var configPath = warehouse is null ? "config" : "config?warehouse=" + Uri.EscapeDataString(warehouse);
        var config = Request(HttpMethod.Get, configPath)!;
        var settings = JsonUtil.GetStringMap(config, "defaults");
        foreach (var (key, value) in JsonUtil.GetStringMap(config, "overrides"))
        {
            settings[key] = value;
        }

        var prefix = settings.GetValueOrDefault("prefix");
        _prefix = string.IsNullOrEmpty(prefix) ? "" : string.Join('/', prefix.Split('/').Select(EncodeSegment)) + "/";
        _namespaceSeparator = Uri.EscapeDataString(Uri.UnescapeDataString(settings.GetValueOrDefault("namespace-separator", "%1F")));
        ValidationException.Check(_namespaceSeparator.Length != 0, "The REST catalog namespace separator is empty");
        _planningMode = settings.GetValueOrDefault("scan-planning-mode");
    }

    public string Name { get; }
    public IFileIO IO { get; }

    public Table CreateTable(TableIdentifier id, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null,
        string? location = null, IReadOnlyDictionary<string, string>? properties = null)
    {
        EncodeSegment(id.Name);
        var response = Request(HttpMethod.Post, _prefix + TablesPath(id.Namespace), writer =>
        {
            writer.WriteStartObject();
            writer.WriteString("name", id.Name);
            if (location is not null)
            {
                writer.WriteString("location", location);
            }

            writer.WritePropertyName("schema");
            schema.WriteJson(writer);
            if (spec is not null)
            {
                writer.WritePropertyName("partition-spec");
                spec.WriteJson(writer);
            }

            if (sortOrder is not null)
            {
                writer.WritePropertyName("write-order");
                sortOrder.WriteJson(writer);
            }

            if (properties is not null)
            {
                JsonUtil.WriteStringMap(writer, "properties", properties);
            }

            writer.WriteEndObject();
        })!;
        return Open(id, response);
    }

    public Table LoadTable(TableIdentifier id)
    {
        var response = Request(HttpMethod.Get, TablePath(id), allowNotFound: true)
            ?? throw new NoSuchTableException($"Table does not exist: {id}");
        return Open(id, response);
    }

    public bool TableExists(TableIdentifier id) => Request(HttpMethod.Get, TablePath(id), allowNotFound: true) is not null;

    public bool DropTable(TableIdentifier id, bool purge = false)
    {
        var path = TablePath(id) + (purge ? "?purgeRequested=true" : "");
        return Request(HttpMethod.Delete, path, allowNotFound: true) is not null;
    }

    public void RenameTable(TableIdentifier from, TableIdentifier to)
    {
        TablePath(from);
        TablePath(to);
        Request(HttpMethod.Post, _prefix + "tables/rename", writer =>
        {
            writer.WriteStartObject();
            writer.WritePropertyName("source");
            WriteIdentifier(writer, from);
            writer.WritePropertyName("destination");
            WriteIdentifier(writer, to);
            writer.WriteEndObject();
        });
    }

    public Table RegisterTable(TableIdentifier id, string metadataLocation)
    {
        EncodeSegment(id.Name);
        var response = Request(HttpMethod.Post, _prefix + NamespacePath(id.Namespace) + "/register", writer =>
        {
            writer.WriteStartObject();
            writer.WriteString("name", id.Name);
            writer.WriteString("metadata-location", metadataLocation);
            writer.WriteEndObject();
        })!;
        return Open(id, response);
    }

    public IReadOnlyList<TableIdentifier> ListTables(IReadOnlyList<string> ns) =>
        List(_prefix + TablesPath(ns), "identifiers", node =>
        {
            var identifier = JsonUtil.AsObject(node, "table identifier");
            return new TableIdentifier(ReadNamespace(identifier["namespace"]), JsonUtil.GetString(identifier, "name", "table identifier"));
        });

    public void CreateNamespace(IReadOnlyList<string> ns, IReadOnlyDictionary<string, string>? properties = null)
    {
        EncodeNamespace(ns);
        Request(HttpMethod.Post, _prefix + "namespaces", writer =>
        {
            writer.WriteStartObject();
            writer.WritePropertyName("namespace");
            JsonSerializer.Serialize(writer, ns);
            if (properties is not null)
            {
                JsonUtil.WriteStringMap(writer, "properties", properties);
            }

            writer.WriteEndObject();
        });
    }

    public IReadOnlyList<IReadOnlyList<string>> ListNamespaces(IReadOnlyList<string>? parent = null) =>
        List(_prefix + "namespaces", "namespaces", ReadNamespace,
            parent is { Count: > 0 } ? "parent=" + EncodeNamespace(parent) + "&" : "");

    public bool DropNamespace(IReadOnlyList<string> ns) =>
        Request(HttpMethod.Delete, _prefix + NamespacePath(ns), allowNotFound: true) is not null;

    public IReadOnlyDictionary<string, string> LoadNamespaceProperties(IReadOnlyList<string> ns) =>
        JsonUtil.GetStringMap(Request(HttpMethod.Get, _prefix + NamespacePath(ns))!, "properties");

    private Table Open(TableIdentifier id, JsonObject response) => new(id.ToString(), new Operations(this, id, ReadTable(response)));

    private TableState ReadTable(JsonObject response)
    {
        var config = JsonUtil.GetObjectOrNull(response, "config");
        var planningMode = config is null ? _planningMode : JsonUtil.GetStringOrNull(config, "scan-planning-mode") ?? _planningMode;
        if (planningMode == "server" || JsonUtil.Has(response, "read-restrictions"))
        {
            throw new NotSupportedException("This table requires server-side scan planning or read restrictions");
        }

        return new TableState(
            TableMetadataParser.FromJson(JsonUtil.Required(response, "metadata", ResponseName)),
            JsonUtil.GetString(response, "metadata-location", ResponseName),
            config is null ? null : JsonUtil.GetStringOrNull(config, "token"));
    }

    private List<T> List<T>(string path, string key, Func<JsonNode?, T> read, string query = "")
    {
        var results = new List<T>();
        var previousTokens = new HashSet<string>(StringComparer.Ordinal) { "" };
        var token = "";
        while (true)
        {
            var response = Request(HttpMethod.Get, path + "?" + query + "pageToken=" + Uri.EscapeDataString(token))!;
            var items = JsonUtil.GetArrayOrNull(response, key) ?? throw new ValidationException($"Missing {key} in {ResponseName}");
            results.AddRange(items.Select(read));
            var next = JsonUtil.GetStringOrNull(response, "next-page-token");
            if (next is null)
            {
                return results;
            }

            ValidationException.Check(previousTokens.Add(next), $"Repeated page token in {ResponseName}");
            token = next;
        }
    }

    private static IReadOnlyList<string> ReadNamespace(JsonNode? node) => node is JsonArray parts
        ? parts.Select(part => JsonUtil.ToStr(part, "namespace part")).ToArray()
        : throw new ValidationException($"Invalid namespace in {ResponseName}");

    private static void WriteIdentifier(Utf8JsonWriter writer, TableIdentifier id)
    {
        writer.WriteStartObject();
        writer.WritePropertyName("namespace");
        JsonSerializer.Serialize(writer, id.Namespace);
        writer.WriteString("name", id.Name);
        writer.WriteEndObject();
    }

    private string TablePath(TableIdentifier id) => _prefix + TablesPath(id.Namespace) + "/" + EncodeSegment(id.Name);
    private string TablesPath(IReadOnlyList<string> ns) => NamespacePath(ns) + "/tables";
    private string NamespacePath(IReadOnlyList<string> ns) => "namespaces/" + EncodeNamespace(ns);

    private string EncodeNamespace(IReadOnlyList<string> ns)
    {
        if (ns.Count == 0)
        {
            throw new ArgumentException("A REST catalog namespace must contain at least one part", nameof(ns));
        }

        return string.Join(_namespaceSeparator, ns.Select(EncodeSegment));
    }

    private static string EncodeSegment(string part)
    {
        if (string.IsNullOrEmpty(part) || part is "." or "..")
        {
            throw new ArgumentException("A REST catalog path segment cannot be empty, '.' or '..'", nameof(part));
        }

        return Uri.EscapeDataString(part);
    }

    private JsonObject? Request(HttpMethod method, string path, Action<Utf8JsonWriter>? body = null,
        bool allowNotFound = false, bool commit = false, string? token = null)
    {
        using var request = new HttpRequestMessage(method, new Uri(_apiRoot, path));
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        if (token is not null)
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        }

        if (body is not null)
        {
            using var buffer = new MemoryStream();
            using (var writer = new Utf8JsonWriter(buffer, JsonUtil.WriterOptions))
            {
                body(writer);
            }

            request.Content = new ByteArrayContent(buffer.ToArray());
            request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        }

        try
        {
            using var response = _client.SendAsync(request).GetAwaiter().GetResult();
            if (response.StatusCode == HttpStatusCode.NotFound && allowNotFound)
            {
                return null;
            }

            var bytes = response.Content.ReadAsByteArrayAsync().GetAwaiter().GetResult();
            if (!response.IsSuccessStatusCode)
            {
                throw Error(response.StatusCode, bytes, commit);
            }

            return bytes.Length == 0 ? new JsonObject() : ParseResponse(bytes);
        }
        catch (Exception ex) when (commit && ex is HttpRequestException or IOException or OperationCanceledException or JsonException or ValidationException)
        {
            throw new CommitStateUnknownException("The REST catalog did not confirm the commit", ex);
        }
    }

    private static JsonObject ParseResponse(byte[] bytes) =>
        JsonUtil.AsObject(JsonNode.Parse(bytes, documentOptions: new JsonDocumentOptions { MaxDepth = 512 }), ResponseName);

    private static IcebergException Error(HttpStatusCode status, byte[] bytes, bool commit)
    {
        string? type = null;
        var message = $"REST catalog returned {(int)status} {status}";
        try
        {
            if (JsonUtil.GetObjectOrNull(ParseResponse(bytes), "error") is { } error)
            {
                type = JsonUtil.GetStringOrNull(error, "type");
                message = JsonUtil.GetStringOrNull(error, "message") ?? message;
            }
        }
        catch (Exception ex) when (ex is JsonException or ValidationException or ArgumentException)
        {
            // HTTP status is authoritative when a proxy sends a response without an Iceberg error.
        }

        if (commit && (type == "CommitStateUnknownException" || status == HttpStatusCode.RequestTimeout || (int)status >= 500))
        {
            return new CommitStateUnknownException(message, new HttpRequestException(message, null, status));
        }

        if (commit && (status == HttpStatusCode.Conflict || type == "CommitFailedException"))
        {
            return new CommitFailedException(message);
        }

        return status == HttpStatusCode.NotFound && type == "NoSuchTableException"
            ? new NoSuchTableException(message)
            : new IcebergException(message);
    }

    private sealed record TableState(TableMetadata Metadata, string Location, string? Token);

    private static void ValidateCommitResponse(TableState committed, TableMetadata staged, IReadOnlyList<MetadataUpdate> changes)
    {
        ValidationException.Check(!string.IsNullOrWhiteSpace(committed.Location), "The committed metadata location is empty");
        ValidationException.Check(committed.Metadata.TableUuid == staged.TableUuid, "The commit response identifies a different table");

        foreach (var update in changes.OfType<AddSnapshot>())
        {
            var submitted = update.Snapshot;
            if (staged.SnapshotById(submitted.SnapshotId) is null)
            {
                continue;
            }

            var returned = committed.Metadata.SnapshotById(submitted.SnapshotId);
            ValidationException.Check(
                returned is not null
                    && returned.ManifestList == submitted.ManifestList
                    && returned.SequenceNumber == submitted.SequenceNumber
                    && returned.FirstRowId == submitted.FirstRowId
                    && returned.AddedRows == submitted.AddedRows
                    && returned.KeyId == submitted.KeyId,
                $"The commit response did not confirm snapshot {submitted.SnapshotId}");
        }
    }

    private sealed class Operations(RestCatalog catalog, TableIdentifier id, TableState initial) : ITableOperations, IUpdateTableOperations
    {
        private readonly Lock _sync = new();
        private readonly string _path = catalog.TablePath(id);
        private TableState? _state = initial;

        public TableMetadata? Current => Volatile.Read(ref _state)?.Metadata;
        public string? CurrentMetadataLocation => Volatile.Read(ref _state)?.Location;
        public IFileIO IO => catalog.IO;

        public TableMetadata? Refresh()
        {
            lock (_sync)
            {
                var response = catalog.Request(HttpMethod.Get, _path, allowNotFound: true, token: _state?.Token);
                var next = response is null ? null : catalog.ReadTable(response);
                if (next is not null && _state is { } before && next.Location == before.Location)
                {
                    next = next with { Metadata = before.Metadata };
                }

                Volatile.Write(ref _state, next);
                return next?.Metadata;
            }
        }

        public void Commit(TableMetadata? baseMetadata, TableMetadata metadata)
        {
            if (!ReferenceEquals(baseMetadata, metadata))
            {
                throw new NotSupportedException("Use a table transaction to commit REST catalog updates");
            }
        }

        public TableMetadata CommitUpdates(TableMetadata baseMetadata, TableMetadata stagedMetadata, IReadOnlyList<MetadataUpdate> changes)
        {
            lock (_sync)
            {
                if (_state is not { } state || !ReferenceEquals(baseMetadata, state.Metadata))
                {
                    throw new CommitFailedException("Cannot commit: stale REST table metadata");
                }

                if (changes.Count == 0)
                {
                    return state.Metadata;
                }

                var response = catalog.Request(HttpMethod.Post, _path,
                    writer => RestCommitRequest.Write(writer, baseMetadata, changes), commit: true, token: state.Token)!;
                TableState committed;
                try
                {
                    committed = catalog.ReadTable(response);
                    ValidateCommitResponse(committed, stagedMetadata, changes);
                }
                catch (Exception ex)
                {
                    // The server may already have published the snapshot. Preserve the files on any decoding or validation failure.
                    throw new CommitStateUnknownException("The REST catalog returned metadata that did not confirm the commit", ex);
                }

                Volatile.Write(ref _state, committed with { Token = committed.Token ?? state.Token });
                return committed.Metadata;
            }
        }
    }
}
