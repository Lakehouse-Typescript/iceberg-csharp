using System.IO.Compression;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Json;

namespace Iceberg;

/// <summary>Reads and writes table metadata JSON for format versions 1–3.</summary>
public static class TableMetadataParser
{
    private static readonly JsonDocumentOptions DocumentOptions = new() { MaxDepth = 512 };

    /// <summary>Parses metadata from a stream, transparently handling gzip-compressed files.</summary>
    public static TableMetadata Read(Stream stream)
    {
        using var buffered = new MemoryStream();
        stream.CopyTo(buffered);
        var bytes = buffered.GetBuffer().AsSpan(0, (int)buffered.Length);
        if (bytes.Length >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b)
        {
            using var gz = new GZipStream(new MemoryStream(bytes.ToArray()), CompressionMode.Decompress);
            using var inflated = new MemoryStream();
            gz.CopyTo(inflated);
            return Parse(inflated.ToArray());
        }

        if (bytes.Length >= 4 && bytes[0] == 0x28 && bytes[1] == 0xb5 && bytes[2] == 0x2f && bytes[3] == 0xfd)
        {
            throw new NotSupportedException("zstd-compressed metadata files are not supported yet");
        }

        return Parse(bytes);
    }

    public static TableMetadata Parse(ReadOnlySpan<byte> utf8Json)
    {
        JsonNode? node;
        try
        {
            node = JsonNode.Parse(utf8Json, documentOptions: DocumentOptions);
        }
        catch (JsonException e)
        {
            throw new ValidationException($"invalid metadata: not valid JSON: {e.Message}", e);
        }

        return FromJson(node);
    }

    public static TableMetadata Parse(string json) => Parse(Encoding.UTF8.GetBytes(json));

    public static TableMetadata FromJson(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "table metadata");
        var formatVersion = JsonUtil.GetInt(o, "format-version", "table metadata");
        if (formatVersion is < 1 or > TableMetadata.SupportedFormatVersionMax)
        {
            throw new ValidationException($"invalid metadata: unsupported format-version {formatVersion}");
        }

        var uuidText = JsonUtil.GetStringOrNull(o, "table-uuid");
        if (formatVersion > 1 && uuidText is null)
        {
            throw new ValidationException("invalid metadata: table-uuid is required for FormatVersion > 1");
        }

        var (schemas, currentSchemaId) = ParseSchemas(o, formatVersion);
        var (specs, defaultSpecId) = ParseSpecs(o, formatVersion);

        var lastPartitionId = JsonUtil.GetIntOrNull(o, "last-partition-id");
        if (lastPartitionId is null)
        {
            if (formatVersion > 1)
            {
                throw new ValidationException("invalid metadata: last-partition-id must be set for FormatVersion > 1");
            }

            lastPartitionId = specs.Count == 0 ? PartitionSpec.PartitionDataIdStart - 1 : specs.Max(s => s.LastAssignedFieldId);
        }

        var (sortOrders, defaultSortOrderId) = ParseSortOrders(o, formatVersion);

        long lastSequenceNumber = 0;
        if (formatVersion > 1)
        {
            lastSequenceNumber = JsonUtil.GetLongOrNull(o, "last-sequence-number")
                ?? throw new ValidationException("invalid metadata: last-sequence-number must be set for FormatVersion > 1");
        }

        var snapshots = (JsonUtil.GetArrayOrNull(o, "snapshots") ?? []).Select(Snapshot.FromJson).ToList();
        var currentSnapshotId = JsonUtil.GetLongOrNull(o, "current-snapshot-id");
        if (currentSnapshotId == -1)
        {
            currentSnapshotId = null;
        }

        if (currentSnapshotId is { } csid && snapshots.All(s => s.SnapshotId != csid))
        {
            throw new ValidationException($"invalid metadata: current-snapshot-id {csid} can't be found in snapshots");
        }

        var refs = new Dictionary<string, SnapshotRef>(StringComparer.Ordinal);
        if (JsonUtil.GetObjectOrNull(o, "refs") is { } refsObj)
        {
            foreach (var (name, value) in refsObj)
            {
                refs[name] = SnapshotRef.FromJson(value);
            }
        }

        if (currentSnapshotId is { } current && !refs.ContainsKey(SnapshotRef.MainBranch))
        {
            refs[SnapshotRef.MainBranch] = new SnapshotRef(current, SnapshotRefType.Branch);
        }

        var metadata = new TableMetadata
        {
            FormatVersion = formatVersion,
            TableUuid = uuidText is null ? null : Guid.Parse(uuidText),
            Location = JsonUtil.GetString(o, "location", "table metadata"),
            LastSequenceNumber = lastSequenceNumber,
            LastUpdatedMs = JsonUtil.GetLong(o, "last-updated-ms", "table metadata"),
            LastColumnId = JsonUtil.GetInt(o, "last-column-id", "table metadata"),
            Schemas = schemas,
            CurrentSchemaId = currentSchemaId,
            PartitionSpecs = specs,
            DefaultSpecId = defaultSpecId,
            LastPartitionId = lastPartitionId.Value,
            SortOrders = sortOrders,
            DefaultSortOrderId = defaultSortOrderId,
            Properties = JsonUtil.GetStringMap(o, "properties"),
            CurrentSnapshotId = currentSnapshotId,
            Snapshots = snapshots,
            Refs = refs,
            SnapshotLog = (JsonUtil.GetArrayOrNull(o, "snapshot-log") ?? []).Select(n =>
            {
                var e = JsonUtil.AsObject(n, "snapshot-log entry");
                return new SnapshotLogEntry(JsonUtil.GetLong(e, "snapshot-id", "snapshot-log"), JsonUtil.GetLong(e, "timestamp-ms", "snapshot-log"));
            }).ToList(),
            MetadataLog = (JsonUtil.GetArrayOrNull(o, "metadata-log") ?? []).Select(n =>
            {
                var e = JsonUtil.AsObject(n, "metadata-log entry");
                return new MetadataLogEntry(JsonUtil.GetString(e, "metadata-file", "metadata-log"), JsonUtil.GetLong(e, "timestamp-ms", "metadata-log"));
            }).ToList(),
            NextRowId = JsonUtil.GetLongOrNull(o, "next-row-id"),
            Statistics = (JsonUtil.GetArrayOrNull(o, "statistics") ?? []).Select(StatisticsFile.FromJson).ToList(),
            PartitionStatistics = (JsonUtil.GetArrayOrNull(o, "partition-statistics") ?? []).Select(PartitionStatisticsFile.FromJson).ToList(),
            EncryptionKeys = (JsonUtil.GetArrayOrNull(o, "encryption-keys") ?? []).Select(EncryptedKey.FromJson).ToList(),
        };

        foreach (var r in metadata.Refs)
        {
            ValidationException.Check(metadata.SnapshotById(r.Value.SnapshotId) is not null,
                $"invalid metadata: ref {r.Key} points to unknown snapshot {r.Value.SnapshotId}");
        }

        return metadata;
    }

    private static (List<Schema> Schemas, int CurrentId) ParseSchemas(JsonObject o, int formatVersion)
    {
        var schemasArray = JsonUtil.GetArrayOrNull(o, "schemas");
        var currentId = JsonUtil.GetIntOrNull(o, "current-schema-id");

        if (schemasArray is not null && currentId is not null)
        {
            var schemas = schemasArray.Select(Schema.FromJson).ToList();
            ValidationException.Check(schemas.Select(s => s.SchemaId).Distinct().Count() == schemas.Count, "invalid metadata: duplicate schema ids");
            ValidationException.Check(schemas.Any(s => s.SchemaId == currentId),
                $"invalid metadata: current-schema-id {currentId} can't be found in any schema");
            return (schemas, currentId.Value);
        }

        if (formatVersion == 1 && JsonUtil.Has(o, "schema"))
        {
            var schema = Schema.FromJson(o["schema"]);
            if (schemasArray is not null)
            {
                var schemas = schemasArray.Select(Schema.FromJson).ToList();
                if (schemas.Any(s => s.SchemaId == schema.SchemaId))
                {
                    return (schemas, schema.SchemaId);
                }
            }

            return ([schema], schema.SchemaId);
        }

        throw new ValidationException("invalid metadata: no valid schema configuration found in table metadata");
    }

    private static (List<PartitionSpec> Specs, int DefaultId) ParseSpecs(JsonObject o, int formatVersion)
    {
        var specsArray = JsonUtil.GetArrayOrNull(o, "partition-specs");
        if (specsArray is not null)
        {
            var specs = specsArray.Select(PartitionSpec.FromJson).ToList();
            var defaultId = JsonUtil.GetIntOrNull(o, "default-spec-id");
            if (defaultId is null)
            {
                ValidationException.Check(formatVersion == 1, "invalid metadata: default-spec-id must be set for FormatVersion > 1");
                ValidationException.Check(specs.Count > 0, "invalid metadata: partition-specs is empty");
                defaultId = specs.Max(s => s.SpecId);
            }

            ValidationException.Check(specs.Any(s => s.SpecId == defaultId),
                $"invalid metadata: default-spec-id {defaultId} can't be found in partition-specs");
            return (specs, defaultId.Value);
        }

        if (formatVersion == 1)
        {
            var v1Fields = JsonUtil.GetArrayOrNull(o, "partition-spec") ?? [];
            return ([new PartitionSpec(0, PartitionSpec.ParseFields(v1Fields))], 0);
        }

        throw new ValidationException("invalid metadata: missing partition-specs");
    }

    private static (List<SortOrder> Orders, int DefaultId) ParseSortOrders(JsonObject o, int formatVersion)
    {
        var ordersArray = JsonUtil.GetArrayOrNull(o, "sort-orders");
        if (ordersArray is null)
        {
            ValidationException.Check(formatVersion == 1, "invalid metadata: missing sort-orders");
            return ([SortOrder.Unsorted], SortOrder.UnsortedOrderId);
        }

        var orders = ordersArray.Select(SortOrder.FromJson).ToList();
        var defaultId = JsonUtil.GetIntOrNull(o, "default-sort-order-id");
        if (defaultId is null)
        {
            ValidationException.Check(formatVersion == 1, "invalid metadata: default-sort-order-id must be set for FormatVersion > 1");
            defaultId = orders.Count == 0 ? SortOrder.UnsortedOrderId : orders[0].OrderId;
        }

        if (orders.Count == 0 && defaultId == SortOrder.UnsortedOrderId)
        {
            orders.Add(SortOrder.Unsorted);
        }

        ValidationException.Check(orders.Any(s => s.OrderId == defaultId),
            $"invalid metadata: default-sort-order-id {defaultId} can't be found in sort-orders");
        return (orders, defaultId.Value);
    }

    // ---- writing ----

    public static string ToJson(TableMetadata metadata, bool indented = false)
    {
        using var buffer = new MemoryStream();
        Write(metadata, buffer, indented);
        return Encoding.UTF8.GetString(buffer.ToArray());
    }

    public static void Write(TableMetadata m, Stream output, bool indented = false)
    {
        using var w = new Utf8JsonWriter(output, indented ? JsonUtil.IndentedWriterOptions : JsonUtil.WriterOptions);
        w.WriteStartObject();
        w.WriteNumber("format-version", m.FormatVersion);
        if (m.TableUuid is { } uuid)
        {
            w.WriteString("table-uuid", uuid.ToString());
        }

        w.WriteString("location", m.Location);
        if (m.FormatVersion > 1)
        {
            w.WriteNumber("last-sequence-number", m.LastSequenceNumber);
        }

        w.WriteNumber("last-updated-ms", m.LastUpdatedMs);
        w.WriteNumber("last-column-id", m.LastColumnId);

        if (m.FormatVersion == 1)
        {
            w.WritePropertyName("schema");
            m.CurrentSchema.WriteJson(w);
        }

        w.WriteNumber("current-schema-id", m.CurrentSchemaId);
        w.WriteStartArray("schemas");
        foreach (var s in m.Schemas)
        {
            s.WriteJson(w);
        }

        w.WriteEndArray();

        if (m.FormatVersion == 1)
        {
            m.Spec.WriteFields(w, "partition-spec");
        }

        w.WriteNumber("default-spec-id", m.DefaultSpecId);
        w.WriteStartArray("partition-specs");
        foreach (var s in m.PartitionSpecs)
        {
            s.WriteJson(w);
        }

        w.WriteEndArray();
        w.WriteNumber("last-partition-id", m.LastPartitionId);

        w.WriteNumber("default-sort-order-id", m.DefaultSortOrderId);
        w.WriteStartArray("sort-orders");
        foreach (var s in m.SortOrders)
        {
            s.WriteJson(w);
        }

        w.WriteEndArray();

        JsonUtil.WriteStringMap(w, "properties", m.Properties);
        // v1/v2 write -1 for "no current snapshot"; v3+ omits the field.
        if (m.CurrentSnapshotId is { } currentId)
        {
            w.WriteNumber("current-snapshot-id", currentId);
        }
        else if (m.FormatVersion < 3)
        {
            w.WriteNumber("current-snapshot-id", -1);
        }

        w.WriteStartObject("refs");
        foreach (var (name, r) in m.Refs)
        {
            w.WritePropertyName(name);
            r.WriteJson(w);
        }

        w.WriteEndObject();

        w.WriteStartArray("snapshots");
        foreach (var s in m.Snapshots)
        {
            s.WriteJson(w, m.FormatVersion);
        }

        w.WriteEndArray();

        w.WriteStartArray("statistics");
        foreach (var st in m.Statistics)
        {
            st.WriteJson(w);
        }

        w.WriteEndArray();
        if (m.PartitionStatistics.Count > 0)
        {
            w.WriteStartArray("partition-statistics");
            foreach (var ps in m.PartitionStatistics)
            {
                ps.WriteJson(w);
            }

            w.WriteEndArray();
        }

        w.WriteStartArray("snapshot-log");
        foreach (var e in m.SnapshotLog)
        {
            w.WriteStartObject();
            w.WriteNumber("snapshot-id", e.SnapshotId);
            w.WriteNumber("timestamp-ms", e.TimestampMs);
            w.WriteEndObject();
        }

        w.WriteEndArray();

        w.WriteStartArray("metadata-log");
        foreach (var e in m.MetadataLog)
        {
            w.WriteStartObject();
            w.WriteString("metadata-file", e.MetadataFile);
            w.WriteNumber("timestamp-ms", e.TimestampMs);
            w.WriteEndObject();
        }

        w.WriteEndArray();

        if (m.NextRowId is { } nextRowId)
        {
            w.WriteNumber("next-row-id", nextRowId);
        }

        if (m.EncryptionKeys.Count > 0)
        {
            w.WriteStartArray("encryption-keys");
            foreach (var k in m.EncryptionKeys)
            {
                k.WriteJson(w);
            }

            w.WriteEndArray();
        }

        w.WriteEndObject();
    }
}
