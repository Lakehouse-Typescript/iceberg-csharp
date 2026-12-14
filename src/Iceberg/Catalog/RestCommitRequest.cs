using System.Text.Json;
using Iceberg.Json;
using Iceberg.Updates;

namespace Iceberg.Catalog;

internal static class RestCommitRequest
{
    internal static void Write(Utf8JsonWriter writer, TableMetadata metadata, IReadOnlyList<MetadataUpdate> changes)
    {
        writer.WriteStartObject();
        writer.WriteStartArray("requirements");
        WriteRequirements(writer, metadata, changes);
        writer.WriteEndArray();
        writer.WriteStartArray("updates");
        var formatVersion = metadata.FormatVersion;
        foreach (var change in changes)
        {
            if (change is UpgradeFormatVersion upgrade)
            {
                formatVersion = upgrade.FormatVersion;
            }

            WriteUpdate(writer, change, formatVersion);
        }

        writer.WriteEndArray();
        writer.WriteEndObject();
    }

    private static void WriteRequirements(Utf8JsonWriter writer, TableMetadata metadata, IReadOnlyList<MetadataUpdate> changes)
    {
        if (metadata.TableUuid is not { } uuid)
        {
            throw new ValidationException("REST commits require a table UUID");
        }

        writer.WriteStartObject();
        writer.WriteString("type", "assert-table-uuid");
        writer.WriteString("uuid", uuid);
        writer.WriteEndObject();

        var createsSnapshot = changes.Any(change => change is AddSnapshot);
        var removesMetadata = changes.Any(change => change is RemoveSchemas or RemovePartitionSpecs or RemoveSnapshots);
        if (changes.Any(change => change is AddSchema))
        {
            AssertNumber(writer, "assert-last-assigned-field-id", "last-assigned-field-id", metadata.LastColumnId);
        }

        if (createsSnapshot || changes.Any(change => change is SetCurrentSchema or RemoveSchemas))
        {
            AssertNumber(writer, "assert-current-schema-id", "current-schema-id", metadata.CurrentSchemaId);
        }

        if (changes.Any(change => change is AddPartitionSpec))
        {
            AssertNumber(writer, "assert-last-assigned-partition-id", "last-assigned-partition-id", metadata.LastPartitionId);
        }

        if (createsSnapshot || changes.Any(change => change is SetDefaultSpec or RemovePartitionSpecs))
        {
            AssertNumber(writer, "assert-default-spec-id", "default-spec-id", metadata.DefaultSpecId);
        }

        if (changes.Any(change => change is AddSortOrder or SetDefaultSortOrder))
        {
            AssertNumber(writer, "assert-default-sort-order-id", "default-sort-order-id", metadata.DefaultSortOrderId);
        }

        var refs = new HashSet<string>(StringComparer.Ordinal);
        foreach (var change in changes)
        {
            switch (change)
            {
                case SetSnapshotRef set:
                    refs.Add(set.Name);
                    break;
                case RemoveSnapshotRef remove:
                    refs.Add(remove.Name);
                    break;
            }
        }

        // Sequence numbers and row ID ranges are allocated across branches.
        if (createsSnapshot || removesMetadata)
        {
            refs.Add(SnapshotRef.MainBranch);
            foreach (var (name, snapshotRef) in metadata.Refs)
            {
                if (removesMetadata || snapshotRef.Type == SnapshotRefType.Branch)
                {
                    refs.Add(name);
                }
            }
        }

        foreach (var name in refs)
        {
            writer.WriteStartObject();
            writer.WriteString("type", "assert-ref-snapshot-id");
            writer.WriteString("ref", name);
            if (metadata.Refs.TryGetValue(name, out var snapshotRef))
            {
                writer.WriteNumber("snapshot-id", snapshotRef.SnapshotId);
            }
            else
            {
                writer.WriteNull("snapshot-id");
            }

            writer.WriteEndObject();
        }
    }

    private static void AssertNumber(Utf8JsonWriter writer, string type, string key, int value)
    {
        writer.WriteStartObject();
        writer.WriteString("type", type);
        writer.WriteNumber(key, value);
        writer.WriteEndObject();
    }

    private static void WriteUpdate(Utf8JsonWriter writer, MetadataUpdate change, int formatVersion)
    {
        writer.WriteStartObject();
        switch (change)
        {
            case AssignUuid update:
                writer.WriteString("action", "assign-uuid");
                writer.WriteString("uuid", update.Uuid);
                break;
            case UpgradeFormatVersion update:
                WriteNumber(writer, "upgrade-format-version", "format-version", update.FormatVersion);
                break;
            case AddSchema update:
                WriteObject(writer, "add-schema", "schema", update.Schema.WriteJson);
                break;
            case SetCurrentSchema update:
                WriteNumber(writer, "set-current-schema", "schema-id", update.SchemaId);
                break;
            case AddPartitionSpec update:
                WriteObject(writer, "add-spec", "spec", update.Spec.WriteJson);
                break;
            case SetDefaultSpec update:
                WriteNumber(writer, "set-default-spec", "spec-id", update.SpecId);
                break;
            case AddSortOrder update:
                WriteObject(writer, "add-sort-order", "sort-order", update.SortOrder.WriteJson);
                break;
            case SetDefaultSortOrder update:
                WriteNumber(writer, "set-default-sort-order", "sort-order-id", update.SortOrderId);
                break;
            case AddSnapshot update:
                WriteObject(writer, "add-snapshot", "snapshot", w => update.Snapshot.WriteJson(w, formatVersion));
                break;
            case RemoveSnapshots update:
                WriteArray(writer, "remove-snapshots", "snapshot-ids", update.SnapshotIds);
                break;
            case SetSnapshotRef update:
                writer.WriteString("action", "set-snapshot-ref");
                writer.WriteString("ref-name", update.Name);
                update.Ref.WriteFields(writer);
                break;
            case RemoveSnapshotRef update:
                WriteString(writer, "remove-snapshot-ref", "ref-name", update.Name);
                break;
            case SetLocation update:
                WriteString(writer, "set-location", "location", update.Location);
                break;
            case SetProperties update:
                writer.WriteString("action", "set-properties");
                JsonUtil.WriteStringMap(writer, "updates", update.Updates);
                break;
            case RemoveProperties update:
                WriteArray(writer, "remove-properties", "removals", update.Removals);
                break;
            case SetStatistics update:
                WriteObject(writer, "set-statistics", "statistics", update.Statistics.WriteJson);
                break;
            case RemoveStatistics update:
                WriteNumber(writer, "remove-statistics", "snapshot-id", update.SnapshotId);
                break;
            case SetPartitionStatistics update:
                WriteObject(writer, "set-partition-statistics", "partition-statistics", update.Statistics.WriteJson);
                break;
            case RemovePartitionStatistics update:
                WriteNumber(writer, "remove-partition-statistics", "snapshot-id", update.SnapshotId);
                break;
            case AddEncryptionKey update:
                WriteObject(writer, "add-encryption-key", "encryption-key", update.Key.WriteJson);
                break;
            case RemoveEncryptionKey update:
                WriteString(writer, "remove-encryption-key", "key-id", update.KeyId);
                break;
            case RemovePartitionSpecs update:
                WriteArray(writer, "remove-partition-specs", "spec-ids", update.SpecIds);
                break;
            case RemoveSchemas update:
                WriteArray(writer, "remove-schemas", "schema-ids", update.SchemaIds);
                break;
            default:
                throw new NotSupportedException($"Unsupported REST metadata update {change.GetType().Name}");
        }

        writer.WriteEndObject();
    }

    private static void WriteObject(Utf8JsonWriter writer, string action, string key, Action<Utf8JsonWriter> write)
    {
        writer.WriteString("action", action);
        writer.WritePropertyName(key);
        write(writer);
    }

    private static void WriteNumber(Utf8JsonWriter writer, string action, string key, long value)
    {
        writer.WriteString("action", action);
        writer.WriteNumber(key, value);
    }

    private static void WriteString(Utf8JsonWriter writer, string action, string key, string value)
    {
        writer.WriteString("action", action);
        writer.WriteString(key, value);
    }

    private static void WriteArray<T>(Utf8JsonWriter writer, string action, string key, IReadOnlyList<T> values)
    {
        writer.WriteString("action", action);
        writer.WritePropertyName(key);
        JsonSerializer.Serialize(writer, values);
    }
}
