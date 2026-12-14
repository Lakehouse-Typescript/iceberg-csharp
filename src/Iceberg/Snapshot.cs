using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Json;

namespace Iceberg;

/// <summary>The state of a table at some point in time: the set of manifests listed by a manifest list.</summary>
public sealed class Snapshot
{
    public required long SnapshotId { get; init; }
    public long? ParentSnapshotId { get; init; }
    public long SequenceNumber { get; init; }
    public required long TimestampMs { get; init; }

    /// <summary>Location of the manifest list (absent only in old v1 tables that embed <see cref="V1Manifests"/>).</summary>
    public string? ManifestList { get; init; }

    /// <summary>v1 only: manifests listed directly in metadata instead of a manifest list file.</summary>
    public IReadOnlyList<string>? V1Manifests { get; init; }

    public IReadOnlyDictionary<string, string> Summary { get; init; } = new Dictionary<string, string>();
    public int? SchemaId { get; init; }

    /// <summary>v3 row lineage: first row id assigned to rows added in this snapshot.</summary>
    public long? FirstRowId { get; init; }

    /// <summary>v3 row lineage: number of rows added in this snapshot.</summary>
    public long? AddedRows { get; init; }

    public string? KeyId { get; init; }

    public string? Operation => Summary.GetValueOrDefault("operation");

    public DateTimeOffset Timestamp => DateTimeOffset.FromUnixTimeMilliseconds(TimestampMs);

    public override string ToString() => $"{Operation ?? "unknown"}: id={SnapshotId}, parent_id={ParentSnapshotId?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "none"}, schema_id={SchemaId?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "none"}";

    internal static Snapshot FromJson(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "snapshot");
        var summary = JsonUtil.GetStringMap(o, "summary");
        return new Snapshot
        {
            SnapshotId = JsonUtil.GetLong(o, "snapshot-id", "snapshot"),
            ParentSnapshotId = JsonUtil.GetLongOrNull(o, "parent-snapshot-id"),
            SequenceNumber = JsonUtil.GetLongOrNull(o, "sequence-number") ?? 0,
            TimestampMs = JsonUtil.GetLong(o, "timestamp-ms", "snapshot"),
            ManifestList = JsonUtil.GetStringOrNull(o, "manifest-list"),
            V1Manifests = JsonUtil.GetArrayOrNull(o, "manifests")?.Select(n => JsonUtil.ToStr(n, "manifests")).ToArray(),
            Summary = summary,
            SchemaId = JsonUtil.GetIntOrNull(o, "schema-id"),
            FirstRowId = JsonUtil.GetLongOrNull(o, "first-row-id"),
            AddedRows = JsonUtil.GetLongOrNull(o, "added-rows"),
            KeyId = JsonUtil.GetStringOrNull(o, "key-id"),
        };
    }

    internal void WriteJson(Utf8JsonWriter w, int formatVersion)
    {
        w.WriteStartObject();
        w.WriteNumber("snapshot-id", SnapshotId);
        if (ParentSnapshotId is { } parent)
        {
            w.WriteNumber("parent-snapshot-id", parent);
        }

        if (formatVersion > 1)
        {
            w.WriteNumber("sequence-number", SequenceNumber);
        }

        w.WriteNumber("timestamp-ms", TimestampMs);
        if (Summary.Count > 0)
        {
            JsonUtil.WriteStringMap(w, "summary", Summary);
        }

        if (ManifestList is not null)
        {
            w.WriteString("manifest-list", ManifestList);
        }
        else if (V1Manifests is not null)
        {
            w.WriteStartArray("manifests");
            foreach (var m in V1Manifests)
            {
                w.WriteStringValue(m);
            }

            w.WriteEndArray();
        }

        if (SchemaId is { } sid)
        {
            w.WriteNumber("schema-id", sid);
        }

        if (FirstRowId is { } first)
        {
            w.WriteNumber("first-row-id", first);
        }

        if (AddedRows is { } added)
        {
            w.WriteNumber("added-rows", added);
        }

        if (KeyId is not null)
        {
            w.WriteString("key-id", KeyId);
        }

        w.WriteEndObject();
    }
}

public enum SnapshotRefType
{
    Branch,
    Tag,
}

/// <summary>A named reference (branch or tag) to a snapshot.</summary>
public sealed record SnapshotRef(long SnapshotId, SnapshotRefType Type)
{
    public const string MainBranch = "main";

    public int? MinSnapshotsToKeep { get; init; }
    public long? MaxSnapshotAgeMs { get; init; }
    public long? MaxRefAgeMs { get; init; }

    internal static SnapshotRef FromJson(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "snapshot ref");
        var type = JsonUtil.GetString(o, "type", "snapshot ref").ToLowerInvariant() switch
        {
            "branch" => SnapshotRefType.Branch,
            "tag" => SnapshotRefType.Tag,
            var t => throw new ValidationException($"Invalid snapshot ref type: {t}"),
        };
        return new SnapshotRef(JsonUtil.GetLong(o, "snapshot-id", "snapshot ref"), type)
        {
            MinSnapshotsToKeep = JsonUtil.GetIntOrNull(o, "min-snapshots-to-keep"),
            MaxSnapshotAgeMs = JsonUtil.GetLongOrNull(o, "max-snapshot-age-ms"),
            MaxRefAgeMs = JsonUtil.GetLongOrNull(o, "max-ref-age-ms"),
        };
    }

    internal void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        WriteFields(w);
        w.WriteEndObject();
    }

    internal void WriteFields(Utf8JsonWriter w)
    {
        w.WriteNumber("snapshot-id", SnapshotId);
        w.WriteString("type", Type == SnapshotRefType.Branch ? "branch" : "tag");
        if (MinSnapshotsToKeep is { } min)
        {
            w.WriteNumber("min-snapshots-to-keep", min);
        }

        if (MaxSnapshotAgeMs is { } age)
        {
            w.WriteNumber("max-snapshot-age-ms", age);
        }

        if (MaxRefAgeMs is { } refAge)
        {
            w.WriteNumber("max-ref-age-ms", refAge);
        }
    }
}

public sealed record SnapshotLogEntry(long SnapshotId, long TimestampMs);

public sealed record MetadataLogEntry(string MetadataFile, long TimestampMs);
