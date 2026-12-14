using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Json;

namespace Iceberg;

/// <summary>Metadata of one blob in a table statistics (Puffin) file.</summary>
public sealed record BlobMetadata(string Type, long SnapshotId, long SequenceNumber, IReadOnlyList<int> Fields)
{
    public IReadOnlyDictionary<string, string> Properties { get; init; } = new Dictionary<string, string>();

    internal static BlobMetadata FromJson(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "blob metadata");
        return new BlobMetadata(
            JsonUtil.GetString(o, "type", "blob metadata"),
            JsonUtil.GetLong(o, "snapshot-id", "blob metadata"),
            JsonUtil.GetLong(o, "sequence-number", "blob metadata"),
            JsonUtil.GetIntList(o, "fields"))
        {
            Properties = JsonUtil.GetStringMap(o, "properties"),
        };
    }

    internal void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        w.WriteString("type", Type);
        w.WriteNumber("snapshot-id", SnapshotId);
        w.WriteNumber("sequence-number", SequenceNumber);
        w.WriteStartArray("fields");
        foreach (var f in Fields)
        {
            w.WriteNumberValue(f);
        }

        w.WriteEndArray();
        if (Properties.Count > 0)
        {
            JsonUtil.WriteStringMap(w, "properties", Properties);
        }

        w.WriteEndObject();
    }
}

/// <summary>A table statistics file registered in table metadata (<c>statistics</c>).</summary>
public sealed record StatisticsFile(long SnapshotId, string StatisticsPath, long FileSizeInBytes, long FileFooterSizeInBytes, IReadOnlyList<BlobMetadata> BlobMetadata)
{
    public string? KeyMetadata { get; init; }

    internal static StatisticsFile FromJson(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "statistics file");
        return new StatisticsFile(
            JsonUtil.GetLong(o, "snapshot-id", "statistics file"),
            JsonUtil.GetString(o, "statistics-path", "statistics file"),
            JsonUtil.GetLong(o, "file-size-in-bytes", "statistics file"),
            JsonUtil.GetLong(o, "file-footer-size-in-bytes", "statistics file"),
            (JsonUtil.GetArrayOrNull(o, "blob-metadata") ?? []).Select(Iceberg.BlobMetadata.FromJson).ToList())
        {
            KeyMetadata = JsonUtil.GetStringOrNull(o, "key-metadata"),
        };
    }

    internal void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        w.WriteNumber("snapshot-id", SnapshotId);
        w.WriteString("statistics-path", StatisticsPath);
        w.WriteNumber("file-size-in-bytes", FileSizeInBytes);
        w.WriteNumber("file-footer-size-in-bytes", FileFooterSizeInBytes);
        if (KeyMetadata is not null)
        {
            w.WriteString("key-metadata", KeyMetadata);
        }

        w.WriteStartArray("blob-metadata");
        foreach (var b in BlobMetadata)
        {
            b.WriteJson(w);
        }

        w.WriteEndArray();
        w.WriteEndObject();
    }
}

/// <summary>A partition statistics file registered in table metadata (<c>partition-statistics</c>).</summary>
public sealed record PartitionStatisticsFile(long SnapshotId, string StatisticsPath, long FileSizeInBytes)
{
    internal static PartitionStatisticsFile FromJson(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "partition statistics file");
        return new PartitionStatisticsFile(
            JsonUtil.GetLong(o, "snapshot-id", "partition statistics file"),
            JsonUtil.GetString(o, "statistics-path", "partition statistics file"),
            JsonUtil.GetLong(o, "file-size-in-bytes", "partition statistics file"));
    }

    internal void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        w.WriteNumber("snapshot-id", SnapshotId);
        w.WriteString("statistics-path", StatisticsPath);
        w.WriteNumber("file-size-in-bytes", FileSizeInBytes);
        w.WriteEndObject();
    }
}

/// <summary>An encryption key tracked in v3 table metadata (<c>encryption-keys</c>).</summary>
public sealed record EncryptedKey(string KeyId, byte[] EncryptedKeyMetadata)
{
    public string? EncryptedById { get; init; }
    public IReadOnlyDictionary<string, string> Properties { get; init; } = new Dictionary<string, string>();

    internal static EncryptedKey FromJson(JsonNode? node)
    {
        var o = JsonUtil.AsObject(node, "encryption key");
        return new EncryptedKey(
            JsonUtil.GetString(o, "key-id", "encryption key"),
            Convert.FromBase64String(JsonUtil.GetString(o, "encrypted-key-metadata", "encryption key")))
        {
            EncryptedById = JsonUtil.GetStringOrNull(o, "encrypted-by-id"),
            Properties = JsonUtil.GetStringMap(o, "properties"),
        };
    }

    internal void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        w.WriteString("key-id", KeyId);
        w.WriteString("encrypted-key-metadata", Convert.ToBase64String(EncryptedKeyMetadata));
        if (EncryptedById is not null)
        {
            w.WriteString("encrypted-by-id", EncryptedById);
        }

        if (Properties.Count > 0)
        {
            JsonUtil.WriteStringMap(w, "properties", Properties);
        }

        w.WriteEndObject();
    }

    public bool Equals(EncryptedKey? other) =>
        other is not null && KeyId == other.KeyId && EncryptedKeyMetadata.AsSpan().SequenceEqual(other.EncryptedKeyMetadata)
        && EncryptedById == other.EncryptedById;

    public override int GetHashCode() => HashCode.Combine(KeyId, EncryptedById);
}
