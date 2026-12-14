using System.Collections.ObjectModel;
using System.Text.Json;

namespace Iceberg.Puffin;

/// <summary>Metadata of one blob, as stored in the Puffin footer (<c>BlobMetadata</c>).</summary>
public sealed class BlobMetadata
{
    private static readonly IReadOnlyDictionary<string, string> NoProperties = new ReadOnlyDictionary<string, string>(new OrderedDictionary<string, string>());

    /// <param name="type">Blob type.</param>
    /// <param name="fields">Field ids the blob was computed for.</param>
    /// <param name="snapshotId">Snapshot id (-1 for deletion vectors).</param>
    /// <param name="sequenceNumber">Sequence number (-1 for deletion vectors).</param>
    /// <param name="offset">Offset of the blob in the file.</param>
    /// <param name="length">Stored length of the blob.</param>
    /// <param name="compressionCodec">Codec name, or null when uncompressed.</param>
    /// <param name="properties">Blob properties (order is preserved).</param>
    public BlobMetadata(
        string type,
        IReadOnlyList<int> fields,
        long snapshotId,
        long sequenceNumber,
        long offset,
        long length,
        string? compressionCodec = null,
        IReadOnlyDictionary<string, string>? properties = null)
    {
        ArgumentNullException.ThrowIfNull(type);
        ArgumentNullException.ThrowIfNull(fields);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        Type = type;
        Fields = fields.ToArray();
        SnapshotId = snapshotId;
        SequenceNumber = sequenceNumber;
        Offset = offset;
        Length = length;
        CompressionCodec = compressionCodec;
        Properties = properties is null || properties.Count == 0 ? NoProperties : Copy(properties);
    }

    /// <summary>Blob type, e.g. <see cref="StandardBlobTypes.DeletionVectorV1"/>.</summary>
    public string Type { get; }

    /// <summary>Field ids the blob was computed for, in order.</summary>
    public IReadOnlyList<int> Fields { get; }

    /// <summary>Snapshot the blob was computed from (-1 for deletion vectors).</summary>
    public long SnapshotId { get; }

    /// <summary>Sequence number of that snapshot (-1 for deletion vectors).</summary>
    public long SequenceNumber { get; }

    /// <summary>Byte offset of the blob in the file.</summary>
    public long Offset { get; }

    /// <summary>Stored (possibly compressed) length of the blob in bytes.</summary>
    public long Length { get; }

    /// <summary>The <c>compression-codec</c> name, or null when uncompressed.</summary>
    public string? CompressionCodec { get; }

    /// <summary>The codec as an enum; throws for codecs the spec does not allow.</summary>
    public PuffinCompressionCodec Codec => PuffinCompression.FromName(CompressionCodec);

    /// <summary>Blob properties in their stored order.</summary>
    public IReadOnlyDictionary<string, string> Properties { get; }

    public override string ToString() =>
        $"{Type} fields=[{string.Join(",", Fields)}] offset={Offset} length={Length}" + (CompressionCodec is null ? "" : $" codec={CompressionCodec}");

    internal static IReadOnlyDictionary<string, string> Copy(IEnumerable<KeyValuePair<string, string>> properties)
    {
        var copy = new OrderedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var (key, value) in properties)
        {
            ArgumentNullException.ThrowIfNull(key, nameof(properties));
            ArgumentNullException.ThrowIfNull(value, nameof(properties));
            copy[key] = value;
        }

        return copy.Count == 0 ? NoProperties : new ReadOnlyDictionary<string, string>(copy);
    }
}

/// <summary>The Puffin footer payload (<c>FileMetadata</c>): blob metadata plus file properties.</summary>
public sealed class PuffinFileMetadata
{
    /// <param name="blobs">Blob metadata in file order.</param>
    /// <param name="properties">File properties (order is preserved).</param>
    public PuffinFileMetadata(IReadOnlyList<BlobMetadata> blobs, IReadOnlyDictionary<string, string>? properties = null)
    {
        ArgumentNullException.ThrowIfNull(blobs);
        Blobs = blobs.ToArray();
        Properties = BlobMetadata.Copy(properties ?? new Dictionary<string, string>());
    }

    /// <summary>Metadata of every blob, in file order.</summary>
    public IReadOnlyList<BlobMetadata> Blobs { get; }

    /// <summary>File properties, e.g. <c>created-by</c>, in their stored order.</summary>
    public IReadOnlyDictionary<string, string> Properties { get; }

    /// <summary>Serializes the footer payload as compact UTF-8 JSON (the same layout as the Java implementation).</summary>
    public byte[] ToJsonUtf8()
    {
        var w = new JacksonJsonWriter();
        w.Raw("{\"blobs\":[");
        for (var i = 0; i < Blobs.Count; i++)
        {
            var blob = Blobs[i];
            w.Raw(i == 0 ? "{\"type\":" : ",{\"type\":").String(blob.Type).Raw(",\"fields\":[");
            for (var f = 0; f < blob.Fields.Count; f++)
            {
                w.Raw(f == 0 ? "" : ",").Number(blob.Fields[f]);
            }

            w.Raw("],\"snapshot-id\":").Number(blob.SnapshotId)
                .Raw(",\"sequence-number\":").Number(blob.SequenceNumber)
                .Raw(",\"offset\":").Number(blob.Offset)
                .Raw(",\"length\":").Number(blob.Length);
            if (blob.CompressionCodec is not null)
            {
                w.Raw(",\"compression-codec\":").String(blob.CompressionCodec);
            }

            WriteProperties(w, blob.Properties);
            w.Raw("}");
        }

        w.Raw("]");
        WriteProperties(w, Properties);
        w.Raw("}");
        return w.ToArray();
    }

    /// <summary>Serializes the footer payload as a JSON string.</summary>
    public string ToJson() => System.Text.Encoding.UTF8.GetString(ToJsonUtf8());

    /// <summary>Parses a (decompressed) footer payload.</summary>
    /// <exception cref="IcebergException">The JSON is malformed or misses a required field.</exception>
    public static PuffinFileMetadata FromJson(ReadOnlySpan<byte> utf8Json)
    {
        try
        {
            var reader = new Utf8JsonReader(utf8Json);
            using var doc = JsonDocument.ParseValue(ref reader);
            return FromJson(doc.RootElement);
        }
        catch (JsonException e)
        {
            throw new IcebergException("Invalid Puffin footer JSON: " + e.Message, e);
        }
    }

    /// <inheritdoc cref="FromJson(ReadOnlySpan{byte})"/>
    public static PuffinFileMetadata FromJson(string json) => FromJson(System.Text.Encoding.UTF8.GetBytes(json));

    private static PuffinFileMetadata FromJson(JsonElement root)
    {
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw Invalid("the footer payload must be a JSON object");
        }

        if (!root.TryGetProperty("blobs", out var blobsElement) || blobsElement.ValueKind != JsonValueKind.Array)
        {
            throw Invalid("missing required list 'blobs'");
        }

        var blobs = new List<BlobMetadata>();
        foreach (var b in blobsElement.EnumerateArray())
        {
            if (b.ValueKind != JsonValueKind.Object)
            {
                throw Invalid("blob metadata must be a JSON object");
            }

            var type = RequiredString(b, "type");
            if (!b.TryGetProperty("fields", out var fieldsElement) || fieldsElement.ValueKind != JsonValueKind.Array)
            {
                throw Invalid("blob metadata is missing required list 'fields'");
            }

            var fields = new List<int>();
            foreach (var f in fieldsElement.EnumerateArray())
            {
                fields.Add(f.ValueKind == JsonValueKind.Number && f.TryGetInt32(out var id)
                    ? id
                    : throw Invalid($"invalid field id {f.GetRawText()}"));
            }

            string? codec = null;
            if (b.TryGetProperty("compression-codec", out var codecElement) && codecElement.ValueKind != JsonValueKind.Null)
            {
                codec = codecElement.ValueKind == JsonValueKind.String ? codecElement.GetString() : throw Invalid("'compression-codec' must be a string");
            }

            var offset = RequiredLong(b, "offset");
            var length = RequiredLong(b, "length");
            if (offset < 0 || length < 0)
            {
                throw Invalid($"negative blob offset or length ({offset}, {length})");
            }

            blobs.Add(new BlobMetadata(
                type,
                fields,
                RequiredLong(b, "snapshot-id"),
                RequiredLong(b, "sequence-number"),
                offset,
                length,
                codec,
                ReadProperties(b)));
        }

        return new PuffinFileMetadata(blobs, ReadProperties(root));
    }

    private static void WriteProperties(JacksonJsonWriter w, IReadOnlyDictionary<string, string> properties)
    {
        if (properties.Count == 0)
        {
            return;
        }

        w.Raw(",\"properties\":{");
        var first = true;
        foreach (var (key, value) in properties)
        {
            w.Raw(first ? "" : ",").String(key).Raw(":").String(value);
            first = false;
        }

        w.Raw("}");
    }

    private static IReadOnlyDictionary<string, string> ReadProperties(JsonElement obj)
    {
        var properties = new List<KeyValuePair<string, string>>();
        if (obj.TryGetProperty("properties", out var p) && p.ValueKind != JsonValueKind.Null)
        {
            if (p.ValueKind != JsonValueKind.Object)
            {
                throw Invalid("'properties' must be a JSON object");
            }

            foreach (var prop in p.EnumerateObject())
            {
                properties.Add(new(prop.Name, prop.Value.ValueKind == JsonValueKind.String
                    ? prop.Value.GetString()!
                    : throw Invalid($"property '{prop.Name}' must have a string value")));
            }
        }

        return BlobMetadata.Copy(properties);
    }

    private static string RequiredString(JsonElement obj, string name) =>
        obj.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String
            ? v.GetString()!
            : throw Invalid($"missing required string '{name}'");

    private static long RequiredLong(JsonElement obj, string name) =>
        obj.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out var value)
            ? value
            : throw Invalid($"missing required long '{name}'");

    private static IcebergException Invalid(string message) => new("Invalid Puffin footer: " + message);
}

/// <summary>
/// Compact JSON output with Jackson's default escaping (what Iceberg Java's <c>FileMetadataParser</c> writes):
/// <c>"</c> and <c>\</c> escaped, control characters as <c>\b \t \n \f \r</c> or <c>\u00XX</c>, everything else
/// (including non-ASCII and supplementary characters) written as raw UTF-8.
/// </summary>
internal sealed class JacksonJsonWriter
{
    private readonly MemoryStream _buffer = new();

    public JacksonJsonWriter Raw(string ascii)
    {
        foreach (var c in ascii)
        {
            _buffer.WriteByte((byte)c);
        }

        return this;
    }

    public JacksonJsonWriter Number(long value) => Raw(value.ToString(System.Globalization.CultureInfo.InvariantCulture));

    public JacksonJsonWriter String(string value)
    {
        _buffer.WriteByte((byte)'"');
        Span<byte> utf8 = stackalloc byte[4];
        for (var i = 0; i < value.Length; i++)
        {
            var c = value[i];
            switch (c)
            {
                case '"':
                    Raw("\\\"");
                    continue;
                case '\\':
                    Raw("\\\\");
                    continue;
                case '\b':
                    Raw("\\b");
                    continue;
                case '\t':
                    Raw("\\t");
                    continue;
                case '\n':
                    Raw("\\n");
                    continue;
                case '\f':
                    Raw("\\f");
                    continue;
                case '\r':
                    Raw("\\r");
                    continue;
            }

            if (c < 0x20 || (char.IsSurrogate(c) && !(char.IsHighSurrogate(c) && i + 1 < value.Length && char.IsLowSurrogate(value[i + 1]))))
            {
                // Control characters, and lone surrogates (which have no UTF-8 form), as \uXXXX.
                Raw("\\u" + ((int)c).ToString("X4", System.Globalization.CultureInfo.InvariantCulture));
                continue;
            }

            var rune = char.IsHighSurrogate(c) ? new System.Text.Rune(c, value[++i]) : new System.Text.Rune(c);
            var length = rune.EncodeToUtf8(utf8);
            _buffer.Write(utf8[..length]);
        }

        _buffer.WriteByte((byte)'"');
        return this;
    }

    public byte[] ToArray() => _buffer.ToArray();
}
