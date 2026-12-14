using System.Buffers.Binary;
using Iceberg.IO;

namespace Iceberg.Puffin;

/// <summary>A blob to add to a Puffin file.</summary>
public sealed class PuffinBlob
{
    /// <summary>Blob type, e.g. <see cref="StandardBlobTypes.ApacheDataSketchesThetaV1"/>.</summary>
    public required string Type { get; init; }

    /// <summary>Field ids the blob was computed for, in order.</summary>
    public IReadOnlyList<int> Fields { get; init; } = [];

    /// <summary>Snapshot the blob was computed from; -1 when unknown (deletion vectors).</summary>
    public long SnapshotId { get; init; } = -1;

    /// <summary>Sequence number of that snapshot; -1 when unknown (deletion vectors).</summary>
    public long SequenceNumber { get; init; } = -1;

    /// <summary>The uncompressed blob bytes.</summary>
    public ReadOnlyMemory<byte> Data { get; init; }

    /// <summary>Codec for this blob; null uses <see cref="PuffinWriterOptions.DefaultBlobCompression"/>.</summary>
    public PuffinCompressionCodec? Compression { get; init; }

    /// <summary>Blob properties (written in enumeration order).</summary>
    public IReadOnlyDictionary<string, string>? Properties { get; init; }
}

/// <summary>Options for <see cref="PuffinWriter"/>.</summary>
public sealed class PuffinWriterOptions
{
    /// <summary>Defaults: uncompressed footer and blobs, <c>created-by</c> = <see cref="PuffinFormat.DefaultCreatedBy"/>.</summary>
    public static PuffinWriterOptions Default { get; } = new();

    /// <summary>Compress the footer payload as an LZ4 frame (sets footer flag bit 0).</summary>
    public bool CompressFooter { get; init; }

    /// <summary>Value of the <c>created-by</c> file property; null omits it.</summary>
    public string? CreatedBy { get; init; } = PuffinFormat.DefaultCreatedBy;

    /// <summary>Additional file properties, written after <c>created-by</c>.</summary>
    public IReadOnlyDictionary<string, string>? Properties { get; init; }

    /// <summary>Codec for blobs that do not specify one.</summary>
    public PuffinCompressionCodec DefaultBlobCompression { get; init; } = PuffinCompressionCodec.None;
}

/// <summary>The outcome of writing a Puffin file.</summary>
/// <param name="FileSize">Total bytes written.</param>
/// <param name="FooterSize">Size of the whole footer (magic, payload, size, flags, magic).</param>
/// <param name="Blobs">Metadata of every written blob, in file order.</param>
/// <param name="Properties">The file properties written to the footer.</param>
public sealed record PuffinWriteResult(
    long FileSize,
    long FooterSize,
    IReadOnlyList<BlobMetadata> Blobs,
    IReadOnlyDictionary<string, string> Properties)
{
    /// <summary>Describes the file as a table-metadata <c>statistics</c> entry (blob offsets and codecs are not part of it).</summary>
    public Iceberg.StatisticsFile ToStatisticsFile(long snapshotId, string path) =>
        new(snapshotId, path, FileSize, FooterSize,
            Blobs.Select(b => new Iceberg.BlobMetadata(b.Type, b.SnapshotId, b.SequenceNumber, b.Fields) { Properties = b.Properties }).ToList());
}

/// <summary>
/// Writes a Puffin file to a stream: the header magic, then each blob as it is added, then the footer on
/// <see cref="Finish"/> (or <see cref="Dispose"/>). Offsets are relative to the stream position at construction.
/// </summary>
public sealed class PuffinWriter : IDisposable
{
    private readonly Stream _output;
    private readonly bool _leaveOpen;
    private readonly PuffinWriterOptions _options;
    private readonly List<BlobMetadata> _blobs = [];
    private PuffinWriteResult? _result;
    private bool _disposed;

    /// <param name="output">Destination; need not be seekable.</param>
    /// <param name="options">Footer compression, file properties and the default blob codec.</param>
    /// <param name="leaveOpen">Keep <paramref name="output"/> open after the writer is disposed.</param>
    public PuffinWriter(Stream output, PuffinWriterOptions? options = null, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(output);
        if (!output.CanWrite)
        {
            throw new ArgumentException("The output stream is not writable", nameof(output));
        }

        _output = output;
        _options = options ?? PuffinWriterOptions.Default;
        _leaveOpen = leaveOpen;
        _output.Write(PuffinFormat.Magic);
        Position = PuffinFormat.MagicLength;
    }

    /// <summary>Creates <paramref name="location"/> through <paramref name="io"/> and writes to it.</summary>
    public static PuffinWriter Create(IFileIO io, string location, PuffinWriterOptions? options = null, bool overwrite = false)
    {
        ArgumentNullException.ThrowIfNull(io);
        return new PuffinWriter(io.Create(location, overwrite), options);
    }

    /// <summary>Bytes written so far (the offset the next blob will get).</summary>
    public long Position { get; private set; }

    /// <summary>Metadata of the blobs written so far.</summary>
    public IReadOnlyList<BlobMetadata> WrittenBlobs => _blobs;

    /// <summary>True once the footer has been written.</summary>
    public bool IsFinished => _result is not null;

    /// <summary>Compresses (if requested) and appends a blob; returns its metadata including offset and stored length.</summary>
    public BlobMetadata Write(PuffinBlob blob)
    {
        ArgumentNullException.ThrowIfNull(blob);
        return Write(blob.Type, blob.Data.Span, blob.Fields, blob.SnapshotId, blob.SequenceNumber,
            blob.Compression ?? _options.DefaultBlobCompression, blob.Properties);
    }

    /// <summary>Compresses (if requested) and appends a blob; returns its metadata including offset and stored length.</summary>
    /// <param name="type">Blob type.</param>
    /// <param name="data">Uncompressed blob bytes.</param>
    /// <param name="fields">Field ids the blob was computed for.</param>
    /// <param name="snapshotId">Snapshot id, or -1 when unknown.</param>
    /// <param name="sequenceNumber">Sequence number, or -1 when unknown.</param>
    /// <param name="compression">Blob codec.</param>
    /// <param name="properties">Blob properties.</param>
    public BlobMetadata Write(
        string type,
        ReadOnlySpan<byte> data,
        IReadOnlyList<int> fields,
        long snapshotId,
        long sequenceNumber,
        PuffinCompressionCodec compression = PuffinCompressionCodec.None,
        IReadOnlyDictionary<string, string>? properties = null)
    {
        ArgumentNullException.ThrowIfNull(type);
        ArgumentNullException.ThrowIfNull(fields);
        EnsureWritable();
        var stored = compression == PuffinCompressionCodec.None ? data : PuffinCompression.Compress(compression, data);
        var metadata = new BlobMetadata(type, fields, snapshotId, sequenceNumber, Position, stored.Length,
            PuffinCompression.ToName(compression), properties);
        _output.Write(stored);
        Position += stored.Length;
        _blobs.Add(metadata);
        return metadata;
    }

    /// <summary>Writes the footer and flushes the stream. Calling it again returns the same result.</summary>
    public PuffinWriteResult Finish()
    {
        if (_result is not null)
        {
            return _result;
        }

        ObjectDisposedException.ThrowIf(_disposed, this);
        var properties = new List<KeyValuePair<string, string>>();
        if (_options.CreatedBy is not null)
        {
            properties.Add(new(PuffinFormat.CreatedByProperty, _options.CreatedBy));
        }

        if (_options.Properties is not null)
        {
            properties.AddRange(_options.Properties.Where(p => p.Key != PuffinFormat.CreatedByProperty || _options.CreatedBy is null));
        }

        var metadata = new PuffinFileMetadata(_blobs, BlobMetadata.Copy(properties));
        var payload = metadata.ToJsonUtf8();
        if (_options.CompressFooter)
        {
            payload = PuffinCompression.Compress(PuffinCompressionCodec.Lz4, payload);
        }

        var footerStart = Position;
        Span<byte> tail = stackalloc byte[PuffinFormat.FooterStructLength];
        BinaryPrimitives.WriteInt32LittleEndian(tail, payload.Length);
        BinaryPrimitives.WriteInt32LittleEndian(tail[4..], _options.CompressFooter ? PuffinFormat.FooterPayloadCompressedFlag : 0);
        PuffinFormat.Magic.CopyTo(tail[8..]);
        _output.Write(PuffinFormat.Magic);
        _output.Write(payload);
        _output.Write(tail);
        _output.Flush();
        Position += PuffinFormat.FooterOverheadLength + payload.Length;
        _result = new PuffinWriteResult(Position, Position - footerStart, _blobs.ToArray(), metadata.Properties);
        return _result;
    }

    /// <summary>Writes the footer if <see cref="Finish"/> was not called, then releases the stream.</summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        try
        {
            Finish();
        }
        finally
        {
            _disposed = true;
            if (!_leaveOpen)
            {
                _output.Dispose();
            }
        }
    }

    private void EnsureWritable()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_result is not null)
        {
            throw new InvalidOperationException("The Puffin footer has already been written");
        }
    }
}
