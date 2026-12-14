using System.Buffers.Binary;
using Iceberg.IO;

namespace Iceberg.Puffin;

/// <summary>
/// Reads a Puffin file from a seekable stream: validates the magic, parses the (optionally LZ4-compressed)
/// footer, and reads and decompresses blobs. The file is assumed to occupy the whole stream.
/// </summary>
public sealed class PuffinReader : IDisposable
{
    private readonly Stream _input;
    private readonly bool _leaveOpen;
    private readonly long? _footerSizeHint;
    private PuffinFileMetadata? _metadata;
    private long _footerSize;

    /// <param name="input">A seekable, readable stream holding the file.</param>
    /// <param name="fileSize">The file length, when known (defaults to the stream length).</param>
    /// <param name="footerSize">The total footer size, when known (e.g. from table statistics metadata); it is verified.</param>
    /// <param name="leaveOpen">Keep <paramref name="input"/> open after the reader is disposed.</param>
    public PuffinReader(Stream input, long? fileSize = null, long? footerSize = null, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(input);
        if (!input.CanRead || !input.CanSeek)
        {
            throw new ArgumentException("Puffin files need a readable, seekable stream", nameof(input));
        }

        _input = input;
        _leaveOpen = leaveOpen;
        FileSize = fileSize ?? input.Length;
        _footerSizeHint = footerSize;
    }

    /// <summary>Opens <paramref name="location"/> through <paramref name="io"/>.</summary>
    public static PuffinReader Open(IFileIO io, string location, long? fileSize = null, long? footerSize = null)
    {
        ArgumentNullException.ThrowIfNull(io);
        return new PuffinReader(io.OpenRead(location), fileSize, footerSize);
    }

    /// <summary>Total file length in bytes.</summary>
    public long FileSize { get; }

    /// <summary>Dictionaries for LZ4-compressed footers or blobs that were compressed with one (rare).</summary>
    public Lz4DecompressOptions? Lz4Dictionaries { get; init; }

    /// <summary>Total footer size (magic, payload, size, flags, magic).</summary>
    public long FooterSize
    {
        get
        {
            _ = FileMetadata;
            return _footerSize;
        }
    }

    /// <summary>The parsed footer (read on first access).</summary>
    /// <exception cref="IcebergException">The file is not a valid Puffin file.</exception>
    public PuffinFileMetadata FileMetadata => _metadata ??= ReadFileMetadata();

    /// <summary>Metadata of every blob in the file.</summary>
    public IReadOnlyList<BlobMetadata> Blobs => FileMetadata.Blobs;

    /// <summary>File properties, e.g. <c>created-by</c>.</summary>
    public IReadOnlyDictionary<string, string> Properties => FileMetadata.Properties;

    /// <summary>Reads a blob's stored bytes and decompresses them.</summary>
    public byte[] ReadBlob(BlobMetadata blob)
    {
        ArgumentNullException.ThrowIfNull(blob);
        return PuffinCompression.Decompress(blob.Codec, ReadRawBlob(blob), Lz4Dictionaries);
    }

    /// <summary>Reads a blob's stored (possibly compressed) bytes.</summary>
    public byte[] ReadRawBlob(BlobMetadata blob)
    {
        ArgumentNullException.ThrowIfNull(blob);
        var blobAreaEnd = FileSize - FooterSize;
        if (blob.Offset < PuffinFormat.MagicLength || blob.Length > blobAreaEnd - blob.Offset || blob.Length > Array.MaxLength)
        {
            throw new IcebergException(
                $"Blob {blob.Type} at offset {blob.Offset} with length {blob.Length} lies outside the blob area [4, {blobAreaEnd})");
        }

        return ReadRange(_input, blob.Offset, (int)blob.Length);
    }

    /// <summary>Reads and decompresses the given blobs (all blobs by default) in file order.</summary>
    public IEnumerable<(BlobMetadata Blob, byte[] Data)> ReadAll(IEnumerable<BlobMetadata>? blobs = null)
    {
        foreach (var blob in (blobs ?? Blobs).OrderBy(b => b.Offset))
        {
            yield return (blob, ReadBlob(blob));
        }
    }

    /// <summary>Disposes the stream unless the reader was created with <c>leaveOpen</c>.</summary>
    public void Dispose()
    {
        if (!_leaveOpen)
        {
            _input.Dispose();
        }
    }

    /// <summary>Reads exactly <paramref name="length"/> bytes at <paramref name="offset"/>.</summary>
    internal static byte[] ReadRange(Stream input, long offset, int length)
    {
        var buffer = new byte[length];
        input.Seek(offset, SeekOrigin.Begin);
        try
        {
            input.ReadExactly(buffer);
        }
        catch (EndOfStreamException e)
        {
            throw new IcebergException($"Unexpected end of Puffin file reading {length} bytes at offset {offset}", e);
        }

        return buffer;
    }

    private PuffinFileMetadata ReadFileMetadata()
    {
        const int minimumSize = PuffinFormat.MagicLength + PuffinFormat.FooterOverheadLength;
        if (FileSize < minimumSize)
        {
            throw new IcebergException($"Invalid Puffin file: {FileSize} bytes is smaller than the minimum of {minimumSize}");
        }

        if (!ReadRange(_input, 0, PuffinFormat.MagicLength).AsSpan().SequenceEqual(PuffinFormat.Magic))
        {
            throw new IcebergException("Invalid Puffin file: bad magic at the start of the file");
        }

        var tail = ReadRange(_input, FileSize - PuffinFormat.FooterStructLength, PuffinFormat.FooterStructLength);
        if (!tail.AsSpan(8).SequenceEqual(PuffinFormat.Magic))
        {
            throw new IcebergException("Invalid Puffin file: bad magic at the end of the footer");
        }

        var payloadSize = BinaryPrimitives.ReadInt32LittleEndian(tail);
        var footerSize = (long)payloadSize + PuffinFormat.FooterOverheadLength;
        if (payloadSize < 0 || payloadSize > Array.MaxLength - PuffinFormat.MagicLength || footerSize > FileSize - PuffinFormat.MagicLength)
        {
            throw new IcebergException($"Invalid Puffin file: footer payload size {payloadSize} does not fit a {FileSize}-byte file");
        }

        if (_footerSizeHint is { } hint && hint != footerSize)
        {
            throw new IcebergException($"Invalid Puffin file: footer size is {footerSize} but {hint} was expected");
        }

        var footerStart = FileSize - footerSize;
        var footer = ReadRange(_input, footerStart, (int)footerSize - PuffinFormat.FooterStructLength);
        if (!footer.AsSpan(0, PuffinFormat.MagicLength).SequenceEqual(PuffinFormat.Magic))
        {
            throw new IcebergException("Invalid Puffin file: bad magic at the start of the footer");
        }

        // Only bit 0 of byte 0 is defined; other bits are reserved and ignored on read.
        var compressed = (tail[4] & PuffinFormat.FooterPayloadCompressedFlag) != 0;
        var payload = footer.AsSpan(PuffinFormat.MagicLength);
        var json = compressed ? PuffinCompression.Decompress(PuffinCompressionCodec.Lz4, payload, Lz4Dictionaries) : payload;
        var metadata = PuffinFileMetadata.FromJson(json);
        foreach (var blob in metadata.Blobs)
        {
            if (blob.Offset < PuffinFormat.MagicLength || blob.Length > footerStart - blob.Offset)
            {
                throw new IcebergException(
                    $"Invalid Puffin file: blob {blob.Type} at offset {blob.Offset} with length {blob.Length} overlaps the header or footer");
            }
        }

        _footerSize = footerSize;
        return metadata;
    }
}
