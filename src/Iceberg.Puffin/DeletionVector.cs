using System.Buffers.Binary;
using System.Globalization;
using Iceberg.IO;
using Iceberg.Manifests;

namespace Iceberg.Puffin;

/// <summary>
/// The <c>deletion-vector-v1</c> blob: a 4-byte big-endian length of magic + bitmap, the magic
/// <c>D1 D3 39 64</c>, the Roaring 64-bit portable bitmap of deleted positions, and a 4-byte big-endian CRC-32
/// of magic + bitmap.
/// </summary>
public static class DeletionVector
{
    /// <summary>Field id of the reserved <c>_pos</c> metadata column, recorded as the blob's input field.</summary>
    public const int RowPositionFieldId = int.MaxValue - 2;

    /// <summary>The 4-byte deletion vector magic.</summary>
    public static ReadOnlySpan<byte> Magic => [0xD1, 0xD3, 0x39, 0x64];

    private const int LengthSize = 4;
    private const int CrcSize = 4;

    /// <summary>
    /// Serializes <paramref name="positions"/> as a <c>deletion-vector-v1</c> blob, byte-identical with Iceberg Java's
    /// <c>BitmapPositionDeleteIndex.serialize()</c>: the bitmap is run-length encoded in place first (as Java does) and
    /// written with a bucket for every key up to the largest.
    /// </summary>
    public static byte[] Serialize(RoaringPositionBitmap positions)
    {
        ArgumentNullException.ThrowIfNull(positions);
        positions.RunLengthEncode();
        var bitmapSize = positions.SerializedSizeInBytes();
        var dataLength = Magic.Length + bitmapSize;
        if (dataLength > Array.MaxLength - LengthSize - CrcSize)
        {
            throw new InvalidOperationException($"A deletion vector of {bitmapSize} bytes is too large to serialize");
        }

        var blob = new byte[LengthSize + dataLength + CrcSize];
        BinaryPrimitives.WriteInt32BigEndian(blob, (int)dataLength);
        Magic.CopyTo(blob.AsSpan(LengthSize));
        positions.Serialize(blob.AsSpan(LengthSize + Magic.Length, (int)bitmapSize));
        var crc = Crc32.Compute(blob.AsSpan(LengthSize, (int)dataLength));
        BinaryPrimitives.WriteUInt32BigEndian(blob.AsSpan(LengthSize + (int)dataLength), crc);
        return blob;
    }

    /// <summary>Parses a <c>deletion-vector-v1</c> blob, verifying its length, magic and CRC.</summary>
    /// <param name="blob">The complete blob (as referenced by <c>content_offset</c>/<c>content_size_in_bytes</c>).</param>
    /// <param name="expectedCardinality">When given (the manifest's <c>record_count</c>), the bitmap must hold exactly this many positions.</param>
    /// <exception cref="IcebergException">The blob is malformed.</exception>
    public static RoaringPositionBitmap Deserialize(ReadOnlySpan<byte> blob, long? expectedCardinality = null)
    {
        if (blob.Length < LengthSize + Magic.Length + CrcSize)
        {
            throw Invalid($"blob of {blob.Length} bytes is too short");
        }

        var dataLength = BinaryPrimitives.ReadInt32BigEndian(blob);
        if (dataLength != blob.Length - LengthSize - CrcSize)
        {
            throw Invalid($"bitmap data length {dataLength} does not match the blob length {blob.Length}");
        }

        var data = blob.Slice(LengthSize, dataLength);
        if (!data[..Magic.Length].SequenceEqual(Magic))
        {
            throw Invalid($"bad magic {Convert.ToHexString(data[..Magic.Length])}");
        }

        var expectedCrc = BinaryPrimitives.ReadUInt32BigEndian(blob[(LengthSize + dataLength)..]);
        var actualCrc = Crc32.Compute(data);
        if (expectedCrc != actualCrc)
        {
            throw Invalid($"CRC mismatch (stored {expectedCrc:X8}, computed {actualCrc:X8})");
        }

        var bitmap = RoaringPositionBitmap.Deserialize(data[Magic.Length..]);
        if (expectedCardinality is { } expected && bitmap.Cardinality != expected)
        {
            throw Invalid($"cardinality {bitmap.Cardinality} does not match the expected {expected}");
        }

        return bitmap;
    }

    /// <summary>Reads the deletion vector at <paramref name="contentOffset"/> of a Puffin file.</summary>
    /// <param name="puffinFile">A seekable stream over the whole Puffin file.</param>
    /// <param name="contentOffset">The manifest entry's <c>content_offset</c>.</param>
    /// <param name="contentSizeInBytes">The manifest entry's <c>content_size_in_bytes</c>.</param>
    /// <param name="expectedCardinality">The manifest entry's <c>record_count</c>, verified when given.</param>
    public static RoaringPositionBitmap Read(Stream puffinFile, long contentOffset, long contentSizeInBytes, long? expectedCardinality = null)
    {
        ArgumentNullException.ThrowIfNull(puffinFile);
        ArgumentOutOfRangeException.ThrowIfNegative(contentOffset);
        ArgumentOutOfRangeException.ThrowIfNegative(contentSizeInBytes);
        if (contentSizeInBytes > Array.MaxLength)
        {
            throw Invalid($"content size {contentSizeInBytes} is too large");
        }

        return Deserialize(PuffinReader.ReadRange(puffinFile, contentOffset, (int)contentSizeInBytes), expectedCardinality);
    }

    /// <summary>Reads the deletion vector described by a delete manifest entry.</summary>
    /// <exception cref="ArgumentException">The entry is not a deletion vector or lacks its content offset or size.</exception>
    public static RoaringPositionBitmap Read(IFileIO io, DataFile deletionVector)
    {
        ArgumentNullException.ThrowIfNull(io);
        ArgumentNullException.ThrowIfNull(deletionVector);
        if (!deletionVector.IsDeletionVector)
        {
            throw new ArgumentException($"{deletionVector.FilePath} is not a deletion vector", nameof(deletionVector));
        }

        if (deletionVector.ContentOffset is not { } offset || deletionVector.ContentSizeInBytes is not { } size)
        {
            throw new ArgumentException($"Deletion vector in {deletionVector.FilePath} has no content offset or size", nameof(deletionVector));
        }

        using var stream = io.OpenRead(deletionVector.FilePath);
        return Read(stream, offset, size, deletionVector.RecordCount);
    }

    /// <summary>Builds the Puffin blob for the deletion vector of one data file.</summary>
    public static PuffinBlob ToBlob(string referencedDataFile, RoaringPositionBitmap positions)
    {
        ArgumentNullException.ThrowIfNull(referencedDataFile);
        ArgumentNullException.ThrowIfNull(positions);
        return new PuffinBlob
        {
            Type = StandardBlobTypes.DeletionVectorV1,
            Fields = [RowPositionFieldId],
            SnapshotId = -1,
            SequenceNumber = -1,
            Data = Serialize(positions),
            Compression = PuffinCompressionCodec.None,
            Properties = new OrderedDictionary<string, string>
            {
                [StandardBlobTypes.ReferencedDataFileProperty] = referencedDataFile,
                [StandardBlobTypes.CardinalityProperty] = positions.Cardinality.ToString(CultureInfo.InvariantCulture),
            },
        };
    }

    private static IcebergException Invalid(string message) => new("Invalid deletion vector: " + message);
}

/// <summary>
/// Where a deletion vector was written: everything needed for its delete-manifest <c>data_file</c> entry
/// (content = position deletes, file_format = PUFFIN).
/// </summary>
public sealed record DeletionVectorFile
{
    /// <summary>Location of the Puffin file (the entry's <c>file_path</c>).</summary>
    public required string Location { get; init; }

    /// <summary>The data file whose rows the vector deletes (<c>referenced_data_file</c>).</summary>
    public required string ReferencedDataFile { get; init; }

    /// <summary>Offset of the blob in the Puffin file (<c>content_offset</c>).</summary>
    public required long ContentOffset { get; init; }

    /// <summary>Length of the blob (<c>content_size_in_bytes</c>).</summary>
    public required long ContentSizeInBytes { get; init; }

    /// <summary>Number of deleted positions (<c>record_count</c>).</summary>
    public required long Cardinality { get; init; }

    /// <summary>Size of the whole Puffin file (<c>file_size_in_bytes</c>).</summary>
    public required long FileSizeInBytes { get; init; }

    /// <summary>The manifest <c>file_format</c>: <c>PUFFIN</c>.</summary>
    public string FileFormat => "PUFFIN";

    /// <summary>The manifest <c>content</c>: position deletes.</summary>
    public FileContent Content => FileContent.PositionDeletes;

    /// <summary>Builds the delete-manifest entry for this vector.</summary>
    /// <param name="specId">Partition spec id of the referenced data file.</param>
    /// <param name="partition">Partition tuple of the referenced data file (empty when unpartitioned).</param>
    public DataFile ToDataFile(int specId, PartitionData? partition = null) => new()
    {
        Content = FileContent.PositionDeletes,
        FilePath = Location,
        FileFormat = FileFormat,
        SpecId = specId,
        Partition = partition ?? PartitionData.Empty,
        RecordCount = Cardinality,
        FileSizeInBytes = FileSizeInBytes,
        ReferencedDataFile = ReferencedDataFile,
        ContentOffset = ContentOffset,
        ContentSizeInBytes = ContentSizeInBytes,
    };
}

/// <summary>
/// Collects deleted positions per data file and writes one deletion vector per data file into a single Puffin
/// file (blob type <c>deletion-vector-v1</c>, snapshot id and sequence number -1, properties
/// <c>referenced-data-file</c> and <c>cardinality</c>). Vectors are written in the order their data files were
/// first seen; data files without deletes get no vector.
/// </summary>
public sealed class DeletionVectorWriter : IDisposable
{
    private readonly OrderedDictionary<string, RoaringPositionBitmap> _vectors = new(StringComparer.Ordinal);
    private readonly Func<Stream> _openOutput;
    private readonly bool _leaveOpen;
    private readonly bool _skipWhenEmpty;
    private readonly PuffinWriterOptions _options;
    private IReadOnlyList<DeletionVectorFile>? _result;

    /// <summary>Writes to <paramref name="output"/> on <see cref="Close"/> (a valid, blob-less file even without deletes).</summary>
    /// <param name="output">The Puffin file stream.</param>
    /// <param name="location">Location recorded as each vector's <c>file_path</c>.</param>
    /// <param name="options">Puffin options (created-by, file properties); blob compression is ignored.</param>
    /// <param name="leaveOpen">Keep <paramref name="output"/> open after closing.</param>
    public DeletionVectorWriter(Stream output, string location, PuffinWriterOptions? options = null, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(location);
        _openOutput = () => output;
        Location = location;
        _options = options ?? PuffinWriterOptions.Default;
        _leaveOpen = leaveOpen;
    }

    private DeletionVectorWriter(Func<Stream> openOutput, string location, PuffinWriterOptions? options)
    {
        _openOutput = openOutput;
        Location = location;
        _options = options ?? PuffinWriterOptions.Default;
        _skipWhenEmpty = true;
    }

    /// <summary>Creates a writer for <paramref name="location"/>; the file is only created on <see cref="Close"/>, and only if there are deletes.</summary>
    public static DeletionVectorWriter Create(IFileIO io, string location, PuffinWriterOptions? options = null, bool overwrite = false)
    {
        ArgumentNullException.ThrowIfNull(io);
        ArgumentNullException.ThrowIfNull(location);
        return new DeletionVectorWriter(() => io.Create(location, overwrite), location, options);
    }

    /// <summary>Location of the Puffin file.</summary>
    public string Location { get; }

    /// <summary>The written vectors, once <see cref="Close"/> has run.</summary>
    public IReadOnlyList<DeletionVectorFile>? Result => _result;

    /// <summary>Marks the row at <paramref name="position"/> of <paramref name="referencedDataFile"/> deleted.</summary>
    public void Delete(string referencedDataFile, long position) => Vector(referencedDataFile).Add(position);

    /// <summary>Marks rows [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) deleted.</summary>
    public void DeleteRange(string referencedDataFile, long startInclusive, long endExclusive) =>
        Vector(referencedDataFile).AddRange(startInclusive, endExclusive);

    /// <summary>
    /// Merges <paramref name="positions"/> into the vector of <paramref name="referencedDataFile"/>, e.g. a previous
    /// deletion vector or position deletes that the new vector must replace.
    /// </summary>
    public void Delete(string referencedDataFile, RoaringPositionBitmap positions)
    {
        ArgumentNullException.ThrowIfNull(positions);
        Vector(referencedDataFile).Or(positions);
    }

    /// <summary>Writes every vector and the footer; returns one entry per data file. Idempotent.</summary>
    public IReadOnlyList<DeletionVectorFile> Close()
    {
        if (_result is not null)
        {
            return _result;
        }

        var pending = _vectors.Where(v => !v.Value.IsEmpty).ToList();
        if (pending.Count == 0 && _skipWhenEmpty)
        {
            return _result = [];
        }

        var options = new PuffinWriterOptions
        {
            CompressFooter = _options.CompressFooter,
            CreatedBy = _options.CreatedBy,
            Properties = _options.Properties,
            DefaultBlobCompression = PuffinCompressionCodec.None,
        };
        PuffinWriteResult written;
        using (var writer = new PuffinWriter(_openOutput(), options, _leaveOpen))
        {
            foreach (var (dataFile, positions) in pending)
            {
                writer.Write(DeletionVector.ToBlob(dataFile, positions));
            }

            written = writer.Finish();
        }

        var files = new List<DeletionVectorFile>(pending.Count);
        for (var i = 0; i < pending.Count; i++)
        {
            var blob = written.Blobs[i];
            files.Add(new DeletionVectorFile
            {
                Location = Location,
                ReferencedDataFile = pending[i].Key,
                ContentOffset = blob.Offset,
                ContentSizeInBytes = blob.Length,
                Cardinality = pending[i].Value.Cardinality,
                FileSizeInBytes = written.FileSize,
            });
        }

        return _result = files;
    }

    /// <summary>Calls <see cref="Close"/> if it has not run yet.</summary>
    public void Dispose() => Close();

    private RoaringPositionBitmap Vector(string referencedDataFile)
    {
        ArgumentNullException.ThrowIfNull(referencedDataFile);
        if (_result is not null)
        {
            throw new InvalidOperationException("The deletion vector writer is closed");
        }

        if (!_vectors.TryGetValue(referencedDataFile, out var vector))
        {
            vector = new RoaringPositionBitmap();
            _vectors.Add(referencedDataFile, vector);
        }

        return vector;
    }
}
