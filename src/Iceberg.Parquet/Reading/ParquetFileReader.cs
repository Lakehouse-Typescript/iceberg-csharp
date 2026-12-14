using System.Buffers.Binary;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Reading;

/// <summary>An open Parquet file: its footer metadata, schema and (for encrypted files) decryption state.</summary>
internal sealed class ParquetFileReader
{
    private static readonly byte[] Magic = "PAR1"u8.ToArray();
    private static readonly byte[] EncryptedMagic = "PARE"u8.ToArray();
    private const int FooterSignatureLength = ModuleCipher.NonceLength + ModuleCipher.TagLength;

    private readonly Dictionary<(int RowGroup, int Column), ColumnMetaData> _resolvedMeta = [];

    private ParquetFileReader(Stream stream, long length, FileMetaData metadata, FileDecryptor? decryptor)
    {
        Stream = stream;
        Length = length;
        Metadata = metadata;
        Decryptor = decryptor;
        Schema = ParquetSchema.FromElements(metadata.Schema);
    }

    public Stream Stream { get; }
    public long Length { get; }
    public FileMetaData Metadata { get; }
    public ParquetSchema Schema { get; }
    public FileDecryptor? Decryptor { get; }

    /// <summary>True when the file uses Parquet modular encryption (either footer mode).</summary>
    public bool IsEncrypted => Decryptor is not null;

    public static ParquetFileReader Open(Stream input, ParquetDecryptionProperties? decryption = null)
    {
        var stream = input;
        if (!stream.CanSeek)
        {
            var copy = new MemoryStream();
            stream.CopyTo(copy);
            copy.Position = 0;
            stream = copy;
        }

        var length = stream.Length;
        if (length < 12)
        {
            throw new ParquetException($"File is too short to be Parquet ({length} bytes)");
        }

        var tail = StreamUtil.ReadAt(stream, length - 8, 8);
        var encryptedFooter = tail.AsSpan(4).SequenceEqual(EncryptedMagic);
        if (!encryptedFooter && !tail.AsSpan(4).SequenceEqual(Magic))
        {
            throw new ParquetException("Not a Parquet file: missing PAR1 footer magic");
        }

        var footerLength = BinaryPrimitives.ReadInt32LittleEndian(tail);
        if (footerLength <= 0 || footerLength > length - 12)
        {
            throw new ParquetException($"Invalid Parquet footer length {footerLength}");
        }

        var footer = StreamUtil.ReadAt(stream, length - 8 - footerLength, footerLength);
        try
        {
            return encryptedFooter
                ? OpenEncryptedFooter(stream, length, footer, decryption)
                : OpenPlaintextFooter(stream, length, footer, decryption);
        }
        catch (ParquetException e) when (e.InnerException is null && e.Message.StartsWith("Unexpected end", StringComparison.Ordinal))
        {
            throw new ParquetException($"Corrupt Parquet footer: {e.Message}", e);
        }
    }

    private static ParquetFileReader OpenEncryptedFooter(Stream stream, long length, byte[] footer, ParquetDecryptionProperties? decryption)
    {
        var reader = new CompactReader(footer);
        var cryptoMeta = FileCryptoMetaData.Read(reader);
        var decryptor = new FileDecryptor(cryptoMeta.Algorithm, decryption, cryptoMeta.KeyMetadata);
        var key = decryptor.FooterKey
            ?? throw new ParquetException("The Parquet footer is encrypted; supply the footer key (ReadOptions.Encryption or ParquetDecryptionProperties)");
        decryptor.CheckAad();
        var plain = decryptor.Crypto.Decrypt(key, footer.AsSpan(reader.Position), ModuleType.Footer);
        var metadata = FileMetaData.Read(new CompactReader(plain));
        return new ParquetFileReader(stream, length, metadata, decryptor);
    }

    private static ParquetFileReader OpenPlaintextFooter(Stream stream, long length, byte[] footer, ParquetDecryptionProperties? decryption)
    {
        var reader = new CompactReader(footer);
        var metadata = FileMetaData.Read(reader);
        if (metadata.EncryptionAlgorithm is not { } algorithm)
        {
            return new ParquetFileReader(stream, length, metadata, null);
        }

        // Plaintext footer mode: the footer is followed by its signature (nonce and GCM tag).
        var decryptor = new FileDecryptor(algorithm, decryption, metadata.FooterSigningKeyMetadata);
        var signatureStart = reader.Position;
        if (decryption?.VerifyPlaintextFooter != false && decryptor.FooterKey is { } key)
        {
            decryptor.CheckAad();
            if (footer.Length - signatureStart < FooterSignatureLength)
            {
                throw new ParquetException("Plaintext Parquet footer is missing its signature");
            }

            var nonce = footer.AsSpan(signatureStart, ModuleCipher.NonceLength);
            var tag = footer.AsSpan(signatureStart + ModuleCipher.NonceLength, ModuleCipher.TagLength);
            var expected = ModuleCipher.GcmTag(key, footer.AsSpan(0, signatureStart), decryptor.Crypto.Aad(ModuleType.Footer), nonce);
            if (!tag.SequenceEqual(expected))
            {
                throw new ParquetException("The signature of the plaintext Parquet footer does not match (wrong footer key or tampered file)");
            }
        }

        return new ParquetFileReader(stream, length, metadata, decryptor);
    }

    // ---------------------------------------------------------------- column chunk metadata and keys

    /// <summary>The (decrypted, when needed) metadata of a column chunk; null if it cannot be decrypted.</summary>
    public ColumnMetaData? TryGetColumnMeta(int rowGroup, int column)
    {
        if (_resolvedMeta.TryGetValue((rowGroup, column), out var cached))
        {
            return cached;
        }

        var chunk = Metadata.RowGroups[rowGroup].Columns[column];
        ColumnMetaData? meta = chunk.MetaData;
        if (chunk.CryptoMetaData is not null && chunk.EncryptedColumnMetadata is { } encrypted)
        {
            if (ColumnKey(rowGroup, column) is not { } key)
            {
                return null;
            }

            Decryptor!.CheckAad();
            var plain = Decryptor.Crypto.Decrypt(key, encrypted, ModuleType.ColumnMetaData, rowGroup, column);
            meta = ColumnMetaData.Read(new CompactReader(plain));
        }

        if (meta is not null)
        {
            _resolvedMeta[(rowGroup, column)] = meta;
        }

        return meta;
    }

    public ColumnMetaData GetColumnMeta(int rowGroup, int column) =>
        TryGetColumnMeta(rowGroup, column)
        ?? throw new ParquetException(Metadata.RowGroups[rowGroup].Columns[column].CryptoMetaData is not null
            ? $"No decryption key for encrypted column {Schema.Leaves[column].DottedPath}"
            : $"Column chunk {Schema.Leaves[column].DottedPath} has no metadata");

    /// <summary>The key of an encrypted column chunk; null for plaintext chunks or unknown keys.</summary>
    public byte[]? ColumnKey(int rowGroup, int column)
    {
        var chunk = Metadata.RowGroups[rowGroup].Columns[column];
        if (chunk.CryptoMetaData is not { } crypto || Decryptor is null)
        {
            return null;
        }

        return Decryptor.ColumnKey(crypto, Schema.Leaves[column].DottedPath);
    }

    public bool IsColumnEncrypted(int rowGroup, int column) => Metadata.RowGroups[rowGroup].Columns[column].CryptoMetaData is not null;

    /// <summary>The offset of a row group's first page, for split planning.</summary>
    public long RowGroupStart(int rowGroup)
    {
        var group = Metadata.RowGroups[rowGroup];
        if (group.Columns.Count > 0 && group.Columns[0].FilePath is null && TryGetColumnMeta(rowGroup, 0) is { } meta)
        {
            return meta.StartOffset;
        }

        return group.FileOffset ?? 4;
    }

    // ---------------------------------------------------------------- reading rows

    /// <summary>Reads rows projected to <paramref name="projection"/> (see <see cref="IFileFormat"/>).</summary>
    public IEnumerable<(long Position, Record Row)> Read(Iceberg.Schema projection, ReadOptions options)
    {
        TypeMapping.AssignIds(Schema, options.NameMapping, projection);
        var root = ReaderBuilder.Build(Schema, projection);
        var needed = root.Columns.Distinct().Order().ToArray();
        var splitStart = options.SplitStart;
        var splitEnd = options.SplitLength is { } l ? splitStart + l : long.MaxValue;
        var filter = options.Filter is null ? null : new RowGroupFilter(this, projection, options.Filter);
        return Rows(root, needed, filter, splitStart, splitEnd, options.OpenRelatedFile);
    }

    private IEnumerable<(long Position, Record Row)> Rows(StructReader root, int[] needed, RowGroupFilter? filter, long splitStart, long splitEnd, Func<string, Stream>? openRelated)
    {
        using var files = new FileSources(this, openRelated);
        long rowBase = 0;
        for (var g = 0; g < Metadata.RowGroups.Count; g++)
        {
            var group = Metadata.RowGroups[g];
            var start = RowGroupStart(g);
            if (start >= splitStart && start < splitEnd && group.NumRows > 0 && (filter is null || filter.MightMatch(g, files)))
            {
                if (group.Columns.Count != Schema.Leaves.Count)
                {
                    throw new ParquetException($"Row group has {group.Columns.Count} columns but the schema has {Schema.Leaves.Count}");
                }

                var ranges = filter?.RowRanges(g, files) ?? [(0L, group.NumRows)];
                if (ranges.Count > 0)
                {
                    var paged = ranges.Count != 1 || ranges[0].Start != 0 || ranges[0].End != group.NumRows;
                    var columns = new ColumnIterator?[Schema.Leaves.Count];
                    foreach (var c in needed)
                    {
                        columns[c] = OpenColumn(g, c, files, paged);
                    }

                    var ctx = new ReadContext(columns);
                    foreach (var (from, to) in ranges)
                    {
                        foreach (var c in needed)
                        {
                            columns[c]!.SkipToRow(from);
                        }

                        for (var i = from; i < to; i++)
                        {
                            yield return (rowBase + i, (Record)root.Read(ctx)!);
                        }
                    }
                }
            }

            rowBase += group.NumRows;
        }
    }

    /// <summary>
    /// Where a column chunk ends. parquet-mr before 1.2.9 left the dictionary page header out of the total size
    /// (PARQUET-816), so, as Arrow does, 100 bytes of slack are allowed for its files.
    /// </summary>
    private long ChunkEnd(ColumnMetaData meta, long fileLength)
    {
        if (meta.TotalCompressedSize <= 0)
        {
            return long.MaxValue;
        }

        var end = meta.StartOffset + meta.TotalCompressedSize;
        if (RowGroupFilter.IsParquetMrBefore(Metadata.CreatedBy, 1, 2, 9))
        {
            end += 100;
        }

        return end < meta.StartOffset ? long.MaxValue : Math.Min(end, fileLength);
    }

    public ColumnIterator OpenColumn(int rowGroup, int column, FileSources files, bool useOffsetIndex)
    {
        var chunk = Metadata.RowGroups[rowGroup].Columns[column];
        var meta = GetColumnMeta(rowGroup, column);
        var (stream, length) = files.For(chunk.FilePath);
        var encrypted = chunk.CryptoMetaData is not null;
        byte[]? key = null;
        if (encrypted)
        {
            key = ColumnKey(rowGroup, column) ?? throw new ParquetException($"No decryption key for encrypted column {Schema.Leaves[column].DottedPath}");
            Decryptor!.CheckAad();
        }

        return new ColumnIterator(new ChunkContext
        {
            Stream = stream,
            FileLength = length,
            Leaf = Schema.Leaves[column],
            Meta = meta,
            OffsetIndex = useOffsetIndex ? ReadOffsetIndex(rowGroup, column, files) : null,
            Crypto = encrypted ? Decryptor!.Crypto : null,
            Key = key,
            RowGroup = rowGroup,
            Column = column,
            ChunkEnd = ChunkEnd(meta, length),
        });
    }

    // ---------------------------------------------------------------- page index and bloom filters

    private byte[]? ReadModule(int rowGroup, int column, FileSources files, long? offset, int? length, ModuleType type)
    {
        if (offset is not { } o || length is not { } l || o < 0 || l <= 0)
        {
            return null;
        }

        var (stream, fileLength) = files.For(Metadata.RowGroups[rowGroup].Columns[column].FilePath);
        if (o + l > fileLength)
        {
            return null;
        }

        var bytes = StreamUtil.ReadAt(stream, o, l);
        if (IsColumnEncrypted(rowGroup, column))
        {
            var key = ColumnKey(rowGroup, column);
            if (key is null)
            {
                return null;
            }

            Decryptor!.CheckAad();
            bytes = Decryptor.Crypto.Decrypt(key, bytes, type, rowGroup, column);
        }

        return bytes;
    }

    public OffsetIndex? ReadOffsetIndex(int rowGroup, int column, FileSources files)
    {
        var chunk = Metadata.RowGroups[rowGroup].Columns[column];
        var bytes = ReadModule(rowGroup, column, files, chunk.OffsetIndexOffset, chunk.OffsetIndexLength, ModuleType.OffsetIndex);
        if (bytes is null)
        {
            return null;
        }

        var index = OffsetIndex.Read(new CompactReader(bytes));
        for (var i = 1; i < index.PageLocations.Count; i++)
        {
            if (index.PageLocations[i].FirstRowIndex < index.PageLocations[i - 1].FirstRowIndex)
            {
                return null;
            }
        }

        return index;
    }

    public ColumnIndex? ReadColumnIndex(int rowGroup, int column, FileSources files)
    {
        var chunk = Metadata.RowGroups[rowGroup].Columns[column];
        var bytes = ReadModule(rowGroup, column, files, chunk.ColumnIndexOffset, chunk.ColumnIndexLength, ModuleType.ColumnIndex);
        return bytes is null ? null : ColumnIndex.Read(new CompactReader(bytes));
    }

    public SplitBlockBloomFilter? ReadBloomFilter(int rowGroup, int column, FileSources files)
    {
        var chunk = Metadata.RowGroups[rowGroup].Columns[column];
        var meta = TryGetColumnMeta(rowGroup, column);
        if (meta?.BloomFilterOffset is not { } offset || offset <= 0)
        {
            return null;
        }

        var (stream, fileLength) = files.For(chunk.FilePath);
        BloomFilterHeader header;
        long bitsetOffset;
        int bitsetLength;
        if (IsColumnEncrypted(rowGroup, column))
        {
            var key = ColumnKey(rowGroup, column);
            if (key is null)
            {
                return null;
            }

            Decryptor!.CheckAad();
            var lengthBytes = StreamUtil.ReadAt(stream, offset, ModuleCipher.LengthPrefix);
            var moduleLength = ModuleCipher.LengthPrefix + BinaryPrimitives.ReadInt32LittleEndian(lengthBytes);
            var headerModule = StreamUtil.ReadAt(stream, offset, moduleLength);
            header = BloomFilterHeader.Read(new CompactReader(Decryptor.Crypto.Decrypt(key, headerModule, ModuleType.BloomFilterHeader, rowGroup, column)));
            bitsetOffset = offset + moduleLength;
            bitsetLength = header.NumBytes + ModuleCipher.GcmOverhead;
            if (!(header.IsSplitBlock && header.IsXxHash && header.IsUncompressed) || bitsetOffset + bitsetLength > fileLength)
            {
                return null;
            }

            var bitset = Decryptor.Crypto.Decrypt(key, StreamUtil.ReadAt(stream, bitsetOffset, bitsetLength), ModuleType.BloomFilterBitset, rowGroup, column);
            return SplitBlockBloomFilter.FromBitset(bitset);
        }

        var size = (int)Math.Min(meta.BloomFilterLength is { } l and > 0 ? l : 64, fileLength - offset);
        var first = StreamUtil.ReadAt(stream, offset, Math.Min(size, SplitBlockBloomFilter.LegacyHeaderSize));

        // A Thrift BloomFilterHeader starts with a field header (non-zero type nibble); the pre-release format starts
        // with its little-endian bitset length, a power of two whose low byte has a zero low nibble.
        if (first.Length > 0 && (first[0] & 0x0F) == 0)
        {
            return SplitBlockBloomFilter.LegacyBitsetLength(first) is { } legacyLength
                && offset + SplitBlockBloomFilter.LegacyHeaderSize + legacyLength <= fileLength
                ? SplitBlockBloomFilter.FromLegacy(StreamUtil.ReadAt(stream, offset, SplitBlockBloomFilter.LegacyHeaderSize + legacyLength))
                : null;
        }

        while (true)
        {
            var buffer = StreamUtil.ReadAt(stream, offset, size);
            var reader = new CompactReader(buffer);
            try
            {
                header = BloomFilterHeader.Read(reader);
                bitsetOffset = offset + reader.Position;
                break;
            }
            catch (ParquetException) when (reader.HitEnd && size < fileLength - offset)
            {
                size = (int)Math.Min((long)size * 4, fileLength - offset);
            }
        }

        if (!(header.IsSplitBlock && header.IsXxHash && header.IsUncompressed) || header.NumBytes <= 0 || bitsetOffset + header.NumBytes > fileLength)
        {
            return null;
        }

        return SplitBlockBloomFilter.FromBitset(StreamUtil.ReadAt(stream, bitsetOffset, header.NumBytes));
    }
}

/// <summary>Streams of the file being read and of files its column chunks reference (opened on demand).</summary>
internal sealed class FileSources(ParquetFileReader file, Func<string, Stream>? openRelated) : IDisposable
{
    private readonly Dictionary<string, (Stream Stream, long Length)> _related = new(StringComparer.Ordinal);

    public (Stream Stream, long Length) For(string? path)
    {
        if (path is null)
        {
            return (file.Stream, file.Length);
        }

        if (!_related.TryGetValue(path, out var source))
        {
            if (openRelated is null)
            {
                throw new ParquetException($"Column data is stored in another file ({path}); set ReadOptions.OpenRelatedFile to read it");
            }

            var stream = openRelated(path);
            if (!stream.CanSeek)
            {
                var copy = new MemoryStream();
                stream.CopyTo(copy);
                stream.Dispose();
                copy.Position = 0;
                stream = copy;
            }

            source = (stream, stream.Length);
            _related[path] = source;
        }

        return source;
    }

    public void Dispose()
    {
        foreach (var (stream, _) in _related.Values)
        {
            stream.Dispose();
        }

        _related.Clear();
    }
}
