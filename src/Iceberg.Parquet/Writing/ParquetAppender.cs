using System.Globalization;
using Iceberg.Data;
using Iceberg.Parquet.Encodings;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Writing;

/// <summary>
/// Writes Iceberg rows to a Parquet file (data page v1), buffering one row group in memory. Page indexes,
/// bloom filters, and the footer follow the last row group. With encryption, every module is encrypted as
/// Parquet modular encryption specifies.
/// </summary>
internal sealed class ParquetAppender : IFileAppender
{
    public const string CreatedBy = "iceberg-csharp version 0.1.0 (build iceberg-parquet)";
    private const long DefaultRowGroupSize = 128L * 1024 * 1024;
    private const long DefaultPageSize = 1024L * 1024;
    private const long DefaultDictionarySize = 2L * 1024 * 1024;
    private const int DefaultPageRowLimit = 20_000;
    private const int DefaultBloomFilterMaxBytes = 1024 * 1024;
    private const double DefaultBloomFilterFpp = 0.01;
    private const int DefaultVariantBufferSize = 100;
    private const int AadFileUniqueLength = 8;
    private static readonly byte[] Magic = "PAR1"u8.ToArray();
    private static readonly byte[] EncryptedMagic = "PARE"u8.ToArray();

    private readonly Stream _output;
    private readonly Schema _schema;
    private readonly IReadOnlyDictionary<string, string> _properties;
    private readonly WriterSettings _settings;
    private readonly ParquetEncryptionProperties? _encryption;
    private readonly FileCrypto? _crypto;
    private readonly byte[]? _aadFileUnique;
    private readonly List<ColumnWriter> _columns = [];
    private ColumnWriter[] _columnArray = [];
    private readonly MetricsCollector _metrics;
    private readonly List<RowGroup> _rowGroups = [];
    private readonly List<List<ChunkExtras>> _extras = [];
    private readonly List<long> _splitOffsets = [];
    private readonly Dictionary<int, long> _columnSizes = [];
    private readonly int _variantBufferSize;
    private ParquetSchema? _fileSchema;
    private FieldWriter? _root;
    private List<Record>? _pending;
    private long _position;
    private long _rowGroupRows;
    private long _totalRows;
    private long _rowsSinceSizeCheck;
    private bool _closed;
    private bool _failed;
    private Metrics? _result;

    private sealed record ChunkExtras(OffsetIndex OffsetIndex, ColumnIndex? ColumnIndex, byte[]? BloomFilter, ColumnEncryption? Encryption);

    public ParquetAppender(Stream output, Schema schema, WriteOptions options, ParquetEncryptionProperties? encryption)
    {
        _output = output;
        _schema = schema;
        _properties = options.Properties;
        _settings = Settings(options.Properties);
        _metrics = new MetricsCollector(schema, options.Metrics);
        _encryption = encryption;
        if (encryption is not null)
        {
            ModuleCipher.CheckKey(encryption.FooterKey);
            foreach (var columnKey in encryption.ColumnKeys?.Values ?? [])
            {
                ModuleCipher.CheckKey(columnKey.Key);
            }

            _aadFileUnique = encryption.RandomBytes(AadFileUniqueLength);
            _crypto = new FileCrypto(encryption.Cipher == ParquetCipher.AesGcmCtrV1, [.. encryption.AadPrefix ?? [], .. _aadFileUnique]);
        }

        _variantBufferSize = Math.Max(1, ParseInt(ParquetFormat.VariantInferenceBufferSizeProperty, DefaultVariantBufferSize));
        var shred = _properties.TryGetValue(ParquetFormat.ShredVariantsProperty, out var s) && bool.TryParse(s, out var b) && b;
        if (shred && schema.Columns.Any(c => c.Type.TypeId == TypeId.Variant))
        {
            _pending = [];
        }
        else
        {
            Build(null);
        }

        Write(encryption is { PlaintextFooter: false } ? EncryptedMagic : Magic);
    }

    private int ParseInt(string key, int fallback) =>
        _properties.TryGetValue(key, out var v) && int.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out var i) ? i : fallback;

    private static WriterSettings Settings(IReadOnlyDictionary<string, string> properties)
    {
        long Long(string key, long fallback) =>
            properties.TryGetValue(key, out var v) && long.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l) && l > 0 ? l : fallback;

        var codec = properties.TryGetValue(ParquetFormat.CompressionCodecProperty, out var name) ? Codecs.FromName(name) : CompressionCodecKind.Zstd;
        var level = properties.TryGetValue(ParquetFormat.CompressionLevelProperty, out var lv)
            && int.TryParse(lv, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) ? parsed : -1;
        var pageIndex = !properties.TryGetValue(ParquetFormat.PageIndexEnabledProperty, out var pi) || !bool.TryParse(pi, out var enabled) || enabled;
        return new WriterSettings(
            codec,
            level,
            Long(ParquetFormat.RowGroupSizeProperty, DefaultRowGroupSize),
            Long(ParquetFormat.PageSizeProperty, DefaultPageSize),
            properties.TryGetValue(ParquetFormat.DictSizeProperty, out var ds) && long.TryParse(ds, NumberStyles.Integer, CultureInfo.InvariantCulture, out var dsv) && dsv >= 0 ? dsv : DefaultDictionarySize,
            (int)Math.Min(int.MaxValue, Long(ParquetFormat.PageRowLimitProperty, DefaultPageRowLimit)),
            pageIndex,
            (int)Math.Min(int.MaxValue, Long(ParquetFormat.BloomFilterMaxBytesProperty, DefaultBloomFilterMaxBytes)));
    }

    /// <summary>Creates the file schema and column writers (once the shredding schema, if any, is known).</summary>
    private void Build(IReadOnlyDictionary<int, ShredType>? shredding)
    {
        _fileSchema = TypeMapping.ToParquet(_schema, shredding);
        _root = WriterBuilder.Build(_schema, _fileSchema, _settings, _columns);
        _columnArray = [.. _columns];
        var alpVectorSize = ParseInt(ParquetFormat.AlpVectorSizeProperty, 1 << Alp.DefaultLogVectorSize);
        if (alpVectorSize is < 1 << Alp.MinLogVectorSize or > 1 << Alp.MaxLogVectorSize || (alpVectorSize & (alpVectorSize - 1)) != 0)
        {
            throw new ValidationException($"{ParquetFormat.AlpVectorSizeProperty} must be a power of two from 8 to 32768: {alpVectorSize}");
        }

        foreach (var column in _columns)
        {
            var leaf = column.Leaf;
            var columnName = leaf.AssignedId is { } fid ? _schema.FindColumnName(fid) : null;
            var floatEncoding = (columnName is not null && _properties.TryGetValue(ParquetFormat.FloatEncodingProperty + ".column." + columnName, out var perColumn)
                ? perColumn
                : _properties.GetValueOrDefault(ParquetFormat.FloatEncodingProperty))?.Trim().ToLowerInvariant();
            if (floatEncoding == "alp")
            {
                column.EnableAlp(System.Numerics.BitOperations.Log2((uint)alpVectorSize));
            }
            else if (floatEncoding is not (null or "" or "plain" or "dictionary"))
            {
                throw new ValidationException($"Unknown {ParquetFormat.FloatEncodingProperty}: {floatEncoding}");
            }

            if (_encryption is not null)
            {
                var path = leaf.DottedPath;
                byte[]? key = _encryption.ColumnKeys is null ? _encryption.FooterKey
                    : _encryption.ColumnKeys.TryGetValue(path, out var columnKey) ? columnKey.Key : null;
                if (key is not null)
                {
                    column.Encryption = new ColumnEncryption(_crypto!, key, _encryption.RandomBytes);
                }
            }

            if (leaf.AssignedId is { } id && _schema.FindColumnName(id) is { } name
                && _properties.TryGetValue(ParquetFormat.BloomFilterEnabledPrefix + name, out var enabled) && bool.TryParse(enabled, out var on) && on)
            {
                column.BloomFpp = _properties.TryGetValue(ParquetFormat.BloomFilterFppPrefix + name, out var fpp)
                    && double.TryParse(fpp, NumberStyles.Float, CultureInfo.InvariantCulture, out var f) ? f : DefaultBloomFilterFpp;
                if (column.BloomFpp is not (> 0 and < 1))
                {
                    throw new ValidationException($"Invalid bloom filter FPP for column {name}: {column.BloomFpp}");
                }

                if (_properties.TryGetValue("write.parquet.bloom-filter-ndv.column." + name, out var ndv)
                    && long.TryParse(ndv, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n > 0)
                {
                    column.BloomNdv = n;
                }
            }
        }

        if (_encryption?.ColumnKeys is { } keys)
        {
            foreach (var path in keys.Keys)
            {
                if (_fileSchema.Leaves.All(l => l.DottedPath != path))
                {
                    throw new ValidationException($"Encryption key given for unknown column {path}");
                }
            }
        }
    }

    public long Length => _closed ? _position : _position + BufferedBytes();

    public Metrics Metrics => _result ?? throw new InvalidOperationException("Metrics are available after the appender is closed");

    public IReadOnlyList<long>? SplitOffsets => _splitOffsets;

    public void Add(Record row)
    {
        ArgumentNullException.ThrowIfNull(row);
        if (_closed)
        {
            throw new InvalidOperationException("Cannot add rows to a closed appender");
        }

        if (_failed)
        {
            throw new InvalidOperationException("The appender failed while writing an earlier row");
        }

        // Validation and conversion happen before any column is touched, so a rejected row leaves no trace.
        row = RowNormalizer.Normalize(_schema.AsStruct, row);
        if (_pending is not null)
        {
            _metrics.Add(row);
            _pending.Add(row);
            if (_pending.Count >= _variantBufferSize)
            {
                FlushPending();
            }

            return;
        }

        try
        {
            WriteRow(row);
            _metrics.Add(row);
        }
        catch
        {
            // Columns may hold part of the row: the file can no longer be completed.
            _failed = true;
            throw;
        }
    }

    /// <summary>Infers the shredding schema from the buffered rows, then writes them.</summary>
    private void FlushPending()
    {
        var rows = _pending!;
        _pending = null;
        var shredding = new Dictionary<int, ShredType>();
        for (var i = 0; i < _schema.Columns.Count; i++)
        {
            var field = _schema.Columns[i];
            if (field.Type.TypeId != TypeId.Variant)
            {
                continue;
            }

            var index = i;
            var values = rows.Select(r => r[index]).OfType<Variant>().Select(v => v.Root);
            if (VariantShreddingAnalyzer.Analyze(values) is { } shred)
            {
                shredding[field.Id] = shred;
            }
        }

        Build(shredding);
        try
        {
            foreach (var row in rows)
            {
                WriteRow(row);
            }
        }
        catch
        {
            _failed = true;
            throw;
        }
    }

    private void WriteRow(Record row)
    {
        _root!.Write(row, 0, 0);
        _rowGroupRows++;
        _totalRows++;

        var columns = _columnArray;
        var pageSize = _settings.PageSize;
        var pageRowLimit = _settings.PageRowLimit;
        foreach (var c in columns)
        {
            if (c.PageBytes >= pageSize || c.PageTriples >= pageRowLimit)
            {
                c.FlushPage();
            }
        }

        // Checking the buffered size costs a pass over the columns; do it every few rows on wide schemas.
        if (++_rowsSinceSizeCheck >= 16 || columns.Length <= 64)
        {
            _rowsSinceSizeCheck = 0;
            if (BufferedBytes() >= _settings.RowGroupSize)
            {
                FlushRowGroup();
            }
        }
    }

    private long BufferedBytes()
    {
        long total = 0;
        foreach (var c in _columnArray)
        {
            total += c.ChunkBytes + c.PageBytes;
        }

        return total;
    }

    private void FlushRowGroup()
    {
        if (_rowGroupRows == 0)
        {
            return;
        }

        var ordinal = _rowGroups.Count;
        var group = new RowGroup { NumRows = _rowGroupRows, Ordinal = (short)Math.Min(short.MaxValue, ordinal) };
        var extras = new List<ChunkExtras>(_columns.Count);
        var groupStart = _position;
        long totalUncompressed = 0;
        long totalCompressed = 0;
        foreach (var column in _columns)
        {
            var pages = column.FinishChunk();
            var chunkStart = _position;
            long? dictionaryOffset = null;
            long compressed = 0;
            long uncompressed = 0;
            if (pages.DictionaryPage is not null)
            {
                dictionaryOffset = _position;
                Write(pages.DictionaryPage);
                compressed += pages.DictionaryPage.Length;
                uncompressed += pages.DictionaryPageUncompressed;
            }

            var dataOffset = _position;
            _output.Write(pages.DataPages.Span);
            _position += pages.DataPages.Length;
            compressed += pages.DataPages.Length;
            uncompressed += pages.DataPagesUncompressed;

            var leaf = column.Leaf;
            group.Columns.Add(new ColumnChunk
            {
                FileOffset = chunkStart,
                MetaData = new ColumnMetaData
                {
                    Type = leaf.PhysicalType,
                    Encodings = pages.Encodings,
                    PathInSchema = [.. leaf.Path],
                    Codec = _settings.Codec,
                    NumValues = pages.NumValues,
                    TotalUncompressedSize = uncompressed,
                    TotalCompressedSize = compressed,
                    DataPageOffset = dataOffset,
                    DictionaryPageOffset = dictionaryOffset,
                    Statistics = pages.Statistics,
                },
            });
            var offsetIndex = new OffsetIndex
            {
                PageLocations = pages.Pages.Select(p => new PageLocation(dataOffset + p.RelativeOffset, p.Size, p.FirstRow)).ToList(),
            };
            extras.Add(new ChunkExtras(offsetIndex, pages.ColumnIndex, pages.BloomFilterBitset, column.Encryption));
            totalUncompressed += uncompressed;
            totalCompressed += compressed;
            if (column.MetricsFieldId is { } id)
            {
                _columnSizes[id] = _columnSizes.GetValueOrDefault(id) + compressed;
            }
        }

        group.TotalByteSize = totalUncompressed;
        group.TotalCompressedSize = totalCompressed;
        group.FileOffset = groupStart;
        _rowGroups.Add(group);
        _extras.Add(extras);
        _splitOffsets.Add(groupStart);
        _rowGroupRows = 0;
        foreach (var column in _columns)
        {
            column.RowGroupOrdinal = _rowGroups.Count;
        }
    }

    public void Close()
    {
        if (_closed)
        {
            return;
        }

        if (_failed)
        {
            throw new InvalidOperationException("Cannot close an appender that failed while writing a row");
        }

        if (_pending is not null)
        {
            FlushPending();
        }

        FlushRowGroup();
        WriteIndexesAndBloomFilters();
        EncryptColumnMetadata();
        WriteFooter();
        _output.Flush();
        _closed = true;
        _result = _metrics.Build(_columnSizes);
    }

    private void WriteIndexesAndBloomFilters()
    {
        if (_settings.PageIndex)
        {
            ForEachChunk((g, c, chunk, extras) =>
            {
                if (extras.ColumnIndex is { } index)
                {
                    var bytes = Encrypt(extras, index.Serialize(), ModuleType.ColumnIndex, g, c);
                    chunk.ColumnIndexOffset = _position;
                    chunk.ColumnIndexLength = bytes.Length;
                    Write(bytes);
                }
            });
            ForEachChunk((g, c, chunk, extras) =>
            {
                var bytes = Encrypt(extras, extras.OffsetIndex.Serialize(), ModuleType.OffsetIndex, g, c);
                chunk.OffsetIndexOffset = _position;
                chunk.OffsetIndexLength = bytes.Length;
                Write(bytes);
            });
        }

        ForEachChunk((g, c, chunk, extras) =>
        {
            if (extras.BloomFilter is not { } bitset)
            {
                return;
            }

            var header = Encrypt(extras, new BloomFilterHeader { NumBytes = bitset.Length }.Serialize(), ModuleType.BloomFilterHeader, g, c);
            var body = Encrypt(extras, bitset, ModuleType.BloomFilterBitset, g, c);
            chunk.MetaData!.BloomFilterOffset = _position;
            chunk.MetaData.BloomFilterLength = header.Length + body.Length;
            Write(header);
            Write(body);
        });
    }

    private static byte[] Encrypt(ChunkExtras extras, byte[] plaintext, ModuleType type, int rowGroup, int column) =>
        extras.Encryption is { } enc ? enc.EncryptGcm(plaintext, type, rowGroup, column) : plaintext;

    private void ForEachChunk(Action<int, int, ColumnChunk, ChunkExtras> action)
    {
        for (var g = 0; g < _rowGroups.Count; g++)
        {
            for (var c = 0; c < _rowGroups[g].Columns.Count; c++)
            {
                action(g, c, _rowGroups[g].Columns[c], _extras[g][c]);
            }
        }
    }

    /// <summary>
    /// Marks encrypted chunks and, where the footer alone does not protect it (plaintext footer or column keys),
    /// encrypts their metadata; plaintext footers keep a copy without statistics for legacy readers.
    /// </summary>
    private void EncryptColumnMetadata()
    {
        if (_encryption is null)
        {
            return;
        }

        ForEachChunk((g, c, chunk, extras) =>
        {
            if (extras.Encryption is not { } enc)
            {
                return;
            }

            var leaf = _fileSchema!.Leaves[c];
            var uniform = _encryption.ColumnKeys is null;
            chunk.CryptoMetaData = uniform
                ? new ColumnCryptoMetaData { WithFooterKey = true }
                : new ColumnCryptoMetaData { PathInSchema = [.. leaf.Path], KeyMetadata = _encryption.ColumnKeys![leaf.DottedPath].KeyMetadata };
            if (_encryption.PlaintextFooter || !uniform)
            {
                var meta = chunk.MetaData!;
                chunk.EncryptedColumnMetadata = enc.EncryptGcm(meta.Serialize(), ModuleType.ColumnMetaData, g, c);
                if (_encryption.PlaintextFooter)
                {
                    var stripped = meta.Clone();
                    stripped.Statistics = null;
                    chunk.MetaData = stripped;
                }
                else
                {
                    chunk.MetaData = null;
                }
            }
        });
    }

    private void WriteFooter()
    {
        var metadata = new FileMetaData
        {
            Version = 2,
            Schema = ParquetSchema.Flatten(_fileSchema!.Root),
            NumRows = _totalRows,
            RowGroups = _rowGroups,
            KeyValueMetadata = [new KeyValue { Key = ParquetFormat.IcebergSchemaKey, Value = _schema.ToJson() }],
            CreatedBy = CreatedBy,
            ColumnOrderCount = _fileSchema.Leaves.Count,
        };

        byte[] footer;
        var magic = Magic;
        if (_encryption is null)
        {
            footer = metadata.Serialize();
        }
        else
        {
            var algorithm = new EncryptionAlgorithm
            {
                IsCtr = _crypto!.Ctr,
                AadPrefix = _encryption.StoreAadPrefix ? _encryption.AadPrefix : null,
                AadFileUnique = _aadFileUnique,
                SupplyAadPrefix = _encryption.AadPrefix is not null && !_encryption.StoreAadPrefix,
            };
            var footerAad = _crypto.Aad(ModuleType.Footer);
            if (_encryption.PlaintextFooter)
            {
                metadata.EncryptionAlgorithm = algorithm;
                metadata.FooterSigningKeyMetadata = _encryption.FooterKeyMetadata;
                var plain = metadata.Serialize();
                var nonce = _encryption.RandomBytes(ModuleCipher.NonceLength);
                var tag = ModuleCipher.GcmTag(_encryption.FooterKey, plain, footerAad, nonce);
                footer = [.. plain, .. nonce, .. tag];
            }
            else
            {
                var crypto = new FileCryptoMetaData { Algorithm = algorithm, KeyMetadata = _encryption.FooterKeyMetadata }.Serialize();
                var encrypted = ModuleCipher.EncryptGcm(_encryption.FooterKey, metadata.Serialize(), footerAad, _encryption.RandomBytes(ModuleCipher.NonceLength));
                footer = [.. crypto, .. encrypted];
                magic = EncryptedMagic;
            }
        }

        Write(footer);
        var length = new byte[4];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(length, footer.Length);
        Write(length);
        Write(magic);
    }

    private void Write(byte[] bytes)
    {
        _output.Write(bytes);
        _position += bytes.Length;
    }

    public void Dispose()
    {
        if (!_closed && !_failed)
        {
            Close();
        }
    }
}
