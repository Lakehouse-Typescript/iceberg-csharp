using System.Runtime.InteropServices;
using Iceberg.Parquet.Encodings;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;

namespace Iceberg.Parquet.Writing;

internal sealed record WriterSettings(
    CompressionCodecKind Codec,
    int CompressionLevel,
    long RowGroupSize,
    long PageSize,
    long DictionarySize,
    int PageRowLimit,
    bool PageIndex,
    int BloomFilterMaxBytes);

/// <summary>A growable list of ints with span access.</summary>
internal sealed class IntList
{
    private int[] _items = new int[64];

    public int Count { get; private set; }

    public ReadOnlySpan<int> Span => _items.AsSpan(0, Count);

    public void Add(int value)
    {
        if (Count == _items.Length)
        {
            Array.Resize(ref _items, _items.Length * 2);
        }

        _items[Count++] = value;
    }

    public void Clear() => Count = 0;
}

/// <summary>Physical-type specific encoding, comparison and dictionary support for column writers.</summary>
internal abstract class PhysicalCodec<T>
    where T : notnull
{
    public abstract IEqualityComparer<T>? DictionaryComparer { get; }

    public abstract int PlainSize(T value);

    public abstract void EncodePlain(ByteBuffer output, ReadOnlySpan<T> values);

    /// <summary>Order used for min/max statistics (the column's type-defined order).</summary>
    public abstract int Compare(T a, T b);

    /// <summary>Values excluded from min/max (NaN).</summary>
    public virtual bool ExcludeFromStats(T value) => false;

    /// <summary>The PLAIN encoding of a single statistics value (without a length prefix).</summary>
    public abstract byte[] StatBytes(T value, bool isMin);

    /// <summary>The bloom filter hash (xxHash64 of the PLAIN encoding); null when the type has no bloom filters.</summary>
    public virtual ulong? Hash(T value) => null;

    /// <summary>Shortens a page bound for the column index (byte arrays only).</summary>
    public virtual T TruncateBound(T value, bool isMin) => value;
}

internal sealed class BooleanCodec : PhysicalCodec<bool>
{
    public static readonly BooleanCodec Instance = new();

    public override IEqualityComparer<bool>? DictionaryComparer => null;
    public override int PlainSize(bool value) => 1;

    public override void EncodePlain(ByteBuffer output, ReadOnlySpan<bool> values)
    {
        var bytes = output.Reserve((values.Length + 7) / 8);
        bytes.Clear();
        for (var i = 0; i < values.Length; i++)
        {
            if (values[i])
            {
                bytes[i >> 3] |= (byte)(1 << (i & 7));
            }
        }
    }

    public override int Compare(bool a, bool b) => a.CompareTo(b);
    public override byte[] StatBytes(bool value, bool isMin) => [value ? (byte)1 : (byte)0];
}

internal sealed class Int32Codec : PhysicalCodec<int>
{
    public static readonly Int32Codec Instance = new();

    public override IEqualityComparer<int>? DictionaryComparer => EqualityComparer<int>.Default;
    public override int PlainSize(int value) => 4;
    public override void EncodePlain(ByteBuffer output, ReadOnlySpan<int> values) => output.Write(MemoryMarshal.AsBytes(values));
    public override int Compare(int a, int b) => a.CompareTo(b);
    public override byte[] StatBytes(int value, bool isMin) => BitConverter.GetBytes(value);

    public override ulong? Hash(int value)
    {
        Span<byte> b = stackalloc byte[4];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(b, value);
        return XxHash64.Hash(b);
    }
}

internal sealed class Int64Codec : PhysicalCodec<long>
{
    public static readonly Int64Codec Instance = new();

    public override IEqualityComparer<long>? DictionaryComparer => EqualityComparer<long>.Default;
    public override int PlainSize(long value) => 8;
    public override void EncodePlain(ByteBuffer output, ReadOnlySpan<long> values) => output.Write(MemoryMarshal.AsBytes(values));
    public override int Compare(long a, long b) => a.CompareTo(b);
    public override byte[] StatBytes(long value, bool isMin) => BitConverter.GetBytes(value);

    public override ulong? Hash(long value)
    {
        Span<byte> b = stackalloc byte[8];
        System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(b, value);
        return XxHash64.Hash(b);
    }
}

internal sealed class FloatCodec : PhysicalCodec<float>
{
    public static readonly FloatCodec Instance = new();

    public override IEqualityComparer<float>? DictionaryComparer => BitwiseComparer.Instance;
    public override int PlainSize(float value) => 4;
    public override void EncodePlain(ByteBuffer output, ReadOnlySpan<float> values) => output.Write(MemoryMarshal.AsBytes(values));

    public override int Compare(float a, float b)
    {
        var c = a.CompareTo(b);
        return c != 0 ? c : float.IsNegative(b).CompareTo(float.IsNegative(a));
    }

    public override bool ExcludeFromStats(float value) => float.IsNaN(value);

    // Parquet: a zero min is written as -0.0 and a zero max as +0.0.
    public override byte[] StatBytes(float value, bool isMin) =>
        BitConverter.GetBytes(value == 0 ? (isMin ? -0.0f : 0.0f) : value);

    public override ulong? Hash(float value) => XxHash64.Hash(BitConverter.GetBytes(value));

    private sealed class BitwiseComparer : IEqualityComparer<float>
    {
        public static readonly BitwiseComparer Instance = new();
        public bool Equals(float x, float y) => BitConverter.SingleToInt32Bits(x) == BitConverter.SingleToInt32Bits(y);
        public int GetHashCode(float obj) => BitConverter.SingleToInt32Bits(obj);
    }
}

internal sealed class DoubleCodec : PhysicalCodec<double>
{
    public static readonly DoubleCodec Instance = new();

    public override IEqualityComparer<double>? DictionaryComparer => BitwiseComparer.Instance;
    public override int PlainSize(double value) => 8;
    public override void EncodePlain(ByteBuffer output, ReadOnlySpan<double> values) => output.Write(MemoryMarshal.AsBytes(values));

    public override int Compare(double a, double b)
    {
        var c = a.CompareTo(b);
        return c != 0 ? c : double.IsNegative(b).CompareTo(double.IsNegative(a));
    }

    public override bool ExcludeFromStats(double value) => double.IsNaN(value);

    public override byte[] StatBytes(double value, bool isMin) =>
        BitConverter.GetBytes(value == 0 ? (isMin ? -0.0 : 0.0) : value);

    public override ulong? Hash(double value) => XxHash64.Hash(BitConverter.GetBytes(value));

    private sealed class BitwiseComparer : IEqualityComparer<double>
    {
        public static readonly BitwiseComparer Instance = new();
        public bool Equals(double x, double y) => BitConverter.DoubleToInt64Bits(x) == BitConverter.DoubleToInt64Bits(y);
        public int GetHashCode(double obj) => BitConverter.DoubleToInt64Bits(obj).GetHashCode();
    }
}

/// <summary>BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY values.</summary>
internal sealed class BinaryCodec(bool fixedLength, bool signedOrder, bool utf8 = false) : PhysicalCodec<byte[]>
{
    /// <summary>Column index bounds of variable-length values are truncated to this many bytes (as parquet-mr does).</summary>
    public const int ColumnIndexTruncateLength = 64;

    public override IEqualityComparer<byte[]>? DictionaryComparer => ByteArrayComparer.Instance;

    public override int PlainSize(byte[] value) => fixedLength ? value.Length : 4 + value.Length;

    public override void EncodePlain(ByteBuffer output, ReadOnlySpan<byte[]> values)
    {
        foreach (var v in values)
        {
            if (!fixedLength)
            {
                output.WriteInt32(v.Length);
            }

            output.Write(v);
        }
    }

    public override int Compare(byte[] a, byte[] b)
    {
        if (signedOrder && a.Length > 0 && b.Length > 0)
        {
            // Two's complement big-endian (decimals): the sign decides first.
            var na = (a[0] & 0x80) != 0;
            var nb = (b[0] & 0x80) != 0;
            if (na != nb)
            {
                return na ? -1 : 1;
            }
        }

        return a.AsSpan().SequenceCompareTo(b);
    }

    public override byte[] StatBytes(byte[] value, bool isMin) => value;

    public override ulong? Hash(byte[] value) => XxHash64.Hash(value);

    public override byte[] TruncateBound(byte[] value, bool isMin)
    {
        if (fixedLength || value.Length <= ColumnIndexTruncateLength)
        {
            return value;
        }

        var length = ColumnIndexTruncateLength;
        if (utf8)
        {
            // Never cut inside a UTF-8 sequence.
            while (length > 0 && (value[length] & 0xC0) == 0x80)
            {
                length--;
            }
        }

        if (isMin)
        {
            return value[..length];
        }

        // The upper bound must stay >= the value: increment the last byte (or code point) that can be.
        var prefix = value[..length];
        if (utf8)
        {
            var text = System.Text.Encoding.UTF8.GetString(prefix);
            var runes = text.EnumerateRunes().ToList();
            for (var i = runes.Count - 1; i >= 0; i--)
            {
                var next = runes[i].Value + 1;
                if (next is >= 0xD800 and <= 0xDFFF)
                {
                    next = 0xE000;
                }

                if (next <= 0x10FFFF)
                {
                    var sb = new System.Text.StringBuilder();
                    foreach (var r in runes.Take(i))
                    {
                        sb.Append(r.ToString());
                    }

                    sb.Append(new System.Text.Rune(next).ToString());
                    return System.Text.Encoding.UTF8.GetBytes(sb.ToString());
                }
            }

            return value;
        }

        for (var i = prefix.Length - 1; i >= 0; i--)
        {
            if (prefix[i] != 0xFF)
            {
                prefix[i]++;
                return prefix[..(i + 1)];
            }
        }

        return value;
    }

    private sealed class ByteArrayComparer : IEqualityComparer<byte[]>
    {
        public static readonly ByteArrayComparer Instance = new();

        public bool Equals(byte[]? x, byte[]? y) => x is not null && y is not null ? x.AsSpan().SequenceEqual(y) : x is null && y is null;

        public int GetHashCode(byte[] obj)
        {
            var hash = new HashCode();
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }
}


/// <summary>Encryption of one column's modules (page headers and bodies).</summary>
internal sealed record ColumnEncryption(FileCrypto Crypto, byte[] Key, Func<int, byte[]> RandomBytes)
{
    public byte[] EncryptGcm(ReadOnlySpan<byte> plaintext, ModuleType type, int rowGroup, int column, int page = -1) =>
        ModuleCipher.EncryptGcm(Key, plaintext, Crypto.Aad(type, rowGroup, column, page), RandomBytes(ModuleCipher.NonceLength));

    public byte[] EncryptPage(ReadOnlySpan<byte> plaintext, ModuleType type, int rowGroup, int column, int page = -1) =>
        Crypto.Ctr
            ? ModuleCipher.EncryptCtr(Key, plaintext, RandomBytes(ModuleCipher.NonceLength))
            : EncryptGcm(plaintext, type, rowGroup, column, page);

    public int PageOverhead => Crypto.Ctr ? ModuleCipher.CtrOverhead : ModuleCipher.GcmOverhead;
}

/// <summary>Location (relative to the first data page) and first row of a data page.</summary>
internal sealed record PageEntry(long RelativeOffset, int Size, long FirstRow);

/// <summary>
/// Column chunk results handed to the file writer. <see cref="DataPages"/> is a view of the column writer's page
/// buffer: it must be consumed before values are added to that column again.
/// </summary>
internal sealed record ChunkPages(
    byte[]? DictionaryPage,
    long DictionaryPageUncompressed,
    ReadOnlyMemory<byte> DataPages,
    long DataPagesUncompressed,
    long NumValues,
    List<ParquetEncoding> Encodings,
    Statistics? Statistics,
    List<PageEntry> Pages,
    ColumnIndex? ColumnIndex,
    byte[]? BloomFilterBitset);

/// <summary>Buffers one leaf column's levels and values, encoding them into (compressed, encrypted) pages.</summary>
internal abstract class ColumnWriter
{
    protected ColumnWriter(SchemaNode leaf, int? metricsFieldId, WriterSettings settings)
    {
        Leaf = leaf;
        MetricsFieldId = metricsFieldId;
        Settings = settings;
    }

    public SchemaNode Leaf { get; }
    public int? MetricsFieldId { get; }
    protected WriterSettings Settings { get; }

    /// <summary>Position of the column in the file schema (for encryption AADs).</summary>
    public int ColumnOrdinal => Leaf.ColumnIndex;

    /// <summary>Ordinal of the row group being written (for encryption AADs).</summary>
    public int RowGroupOrdinal { get; set; }

    /// <summary>Encryption of this column's pages; null for plaintext columns.</summary>
    public ColumnEncryption? Encryption { get; set; }

    /// <summary>Bloom filter false-positive probability; null when the column has no bloom filter.</summary>
    public double? BloomFpp { get; set; }

    /// <summary>Expected number of distinct values (sizes the bloom filter instead of the observed count).</summary>
    public long? BloomNdv { get; set; }

    /// <summary>Encodes FLOAT/DOUBLE pages with ALP (and turns dictionary encoding off); false for other types.</summary>
    public virtual bool EnableAlp(int logVectorSize) => false;

    /// <summary>Finished (compressed) pages of the current chunk.</summary>
    private protected readonly ByteBuffer Pages = new(1024);

    /// <summary>Triples buffered in the current page.</summary>
    private protected int Triples;

    /// <summary>PLAIN size of the values buffered in the current page.</summary>
    private protected long PageValueBytes;

    /// <summary>PLAIN size of the current chunk's dictionary entries.</summary>
    private protected long DictionaryBytes;

    /// <summary>Whether the current page is (still) dictionary-encoded.</summary>
    private protected bool DictionaryMode;

    /// <summary>Dictionary-encoded pages finished in the current chunk.</summary>
    private protected int DictionaryPages;

    /// <summary>Triples buffered in the current page.</summary>
    public int PageTriples => Triples;

    /// <summary>Estimated raw size of the current page.</summary>
    public long PageBytes => PageValueBytes + (Triples / 4);

    /// <summary>Compressed bytes of finished pages in the current chunk, plus the dictionary.</summary>
    public long ChunkBytes => Pages.Length + (DictionaryMode || DictionaryPages > 0 ? DictionaryBytes : 0);

    public abstract void AddNull(int repetitionLevel, int definitionLevel);

    public abstract void FlushPage();

    public abstract ChunkPages FinishChunk();
}

internal sealed class ColumnWriter<T> : ColumnWriter
    where T : notnull
{
    private const int MaxStatBytes = 4096;

    private readonly PhysicalCodec<T> _codec;
    private readonly bool _collectStats;
    private readonly bool _hasRepetition;
    private readonly bool _hasDefinition;
    private readonly IntList _reps = new();
    private readonly IntList _defs = new();
    private readonly List<T> _values = [];
    private readonly IntList _indices = new();
    private readonly ByteBuffer _scratch = new(1024);
    private readonly HashSet<ParquetEncoding> _encodings = [];
    private readonly List<PageEntry> _pageEntries = [];
    private readonly int _fixedPlainSize;
    private long _uncompressedTotal;
    private long _numValues;
    private long _chunkRows;
    private long _pageFirstRow;

    // Dictionary state for the current chunk.
    private Dictionary<T, int>? _dictionary;
    private readonly List<T> _entries = [];
    private bool _firstPage = true;

    // The page in which each dictionary entry was last counted in the page statistics.
    private int[] _entryPage = new int[64];
    private int _pageStamp = 1;

    // Statistics for the current chunk and page.
    private long _nullCount;
    private bool _hasMinMax;
    private T _min = default!;
    private T _max = default!;
    private long _pageNulls;
    private bool _pageHasMinMax;
    private T _pageMin = default!;
    private T _pageMax = default!;
    private bool _chunkHasNaN;
    private readonly List<(bool NullPage, T Min, T Max, long Nulls)> _pageStats = [];

    // Bloom filter hashes of the current chunk.
    private readonly HashSet<ulong> _bloomHashes = [];

    // ALP encoding of FLOAT/DOUBLE pages, when enabled.
    private AlpEncoder? _alp;

    public ColumnWriter(SchemaNode leaf, int? metricsFieldId, WriterSettings settings, PhysicalCodec<T> codec, bool collectStats)
        : base(leaf, metricsFieldId, settings)
    {
        _codec = codec;
        _collectStats = collectStats;
        _hasRepetition = leaf.MaxRep > 0;
        _hasDefinition = leaf.MaxDef > 0;
        _fixedPlainSize = typeof(T) == typeof(int) || typeof(T) == typeof(float) ? 4
            : typeof(T) == typeof(long) || typeof(T) == typeof(double) ? 8
            : 0;
        ResetChunk();
    }

    /// <summary>Changes whenever a new chunk (and so a new dictionary) starts.</summary>
    public int ChunkOrdinal { get; private set; }

    public override bool EnableAlp(int logVectorSize)
    {
        if (typeof(T) != typeof(float) && typeof(T) != typeof(double))
        {
            return false;
        }

        _alp = new AlpEncoder(typeof(T) == typeof(float), logVectorSize);
        DictionaryMode = false;
        return true;
    }

    /// <summary>Adds a value and returns its index in the chunk's dictionary, or -1 when the page is not dictionary-encoded.</summary>
    public int Add(int repetitionLevel, int definitionLevel, T value)
    {
        AddLevels(repetitionLevel, definitionLevel);
        _values.Add(value);
        var size = _fixedPlainSize != 0 ? _fixedPlainSize : _codec.PlainSize(value);
        PageValueBytes += size;

        var index = -1;
        if (DictionaryMode)
        {
            if (!_dictionary!.TryGetValue(value, out index))
            {
                if (DictionaryBytes + size > Settings.DictionarySize)
                {
                    // Too many distinct values: this page and the rest of the chunk fall back to PLAIN.
                    DictionaryMode = false;
                    index = -1;
                }
                else
                {
                    index = _entries.Count;
                    _dictionary.Add(value, index);
                    _entries.Add(value);
                    DictionaryBytes += size;
                    if (index == _entryPage.Length)
                    {
                        Array.Resize(ref _entryPage, index * 2);
                    }

                    _entryPage[index] = 0;
                }
            }

            if (DictionaryMode)
            {
                _indices.Add(index);
            }
        }

        if (BloomFpp is not null && _codec.Hash(value) is { } hash)
        {
            _bloomHashes.Add(hash);
        }

        if (_collectStats)
        {
            UpdateStatistics(value, index);
        }

        return index;
    }

    /// <summary>
    /// Adds the value of an existing dictionary entry (one returned by <see cref="Add"/> for the current
    /// <see cref="ChunkOrdinal"/>). Returns false, having added nothing, when the page is no longer dictionary-encoded.
    /// </summary>
    public bool TryAddEntry(int repetitionLevel, int definitionLevel, int index)
    {
        if (!DictionaryMode || (uint)index >= (uint)_entries.Count)
        {
            return false;
        }

        var value = _entries[index];
        AddLevels(repetitionLevel, definitionLevel);
        _values.Add(value);
        PageValueBytes += _fixedPlainSize != 0 ? _fixedPlainSize : _codec.PlainSize(value);
        _indices.Add(index);

        // The entry's bloom filter hash was recorded when it joined the dictionary.
        if (_collectStats)
        {
            UpdateStatistics(value, index);
        }

        return true;
    }

    /// <summary>
    /// Folds a value into the page's min/max; chunk statistics are derived from the pages when they are flushed.
    /// A dictionary entry is only compared the first time it appears in a page.
    /// </summary>
    private void UpdateStatistics(T value, int dictionaryIndex)
    {
        if (dictionaryIndex >= 0)
        {
            if (_entryPage[dictionaryIndex] == _pageStamp)
            {
                return;
            }

            _entryPage[dictionaryIndex] = _pageStamp;
        }

        if (_codec.ExcludeFromStats(value))
        {
            _chunkHasNaN = true;
            return;
        }

        if (!_pageHasMinMax)
        {
            _pageMin = _pageMax = value;
            _pageHasMinMax = true;
        }
        else
        {
            if (_codec.Compare(value, _pageMin) < 0)
            {
                _pageMin = value;
            }

            if (_codec.Compare(value, _pageMax) > 0)
            {
                _pageMax = value;
            }
        }
    }

    public override void AddNull(int repetitionLevel, int definitionLevel)
    {
        AddLevels(repetitionLevel, definitionLevel);
        _nullCount++;
        _pageNulls++;
    }

    private void AddLevels(int repetitionLevel, int definitionLevel)
    {
        if (repetitionLevel == 0)
        {
            if (Triples == 0)
            {
                _pageFirstRow = _chunkRows;
            }

            _chunkRows++;
        }

        if (_hasRepetition)
        {
            _reps.Add(repetitionLevel);
        }

        if (_hasDefinition)
        {
            _defs.Add(definitionLevel);
        }

        Triples++;
    }

    public override void FlushPage()
    {
        if (Triples == 0)
        {
            return;
        }

        var body = _scratch;
        body.Clear();
        if (Leaf.MaxRep > 0)
        {
            WriteLevels(body, _reps.Span, Leaf.MaxRep);
        }

        if (Leaf.MaxDef > 0)
        {
            WriteLevels(body, _defs.Span, Leaf.MaxDef);
        }

        var values = CollectionsMarshal.AsSpan(_values);
        if (DictionaryMode && _firstPage)
        {
            // Keep the dictionary only if it pays for itself on the first page.
            var bitWidth = Math.Max(1, RleBitPacked.BitWidth(_entries.Count - 1));
            var encoded = 1 + (((long)values.Length * bitWidth) + 7) / 8;
            if (encoded + DictionaryBytes >= PageValueBytes)
            {
                DictionaryMode = false;
            }
        }

        _firstPage = false;
        ParquetEncoding encoding;
        if (DictionaryMode && _indices.Count == values.Length)
        {
            var bitWidth = RleBitPacked.BitWidth(_entries.Count - 1);
            body.WriteByte((byte)bitWidth);
            RleBitPacked.Encode(_indices.Span, bitWidth, body);
            encoding = ParquetEncoding.RleDictionary;
            DictionaryPages++;
        }
        else if (_alp is not null)
        {
            body.Write(_values is List<float> floats
                ? _alp.EncodePage(CollectionsMarshal.AsSpan(floats))
                : _alp.EncodePage(CollectionsMarshal.AsSpan((List<double>)(object)_values)));
            encoding = ParquetEncoding.Alp;
        }
        else
        {
            DictionaryMode = false;
            _codec.EncodePlain(body, values);
            encoding = ParquetEncoding.Plain;
        }

        _encodings.Add(encoding);
        if (Leaf.MaxDef > 0 || Leaf.MaxRep > 0)
        {
            _encodings.Add(ParquetEncoding.Rle);
        }

        var ordinal = _pageEntries.Count;
        var compressed = Codecs.Compress(Settings.Codec, body.Span, Settings.CompressionLevel);
        if (Encryption is { } enc)
        {
            compressed = enc.EncryptPage(compressed, ModuleType.DataPage, RowGroupOrdinal, ColumnOrdinal, ordinal);
        }

        var header = new PageHeader
        {
            Type = PageType.DataPage,
            UncompressedPageSize = body.Length,
            CompressedPageSize = compressed.Length,
            DataPage = new DataPageHeader
            {
                NumValues = Triples,
                Encoding = encoding,
                DefinitionLevelEncoding = ParquetEncoding.Rle,
                RepetitionLevelEncoding = ParquetEncoding.Rle,
            },
        }.Serialize();
        if (Encryption is { } enc2)
        {
            header = enc2.EncryptGcm(header, ModuleType.DataPageHeader, RowGroupOrdinal, ColumnOrdinal, ordinal);
        }

        _pageEntries.Add(new PageEntry(Pages.Length, header.Length + compressed.Length, _pageFirstRow));
        Pages.Write(header);
        Pages.Write(compressed);
        _uncompressedTotal += header.Length + body.Length;
        _numValues += Triples;
        _pageStats.Add((values.Length == 0, _pageMin, _pageMax, _pageNulls));

        // The chunk's min/max are those of its pages (the earliest page wins ties, as the earliest value would).
        if (_pageHasMinMax)
        {
            if (!_hasMinMax)
            {
                _min = _pageMin;
                _max = _pageMax;
                _hasMinMax = true;
            }
            else
            {
                if (_codec.Compare(_pageMin, _min) < 0)
                {
                    _min = _pageMin;
                }

                if (_codec.Compare(_pageMax, _max) > 0)
                {
                    _max = _pageMax;
                }
            }
        }

        _reps.Clear();
        _defs.Clear();
        _values.Clear();
        _indices.Clear();
        Triples = 0;
        PageValueBytes = 0;
        _pageNulls = 0;
        _pageHasMinMax = false;
        _pageMin = _pageMax = default!;
        _pageStamp++;
    }

    private static void WriteLevels(ByteBuffer output, ReadOnlySpan<int> levels, int maxLevel)
    {
        var lengthPosition = output.Length;
        output.WriteInt32(0);
        RleBitPacked.Encode(levels, RleBitPacked.BitWidth(maxLevel), output);
        output.PatchInt32(lengthPosition, output.Length - lengthPosition - 4);
    }

    public override ChunkPages FinishChunk()
    {
        FlushPage();
        byte[]? dictionaryPage = null;
        long dictionaryUncompressed = 0;
        if (DictionaryPages > 0)
        {
            var body = new ByteBuffer((int)Math.Min(int.MaxValue, DictionaryBytes + 16));
            _codec.EncodePlain(body, CollectionsMarshal.AsSpan(_entries));
            var compressed = Codecs.Compress(Settings.Codec, body.Span, Settings.CompressionLevel);
            if (Encryption is { } enc)
            {
                compressed = enc.EncryptPage(compressed, ModuleType.DictionaryPage, RowGroupOrdinal, ColumnOrdinal);
            }

            var header = new PageHeader
            {
                Type = PageType.DictionaryPage,
                UncompressedPageSize = body.Length,
                CompressedPageSize = compressed.Length,
                DictionaryPage = new DictionaryPageHeader { NumValues = _entries.Count, Encoding = ParquetEncoding.Plain },
            }.Serialize();
            if (Encryption is { } enc2)
            {
                header = enc2.EncryptGcm(header, ModuleType.DictionaryPageHeader, RowGroupOrdinal, ColumnOrdinal);
            }

            dictionaryPage = [.. header, .. compressed];
            dictionaryUncompressed = header.Length + body.Length;
            _encodings.Add(ParquetEncoding.Plain);
        }

        Statistics? stats = null;
        if (_collectStats)
        {
            stats = new Statistics { NullCount = _nullCount };
            if (_hasMinMax)
            {
                var min = _codec.StatBytes(_min, isMin: true);
                var max = _codec.StatBytes(_max, isMin: false);
                if (min.Length <= MaxStatBytes && max.Length <= MaxStatBytes)
                {
                    stats.MinValue = min;
                    stats.MaxValue = max;
                    stats.IsMinValueExact = true;
                    stats.IsMaxValueExact = true;
                }
            }
        }

        byte[]? bloom = null;
        if (BloomFpp is { } fpp && _bloomHashes.Count > 0)
        {
            var filter = new SplitBlockBloomFilter(SplitBlockBloomFilter.OptimalBytes(BloomNdv ?? _bloomHashes.Count, fpp, Settings.BloomFilterMaxBytes));
            foreach (var h in _bloomHashes)
            {
                filter.Insert(h);
            }

            bloom = filter.ToBitset();
        }

        var encodings = _encodings.Count == 0 ? [ParquetEncoding.Plain] : _encodings.OrderBy(e => (int)e).ToList();
        var result = new ChunkPages(dictionaryPage, dictionaryUncompressed, Pages.Memory, _uncompressedTotal, _numValues, encodings, stats,
            [.. _pageEntries], BuildColumnIndex(), bloom);
        ResetChunk();
        return result;
    }

    /// <summary>
    /// The column index of the chunk's pages; none when statistics are not collected, or (as parquet-mr does)
    /// when floating-point values include NaN, whose order is undefined.
    /// </summary>
    private ColumnIndex? BuildColumnIndex()
    {
        if (!Settings.PageIndex || !_collectStats || _chunkHasNaN || _pageStats.Count == 0)
        {
            return null;
        }

        var index = new ColumnIndex { NullCounts = [] };
        var bounds = new List<(T Min, T Max)>();
        foreach (var (nullPage, min, max, nulls) in _pageStats)
        {
            index.NullPages.Add(nullPage);
            index.NullCounts.Add(nulls);
            if (nullPage)
            {
                index.MinValues.Add([]);
                index.MaxValues.Add([]);
                continue;
            }

            var lo = _codec.TruncateBound(min, isMin: true);
            var hi = _codec.TruncateBound(max, isMin: false);
            bounds.Add((lo, hi));
            index.MinValues.Add(_codec.StatBytes(lo, isMin: true));
            index.MaxValues.Add(_codec.StatBytes(hi, isMin: false));
        }

        bool ascending = true, descending = true;
        for (var i = 1; i < bounds.Count; i++)
        {
            var minOrder = _codec.Compare(bounds[i - 1].Min, bounds[i].Min);
            var maxOrder = _codec.Compare(bounds[i - 1].Max, bounds[i].Max);
            ascending &= minOrder <= 0 && maxOrder <= 0;
            descending &= minOrder >= 0 && maxOrder >= 0;
        }

        index.BoundaryOrder = ascending ? BoundaryOrder.Ascending : descending ? BoundaryOrder.Descending : BoundaryOrder.Unordered;
        return index;
    }

    private void ResetChunk()
    {
        // Clearing keeps the bytes: the chunk just returned stays readable until the next page is flushed.
        Pages.Clear();
        ChunkOrdinal++;
        _pageStamp++;
        _encodings.Clear();
        _pageEntries.Clear();
        _pageStats.Clear();
        _bloomHashes.Clear();
        _uncompressedTotal = 0;
        _numValues = 0;
        _chunkRows = 0;
        _pageFirstRow = 0;
        _entries.Clear();
        DictionaryBytes = 0;
        DictionaryPages = 0;
        _firstPage = true;
        _dictionary = _codec.DictionaryComparer is { } comparer ? new Dictionary<T, int>(comparer) : null;
        DictionaryMode = _dictionary is not null && Settings.DictionarySize > 0 && _alp is null;
        _nullCount = 0;
        _hasMinMax = false;
        _chunkHasNaN = false;
        _min = _max = default!;
    }
}
