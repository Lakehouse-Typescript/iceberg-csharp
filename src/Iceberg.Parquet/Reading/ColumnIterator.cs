using System.Buffers.Binary;
using Iceberg.Parquet.Encodings;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Reading;

internal static class StreamUtil
{
    public static byte[] ReadAt(Stream stream, long offset, int length)
    {
        if (length < 0)
        {
            throw new ParquetException($"Invalid read length {length}");
        }

        var buffer = new byte[length];
        stream.Seek(offset, SeekOrigin.Begin);
        stream.ReadExactly(buffer);
        return buffer;
    }
}

/// <summary>Everything needed to read one column chunk.</summary>
internal sealed class ChunkContext
{
    public required Stream Stream { get; init; }
    public required long FileLength { get; init; }
    public required SchemaNode Leaf { get; init; }
    public required ColumnMetaData Meta { get; init; }
    public OffsetIndex? OffsetIndex { get; init; }

    /// <summary>Set for encrypted columns, with <see cref="Key"/>.</summary>
    public FileCrypto? Crypto { get; init; }

    public byte[]? Key { get; init; }
    public int RowGroup { get; init; }
    public int Column { get; init; }

    /// <summary>Where the column chunk ends (start offset plus total compressed size, see PARQUET-816).</summary>
    public long ChunkEnd { get; init; } = long.MaxValue;
}

/// <summary>
/// Iterates the (repetition level, definition level, value) triples of one column chunk, reading and
/// decoding one page at a time (the chunk is never buffered whole). Readers peek at the current levels and
/// consume a triple with one of the Next* methods; <see cref="SkipToRow"/> positions the iterator, jumping
/// over whole pages with the offset index when the file has one.
/// </summary>
internal sealed class ColumnIterator
{
    private const int InitialHeaderRead = 256;

    private readonly ChunkContext _ctx;
    private readonly SchemaNode _leaf;
    private readonly ColumnMetaData _meta;
    private readonly PhysicalType _type;
    private readonly int _maxDef;
    private readonly int _maxRep;
    private readonly IReadOnlyList<PageLocation>? _pages;

    private long _nextOffset;
    private int _nextPageOrdinal;
    private int _currentPage = -1;
    private long _remaining;
    private bool _positioned;
    private long _currentRow;

    private PageValues? _dictionary;
    private int[]? _defs;
    private int[]? _reps;
    private int _count;
    private int _index;
    private PageValues? _values;
    private int[]? _indices;
    private int _valueIndex;

    // The next data page decoded must start a record: the chunk's first page, or a page jumped to.
    private bool _atRecordStart = true;

    public ColumnIterator(ChunkContext ctx)
    {
        _ctx = ctx;
        _leaf = ctx.Leaf;
        _meta = ctx.Meta;
        _type = _leaf.PhysicalType;
        _maxDef = _leaf.MaxDef;
        _maxRep = _leaf.MaxRep;
        _remaining = _meta.NumValues;
        _pages = ctx.OffsetIndex is { PageLocations.Count: > 0 } oi ? oi.PageLocations : null;
        if (ctx.Crypto is not null && ctx.Key is null)
        {
            throw new ParquetException($"No decryption key for encrypted column {Column}");
        }

        try
        {
            LoadDictionary();
        }
        catch (Exception e) when (e is OverflowException or IndexOutOfRangeException or ArgumentException or InvalidOperationException)
        {
            throw new ParquetException($"Corrupt dictionary page in column {Column}: {e.Message}", e);
        }
    }

    public int CurrentDefinitionLevel => _index < _count ? (_defs is null ? _maxDef : _defs[_index]) : 0;

    public int CurrentRepetitionLevel => _index < _count ? (_reps is null ? 0 : _reps[_index]) : 0;

    public bool HasNext => _index < _count;

    /// <summary>Row (within the row group) of the current triple.</summary>
    public long CurrentRow => _currentRow;

    /// <summary>True when the current page stores dictionary indices (values come from <see cref="Dictionary"/>).</summary>
    public bool IsDictionaryEncoded => _indices is not null;

    public PageValues? Dictionary => _dictionary;

    public string Column => _leaf.DottedPath;

    /// <summary>Data pages decoded so far (for tests of page skipping).</summary>
    public int PagesDecoded { get; private set; }

    /// <summary>Positions the iterator on the first triple of <paramref name="row"/> (never moves backwards).</summary>
    public void SkipToRow(long row)
    {
        if (!_positioned)
        {
            _positioned = true;
            if (_pages is not null)
            {
                JumpToPage(PageFor(row));
            }
            else if (LoadNextPage())
            {
                _currentRow = 0;
            }
        }
        else if (row > _currentRow && _pages is not null)
        {
            var page = PageFor(row);
            if (page > _currentPage)
            {
                JumpToPage(page);
            }
        }

        while (_currentRow < row && HasNext)
        {
            if (CurrentDefinitionLevel == _maxDef)
            {
                _valueIndex++;
            }

            Advance();
        }
    }

    private int PageFor(long row)
    {
        var pages = _pages!;
        int lo = 0, hi = pages.Count - 1;
        while (lo < hi)
        {
            var mid = (lo + hi + 1) / 2;
            if (pages[mid].FirstRowIndex <= row)
            {
                lo = mid;
            }
            else
            {
                hi = mid - 1;
            }
        }

        return lo;
    }

    private void JumpToPage(int page)
    {
        var location = _pages![page];
        _nextOffset = location.Offset;
        _nextPageOrdinal = page;
        _atRecordStart = true;
        if (LoadNextPage())
        {
            _currentRow = location.FirstRowIndex;
        }
    }

    public void NextNull()
    {
        if (_index >= _count)
        {
            throw new ParquetException($"Column {Column} has fewer values than its row group");
        }

        Advance();
    }

    public int NextDictionaryIndex()
    {
        CheckValueAvailable();
        var index = _indices![_valueIndex++];
        Advance();
        return index;
    }

    /// <summary>Consumes the current (defined) value without decoding it.</summary>
    public void SkipValue()
    {
        CheckValueAvailable();
        _valueIndex++;
        Advance();
    }

    public bool NextBoolean() => Source(out var i).Bools![i];

    public int NextInt32() => Source(out var i).Ints![i];

    public long NextInt64() => Source(out var i).Longs![i];

    public float NextFloat() => Source(out var i).Floats![i];

    public double NextDouble() => Source(out var i).Doubles![i];

    public byte[] NextBinary() => Source(out var i).Binaries![i];

    /// <summary>Consumes the current triple's value, returning where it is stored (captured before advancing).</summary>
    private PageValues Source(out int index)
    {
        CheckValueAvailable();
        PageValues source;
        if (_indices is not null)
        {
            index = _indices[_valueIndex];
            source = _dictionary!;
        }
        else
        {
            index = _valueIndex;
            source = _values!;
        }

        _valueIndex++;
        Advance();
        return source;
    }

    private void CheckValueAvailable()
    {
        if (_index >= _count)
        {
            throw new ParquetException($"Column {Column} has fewer values than its row group");
        }

        var available = _indices?.Length ?? _values?.Count ?? 0;
        if (_valueIndex >= available)
        {
            throw new ParquetException($"Page of column {Column} has fewer values than its definition levels require");
        }
    }

    private void Advance()
    {
        _index++;
        if (_index >= _count && !LoadNextPage())
        {
            return;
        }

        if (CurrentRepetitionLevel == 0)
        {
            _currentRow++;
        }
    }

    // ---------------------------------------------------------------- page I/O

    private bool Encrypted => _ctx.Crypto is not null;

    private void LoadDictionary()
    {
        var start = _meta.StartOffset;
        _nextOffset = start;
        if (start < 0 || start >= _ctx.FileLength)
        {
            throw new ParquetException($"Column {Column} starts outside the file (offset {start})");
        }

        if (Encrypted)
        {
            // The header type is only known after decryption, whose AAD depends on it: rely on the metadata.
            if (_meta.DictionaryPageOffset is not { } d || d <= 0 || d >= _meta.DataPageOffset)
            {
                _nextOffset = _meta.DataPageOffset;
                return;
            }
        }

        if (_meta.NumValues == 0)
        {
            return;
        }

        var (header, headerLength) = ReadHeader(start, ModuleType.DictionaryPageHeader, -1);
        if (header.Type != PageType.DictionaryPage)
        {
            return;
        }

        var dict = header.DictionaryPage ?? throw new ParquetException($"Dictionary page without header in column {Column}");
        if (dict.NumValues < 0)
        {
            throw new ParquetException($"The dictionary page header of column {Column} declares a negative number of values ({dict.NumValues})");
        }

        if (header.CompressedPageSize < 0 || header.UncompressedPageSize < 0)
        {
            throw new ParquetException($"Invalid dictionary page sizes in column {Column}");
        }

        var data = ReadPage(start + headerLength, header, ModuleType.DictionaryPage, -1);
        _dictionary = PageValues.DecodePlain(_type, _leaf.TypeLength, data, dict.NumValues, Column);
        _nextOffset = start + headerLength + header.CompressedPageSize;
    }

    private (PageHeader Header, int Length) ReadHeader(long offset, ModuleType type, int ordinal)
    {
        if (offset < 0 || offset >= _ctx.FileLength)
        {
            throw new ParquetException($"Page header of column {Column} is outside the file (offset {offset})");
        }

        if (Encrypted)
        {
            var lengthBytes = StreamUtil.ReadAt(_ctx.Stream, offset, ModuleCipher.LengthPrefix);
            var length = BinaryPrimitives.ReadInt32LittleEndian(lengthBytes);
            if (length <= 0 || offset + ModuleCipher.LengthPrefix + length > _ctx.FileLength)
            {
                throw new ParquetException($"Invalid encrypted page header in column {Column}");
            }

            var module = StreamUtil.ReadAt(_ctx.Stream, offset, ModuleCipher.LengthPrefix + length);
            var plain = _ctx.Crypto!.Decrypt(_ctx.Key!, module, type, _ctx.RowGroup, _ctx.Column, ordinal);
            // Writers may pad the encrypted module; the header ends where the module ends.
            return (PageHeader.Read(new CompactReader(plain)), module.Length);
        }

        var available = _ctx.FileLength - offset;
        var size = (int)Math.Min(InitialHeaderRead, available);
        while (true)
        {
            var buffer = StreamUtil.ReadAt(_ctx.Stream, offset, size);
            var reader = new CompactReader(buffer);
            try
            {
                return (PageHeader.Read(reader), reader.Position);
            }
            catch (ParquetException) when (reader.HitEnd && size < available)
            {
                size = (int)Math.Min(Math.Min((long)size * 4, available), int.MaxValue);
            }
        }
    }

    /// <summary>Reads, decrypts and decompresses one page body.</summary>
    private byte[] ReadPage(long offset, PageHeader header, ModuleType type, int ordinal)
    {
        if (offset + header.CompressedPageSize > _ctx.FileLength)
        {
            throw new ParquetException($"Page of column {Column} extends past the end of the file");
        }

        var body = StreamUtil.ReadAt(_ctx.Stream, offset, header.CompressedPageSize);
        if (Encrypted)
        {
            body = _ctx.Crypto!.DecryptPage(_ctx.Key!, body, type, _ctx.RowGroup, _ctx.Column, ordinal);
        }

        return type == ModuleType.DataPage && header.Type == PageType.DataPageV2
            ? body
            : Codecs.Decompress(_meta.Codec, body, header.UncompressedPageSize);
    }

    private bool LoadNextPage()
    {
        try
        {
            return LoadNextPageCore();
        }
        catch (Exception e) when (e is OverflowException or IndexOutOfRangeException or ArgumentException or OutOfMemoryException or InvalidOperationException)
        {
            throw new ParquetException($"Corrupt page in column {Column}: {e.Message}", e);
        }
    }

    private bool LoadNextPageCore()
    {
        _index = 0;
        _count = 0;
        _valueIndex = 0;
        _defs = _reps = _indices = null;
        _values = null;
        while (true)
        {
            if (_pages is not null ? _nextPageOrdinal >= _pages.Count : _remaining <= 0)
            {
                return false;
            }

            if (_nextOffset >= _ctx.FileLength || (_pages is null && _nextOffset >= _ctx.ChunkEnd))
            {
                throw new ParquetException(
                    $"Column {Column} has fewer values than declared: its column chunk ends with {_remaining} of {_meta.NumValues} values missing");
            }

            var ordinal = _nextPageOrdinal;
            var (header, headerLength) = ReadHeader(_nextOffset, ModuleType.DataPageHeader, ordinal);
            if (header.CompressedPageSize < 0 || header.UncompressedPageSize < 0)
            {
                throw new ParquetException($"Invalid page sizes in column {Column}");
            }

            var bodyOffset = _nextOffset + headerLength;
            _nextOffset = bodyOffset + header.CompressedPageSize;
            switch (header.Type)
            {
                case PageType.DictionaryPage when !Encrypted:
                {
                    // A (late) dictionary page: replace the dictionary.
                    var dict = header.DictionaryPage ?? throw new ParquetException($"Dictionary page without header in column {Column}");
                    if (dict.NumValues < 0)
                    {
                        throw new ParquetException($"The dictionary page header of column {Column} declares a negative number of values ({dict.NumValues})");
                    }

                    var data = ReadPage(bodyOffset, header, ModuleType.DictionaryPage, -1);
                    _dictionary = PageValues.DecodePlain(_type, _leaf.TypeLength, data, dict.NumValues, Column);
                    continue;
                }

                case PageType.DataPage:
                    DecodeV1(header, ReadPage(bodyOffset, header, ModuleType.DataPage, ordinal));
                    break;
                case PageType.DataPageV2:
                    DecodeV2(header, ReadPage(bodyOffset, header, ModuleType.DataPage, ordinal));
                    break;
                default:
                    continue;
            }

            _nextPageOrdinal++;
            _currentPage = ordinal;
            _remaining -= _count;
            PagesDecoded++;
            if (_count > 0)
            {
                return true;
            }
        }
    }

    private void DecodeV1(PageHeader header, byte[] data)
    {
        var page = header.DataPage ?? throw new ParquetException($"Data page without header in column {Column}");
        var n = page.NumValues;
        if (n < 0)
        {
            throw new ParquetException($"Negative value count in a page of column {Column}");
        }

        var pos = 0;
        if (_maxRep > 0)
        {
            _reps = new int[n];
            pos += DecodeLevels(data.AsSpan(pos), page.RepetitionLevelEncoding, _maxRep, _reps, $"repetition levels of column {Column}");
        }

        if (_maxDef > 0)
        {
            _defs = new int[n];
            pos += DecodeLevels(data.AsSpan(pos), page.DefinitionLevelEncoding, _maxDef, _defs, $"definition levels of column {Column}");
        }

        CheckRecordStart(n);
        _count = n;
        DecodeValues(page.Encoding, data.AsSpan(pos), CountNonNull(n));
    }

    private void DecodeV2(PageHeader header, byte[] body)
    {
        var page = header.DataPageV2 ?? throw new ParquetException($"Data page v2 without header in column {Column}");
        var n = page.NumValues;
        if (n < 0 || page.NumNulls < 0)
        {
            throw new ParquetException($"Negative value count in a page of column {Column}");
        }

        var repLength = page.RepetitionLevelsByteLength;
        var defLength = page.DefinitionLevelsByteLength;
        if (repLength < 0 || defLength < 0 || repLength + defLength > body.Length)
        {
            throw new ParquetException($"Invalid level lengths in data page v2 of column {Column}");
        }

        if (_maxRep > 0)
        {
            _reps = new int[n];
            RleBitPacked.Decode(body.AsSpan(0, repLength), RleBitPacked.BitWidth(_maxRep), _reps, $"repetition levels of column {Column}");
        }

        if (_maxDef > 0)
        {
            _defs = new int[n];
            RleBitPacked.Decode(body.AsSpan(repLength, defLength), RleBitPacked.BitWidth(_maxDef), _defs, $"definition levels of column {Column}");
        }

        CheckRecordStart(n);

        var compressed = body.AsSpan(repLength + defLength);
        var uncompressedSize = header.UncompressedPageSize - repLength - defLength;
        byte[] values;
        if (page.IsCompressed && _meta.Codec != CompressionCodecKind.Uncompressed && compressed.Length > 0)
        {
            values = Codecs.Decompress(_meta.Codec, compressed, uncompressedSize);
        }
        else
        {
            values = compressed.ToArray();
        }

        _count = n;
        DecodeValues(page.Encoding, values, CountNonNull(n));
    }

    /// <summary>A column chunk (and a page jumped to with the offset index) must start a record.</summary>
    private void CheckRecordStart(int n)
    {
        if (n == 0)
        {
            return;
        }

        if (_atRecordStart && _reps is not null && _reps[0] != 0)
        {
            throw new ParquetException(
                $"The repetition level at the start of a record must be 0, but the {(_currentPage < 0 && _nextPageOrdinal == 0 ? "column chunk" : "page")} of column {Column} starts with {_reps[0]}");
        }

        _atRecordStart = false;
    }

    private int CountNonNull(int n)
    {
        if (_defs is null)
        {
            return n;
        }

        var count = 0;
        foreach (var d in _defs)
        {
            if (d == _maxDef)
            {
                count++;
            }
        }

        return count;
    }

    private static int DecodeLevels(ReadOnlySpan<byte> data, ParquetEncoding encoding, int maxLevel, int[] output, string what)
    {
        var bitWidth = RleBitPacked.BitWidth(maxLevel);
        switch (encoding)
        {
            case ParquetEncoding.Rle:
            {
                if (data.Length < 4)
                {
                    throw new ParquetException($"Truncated {what}");
                }

                var length = BinaryPrimitives.ReadInt32LittleEndian(data);
                if (length < 0 || length > data.Length - 4)
                {
                    throw new ParquetException($"Invalid length {length} of the {what}");
                }

                RleBitPacked.Decode(data.Slice(4, length), bitWidth, output, what);
                return 4 + length;
            }

            case ParquetEncoding.BitPacked:
            {
                var length = RleBitPacked.BitPackedMsbLength(output.Length, bitWidth);
                if (length > data.Length)
                {
                    throw new ParquetException($"Truncated {what}: {length} bytes of BIT_PACKED levels needed, {data.Length} available");
                }

                RleBitPacked.DecodeBitPackedMsb(data[..length], bitWidth, output);
                return length;
            }

            default:
                throw new ParquetException($"Unsupported level encoding {encoding}");
        }
    }

    private void DecodeValues(ParquetEncoding encoding, ReadOnlySpan<byte> data, int nonNull)
    {
        if (encoding is ParquetEncoding.PlainDictionary or ParquetEncoding.RleDictionary)
        {
            if (_dictionary is null)
            {
                throw new ParquetException($"Dictionary-encoded page without a dictionary in column {Column}");
            }

            var indices = new int[nonNull];
            if (nonNull > 0)
            {
                if (data.Length < 1)
                {
                    throw new ParquetException($"Truncated dictionary indices in column {Column}");
                }

                RleBitPacked.Decode(data[1..], data[0], indices, $"dictionary indices of column {Column}");
                var size = _dictionary.Count;
                foreach (var i in indices)
                {
                    if ((uint)i >= (uint)size)
                    {
                        throw new ParquetException($"Dictionary index {i} out of range ({size} entries) in column {Column}");
                    }
                }
            }

            _indices = indices;
            return;
        }

        _values = PageValues.Decode(_type, _leaf.TypeLength, encoding, data, nonNull, Column);
    }
}
