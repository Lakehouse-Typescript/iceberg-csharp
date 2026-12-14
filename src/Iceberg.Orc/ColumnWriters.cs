using System.Buffers.Binary;
using System.Text;
using Iceberg.Data;
using Iceberg.Orc.Encodings;
using Iceberg.Orc.Proto;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Orc;

/// <summary>Writer settings shared by all columns.</summary>
internal sealed class WriterConfig
{
    public OrcCompressionKind Codec { get; init; } = OrcCompressionKind.Zlib;
    public int BlockSize { get; init; } = OrcCompression.DefaultBlockSize;

    /// <summary>Rows per row group; 0 disables row indexes (and bloom filters).</summary>
    public int RowIndexStride { get; init; } = 10_000;

    public double BloomFilterFpp { get; init; } = OrcBloomFilter.DefaultFpp;

    /// <summary>ORC column ids that get bloom filters.</summary>
    public IReadOnlySet<int> BloomFilterColumns { get; init; } = new HashSet<int>();

    /// <summary>Dictionary-encode strings when distinct values / non-null values is at most this (ORC's orc.dictionary.key.threshold).</summary>
    public double DictionaryKeySizeThreshold { get; init; } = 0.8;
}

/// <summary>One encoded stream of a column for a stripe, with the uncompressed position of every row group.</summary>
internal sealed class EncodedStream(OrcStreamKind kind, byte[] raw, long[]? groupOffsets = null, long[][]? groupExtras = null)
{
    public OrcStreamKind Kind { get; } = kind;
    public byte[] Raw { get; } = raw;

    /// <summary>Byte offset (uncompressed) where each row group starts; null for streams without index positions.</summary>
    public long[]? GroupOffsets { get; } = groupOffsets;

    /// <summary>Positions after the stream offset for each row group (values to skip in an RLE run, bit offset).</summary>
    public long[][]? GroupExtras { get; } = groupExtras;

    public static EncodedStream Ints(OrcStreamKind kind, LongBuffer values, IReadOnlyList<int> starts, bool signed)
    {
        var output = new ByteBuffer();
        var offsets = new long[starts.Count];
        for (var g = 0; g < starts.Count; g++)
        {
            offsets[g] = output.Length;
            var end = g + 1 < starts.Count ? starts[g + 1] : values.Count;
            RleV2Encoder.Encode(values.Span[starts[g]..end], signed, output);
        }

        return new EncodedStream(kind, output.Span.ToArray(), offsets, Repeat([0], starts.Count));
    }

    public static EncodedStream Bytes(OrcStreamKind kind, ByteBuffer data, IReadOnlyList<int> starts) =>
        new(kind, data.Span.ToArray(), starts.Select(s => (long)s).ToArray(), Repeat([], starts.Count));

    /// <summary>Booleans: byte RLE runs restart at the byte holding each row group's first bit.</summary>
    public static EncodedStream Bits(OrcStreamKind kind, BitBuffer bits, IReadOnlyList<int> starts)
    {
        var bytes = bits.Bytes;
        var output = new ByteBuffer();
        var offsets = new long[starts.Count];
        var extras = new long[starts.Count][];
        var previousSplit = 0;
        for (var g = 0; g < starts.Count; g++)
        {
            var split = starts[g] / 8;
            if (g > 0)
            {
                ByteRleEncoder.Encode(bytes[previousSplit..split], output);
            }

            previousSplit = g == 0 ? 0 : split;
            offsets[g] = output.Length;
            extras[g] = [0, starts[g] % 8];
            if (g == 0 && split > 0)
            {
                throw new InvalidOperationException("The first row group must start at bit 0");
            }
        }

        ByteRleEncoder.Encode(bytes[previousSplit..], output);
        return new EncodedStream(kind, output.Span.ToArray(), offsets, extras);
    }

    public static EncodedStream Unpositioned(OrcStreamKind kind, ReadOnlySpan<byte> raw) => new(kind, raw.ToArray());

    private static long[][] Repeat(long[] value, int count) => Enumerable.Range(0, count).Select(_ => value).ToArray();
}

/// <summary>Everything one column produced for a stripe.</summary>
internal sealed class ColumnStripe(int column, List<EncodedStream> streams, ColumnEncoding encoding, ColumnStatistics statistics,
    List<ColumnStatistics> groupStatistics, List<BloomFilterProto>? blooms)
{
    public int Column { get; } = column;
    public List<EncodedStream> Streams { get; } = streams;
    public ColumnEncoding Encoding { get; } = encoding;
    public ColumnStatistics Statistics { get; } = statistics;
    public List<ColumnStatistics> GroupStatistics { get; } = groupStatistics;
    public List<BloomFilterProto>? Blooms { get; } = blooms;
}

/// <summary>Tracks the approximate number of bytes buffered for the current stripe.</summary>
internal sealed class SizeTracker
{
    public long Bytes { get; set; }
}

/// <summary>Buffers one ORC column's values for the current stripe and encodes them on flush.</summary>
internal abstract class ColumnWriter
{
    private readonly BitBuffer _present = new();
    private readonly List<int> _presentStarts = [];
    private readonly StatsAccumulator _groupStats;
    private readonly StatsAccumulator _stripeStats;
    private readonly StatsAccumulator _fileStats;
    private readonly List<ColumnStatistics> _groupStatProtos = [];
    private readonly OrcBloomFilter? _bloom;
    private readonly List<BloomFilterProto> _blooms = [];

    protected ColumnWriter(int columnId, string path, bool required, StatsKind statsKind, SizeTracker size, WriterConfig config)
    {
        ColumnId = columnId;
        Path = path;
        Required = required;
        Size = size;
        Config = config;
        _groupStats = new StatsAccumulator(statsKind);
        _stripeStats = new StatsAccumulator(statsKind);
        _fileStats = new StatsAccumulator(statsKind);
        if (config.RowIndexStride > 0 && config.BloomFilterColumns.Contains(columnId) && SupportsBloomFilter)
        {
            _bloom = new OrcBloomFilter(config.RowIndexStride, config.BloomFilterFpp);
        }
    }

    public int ColumnId { get; }
    public string Path { get; }
    public bool Required { get; }

    /// <summary>Writes a mask's output (which may use raw forms such as longs in int columns or string bytes).</summary>
    public bool Masked { get; set; }
    protected SizeTracker Size { get; }
    protected WriterConfig Config { get; }
    protected StatsAccumulator Stats => _groupStats;
    protected OrcBloomFilter? Bloom => _bloom;
    protected virtual bool SupportsBloomFilter => false;

    public virtual IReadOnlyList<ColumnWriter> Children => [];

    public void Write(object? value)
    {
        if (value is null)
        {
            if (Required)
            {
                throw new ValidationException($"Cannot write null to required field {Path}");
            }

            _present.Add(false);
            _groupStats.HasNull = true;
            return;
        }

        _present.Add(true);
        _groupStats.Values++;
        WriteValue(value);
    }

    protected abstract void WriteValue(object value);

    /// <summary>Records where every stream of the column is at the start of a row group.</summary>
    public void BeginRowGroup()
    {
        _presentStarts.Add(_present.Count);
        BeginData();
    }

    protected abstract void BeginData();

    /// <summary>Closes the current row group's statistics and bloom filter.</summary>
    public void EndRowGroup()
    {
        _groupStatProtos.Add(_groupStats.ToProto());
        _stripeStats.Merge(_groupStats);
        _groupStats.Reset();
        if (_bloom is not null)
        {
            _blooms.Add(_bloom.ToProto());
            _bloom.Reset();
        }
    }

    /// <summary>Encodes the buffered stripe (PRESENT first, then data streams in row-index position order) and resets.</summary>
    public ColumnStripe Flush()
    {
        var streams = new List<EncodedStream>();
        if (_stripeStats.HasNull)
        {
            streams.Add(EncodedStream.Bits(OrcStreamKind.Present, _present, _presentStarts));
        }

        var encoding = FlushData(streams);
        if (_bloom is not null)
        {
            encoding.BloomEncoding = 1; // UTF-8 strings, UTC timestamps
        }

        var stats = _stripeStats.ToProto();
        var result = new ColumnStripe(ColumnId, streams, encoding, stats, [.. _groupStatProtos], _bloom is null ? null : [.. _blooms]);
        _present.Clear();
        _presentStarts.Clear();
        _groupStatProtos.Clear();
        _blooms.Clear();
        return result;
    }

    /// <summary>Merges the stripe's statistics (with its on-disk size) into the file statistics.</summary>
    public void CompleteStripe(long bytesOnDisk)
    {
        _stripeStats.BytesOnDisk = bytesOnDisk;
        _fileStats.Merge(_stripeStats);
        _stripeStats.Reset();
    }

    /// <summary>The stripe's statistics including its on-disk size.</summary>
    public ColumnStatistics StripeStatistics(long bytesOnDisk)
    {
        var stats = _stripeStats.ToProto();
        stats.BytesOnDisk = (ulong)bytesOnDisk;
        return stats;
    }

    protected abstract ColumnEncoding FlushData(List<EncodedStream> streams);

    public ColumnStatistics FileStatistics() => _fileStats.ToProto();

    protected static ColumnEncoding Direct => new() { Kind = OrcEncodingKind.Direct };
    protected static ColumnEncoding DirectV2 => new() { Kind = OrcEncodingKind.DirectV2 };
}

internal sealed class BooleanWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config)
    : ColumnWriter(columnId, path, required, StatsKind.Boolean, size, config)
{
    private readonly BitBuffer _data = new();
    private readonly List<int> _starts = [];

    protected override void WriteValue(object value)
    {
        var b = (bool)value;
        _data.Add(b);
        Stats.AddBoolean(b);
        Size.Bytes += 1;
    }

    protected override void BeginData() => _starts.Add(_data.Count);

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        streams.Add(EncodedStream.Bits(OrcStreamKind.Data, _data, _starts));
        _data.Clear();
        _starts.Clear();
        return Direct;
    }
}

/// <summary>int, long, time, and date columns (signed RLE v2).</summary>
internal sealed class IntegerWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, IcebergType type)
    : ColumnWriter(columnId, path, required, type.TypeId == TypeId.Date ? StatsKind.Date : StatsKind.Integer, size, config)
{
    private readonly LongBuffer _data = new();
    private readonly List<int> _starts = [];

    protected override bool SupportsBloomFilter => true;

    protected override void WriteValue(object value)
    {
        long v = Masked && value is long raw ? raw
            : type.TypeId is TypeId.Int or TypeId.Date ? (int)Values.Normalize(type, value) : (long)Values.Normalize(type, value);
        _data.Add(v);
        Stats.AddInteger(v);
        Bloom?.AddLong(v);
        Size.Bytes += 8;
    }

    protected override void BeginData() => _starts.Add(_data.Count);

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        streams.Add(EncodedStream.Ints(OrcStreamKind.Data, _data, _starts, signed: true));
        _data.Clear();
        _starts.Clear();
        return DirectV2;
    }
}

internal sealed class FloatingWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, bool isFloat)
    : ColumnWriter(columnId, path, required, StatsKind.Double, size, config)
{
    private readonly ByteBuffer _data = new();
    private readonly List<int> _starts = [];

    protected override bool SupportsBloomFilter => true;

    protected override void WriteValue(object value)
    {
        Span<byte> buffer = stackalloc byte[8];
        if (isFloat)
        {
            var f = (float)Values.Normalize(IcebergTypes.Float, value);
            BinaryPrimitives.WriteSingleLittleEndian(buffer, f);
            _data.Add(buffer[..4]);
            Stats.AddDouble(f);
            Bloom?.AddDouble(f);
            Size.Bytes += 4;
        }
        else
        {
            var d = (double)Values.Normalize(IcebergTypes.Double, value);
            BinaryPrimitives.WriteDoubleLittleEndian(buffer, d);
            _data.Add(buffer);
            Stats.AddDouble(d);
            Bloom?.AddDouble(d);
            Size.Bytes += 8;
        }
    }

    protected override void BeginData() => _starts.Add(_data.Length);

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        streams.Add(EncodedStream.Bytes(OrcStreamKind.Data, _data, _starts));
        _data.Clear();
        _starts.Clear();
        return Direct;
    }
}

/// <summary>
/// string and binary-like columns (binary, fixed, uuid, geometry, geography). Strings use DICTIONARY_V2 when the
/// stripe's distinct values are at most the key-size threshold of its non-null values, otherwise DIRECT_V2.
/// </summary>
internal sealed class BytesWriter : ColumnWriter
{
    private readonly IcebergType _type;
    private readonly bool _isString;

    // Values are kept as ids into a per-stripe table of distinct byte strings.
    private readonly Dictionary<string, int> _idsByString = new(StringComparer.Ordinal);
    private readonly Dictionary<byte[], int> _idsByBytes = new(ByteArrayComparer.Instance);
    private readonly List<byte[]> _distinct = [];
    private readonly LongBuffer _ids = new();
    private readonly List<int> _valueStarts = [];
    private readonly List<int> _byteStarts = [];
    private long _bytes;

    public BytesWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, IcebergType type)
        : base(columnId, path, required, type.TypeId == TypeId.String ? StatsKind.String : StatsKind.Binary, size, config)
    {
        _type = type;
        _isString = type.TypeId == TypeId.String;
    }

    protected override bool SupportsBloomFilter => true;

    protected override void WriteValue(object value)
    {
        byte[] bytes;
        switch (_type.TypeId)
        {
            case TypeId.String when Masked && value is byte[] maskedBytes:
            {
                // Mask output keeps ORC Java's exact bytes.
                if (!_idsByBytes.TryGetValue(maskedBytes, out var maskedId))
                {
                    maskedId = _distinct.Count;
                    _distinct.Add(maskedBytes);
                    _idsByBytes[maskedBytes] = maskedId;
                    Size.Bytes += maskedBytes.Length;
                }

                Append(maskedId, _distinct[maskedId]);
                Stats.AddString(OrcStrings.Decode(maskedBytes), maskedBytes.Length);
                return;
            }

            case TypeId.String when Values.Normalize(_type, value) is Utf8String utf8:
            {
                // Longer than a .NET string: kept as UTF-8 bytes.
                if (!_idsByBytes.TryGetValue(utf8.Bytes, out var utf8Id))
                {
                    utf8Id = _distinct.Count;
                    _distinct.Add(utf8.Bytes);
                    _idsByBytes[utf8.Bytes] = utf8Id;
                    Size.Bytes += utf8.ByteLength;
                }

                Append(utf8Id, _distinct[utf8Id]);
                Stats.AddString(utf8, utf8.ByteLength);
                return;
            }

            case TypeId.String:
            {
                var s = (string)Values.Normalize(_type, value);
                if (!_idsByString.TryGetValue(s, out var id))
                {
                    bytes = Encoding.UTF8.GetBytes(s);
                    id = _distinct.Count;
                    _distinct.Add(bytes);
                    _idsByString[s] = id;
                    Size.Bytes += bytes.Length;
                }

                bytes = _distinct[id];
                Append(id, bytes);
                Stats.AddString(s, bytes.Length);
                return;
            }

            case TypeId.Uuid:
                bytes = Values.UuidToBytes((Guid)Values.Normalize(_type, value));
                break;
            case TypeId.Fixed:
            {
                bytes = (byte[])Values.Normalize(_type, value);
                var length = ((FixedType)_type).Length;
                if (bytes.Length != length)
                {
                    throw new ValidationException($"Cannot write {bytes.Length} bytes to {_type} field {Path}");
                }

                break;
            }

            default:
                bytes = value switch
                {
                    byte[] b => b,
                    ReadOnlyMemory<byte> m => m.ToArray(),
                    _ => throw new ValidationException($"Cannot write {value.GetType().Name} to {_type} field {Path}"),
                };
                break;
        }

        if (!_idsByBytes.TryGetValue(bytes, out var binaryId))
        {
            binaryId = _distinct.Count;
            _distinct.Add(bytes);
            _idsByBytes[bytes] = binaryId;
            Size.Bytes += bytes.Length;
        }

        Append(binaryId, _distinct[binaryId]);
        Stats.AddBinary(bytes.Length);
    }

    private void Append(int id, byte[] bytes)
    {
        _ids.Add(id);
        _bytes += bytes.Length;
        Bloom?.AddBytes(bytes);
        Size.Bytes += 4;
    }

    protected override void BeginData()
    {
        _valueStarts.Add(_ids.Count);
        _byteStarts.Add(checked((int)_bytes));
    }

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        var values = _ids.Count;
        var threshold = Config.DictionaryKeySizeThreshold;
        ColumnEncoding encoding;
        if (_isString && values > 0 && threshold > 0 && _distinct.Count <= threshold * values)
        {
            // DICTIONARY_V2: entries sorted by UTF-8 bytes (as ORC Java does); DATA holds the entry index of each value.
            var order = Enumerable.Range(0, _distinct.Count).ToArray();
            Array.Sort(order, (a, b) => _distinct[a].AsSpan().SequenceCompareTo(_distinct[b]));
            var rank = new int[order.Length];
            for (var i = 0; i < order.Length; i++)
            {
                rank[order[i]] = i;
            }

            var indexes = new LongBuffer();
            foreach (var id in _ids.Span)
            {
                indexes.Add(rank[id]);
            }

            var lengths = new LongBuffer();
            var dictionary = new ByteBuffer();
            foreach (var id in order)
            {
                lengths.Add(_distinct[id].Length);
                dictionary.Add(_distinct[id]);
            }

            var lengthBytes = new ByteBuffer();
            RleV2Encoder.Encode(lengths.Span, signed: false, lengthBytes);
            streams.Add(EncodedStream.Ints(OrcStreamKind.Data, indexes, _valueStarts, signed: false));
            streams.Add(EncodedStream.Unpositioned(OrcStreamKind.Length, lengthBytes.Span));
            streams.Add(EncodedStream.Unpositioned(OrcStreamKind.DictionaryData, dictionary.Span));
            encoding = new ColumnEncoding { Kind = OrcEncodingKind.DictionaryV2, DictionarySize = (uint)_distinct.Count };
        }
        else
        {
            var data = new ByteBuffer();
            var lengths = new LongBuffer();
            foreach (var id in _ids.Span)
            {
                var bytes = _distinct[(int)id];
                data.Add(bytes);
                lengths.Add(bytes.Length);
            }

            streams.Add(EncodedStream.Bytes(OrcStreamKind.Data, data, _byteStarts));
            streams.Add(EncodedStream.Ints(OrcStreamKind.Length, lengths, _valueStarts, signed: false));
            encoding = DirectV2;
        }

        _idsByString.Clear();
        _idsByBytes.Clear();
        _distinct.Clear();
        _ids.Clear();
        _valueStarts.Clear();
        _byteStarts.Clear();
        _bytes = 0;
        return encoding;
    }

    private sealed class ByteArrayComparer : IEqualityComparer<byte[]>
    {
        public static ByteArrayComparer Instance { get; } = new();

        public bool Equals(byte[]? x, byte[]? y) => x.AsSpan().SequenceEqual(y);

        public int GetHashCode(byte[] obj)
        {
            var hash = new HashCode();
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }
}

/// <summary>Decimals: zigzag varint unscaled values (DATA) and per-value scales (SECONDARY).</summary>
internal sealed class DecimalWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, DecimalType type)
    : ColumnWriter(columnId, path, required, StatsKind.Decimal, size, config)
{
    private readonly ByteBuffer _data = new();
    private readonly LongBuffer _scales = new();
    private readonly List<int> _dataStarts = [];
    private readonly List<int> _scaleStarts = [];
    private readonly System.Numerics.BigInteger _limit = System.Numerics.BigInteger.Pow(10, type.Precision);

    protected override bool SupportsBloomFilter => true;

    protected override void WriteValue(object value)
    {
        var d = (IcebergDecimal)Values.Normalize(type, value);
        if (System.Numerics.BigInteger.Abs(d.Unscaled) >= _limit)
        {
            throw new ValidationException($"Decimal {d} exceeds the precision of {type} field {Path}");
        }

        _data.AddBigSignedVarint(d.Unscaled);
        _scales.Add(type.Scale);
        Stats.AddDecimal(d);
        Bloom?.AddBytes(OrcBloomFilter.Utf8(OrcBloomFilter.DecimalKey(d)));
        Size.Bytes += 9;
    }

    protected override void BeginData()
    {
        _dataStarts.Add(_data.Length);
        _scaleStarts.Add(_scales.Count);
    }

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        streams.Add(EncodedStream.Bytes(OrcStreamKind.Data, _data, _dataStarts));
        streams.Add(EncodedStream.Ints(OrcStreamKind.Secondary, _scales, _scaleStarts, signed: true));
        _data.Clear();
        _scales.Clear();
        _dataStarts.Clear();
        _scaleStarts.Clear();
        return DirectV2;
    }
}

/// <summary>Timestamps: seconds since 2015-01-01 UTC (DATA) and trailing-zero-encoded nanoseconds (SECONDARY).</summary>
internal sealed class TimestampWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, IcebergType type)
    : ColumnWriter(columnId, path, required, StatsKind.Timestamp, size, config)
{
    private readonly LongBuffer _seconds = new();
    private readonly LongBuffer _nanos = new();
    private readonly List<int> _starts = [];
    private readonly bool _nanosUnit = type.TypeId is TypeId.TimestampNs or TypeId.TimestampTzNs;

    protected override bool SupportsBloomFilter => true;

    protected override void WriteValue(object value)
    {
        var v = (long)Values.Normalize(type, value);
        long seconds, nanos;
        if (_nanosUnit)
        {
            seconds = Values.FloorDiv(v, 1_000_000_000L);
            nanos = v - (seconds * 1_000_000_000L);
        }
        else
        {
            seconds = Values.FloorDiv(v, 1_000_000L);
            nanos = (v - (seconds * 1_000_000L)) * 1000;
        }

        // Statistics and bloom filters use UTC milliseconds plus the nanoseconds within the millisecond.
        var millis = (seconds * 1000) + (nanos / 1_000_000);
        Stats.AddTimestamp(millis, (int)(nanos % 1_000_000));
        Bloom?.AddLong(millis);

        // Readers subtract a second from negative values with more than a millisecond of fraction.
        if (seconds < 0 && nanos > 999_999)
        {
            seconds++;
        }

        _seconds.Add(seconds - OrcTimezone.OrcEpochSeconds);
        _nanos.Add(EncodeNanos(nanos));
        Size.Bytes += 12;
    }

    public static long EncodeNanos(long nanos)
    {
        if (nanos == 0)
        {
            return 0;
        }

        if (nanos % 100 != 0)
        {
            return nanos << 3;
        }

        nanos /= 100;
        var zeros = 1;
        while (nanos % 10 == 0 && zeros < 7)
        {
            nanos /= 10;
            zeros++;
        }

        return (nanos << 3) | (long)zeros;
    }

    protected override void BeginData() => _starts.Add(_seconds.Count);

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        streams.Add(EncodedStream.Ints(OrcStreamKind.Data, _seconds, _starts, signed: true));
        streams.Add(EncodedStream.Ints(OrcStreamKind.Secondary, _nanos, _starts, signed: false));
        _seconds.Clear();
        _nanos.Clear();
        _starts.Clear();
        return DirectV2;
    }
}

internal sealed class StructWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, IReadOnlyList<(int Position, ColumnWriter Writer)> fields)
    : ColumnWriter(columnId, path, required, StatsKind.Generic, size, config)
{
    public override IReadOnlyList<ColumnWriter> Children { get; } = fields.Select(f => f.Writer).ToList();

    protected override void WriteValue(object value)
    {
        var record = value as Record ?? throw new ValidationException($"Expected a Record for struct field {Path}, got {value.GetType().Name}");
        foreach (var (position, writer) in fields)
        {
            writer.Write(position < record.Count ? record[position] : null);
        }
    }

    protected override void BeginData()
    {
    }

    protected override ColumnEncoding FlushData(List<EncodedStream> streams) => Direct;
}

internal sealed class ListWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, ColumnWriter element)
    : ColumnWriter(columnId, path, required, StatsKind.Generic, size, config)
{
    private readonly LongBuffer _lengths = new();
    private readonly List<int> _starts = [];

    public override IReadOnlyList<ColumnWriter> Children { get; } = [element];

    protected override void WriteValue(object value)
    {
        var count = 0;
        foreach (var e in DataValues.ListElements(value))
        {
            element.Write(e);
            count++;
        }

        _lengths.Add(count);
        Size.Bytes += 4;
    }

    protected override void BeginData() => _starts.Add(_lengths.Count);

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        streams.Add(EncodedStream.Ints(OrcStreamKind.Length, _lengths, _starts, signed: false));
        _lengths.Clear();
        _starts.Clear();
        return DirectV2;
    }
}

internal sealed class MapWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, ColumnWriter key, ColumnWriter value)
    : ColumnWriter(columnId, path, required, StatsKind.Generic, size, config)
{
    private readonly LongBuffer _lengths = new();
    private readonly List<int> _starts = [];

    public override IReadOnlyList<ColumnWriter> Children { get; } = [key, value];

    protected override void WriteValue(object map)
    {
        var count = 0;
        foreach (var (k, v) in DataValues.MapEntries(map))
        {
            key.Write(k);
            value.Write(v);
            count++;
        }

        _lengths.Add(count);
        Size.Bytes += 4;
    }

    protected override void BeginData() => _starts.Add(_lengths.Count);

    protected override ColumnEncoding FlushData(List<EncodedStream> streams)
    {
        streams.Add(EncodedStream.Ints(OrcStreamKind.Length, _lengths, _starts, signed: false));
        _lengths.Clear();
        _starts.Clear();
        return DirectV2;
    }
}

/// <summary>Variant: a struct of <c>metadata</c> and <c>value</c> binary columns (no shredding in ORC).</summary>
internal sealed class VariantWriter(int columnId, string path, bool required, SizeTracker size, WriterConfig config, ColumnWriter metadata, ColumnWriter value)
    : ColumnWriter(columnId, path, required, StatsKind.Generic, size, config)
{
    public override IReadOnlyList<ColumnWriter> Children { get; } = [metadata, value];

    protected override void WriteValue(object v)
    {
        if (Masked && v is MaskedVariant)
        {
            metadata.Write(null);
            value.Write(null);
            return;
        }

        var variant = v switch
        {
            Variant x => x,
            _ => Variant.Of(v),
        };
        metadata.Write(variant.Metadata);
        value.Write(variant.Value);
    }

    protected override void BeginData()
    {
    }

    protected override ColumnEncoding FlushData(List<EncodedStream> streams) => Direct;
}
