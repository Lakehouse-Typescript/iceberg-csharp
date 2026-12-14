namespace Iceberg.Orc.Proto;

/// <summary>ORC <c>CompressionKind</c>.</summary>
internal enum OrcCompressionKind
{
    None = 0,
    Zlib = 1,
    Snappy = 2,
    Lzo = 3,
    Lz4 = 4,
    Zstd = 5,
    Brotli = 6,
}

/// <summary>ORC <c>Type.Kind</c>.</summary>
internal enum OrcTypeKind
{
    Boolean = 0,
    Byte = 1,
    Short = 2,
    Int = 3,
    Long = 4,
    Float = 5,
    Double = 6,
    String = 7,
    Binary = 8,
    Timestamp = 9,
    List = 10,
    Map = 11,
    Struct = 12,
    Union = 13,
    Decimal = 14,
    Date = 15,
    Varchar = 16,
    Char = 17,
    TimestampInstant = 18,
    Geometry = 19,
    Geography = 20,
}

/// <summary>ORC <c>Stream.Kind</c>.</summary>
internal enum OrcStreamKind
{
    Present = 0,
    Data = 1,
    Length = 2,
    DictionaryData = 3,
    DictionaryCount = 4,
    Secondary = 5,
    RowIndex = 6,
    BloomFilter = 7,
    BloomFilterUtf8 = 8,
    EncryptedIndex = 9,
    EncryptedData = 10,
    StripeStatistics = 100,
    FileStatistics = 101,
}

/// <summary>ORC <c>ColumnEncoding.Kind</c>.</summary>
internal enum OrcEncodingKind
{
    Direct = 0,
    Dictionary = 1,
    DirectV2 = 2,
    DictionaryV2 = 3,
}

internal sealed class PostScript
{
    public ulong FooterLength { get; set; }
    public OrcCompressionKind Compression { get; set; }
    public ulong? CompressionBlockSize { get; set; }
    public List<uint> Version { get; } = [];
    public ulong MetadataLength { get; set; }
    public uint WriterVersion { get; set; }
    public ulong? StripeStatisticsLength { get; set; }
    public string? Magic { get; set; }

    public static PostScript Parse(ReadOnlySpan<byte> bytes)
    {
        var ps = new PostScript();
        var r = new ProtoReader(bytes);
        var versions = new List<ulong>();
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: ps.FooterLength = r.ReadVarint(); break;
                case 2: ps.Compression = (OrcCompressionKind)r.ReadInt32(); break;
                case 3: ps.CompressionBlockSize = r.ReadVarint(); break;
                case 4: r.ReadRepeatedVarint(wire, versions); break;
                case 5: ps.MetadataLength = r.ReadVarint(); break;
                case 6: ps.WriterVersion = r.ReadUInt32(); break;
                case 7: ps.StripeStatisticsLength = r.ReadVarint(); break;
                case 8000: ps.Magic = r.ReadString(); break;
                default: r.Skip(wire); break;
            }
        }

        ps.Version.AddRange(versions.Select(v => (uint)v));
        return ps;
    }

    public byte[] ToBytes()
    {
        var w = new ProtoWriter();
        w.UInt64(1, FooterLength);
        w.UInt64(2, (ulong)Compression);
        if (CompressionBlockSize is { } bs)
        {
            w.UInt64(3, bs);
        }

        w.PackedVarints(4, Version.Select(v => (ulong)v));
        w.UInt64(5, MetadataLength);
        w.UInt64(6, WriterVersion);
        if (StripeStatisticsLength is { } ssl)
        {
            w.UInt64(7, ssl);
        }

        if (Magic is not null)
        {
            w.String(8000, Magic);
        }

        return w.ToArray();
    }
}

internal sealed class OrcTypeProto
{
    public OrcTypeKind Kind { get; set; }
    public List<int> Subtypes { get; } = [];
    public List<string> FieldNames { get; } = [];
    public uint? MaximumLength { get; set; }
    public uint? Precision { get; set; }
    public uint? Scale { get; set; }
    public List<KeyValuePair<string, string>> Attributes { get; } = [];
    public string? Crs { get; set; }
    public int? Algorithm { get; set; }

    public static OrcTypeProto Parse(ReadOnlySpan<byte> bytes)
    {
        var t = new OrcTypeProto();
        var r = new ProtoReader(bytes);
        var subtypes = new List<ulong>();
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: t.Kind = (OrcTypeKind)r.ReadInt32(); break;
                case 2: r.ReadRepeatedVarint(wire, subtypes); break;
                case 3: t.FieldNames.Add(r.ReadString()); break;
                case 4: t.MaximumLength = r.ReadUInt32(); break;
                case 5: t.Precision = r.ReadUInt32(); break;
                case 6: t.Scale = r.ReadUInt32(); break;
                case 7: t.Attributes.Add(ParsePair(r.ReadBytes())); break;
                case 8: t.Crs = r.ReadString(); break;
                case 9: t.Algorithm = r.ReadInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        t.Subtypes.AddRange(subtypes.Select(s => checked((int)s)));
        return t;
    }

    private static KeyValuePair<string, string> ParsePair(ReadOnlySpan<byte> bytes)
    {
        var r = new ProtoReader(bytes);
        string key = "", value = "";
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: key = r.ReadString(); break;
                case 2: value = r.ReadString(); break;
                default: r.Skip(wire); break;
            }
        }

        return new(key, value);
    }

    public void Write(ProtoWriter w)
    {
        w.UInt64(1, (ulong)Kind);
        w.PackedVarints(2, Subtypes.Select(s => (ulong)s));
        foreach (var name in FieldNames)
        {
            w.String(3, name);
        }

        if (MaximumLength is { } ml)
        {
            w.UInt64(4, ml);
        }

        if (Precision is { } p)
        {
            w.UInt64(5, p);
        }

        if (Scale is { } s)
        {
            w.UInt64(6, s);
        }

        foreach (var (key, value) in Attributes)
        {
            w.Message(7, pair =>
            {
                pair.String(1, key);
                pair.String(2, value);
            });
        }

        if (Crs is not null)
        {
            w.String(8, Crs);
        }

        if (Algorithm is { } a)
        {
            w.UInt64(9, (ulong)a);
        }
    }
}

internal sealed class StripeInformation
{
    public ulong Offset { get; set; }
    public ulong IndexLength { get; set; }
    public ulong DataLength { get; set; }
    public ulong FooterLength { get; set; }
    public ulong NumberOfRows { get; set; }

    /// <summary>Encryption stripe id for IVs; when absent it is one more than the previous stripe's (first: 1).</summary>
    public ulong? EncryptStripeId { get; set; }

    /// <summary>Per variant, the encrypted local key used from this stripe on (inherited when absent).</summary>
    public List<byte[]> EncryptedLocalKeys { get; } = [];

    public static StripeInformation Parse(ReadOnlySpan<byte> bytes)
    {
        var s = new StripeInformation();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Offset = r.ReadVarint(); break;
                case 2: s.IndexLength = r.ReadVarint(); break;
                case 3: s.DataLength = r.ReadVarint(); break;
                case 4: s.FooterLength = r.ReadVarint(); break;
                case 5: s.NumberOfRows = r.ReadVarint(); break;
                case 6: s.EncryptStripeId = r.ReadVarint(); break;
                case 7: s.EncryptedLocalKeys.Add(r.ReadBytes().ToArray()); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    public void Write(ProtoWriter w)
    {
        w.UInt64(1, Offset);
        w.UInt64(2, IndexLength);
        w.UInt64(3, DataLength);
        w.UInt64(4, FooterLength);
        w.UInt64(5, NumberOfRows);
        if (EncryptStripeId is { } id)
        {
            w.UInt64(6, id);
        }

        foreach (var key in EncryptedLocalKeys)
        {
            w.Bytes(7, key);
        }
    }
}

internal sealed class IntegerStatistics
{
    public long? Minimum { get; set; }
    public long? Maximum { get; set; }
    public long? Sum { get; set; }
}

internal sealed class DoubleStatistics
{
    public double? Minimum { get; set; }
    public double? Maximum { get; set; }
    public double? Sum { get; set; }
}

internal sealed class StringStatistics
{
    public string? Minimum { get; set; }
    public string? Maximum { get; set; }
    public long? Sum { get; set; }
    public string? LowerBound { get; set; }
    public string? UpperBound { get; set; }
}

internal sealed class DecimalStatistics
{
    public string? Minimum { get; set; }
    public string? Maximum { get; set; }
    public string? Sum { get; set; }
}

internal sealed class DateStatistics
{
    public int? Minimum { get; set; }
    public int? Maximum { get; set; }
}

internal sealed class TimestampStatistics
{
    public long? Minimum { get; set; }
    public long? Maximum { get; set; }
    public long? MinimumUtc { get; set; }
    public long? MaximumUtc { get; set; }

    /// <summary>Nanoseconds within the millisecond, plus one (absent: 0 for the minimum, 999,999 for the maximum).</summary>
    public int? MinimumNanos { get; set; }

    public int? MaximumNanos { get; set; }
}

/// <summary>ORC <c>ColumnStatistics</c> (the subset this library reads and writes).</summary>
internal sealed class ColumnStatistics
{
    public ulong? NumberOfValues { get; set; }
    public bool? HasNull { get; set; }
    public ulong? BytesOnDisk { get; set; }
    public IntegerStatistics? Int { get; set; }
    public DoubleStatistics? Double { get; set; }
    public StringStatistics? String { get; set; }
    public List<ulong>? BucketCounts { get; set; }
    public DecimalStatistics? Decimal { get; set; }
    public DateStatistics? Date { get; set; }
    public long? BinarySum { get; set; }
    public TimestampStatistics? Timestamp { get; set; }

    public static ColumnStatistics Parse(ReadOnlySpan<byte> bytes)
    {
        var s = new ColumnStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.NumberOfValues = r.ReadVarint(); break;
                case 2: s.Int = ParseInt(r.ReadBytes()); break;
                case 3: s.Double = ParseDouble(r.ReadBytes()); break;
                case 4: s.String = ParseString(r.ReadBytes()); break;
                case 5: s.BucketCounts = ParseBucket(r.ReadBytes()); break;
                case 6: s.Decimal = ParseDecimal(r.ReadBytes()); break;
                case 7: s.Date = ParseDate(r.ReadBytes()); break;
                case 8: s.BinarySum = ParseBinary(r.ReadBytes()); break;
                case 9: s.Timestamp = ParseTimestamp(r.ReadBytes()); break;
                case 10: s.HasNull = r.ReadBool(); break;
                case 11: s.BytesOnDisk = r.ReadVarint(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static IntegerStatistics ParseInt(ReadOnlySpan<byte> bytes)
    {
        var s = new IntegerStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadSInt64(); break;
                case 2: s.Maximum = r.ReadSInt64(); break;
                case 3: s.Sum = r.ReadSInt64(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static DoubleStatistics ParseDouble(ReadOnlySpan<byte> bytes)
    {
        var s = new DoubleStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1 when wire == ProtoReader.Fixed64: s.Minimum = r.ReadDouble(); break;
                case 2 when wire == ProtoReader.Fixed64: s.Maximum = r.ReadDouble(); break;
                case 3 when wire == ProtoReader.Fixed64: s.Sum = r.ReadDouble(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static StringStatistics ParseString(ReadOnlySpan<byte> bytes)
    {
        var s = new StringStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadString(); break;
                case 2: s.Maximum = r.ReadString(); break;
                case 3: s.Sum = r.ReadSInt64(); break;
                case 4: s.LowerBound = r.ReadString(); break;
                case 5: s.UpperBound = r.ReadString(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static List<ulong> ParseBucket(ReadOnlySpan<byte> bytes)
    {
        var counts = new List<ulong>();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field == 1)
            {
                r.ReadRepeatedVarint(wire, counts);
            }
            else
            {
                r.Skip(wire);
            }
        }

        return counts;
    }

    private static DecimalStatistics ParseDecimal(ReadOnlySpan<byte> bytes)
    {
        var s = new DecimalStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadString(); break;
                case 2: s.Maximum = r.ReadString(); break;
                case 3: s.Sum = r.ReadString(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static DateStatistics ParseDate(ReadOnlySpan<byte> bytes)
    {
        var s = new DateStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadSInt32(); break;
                case 2: s.Maximum = r.ReadSInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static TimestampStatistics ParseTimestamp(ReadOnlySpan<byte> bytes)
    {
        var s = new TimestampStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadSInt64(); break;
                case 2: s.Maximum = r.ReadSInt64(); break;
                case 3: s.MinimumUtc = r.ReadSInt64(); break;
                case 4: s.MaximumUtc = r.ReadSInt64(); break;
                case 5: s.MinimumNanos = r.ReadInt32(); break;
                case 6: s.MaximumNanos = r.ReadInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static long? ParseBinary(ReadOnlySpan<byte> bytes)
    {
        long? sum = null;
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field == 1)
            {
                sum = r.ReadSInt64();
            }
            else
            {
                r.Skip(wire);
            }
        }

        return sum;
    }

    public void Write(ProtoWriter w)
    {
        if (NumberOfValues is { } n)
        {
            w.UInt64(1, n);
        }

        if (Int is { } i)
        {
            w.Message(2, m =>
            {
                if (i.Minimum is { } min)
                {
                    m.SInt64(1, min);
                }

                if (i.Maximum is { } max)
                {
                    m.SInt64(2, max);
                }

                if (i.Sum is { } sum)
                {
                    m.SInt64(3, sum);
                }
            });
        }

        if (Double is { } d)
        {
            w.Message(3, m =>
            {
                if (d.Minimum is { } min)
                {
                    m.Double(1, min);
                }

                if (d.Maximum is { } max)
                {
                    m.Double(2, max);
                }

                if (d.Sum is { } sum)
                {
                    m.Double(3, sum);
                }
            });
        }

        if (String is { } s)
        {
            w.Message(4, m =>
            {
                if (s.Minimum is not null)
                {
                    m.String(1, s.Minimum);
                }

                if (s.Maximum is not null)
                {
                    m.String(2, s.Maximum);
                }

                if (s.Sum is { } sum)
                {
                    m.SInt64(3, sum);
                }
            });
        }

        if (BucketCounts is { } b)
        {
            w.Message(5, m => m.PackedVarints(1, b));
        }

        if (Decimal is { } dec)
        {
            w.Message(6, m =>
            {
                if (dec.Minimum is not null)
                {
                    m.String(1, dec.Minimum);
                }

                if (dec.Maximum is not null)
                {
                    m.String(2, dec.Maximum);
                }

                if (dec.Sum is not null)
                {
                    m.String(3, dec.Sum);
                }
            });
        }

        if (Date is { } date)
        {
            w.Message(7, m =>
            {
                if (date.Minimum is { } min)
                {
                    m.SInt64(1, min);
                }

                if (date.Maximum is { } max)
                {
                    m.SInt64(2, max);
                }
            });
        }

        if (BinarySum is { } bsum)
        {
            w.Message(8, m => m.SInt64(1, bsum));
        }

        if (Timestamp is { } ts)
        {
            w.Message(9, m =>
            {
                if (ts.Minimum is { } min)
                {
                    m.SInt64(1, min);
                }

                if (ts.Maximum is { } max)
                {
                    m.SInt64(2, max);
                }

                if (ts.MinimumUtc is { } minUtc)
                {
                    m.SInt64(3, minUtc);
                }

                if (ts.MaximumUtc is { } maxUtc)
                {
                    m.SInt64(4, maxUtc);
                }

                if (ts.MinimumNanos is { } minNanos)
                {
                    m.UInt64(5, (ulong)minNanos);
                }

                if (ts.MaximumNanos is { } maxNanos)
                {
                    m.UInt64(6, (ulong)maxNanos);
                }
            });
        }

        if (HasNull is { } hn)
        {
            w.Bool(10, hn);
        }

        if (BytesOnDisk is { } bod)
        {
            w.UInt64(11, bod);
        }
    }
}

internal sealed class Footer
{
    public ulong HeaderLength { get; set; }
    public ulong ContentLength { get; set; }
    public List<StripeInformation> Stripes { get; } = [];
    public List<OrcTypeProto> Types { get; } = [];
    public List<KeyValuePair<string, byte[]>> Metadata { get; } = [];
    public ulong NumberOfRows { get; set; }
    public List<ColumnStatistics> Statistics { get; } = [];
    public uint RowIndexStride { get; set; }
    public uint? Writer { get; set; }
    public FileEncryption? Encryption { get; set; }
    public int? Calendar { get; set; }
    public string? SoftwareVersion { get; set; }

    public static Footer Parse(ReadOnlySpan<byte> bytes)
    {
        var f = new Footer();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: f.HeaderLength = r.ReadVarint(); break;
                case 2: f.ContentLength = r.ReadVarint(); break;
                case 3: f.Stripes.Add(StripeInformation.Parse(r.ReadBytes())); break;
                case 4: f.Types.Add(OrcTypeProto.Parse(r.ReadBytes())); break;
                case 5: f.Metadata.Add(ParseUserMetadata(r.ReadBytes())); break;
                case 6: f.NumberOfRows = r.ReadVarint(); break;
                case 7: f.Statistics.Add(ColumnStatistics.Parse(r.ReadBytes())); break;
                case 8: f.RowIndexStride = r.ReadUInt32(); break;
                case 9: f.Writer = r.ReadUInt32(); break;
                case 10: f.Encryption = FileEncryption.Parse(r.ReadBytes()); break;
                case 11: f.Calendar = r.ReadInt32(); break;
                case 12: f.SoftwareVersion = r.ReadString(); break;
                default: r.Skip(wire); break;
            }
        }

        return f;
    }

    private static KeyValuePair<string, byte[]> ParseUserMetadata(ReadOnlySpan<byte> bytes)
    {
        var r = new ProtoReader(bytes);
        var name = "";
        byte[] value = [];
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: name = r.ReadString(); break;
                case 2: value = r.ReadBytes().ToArray(); break;
                default: r.Skip(wire); break;
            }
        }

        return new(name, value);
    }

    public byte[] ToBytes()
    {
        var w = new ProtoWriter();
        w.UInt64(1, HeaderLength);
        w.UInt64(2, ContentLength);
        foreach (var s in Stripes)
        {
            w.Message(3, s.Write);
        }

        foreach (var t in Types)
        {
            w.Message(4, t.Write);
        }

        foreach (var (name, value) in Metadata)
        {
            w.Message(5, m =>
            {
                m.String(1, name);
                m.Bytes(2, value);
            });
        }

        w.UInt64(6, NumberOfRows);
        foreach (var s in Statistics)
        {
            w.Message(7, s.Write);
        }

        w.UInt64(8, RowIndexStride);
        if (Writer is { } writer)
        {
            w.UInt64(9, writer);
        }

        if (Encryption is not null)
        {
            w.Message(10, Encryption.Write);
        }

        if (Calendar is { } calendar)
        {
            w.UInt64(11, (ulong)calendar);
        }

        if (SoftwareVersion is not null)
        {
            w.String(12, SoftwareVersion);
        }

        return w.ToArray();
    }
}

internal sealed class StreamInfo
{
    public OrcStreamKind Kind { get; set; }
    public int Column { get; set; }
    public ulong Length { get; set; }

    public static StreamInfo Parse(ReadOnlySpan<byte> bytes)
    {
        var s = new StreamInfo();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Kind = (OrcStreamKind)r.ReadInt32(); break;
                case 2: s.Column = checked((int)r.ReadUInt32()); break;
                case 3: s.Length = r.ReadVarint(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    public void Write(ProtoWriter w)
    {
        w.UInt64(1, (ulong)Kind);
        w.UInt64(2, (ulong)Column);
        w.UInt64(3, Length);
    }
}

internal sealed class ColumnEncoding
{
    public OrcEncodingKind Kind { get; set; }
    public uint DictionarySize { get; set; }

    /// <summary>Bloom filter encoding: 0 original, 1 UTF-8 with UTC timestamps.</summary>
    public uint? BloomEncoding { get; set; }

    public bool IsV2 => Kind is OrcEncodingKind.DirectV2 or OrcEncodingKind.DictionaryV2;
    public bool IsDictionary => Kind is OrcEncodingKind.Dictionary or OrcEncodingKind.DictionaryV2;

    public static ColumnEncoding Parse(ReadOnlySpan<byte> bytes)
    {
        var e = new ColumnEncoding();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: e.Kind = (OrcEncodingKind)r.ReadInt32(); break;
                case 2: e.DictionarySize = r.ReadUInt32(); break;
                case 3: e.BloomEncoding = r.ReadUInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        return e;
    }

    public void Write(ProtoWriter w)
    {
        w.UInt64(1, (ulong)Kind);
        if (IsDictionary)
        {
            w.UInt64(2, DictionarySize);
        }

        if (BloomEncoding is { } bloom)
        {
            w.UInt64(3, bloom);
        }
    }
}

internal sealed class StripeFooter
{
    public List<StreamInfo> Streams { get; } = [];
    public List<ColumnEncoding> Columns { get; } = [];
    public string? WriterTimezone { get; set; }

    /// <summary>Per encryption variant: its encrypted streams and the encodings of its columns.</summary>
    public List<StripeEncryptionVariant> Encryption { get; } = [];

    public static StripeFooter Parse(ReadOnlySpan<byte> bytes)
    {
        var f = new StripeFooter();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: f.Streams.Add(StreamInfo.Parse(r.ReadBytes())); break;
                case 2: f.Columns.Add(ColumnEncoding.Parse(r.ReadBytes())); break;
                case 3: f.WriterTimezone = r.ReadString(); break;
                case 4: f.Encryption.Add(StripeEncryptionVariant.Parse(r.ReadBytes())); break;
                default: r.Skip(wire); break;
            }
        }

        return f;
    }

    public byte[] ToBytes()
    {
        var w = new ProtoWriter();
        foreach (var s in Streams)
        {
            w.Message(1, s.Write);
        }

        foreach (var c in Columns)
        {
            w.Message(2, c.Write);
        }

        if (WriterTimezone is not null)
        {
            w.String(3, WriterTimezone);
        }

        foreach (var variant in Encryption)
        {
            w.Message(4, variant.Write);
        }

        return w.ToArray();
    }
}

/// <summary>The file's metadata section: per-stripe column statistics.</summary>
internal static class OrcMetadataSection
{
    public static List<List<ColumnStatistics>> Parse(ReadOnlySpan<byte> bytes)
    {
        var stripes = new List<List<ColumnStatistics>>();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field != 1)
            {
                r.Skip(wire);
                continue;
            }

            var columns = new List<ColumnStatistics>();
            var inner = new ProtoReader(r.ReadBytes());
            while (inner.Next(out var f2, out var w2))
            {
                if (f2 == 1)
                {
                    columns.Add(ColumnStatistics.Parse(inner.ReadBytes()));
                }
                else
                {
                    inner.Skip(w2);
                }
            }

            stripes.Add(columns);
        }

        return stripes;
    }

    public static byte[] ToBytes(IEnumerable<IReadOnlyList<ColumnStatistics>> stripes)
    {
        var w = new ProtoWriter();
        foreach (var stripe in stripes)
        {
            w.Message(1, m =>
            {
                foreach (var c in stripe)
                {
                    m.Message(1, c.Write);
                }
            });
        }

        return w.ToArray();
    }
}
