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
