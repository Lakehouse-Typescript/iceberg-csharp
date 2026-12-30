namespace Iceberg.Orc.Proto;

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
