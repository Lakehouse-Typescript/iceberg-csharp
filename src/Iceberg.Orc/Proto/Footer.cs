namespace Iceberg.Orc.Proto;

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
