namespace Iceberg.Orc.Proto;

/// <summary>ORC <c>RowIndexEntry</c>: stream positions at the start of a row group plus its statistics.</summary>
internal sealed class RowIndexEntry
{
    public List<ulong> Positions { get; } = [];
    public ColumnStatistics? Statistics { get; set; }

    public void Write(ProtoWriter w)
    {
        if (Positions.Count > 0)
        {
            w.PackedVarints(1, Positions);
        }

        if (Statistics is not null)
        {
            w.Message(2, Statistics.Write);
        }
    }
}

/// <summary>ORC <c>RowIndex</c> (one entry per row group of a stripe).</summary>
internal static class RowIndexMessage
{
    public static List<RowIndexEntry> Parse(ReadOnlySpan<byte> bytes)
    {
        var entries = new List<RowIndexEntry>();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field != 1)
            {
                r.Skip(wire);
                continue;
            }

            var entry = new RowIndexEntry();
            var inner = new ProtoReader(r.ReadBytes());
            while (inner.Next(out var f, out var w))
            {
                switch (f)
                {
                    case 1: inner.ReadRepeatedVarint(w, entry.Positions); break;
                    case 2: entry.Statistics = ColumnStatistics.Parse(inner.ReadBytes()); break;
                    default: inner.Skip(w); break;
                }
            }

            entries.Add(entry);
        }

        return entries;
    }

    public static byte[] ToBytes(IEnumerable<RowIndexEntry> entries)
    {
        var w = new ProtoWriter();
        foreach (var e in entries)
        {
            w.Message(1, e.Write);
        }

        return w.ToArray();
    }
}

/// <summary>ORC <c>BloomFilter</c>: either the original <c>bitset</c> longs or the UTF-8 era little-endian bytes.</summary>
internal sealed class BloomFilterProto
{
    public uint NumHashFunctions { get; set; }
    public List<ulong> Bitset { get; } = [];
    public byte[]? Utf8Bitset { get; set; }

    /// <summary>A pre-release Hive layout whose hashing is unknown; such filters are not used.</summary>
    public bool Legacy { get; set; }

    public static List<BloomFilterProto> ParseIndex(ReadOnlySpan<byte> bytes)
    {
        var filters = new List<BloomFilterProto>();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field != 1)
            {
                r.Skip(wire);
                continue;
            }

            var bf = new BloomFilterProto();
            uint field1 = 0;
            var fixedBits = new List<ulong>();
            var varintBits = new List<ulong>();
            var inner = new ProtoReader(r.ReadBytes());
            while (inner.Next(out var f, out var w))
            {
                switch (f)
                {
                    case 1: field1 = inner.ReadUInt32(); break;
                    case 2 when w == ProtoReader.LengthDelimited:
                    {
                        var packed = inner.ReadBytes();
                        for (var i = 0; i + 8 <= packed.Length; i += 8)
                        {
                            fixedBits.Add(System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(packed[i..]));
                        }

                        break;
                    }

                    case 2 when w == ProtoReader.Fixed64: fixedBits.Add(inner.ReadFixed64()); break;
                    case 3 when w == ProtoReader.LengthDelimited: bf.Utf8Bitset = inner.ReadBytes().ToArray(); break;
                    case 3 when w == ProtoReader.Varint: varintBits.Add(inner.ReadVarint()); break;
                    default: inner.Skip(w); break;
                }
            }

            if (varintBits.Count > 0 && bf.Utf8Bitset is null)
            {
                // Pre-release Hive layout (expected entries, fpp as a double, bit set as varints): not usable.
                bf.Legacy = true;
            }
            else
            {
                bf.NumHashFunctions = field1;
                bf.Bitset.AddRange(fixedBits);
            }

            filters.Add(bf);
        }

        return filters;
    }

    public static byte[] IndexToBytes(IEnumerable<BloomFilterProto> filters)
    {
        var w = new ProtoWriter();
        foreach (var f in filters)
        {
            w.Message(1, m =>
            {
                m.UInt64(1, f.NumHashFunctions);
                if (f.Utf8Bitset is not null)
                {
                    m.Bytes(3, f.Utf8Bitset);
                }
            });
        }

        return w.ToArray();
    }
}

internal enum OrcEncryptionAlgorithm
{
    Unknown = 0,
    AesCtr128 = 1,
    AesCtr256 = 2,
}

internal enum OrcKeyProviderKind
{
    Unknown = 0,
    Hadoop = 1,
    Aws = 2,
    Gcp = 3,
    Azure = 4,
}

internal sealed class EncryptionKeyProto
{
    public string KeyName { get; set; } = "";
    public uint KeyVersion { get; set; }
    public OrcEncryptionAlgorithm Algorithm { get; set; }
}

internal sealed class EncryptionVariantProto
{
    public int Root { get; set; }
    public int Key { get; set; }
    public byte[] EncryptedKey { get; set; } = [];

    /// <summary>One STRIPE_STATISTICS stream per column of the variant, stored after the stripes.</summary>
    public List<StreamInfo> StripeStatistics { get; } = [];

    /// <summary>Encrypted, compressed <c>FileStatistics</c> for the variant's columns.</summary>
    public byte[]? FileStatistics { get; set; }
}

internal sealed class DataMaskProto
{
    public string Name { get; set; } = "";
    public List<string> Parameters { get; } = [];
    public List<int> Columns { get; } = [];
}

/// <summary>ORC <c>Encryption</c> (footer field 10): masks, keys, variants and the key provider.</summary>
internal sealed class FileEncryption
{
    public List<DataMaskProto> Masks { get; } = [];
    public List<EncryptionKeyProto> Keys { get; } = [];
    public List<EncryptionVariantProto> Variants { get; } = [];
    public OrcKeyProviderKind KeyProvider { get; set; }

    public static FileEncryption Parse(ReadOnlySpan<byte> bytes)
    {
        var e = new FileEncryption();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: e.Masks.Add(ParseMask(r.ReadBytes())); break;
                case 2: e.Keys.Add(ParseKey(r.ReadBytes())); break;
                case 3: e.Variants.Add(ParseVariant(r.ReadBytes())); break;
                case 4: e.KeyProvider = (OrcKeyProviderKind)r.ReadInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        return e;
    }

    private static DataMaskProto ParseMask(ReadOnlySpan<byte> bytes)
    {
        var m = new DataMaskProto();
        var r = new ProtoReader(bytes);
        var columns = new List<ulong>();
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: m.Name = r.ReadString(); break;
                case 2: m.Parameters.Add(r.ReadString()); break;
                case 3: r.ReadRepeatedVarint(wire, columns); break;
                default: r.Skip(wire); break;
            }
        }

        m.Columns.AddRange(columns.Select(c => checked((int)c)));
        return m;
    }

    private static EncryptionKeyProto ParseKey(ReadOnlySpan<byte> bytes)
    {
        var k = new EncryptionKeyProto();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: k.KeyName = r.ReadString(); break;
                case 2: k.KeyVersion = r.ReadUInt32(); break;
                case 3: k.Algorithm = (OrcEncryptionAlgorithm)r.ReadInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        return k;
    }

    private static EncryptionVariantProto ParseVariant(ReadOnlySpan<byte> bytes)
    {
        var v = new EncryptionVariantProto();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: v.Root = checked((int)r.ReadUInt32()); break;
                case 2: v.Key = checked((int)r.ReadUInt32()); break;
                case 3: v.EncryptedKey = r.ReadBytes().ToArray(); break;
                case 4: v.StripeStatistics.Add(StreamInfo.Parse(r.ReadBytes())); break;
                case 5: v.FileStatistics = r.ReadBytes().ToArray(); break;
                default: r.Skip(wire); break;
            }
        }

        return v;
    }

    public void Write(ProtoWriter w)
    {
        foreach (var mask in Masks)
        {
            w.Message(1, m =>
            {
                m.String(1, mask.Name);
                foreach (var p in mask.Parameters)
                {
                    m.String(2, p);
                }

                m.PackedVarints(3, mask.Columns.Select(c => (ulong)c));
            });
        }

        foreach (var key in Keys)
        {
            w.Message(2, m =>
            {
                m.String(1, key.KeyName);
                m.UInt64(2, key.KeyVersion);
                m.UInt64(3, (ulong)key.Algorithm);
            });
        }

        foreach (var variant in Variants)
        {
            w.Message(3, m =>
            {
                m.UInt64(1, (ulong)variant.Root);
                m.UInt64(2, (ulong)variant.Key);
                m.Bytes(3, variant.EncryptedKey);
                foreach (var s in variant.StripeStatistics)
                {
                    m.Message(4, s.Write);
                }

                if (variant.FileStatistics is not null)
                {
                    m.Bytes(5, variant.FileStatistics);
                }
            });
        }

        w.UInt64(4, (ulong)KeyProvider);
    }
}

/// <summary>A variant's encrypted streams and column encodings within one stripe.</summary>
internal sealed class StripeEncryptionVariant
{
    public List<StreamInfo> Streams { get; } = [];
    public List<ColumnEncoding> Encodings { get; } = [];

    public static StripeEncryptionVariant Parse(ReadOnlySpan<byte> bytes)
    {
        var v = new StripeEncryptionVariant();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: v.Streams.Add(StreamInfo.Parse(r.ReadBytes())); break;
                case 2: v.Encodings.Add(ColumnEncoding.Parse(r.ReadBytes())); break;
                default: r.Skip(wire); break;
            }
        }

        return v;
    }

    public void Write(ProtoWriter w)
    {
        foreach (var s in Streams)
        {
            w.Message(1, s.Write);
        }

        foreach (var e in Encodings)
        {
            w.Message(2, e.Write);
        }
    }
}

/// <summary><c>FileStatistics</c> and <c>ColumnarStripeStatistics</c>: a repeated ColumnStatistics in field 1.</summary>
internal static class StatisticsList
{
    public static List<ColumnStatistics> Parse(ReadOnlySpan<byte> bytes)
    {
        var list = new List<ColumnStatistics>();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field == 1)
            {
                list.Add(ColumnStatistics.Parse(r.ReadBytes()));
            }
            else
            {
                r.Skip(wire);
            }
        }

        return list;
    }

    public static byte[] ToBytes(IEnumerable<ColumnStatistics> stats)
    {
        var w = new ProtoWriter();
        foreach (var s in stats)
        {
            w.Message(1, s.Write);
        }

        return w.ToArray();
    }
}
