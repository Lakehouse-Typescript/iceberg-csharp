using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Format;

/// <summary>Column chunk / page statistics.</summary>
internal sealed class Statistics
{
    public byte[]? Max { get; set; }
    public byte[]? Min { get; set; }
    public long? NullCount { get; set; }
    public long? DistinctCount { get; set; }
    public byte[]? MaxValue { get; set; }
    public byte[]? MinValue { get; set; }
    public bool? IsMaxValueExact { get; set; }
    public bool? IsMinValueExact { get; set; }

    public static Statistics Read(CompactReader r)
    {
        var s = new Statistics();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: s.Max = r.ReadBinary(); return true;
                case 2: s.Min = r.ReadBinary(); return true;
                case 3: s.NullCount = r.ReadI64(); return true;
                case 4: s.DistinctCount = r.ReadI64(); return true;
                case 5: s.MaxValue = r.ReadBinary(); return true;
                case 6: s.MinValue = r.ReadBinary(); return true;
                case 7: s.IsMaxValueExact = r.ReadBool(); return true;
                case 8: s.IsMinValueExact = r.ReadBool(); return true;
                default: return false;
            }
        });
        return s;
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        if (Max is not null)
        {
            w.WriteBinaryField(1, Max);
        }

        if (Min is not null)
        {
            w.WriteBinaryField(2, Min);
        }

        if (NullCount is { } nc)
        {
            w.WriteI64Field(3, nc);
        }

        if (MaxValue is not null)
        {
            w.WriteBinaryField(5, MaxValue);
        }

        if (MinValue is not null)
        {
            w.WriteBinaryField(6, MinValue);
        }

        if (IsMaxValueExact is { } maxExact)
        {
            w.WriteBoolField(7, maxExact);
        }

        if (IsMinValueExact is { } minExact)
        {
            w.WriteBoolField(8, minExact);
        }

        w.WriteStructEnd();
    }
}

internal sealed class KeyValue
{
    public string Key { get; set; } = "";
    public string? Value { get; set; }

    public static KeyValue Read(CompactReader r)
    {
        var kv = new KeyValue();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: kv.Key = r.ReadString(); return true;
                case 2: kv.Value = r.ReadString(); return true;
                default: return false;
            }
        });
        return kv;
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        w.WriteStringField(1, Key);
        if (Value is not null)
        {
            w.WriteStringField(2, Value);
        }

        w.WriteStructEnd();
    }
}

internal sealed class ColumnMetaData
{
    public PhysicalType Type { get; set; }
    public List<ParquetEncoding> Encodings { get; set; } = [];
    public List<string> PathInSchema { get; set; } = [];
    public CompressionCodecKind Codec { get; set; }
    public long NumValues { get; set; }
    public long TotalUncompressedSize { get; set; }
    public long TotalCompressedSize { get; set; }
    public List<KeyValue>? KeyValueMetadata { get; set; }
    public long DataPageOffset { get; set; }
    public long? IndexPageOffset { get; set; }
    public long? DictionaryPageOffset { get; set; }
    public Statistics? Statistics { get; set; }
    public long? BloomFilterOffset { get; set; }
    public int? BloomFilterLength { get; set; }

    public ColumnMetaData Clone() => (ColumnMetaData)MemberwiseClone();

    /// <summary>Where the chunk's first page starts (the dictionary page when it is valid).</summary>
    public long StartOffset => DictionaryPageOffset is { } d && d > 0 && d < DataPageOffset ? d : DataPageOffset;

    public static ColumnMetaData Read(CompactReader r)
    {
        var m = new ColumnMetaData();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: m.Type = (PhysicalType)r.ReadI32(); return true;
                case 2:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        m.Encodings.Add((ParquetEncoding)r.ReadI32());
                    }

                    return true;
                }

                case 3:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        m.PathInSchema.Add(r.ReadString());
                    }

                    return true;
                }

                case 4: m.Codec = (CompressionCodecKind)r.ReadI32(); return true;
                case 5: m.NumValues = r.ReadI64(); return true;
                case 6: m.TotalUncompressedSize = r.ReadI64(); return true;
                case 7: m.TotalCompressedSize = r.ReadI64(); return true;
                case 8:
                {
                    var (_, count) = r.ReadListBegin();
                    m.KeyValueMetadata = [];
                    for (var i = 0; i < count; i++)
                    {
                        m.KeyValueMetadata.Add(KeyValue.Read(r));
                    }

                    return true;
                }

                case 9: m.DataPageOffset = r.ReadI64(); return true;
                case 10: m.IndexPageOffset = r.ReadI64(); return true;
                case 11: m.DictionaryPageOffset = r.ReadI64(); return true;
                case 12 when type == CompactType.Struct: m.Statistics = Statistics.Read(r); return true;
                case 14 when type == CompactType.I64: m.BloomFilterOffset = r.ReadI64(); return true;
                case 15 when type == CompactType.I32: m.BloomFilterLength = r.ReadI32(); return true;
                default: return false;
            }
        });
        return m;
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        w.WriteI32Field(1, (int)Type);
        w.WriteFieldBegin(2, CompactType.List);
        w.WriteListBegin(CompactType.I32, Encodings.Count);
        foreach (var e in Encodings)
        {
            w.WriteI32((int)e);
        }

        w.WriteFieldBegin(3, CompactType.List);
        w.WriteListBegin(CompactType.Binary, PathInSchema.Count);
        foreach (var p in PathInSchema)
        {
            w.WriteString(p);
        }

        w.WriteI32Field(4, (int)Codec);
        w.WriteI64Field(5, NumValues);
        w.WriteI64Field(6, TotalUncompressedSize);
        w.WriteI64Field(7, TotalCompressedSize);
        if (KeyValueMetadata is { Count: > 0 })
        {
            w.WriteFieldBegin(8, CompactType.List);
            w.WriteListBegin(CompactType.Struct, KeyValueMetadata.Count);
            foreach (var kv in KeyValueMetadata)
            {
                kv.Write(w);
            }
        }

        w.WriteI64Field(9, DataPageOffset);
        if (IndexPageOffset is { } ipo)
        {
            w.WriteI64Field(10, ipo);
        }

        if (DictionaryPageOffset is { } dpo)
        {
            w.WriteI64Field(11, dpo);
        }

        if (Statistics is not null)
        {
            w.WriteFieldBegin(12, CompactType.Struct);
            Statistics.Write(w);
        }

        if (BloomFilterOffset is { } bfo)
        {
            w.WriteI64Field(14, bfo);
        }

        if (BloomFilterLength is { } bfl)
        {
            w.WriteI32Field(15, bfl);
        }

        w.WriteStructEnd();
    }

    public byte[] Serialize()
    {
        var w = new CompactWriter();
        Write(w);
        return w.ToArray();
    }
}

internal sealed class ColumnChunk
{
    public string? FilePath { get; set; }
    public long FileOffset { get; set; }
    public ColumnMetaData? MetaData { get; set; }
    public long? OffsetIndexOffset { get; set; }
    public int? OffsetIndexLength { get; set; }
    public long? ColumnIndexOffset { get; set; }
    public int? ColumnIndexLength { get; set; }
    public ColumnCryptoMetaData? CryptoMetaData { get; set; }
    public byte[]? EncryptedColumnMetadata { get; set; }

    public static ColumnChunk Read(CompactReader r)
    {
        var c = new ColumnChunk();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: c.FilePath = r.ReadString(); return true;
                case 2: c.FileOffset = r.ReadI64(); return true;
                case 3 when type == CompactType.Struct: c.MetaData = ColumnMetaData.Read(r); return true;
                case 4 when type == CompactType.I64: c.OffsetIndexOffset = r.ReadI64(); return true;
                case 5 when type == CompactType.I32: c.OffsetIndexLength = r.ReadI32(); return true;
                case 6 when type == CompactType.I64: c.ColumnIndexOffset = r.ReadI64(); return true;
                case 7 when type == CompactType.I32: c.ColumnIndexLength = r.ReadI32(); return true;
                case 8 when type == CompactType.Struct: c.CryptoMetaData = ColumnCryptoMetaData.Read(r); return true;
                case 9 when type == CompactType.Binary: c.EncryptedColumnMetadata = r.ReadBinary(); return true;
                default: return false;
            }
        });
        return c;
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        if (FilePath is not null)
        {
            w.WriteStringField(1, FilePath);
        }

        w.WriteI64Field(2, FileOffset);
        if (MetaData is not null)
        {
            w.WriteFieldBegin(3, CompactType.Struct);
            MetaData.Write(w);
        }

        if (OffsetIndexOffset is { } oio)
        {
            w.WriteI64Field(4, oio);
        }

        if (OffsetIndexLength is { } oil)
        {
            w.WriteI32Field(5, oil);
        }

        if (ColumnIndexOffset is { } cio)
        {
            w.WriteI64Field(6, cio);
        }

        if (ColumnIndexLength is { } cil)
        {
            w.WriteI32Field(7, cil);
        }

        if (CryptoMetaData is not null)
        {
            w.WriteFieldBegin(8, CompactType.Struct);
            CryptoMetaData.Write(w);
        }

        if (EncryptedColumnMetadata is not null)
        {
            w.WriteBinaryField(9, EncryptedColumnMetadata);
        }

        w.WriteStructEnd();
    }
}
