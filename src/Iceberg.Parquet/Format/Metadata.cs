using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Format;

internal sealed class RowGroup
{
    public List<ColumnChunk> Columns { get; set; } = [];
    public long TotalByteSize { get; set; }
    public long NumRows { get; set; }
    public long? FileOffset { get; set; }
    public long? TotalCompressedSize { get; set; }
    public short? Ordinal { get; set; }

    /// <summary>The offset of the row group's first page, as used for split planning.</summary>
    public long StartOffset
    {
        get
        {
            if (Columns.Count > 0 && Columns[0].MetaData is { } m)
            {
                return m.StartOffset;
            }

            return FileOffset ?? 4;
        }
    }

    public static RowGroup Read(CompactReader r)
    {
        var g = new RowGroup();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        g.Columns.Add(ColumnChunk.Read(r));
                    }

                    return true;
                }

                case 2: g.TotalByteSize = r.ReadI64(); return true;
                case 3: g.NumRows = r.ReadI64(); return true;
                case 5: g.FileOffset = r.ReadI64(); return true;
                case 6: g.TotalCompressedSize = r.ReadI64(); return true;
                case 7: g.Ordinal = r.ReadI16(); return true;
                default: return false;
            }
        });
        return g;
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        w.WriteFieldBegin(1, CompactType.List);
        w.WriteListBegin(CompactType.Struct, Columns.Count);
        foreach (var c in Columns)
        {
            c.Write(w);
        }

        w.WriteI64Field(2, TotalByteSize);
        w.WriteI64Field(3, NumRows);
        if (FileOffset is { } fo)
        {
            w.WriteI64Field(5, fo);
        }

        if (TotalCompressedSize is { } tcs)
        {
            w.WriteI64Field(6, tcs);
        }

        if (Ordinal is { } ord)
        {
            w.WriteI16Field(7, ord);
        }

        w.WriteStructEnd();
    }
}

internal sealed class FileMetaData
{
    public int Version { get; set; }
    public List<SchemaElement> Schema { get; set; } = [];
    public long NumRows { get; set; }
    public List<RowGroup> RowGroups { get; set; } = [];
    public List<KeyValue>? KeyValueMetadata { get; set; }
    public string? CreatedBy { get; set; }

    /// <summary>Number of leaf columns with a TypeDefinedOrder column order (written as such).</summary>
    public int ColumnOrderCount { get; set; }

    /// <summary>Set in plaintext-footer encrypted files.</summary>
    public EncryptionAlgorithm? EncryptionAlgorithm { get; set; }

    public byte[]? FooterSigningKeyMetadata { get; set; }

    public string? GetKeyValue(string key) => KeyValueMetadata?.FirstOrDefault(kv => kv.Key == key)?.Value;

    public static FileMetaData Read(CompactReader r)
    {
        var m = new FileMetaData();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: m.Version = r.ReadI32(); return true;
                case 2:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        m.Schema.Add(SchemaElement.Read(r));
                    }

                    return true;
                }

                case 3: m.NumRows = r.ReadI64(); return true;
                case 4:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        m.RowGroups.Add(RowGroup.Read(r));
                    }

                    return true;
                }

                case 5:
                {
                    var (_, count) = r.ReadListBegin();
                    m.KeyValueMetadata = [];
                    for (var i = 0; i < count; i++)
                    {
                        m.KeyValueMetadata.Add(KeyValue.Read(r));
                    }

                    return true;
                }

                case 6: m.CreatedBy = r.ReadString(); return true;
                case 7:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        r.Skip(CompactType.Struct);
                    }

                    m.ColumnOrderCount = count;
                    return true;
                }

                case 8 when type == CompactType.Struct: m.EncryptionAlgorithm = EncryptionAlgorithm.Read(r); return true;
                case 9 when type == CompactType.Binary: m.FooterSigningKeyMetadata = r.ReadBinary(); return true;
                default: return false;
            }
        });
        return m;
    }

    public byte[] Serialize()
    {
        var w = new CompactWriter();
        w.WriteStructBegin();
        w.WriteI32Field(1, Version);
        w.WriteFieldBegin(2, CompactType.List);
        w.WriteListBegin(CompactType.Struct, Schema.Count);
        foreach (var e in Schema)
        {
            e.Write(w);
        }

        w.WriteI64Field(3, NumRows);
        w.WriteFieldBegin(4, CompactType.List);
        w.WriteListBegin(CompactType.Struct, RowGroups.Count);
        foreach (var g in RowGroups)
        {
            g.Write(w);
        }

        if (KeyValueMetadata is { Count: > 0 })
        {
            w.WriteFieldBegin(5, CompactType.List);
            w.WriteListBegin(CompactType.Struct, KeyValueMetadata.Count);
            foreach (var kv in KeyValueMetadata)
            {
                kv.Write(w);
            }
        }

        if (CreatedBy is not null)
        {
            w.WriteStringField(6, CreatedBy);
        }

        if (ColumnOrderCount > 0)
        {
            // ColumnOrder union { 1: TypeDefinedOrder TYPE_ORDER } for every leaf column.
            w.WriteFieldBegin(7, CompactType.List);
            w.WriteListBegin(CompactType.Struct, ColumnOrderCount);
            for (var i = 0; i < ColumnOrderCount; i++)
            {
                w.WriteStructBegin();
                w.WriteFieldBegin(1, CompactType.Struct);
                w.WriteStructBegin();
                w.WriteStructEnd();
                w.WriteStructEnd();
            }
        }

        if (EncryptionAlgorithm is not null)
        {
            w.WriteFieldBegin(8, CompactType.Struct);
            EncryptionAlgorithm.Write(w);
        }

        if (FooterSigningKeyMetadata is not null)
        {
            w.WriteBinaryField(9, FooterSigningKeyMetadata);
        }

        w.WriteStructEnd();
        return w.ToArray();
    }
}
