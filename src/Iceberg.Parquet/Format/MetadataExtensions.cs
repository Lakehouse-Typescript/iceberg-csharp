using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Format;

// Thrift structures of the Parquet page index, bloom filters and modular encryption (parquet.thrift).

internal sealed record PageLocation(long Offset, int CompressedPageSize, long FirstRowIndex);

internal sealed class OffsetIndex
{
    public List<PageLocation> PageLocations { get; set; } = [];
    public List<long>? UnencodedByteArrayDataBytes { get; set; }

    public static OffsetIndex Read(CompactReader r)
    {
        var index = new OffsetIndex();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        long offset = 0, first = 0;
                        var size = 0;
                        LogicalType.ReadStruct(r, (fid, _) =>
                        {
                            switch (fid)
                            {
                                case 1: offset = r.ReadI64(); return true;
                                case 2: size = r.ReadI32(); return true;
                                case 3: first = r.ReadI64(); return true;
                                default: return false;
                            }
                        });
                        index.PageLocations.Add(new PageLocation(offset, size, first));
                    }

                    return true;
                }

                case 2:
                {
                    var (_, count) = r.ReadListBegin();
                    index.UnencodedByteArrayDataBytes = [];
                    for (var i = 0; i < count; i++)
                    {
                        index.UnencodedByteArrayDataBytes.Add(r.ReadI64());
                    }

                    return true;
                }

                default:
                    return false;
            }
        });
        return index;
    }

    public byte[] Serialize()
    {
        var w = new CompactWriter();
        w.WriteStructBegin();
        w.WriteFieldBegin(1, CompactType.List);
        w.WriteListBegin(CompactType.Struct, PageLocations.Count);
        foreach (var p in PageLocations)
        {
            w.WriteStructBegin();
            w.WriteI64Field(1, p.Offset);
            w.WriteI32Field(2, p.CompressedPageSize);
            w.WriteI64Field(3, p.FirstRowIndex);
            w.WriteStructEnd();
        }

        if (UnencodedByteArrayDataBytes is not null)
        {
            w.WriteFieldBegin(2, CompactType.List);
            w.WriteListBegin(CompactType.I64, UnencodedByteArrayDataBytes.Count);
            foreach (var b in UnencodedByteArrayDataBytes)
            {
                w.WriteI64(b);
            }
        }

        w.WriteStructEnd();
        return w.ToArray();
    }
}

internal enum BoundaryOrder
{
    Unordered = 0,
    Ascending = 1,
    Descending = 2,
}

internal sealed class ColumnIndex
{
    public List<bool> NullPages { get; set; } = [];
    public List<byte[]> MinValues { get; set; } = [];
    public List<byte[]> MaxValues { get; set; } = [];
    public BoundaryOrder BoundaryOrder { get; set; }
    public List<long>? NullCounts { get; set; }

    public static ColumnIndex Read(CompactReader r)
    {
        var index = new ColumnIndex();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1:
                {
                    var (_, count) = r.ReadListBegin();
                    for (var i = 0; i < count; i++)
                    {
                        index.NullPages.Add(r.ReadBool());
                    }

                    return true;
                }

                case 2 or 3:
                {
                    var (_, count) = r.ReadListBegin();
                    var target = id == 2 ? index.MinValues : index.MaxValues;
                    for (var i = 0; i < count; i++)
                    {
                        target.Add(r.ReadBinary());
                    }

                    return true;
                }

                case 4: index.BoundaryOrder = (BoundaryOrder)r.ReadI32(); return true;
                case 5:
                {
                    var (_, count) = r.ReadListBegin();
                    index.NullCounts = [];
                    for (var i = 0; i < count; i++)
                    {
                        index.NullCounts.Add(r.ReadI64());
                    }

                    return true;
                }

                default:
                    return false;
            }
        });
        return index;
    }

    public byte[] Serialize()
    {
        var w = new CompactWriter();
        w.WriteStructBegin();
        w.WriteFieldBegin(1, CompactType.List);
        w.WriteListBegin(CompactType.BooleanTrue, NullPages.Count);
        foreach (var b in NullPages)
        {
            w.WriteVarint(b ? 1u : 2u);
        }

        w.WriteFieldBegin(2, CompactType.List);
        w.WriteListBegin(CompactType.Binary, MinValues.Count);
        foreach (var v in MinValues)
        {
            w.WriteBinary(v);
        }

        w.WriteFieldBegin(3, CompactType.List);
        w.WriteListBegin(CompactType.Binary, MaxValues.Count);
        foreach (var v in MaxValues)
        {
            w.WriteBinary(v);
        }

        w.WriteI32Field(4, (int)BoundaryOrder);
        if (NullCounts is not null)
        {
            w.WriteFieldBegin(5, CompactType.List);
            w.WriteListBegin(CompactType.I64, NullCounts.Count);
            foreach (var c in NullCounts)
            {
                w.WriteI64(c);
            }
        }

        w.WriteStructEnd();
        return w.ToArray();
    }
}

/// <summary>BloomFilterHeader: split-block algorithm, xxHash64, uncompressed (the only defined options).</summary>
internal sealed class BloomFilterHeader
{
    public int NumBytes { get; set; }
    public bool IsSplitBlock { get; set; } = true;
    public bool IsXxHash { get; set; } = true;
    public bool IsUncompressed { get; set; } = true;

    public static BloomFilterHeader Read(CompactReader r)
    {
        var h = new BloomFilterHeader { IsSplitBlock = false, IsXxHash = false, IsUncompressed = false };
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: h.NumBytes = r.ReadI32(); return true;
                case 2 or 3 or 4 when type == CompactType.Struct:
                {
                    var known = false;
                    LogicalType.ReadStruct(r, (fid, ftype) =>
                    {
                        known |= fid == 1;
                        return false;
                    });
                    switch (id)
                    {
                        case 2: h.IsSplitBlock = known; break;
                        case 3: h.IsXxHash = known; break;
                        default: h.IsUncompressed = known; break;
                    }

                    return true;
                }

                default:
                    return false;
            }
        });
        return h;
    }

    public byte[] Serialize()
    {
        var w = new CompactWriter();
        w.WriteStructBegin();
        w.WriteI32Field(1, NumBytes);
        for (short id = 2; id <= 4; id++)
        {
            w.WriteFieldBegin(id, CompactType.Struct);
            w.WriteStructBegin();
            w.WriteFieldBegin(1, CompactType.Struct);
            w.WriteStructBegin();
            w.WriteStructEnd();
            w.WriteStructEnd();
        }

        w.WriteStructEnd();
        return w.ToArray();
    }
}

/// <summary>The EncryptionAlgorithm union (AES_GCM_V1 or AES_GCM_CTR_V1) with its AAD parameters.</summary>
internal sealed class EncryptionAlgorithm
{
    public bool IsCtr { get; set; }
    public byte[]? AadPrefix { get; set; }
    public byte[]? AadFileUnique { get; set; }
    public bool SupplyAadPrefix { get; set; }

    public static EncryptionAlgorithm Read(CompactReader r)
    {
        var a = new EncryptionAlgorithm();
        var found = false;
        LogicalType.ReadStruct(r, (id, type) =>
        {
            if (id is not (1 or 2) || type != CompactType.Struct)
            {
                return false;
            }

            found = true;
            a.IsCtr = id == 2;
            LogicalType.ReadStruct(r, (fid, ftype) =>
            {
                switch (fid)
                {
                    case 1: a.AadPrefix = r.ReadBinary(); return true;
                    case 2: a.AadFileUnique = r.ReadBinary(); return true;
                    case 3: a.SupplyAadPrefix = r.ReadBool(); return true;
                    default: return false;
                }
            });
            return true;
        });
        return found ? a : throw new NotSupportedException("Unknown Parquet encryption algorithm");
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        w.WriteFieldBegin(IsCtr ? (short)2 : (short)1, CompactType.Struct);
        w.WriteStructBegin();
        if (AadPrefix is not null)
        {
            w.WriteBinaryField(1, AadPrefix);
        }

        if (AadFileUnique is not null)
        {
            w.WriteBinaryField(2, AadFileUnique);
        }

        if (SupplyAadPrefix)
        {
            w.WriteBoolField(3, true);
        }

        w.WriteStructEnd();
        w.WriteStructEnd();
    }
}

/// <summary>FileCryptoMetaData: the plaintext prefix of an encrypted footer.</summary>
internal sealed class FileCryptoMetaData
{
    public EncryptionAlgorithm Algorithm { get; set; } = new();
    public byte[]? KeyMetadata { get; set; }

    public static FileCryptoMetaData Read(CompactReader r)
    {
        var m = new FileCryptoMetaData();
        EncryptionAlgorithm? algorithm = null;
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1 when type == CompactType.Struct: algorithm = EncryptionAlgorithm.Read(r); return true;
                case 2 when type == CompactType.Binary: m.KeyMetadata = r.ReadBinary(); return true;
                default: return false;
            }
        });
        m.Algorithm = algorithm ?? throw new ParquetException("Encrypted footer has no encryption algorithm");
        return m;
    }

    public byte[] Serialize()
    {
        var w = new CompactWriter();
        w.WriteStructBegin();
        w.WriteFieldBegin(1, CompactType.Struct);
        Algorithm.Write(w);
        if (KeyMetadata is not null)
        {
            w.WriteBinaryField(2, KeyMetadata);
        }

        w.WriteStructEnd();
        return w.ToArray();
    }
}

/// <summary>ColumnCryptoMetaData: encrypted with the footer key, or with a column key (path + key metadata).</summary>
internal sealed class ColumnCryptoMetaData
{
    public bool WithFooterKey { get; set; }
    public List<string> PathInSchema { get; set; } = [];
    public byte[]? KeyMetadata { get; set; }

    public static ColumnCryptoMetaData Read(CompactReader r)
    {
        var m = new ColumnCryptoMetaData();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1 when type == CompactType.Struct:
                    m.WithFooterKey = true;
                    r.Skip(type);
                    return true;
                case 2 when type == CompactType.Struct:
                    LogicalType.ReadStruct(r, (fid, ftype) =>
                    {
                        switch (fid)
                        {
                            case 1:
                            {
                                var (_, count) = r.ReadListBegin();
                                for (var i = 0; i < count; i++)
                                {
                                    m.PathInSchema.Add(r.ReadString());
                                }

                                return true;
                            }

                            case 2: m.KeyMetadata = r.ReadBinary(); return true;
                            default: return false;
                        }
                    });
                    return true;
                default:
                    return false;
            }
        });
        return m;
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        if (WithFooterKey)
        {
            w.WriteFieldBegin(1, CompactType.Struct);
            w.WriteStructBegin();
            w.WriteStructEnd();
        }
        else
        {
            w.WriteFieldBegin(2, CompactType.Struct);
            w.WriteStructBegin();
            w.WriteFieldBegin(1, CompactType.List);
            w.WriteListBegin(CompactType.Binary, PathInSchema.Count);
            foreach (var p in PathInSchema)
            {
                w.WriteString(p);
            }

            if (KeyMetadata is not null)
            {
                w.WriteBinaryField(2, KeyMetadata);
            }

            w.WriteStructEnd();
        }

        w.WriteStructEnd();
    }
}
