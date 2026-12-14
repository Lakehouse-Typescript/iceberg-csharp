using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Format;

internal enum PhysicalType
{
    Boolean = 0,
    Int32 = 1,
    Int64 = 2,
    Int96 = 3,
    Float = 4,
    Double = 5,
    ByteArray = 6,
    FixedLenByteArray = 7,
}

internal enum Repetition
{
    Required = 0,
    Optional = 1,
    Repeated = 2,
}

internal enum ConvertedType
{
    Utf8 = 0,
    Map = 1,
    MapKeyValue = 2,
    List = 3,
    Enum = 4,
    Decimal = 5,
    Date = 6,
    TimeMillis = 7,
    TimeMicros = 8,
    TimestampMillis = 9,
    TimestampMicros = 10,
    Uint8 = 11,
    Uint16 = 12,
    Uint32 = 13,
    Uint64 = 14,
    Int8 = 15,
    Int16 = 16,
    Int32 = 17,
    Int64 = 18,
    Json = 19,
    Bson = 20,
    Interval = 21,
}

internal enum ParquetEncoding
{
    Plain = 0,
    PlainDictionary = 2,
    Rle = 3,
    BitPacked = 4,
    DeltaBinaryPacked = 5,
    DeltaLengthByteArray = 6,
    DeltaByteArray = 7,
    RleDictionary = 8,
    ByteStreamSplit = 9,

    /// <summary>Adaptive Lossless floating-Point (FLOAT and DOUBLE).</summary>
    Alp = 10,
}

internal enum CompressionCodecKind
{
    Uncompressed = 0,
    Snappy = 1,
    Gzip = 2,
    Lzo = 3,
    Brotli = 4,
    Lz4 = 5,
    Zstd = 6,
    Lz4Raw = 7,
}

internal enum PageType
{
    DataPage = 0,
    IndexPage = 1,
    DictionaryPage = 2,
    DataPageV2 = 3,
}

internal enum TimeUnit
{
    Millis,
    Micros,
    Nanos,
}

internal enum LogicalKind
{
    String,
    Map,
    List,
    Enum,
    Decimal,
    Date,
    Time,
    Timestamp,
    Integer,
    Unknown,
    Json,
    Bson,
    Uuid,
    Float16,
    Variant,
    Geometry,
    Geography,

    /// <summary>A logical type this reader does not know; the physical/converted type is used instead.</summary>
    Unrecognized,
}

/// <summary>The edge interpolation algorithms of the GEOGRAPHY logical type.</summary>
internal enum EdgeAlgorithm
{
    Spherical = 0,
    Vincenty = 1,
    Thomas = 2,
    Andoyer = 3,
    Karney = 4,
}

/// <summary>The LogicalType union of parquet.thrift.</summary>
internal sealed record LogicalType(LogicalKind Kind)
{
    public int Scale { get; init; }
    public int Precision { get; init; }
    public bool IsAdjustedToUtc { get; init; }
    public TimeUnit Unit { get; init; }
    public int BitWidth { get; init; }
    public bool IsSigned { get; init; } = true;
    public string? Crs { get; init; }
    public EdgeAlgorithm? Algorithm { get; init; }
    public int? SpecificationVersion { get; init; }

    public override string ToString() => Kind switch
    {
        LogicalKind.Decimal => $"DECIMAL({Precision},{Scale})",
        LogicalKind.Time or LogicalKind.Timestamp => $"{Kind.ToString().ToUpperInvariant()}({(IsAdjustedToUtc ? "true" : "false")},{Unit.ToString().ToUpperInvariant()})",
        LogicalKind.Integer => $"INTEGER({BitWidth},{(IsSigned ? "true" : "false")})",
        _ => Kind.ToString().ToUpperInvariant(),
    };

    public static LogicalType Read(CompactReader r)
    {
        LogicalType? result = null;
        r.ReadStructBegin();
        while (r.ReadFieldBegin(out var id, out var type))
        {
            if (type != CompactType.Struct)
            {
                r.Skip(type);
                continue;
            }

            switch (id)
            {
                case 1: result = Empty(r, LogicalKind.String); break;
                case 2: result = Empty(r, LogicalKind.Map); break;
                case 3: result = Empty(r, LogicalKind.List); break;
                case 4: result = Empty(r, LogicalKind.Enum); break;
                case 5:
                {
                    int scale = 0, precision = 0;
                    ReadStruct(r, (fid, ftype) =>
                    {
                        switch (fid)
                        {
                            case 1: scale = r.ReadI32(); return true;
                            case 2: precision = r.ReadI32(); return true;
                            default: return false;
                        }
                    });
                    result = new LogicalType(LogicalKind.Decimal) { Scale = scale, Precision = precision };
                    break;
                }

                case 6: result = Empty(r, LogicalKind.Date); break;
                case 7 or 8:
                {
                    var adjusted = false;
                    var unit = TimeUnit.Millis;
                    ReadStruct(r, (fid, ftype) =>
                    {
                        switch (fid)
                        {
                            case 1: adjusted = r.ReadBool(); return true;
                            case 2: unit = ReadTimeUnit(r); return true;
                            default: return false;
                        }
                    });
                    result = new LogicalType(id == 7 ? LogicalKind.Time : LogicalKind.Timestamp) { IsAdjustedToUtc = adjusted, Unit = unit };
                    break;
                }

                case 10:
                {
                    var width = 0;
                    var signed = true;
                    ReadStruct(r, (fid, ftype) =>
                    {
                        switch (fid)
                        {
                            case 1: width = r.ReadI8(); return true;
                            case 2: signed = r.ReadBool(); return true;
                            default: return false;
                        }
                    });
                    result = new LogicalType(LogicalKind.Integer) { BitWidth = width, IsSigned = signed };
                    break;
                }

                case 11: result = Empty(r, LogicalKind.Unknown); break;
                case 12: result = Empty(r, LogicalKind.Json); break;
                case 13: result = Empty(r, LogicalKind.Bson); break;
                case 14: result = Empty(r, LogicalKind.Uuid); break;
                case 15: result = Empty(r, LogicalKind.Float16); break;
                case 16:
                {
                    int? version = null;
                    ReadStruct(r, (fid, ftype) =>
                    {
                        if (fid == 1 && ftype == CompactType.Byte)
                        {
                            version = r.ReadI8();
                            return true;
                        }

                        return false;
                    });
                    result = new LogicalType(LogicalKind.Variant) { SpecificationVersion = version };
                    break;
                }

                case 17:
                {
                    string? crs = null;
                    ReadStruct(r, (fid, ftype) =>
                    {
                        if (fid == 1 && ftype == CompactType.Binary)
                        {
                            crs = r.ReadString();
                            return true;
                        }

                        return false;
                    });
                    result = new LogicalType(LogicalKind.Geometry) { Crs = crs };
                    break;
                }

                case 18:
                {
                    string? crs = null;
                    EdgeAlgorithm? algorithm = null;
                    ReadStruct(r, (fid, ftype) =>
                    {
                        switch (fid)
                        {
                            case 1 when ftype == CompactType.Binary: crs = r.ReadString(); return true;
                            case 2 when ftype == CompactType.I32: algorithm = (EdgeAlgorithm)r.ReadI32(); return true;
                            default: return false;
                        }
                    });
                    result = new LogicalType(LogicalKind.Geography) { Crs = crs, Algorithm = algorithm };
                    break;
                }

                default:
                    r.Skip(type);
                    result ??= new LogicalType(LogicalKind.Unrecognized);
                    break;
            }
        }

        r.ReadStructEnd();
        return result ?? new LogicalType(LogicalKind.Unrecognized);
    }

    private static LogicalType Empty(CompactReader r, LogicalKind kind)
    {
        r.Skip(CompactType.Struct);
        return new LogicalType(kind);
    }

    private static TimeUnit ReadTimeUnit(CompactReader r)
    {
        var unit = TimeUnit.Millis;
        r.ReadStructBegin();
        while (r.ReadFieldBegin(out var id, out var type))
        {
            unit = id switch { 1 => TimeUnit.Millis, 2 => TimeUnit.Micros, 3 => TimeUnit.Nanos, _ => unit };
            r.Skip(type);
        }

        r.ReadStructEnd();
        return unit;
    }

    /// <summary>Reads a struct, calling <paramref name="field"/> per field; unhandled fields are skipped.</summary>
    internal static void ReadStruct(CompactReader r, Func<short, CompactType, bool> field)
    {
        r.ReadStructBegin();
        while (r.ReadFieldBegin(out var id, out var type))
        {
            if (!field(id, type))
            {
                r.Skip(type);
            }
        }

        r.ReadStructEnd();
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        switch (Kind)
        {
            case LogicalKind.String: WriteEmpty(w, 1); break;
            case LogicalKind.Map: WriteEmpty(w, 2); break;
            case LogicalKind.List: WriteEmpty(w, 3); break;
            case LogicalKind.Enum: WriteEmpty(w, 4); break;
            case LogicalKind.Decimal:
                w.WriteFieldBegin(5, CompactType.Struct);
                w.WriteStructBegin();
                w.WriteI32Field(1, Scale);
                w.WriteI32Field(2, Precision);
                w.WriteStructEnd();
                break;
            case LogicalKind.Date: WriteEmpty(w, 6); break;
            case LogicalKind.Time or LogicalKind.Timestamp:
                w.WriteFieldBegin(Kind == LogicalKind.Time ? (short)7 : (short)8, CompactType.Struct);
                w.WriteStructBegin();
                w.WriteBoolField(1, IsAdjustedToUtc);
                w.WriteFieldBegin(2, CompactType.Struct);
                w.WriteStructBegin();
                WriteEmpty(w, Unit switch { TimeUnit.Millis => 1, TimeUnit.Micros => 2, _ => 3 });
                w.WriteStructEnd();
                w.WriteStructEnd();
                break;
            case LogicalKind.Integer:
                w.WriteFieldBegin(10, CompactType.Struct);
                w.WriteStructBegin();
                w.WriteI8Field(1, (sbyte)BitWidth);
                w.WriteBoolField(2, IsSigned);
                w.WriteStructEnd();
                break;
            case LogicalKind.Unknown: WriteEmpty(w, 11); break;
            case LogicalKind.Json: WriteEmpty(w, 12); break;
            case LogicalKind.Bson: WriteEmpty(w, 13); break;
            case LogicalKind.Uuid: WriteEmpty(w, 14); break;
            case LogicalKind.Float16: WriteEmpty(w, 15); break;
            case LogicalKind.Variant:
                w.WriteFieldBegin(16, CompactType.Struct);
                w.WriteStructBegin();
                if (SpecificationVersion is { } v)
                {
                    w.WriteI8Field(1, (sbyte)v);
                }

                w.WriteStructEnd();
                break;
            case LogicalKind.Geometry:
                w.WriteFieldBegin(17, CompactType.Struct);
                w.WriteStructBegin();
                if (Crs is not null)
                {
                    w.WriteStringField(1, Crs);
                }

                w.WriteStructEnd();
                break;
            case LogicalKind.Geography:
                w.WriteFieldBegin(18, CompactType.Struct);
                w.WriteStructBegin();
                if (Crs is not null)
                {
                    w.WriteStringField(1, Crs);
                }

                if (Algorithm is { } a)
                {
                    w.WriteI32Field(2, (int)a);
                }

                w.WriteStructEnd();
                break;
            default:
                throw new ParquetException($"Cannot write logical type {Kind}");
        }

        w.WriteStructEnd();
    }

    private static void WriteEmpty(CompactWriter w, short id)
    {
        w.WriteFieldBegin(id, CompactType.Struct);
        w.WriteStructBegin();
        w.WriteStructEnd();
    }
}

/// <summary>A SchemaElement of parquet.thrift.</summary>
internal sealed class SchemaElement
{
    public PhysicalType? Type { get; set; }
    public int? TypeLength { get; set; }
    public Repetition? RepetitionType { get; set; }
    public string Name { get; set; } = "";
    public int? NumChildren { get; set; }
    public ConvertedType? ConvertedType { get; set; }
    public int? Scale { get; set; }
    public int? Precision { get; set; }
    public int? FieldId { get; set; }
    public LogicalType? LogicalType { get; set; }

    public static SchemaElement Read(CompactReader r)
    {
        var e = new SchemaElement();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: e.Type = (PhysicalType)r.ReadI32(); return true;
                case 2: e.TypeLength = r.ReadI32(); return true;
                case 3: e.RepetitionType = (Repetition)r.ReadI32(); return true;
                case 4: e.Name = r.ReadString(); return true;
                case 5: e.NumChildren = r.ReadI32(); return true;
                case 6: e.ConvertedType = (ConvertedType)r.ReadI32(); return true;
                case 7: e.Scale = r.ReadI32(); return true;
                case 8: e.Precision = r.ReadI32(); return true;
                case 9: e.FieldId = r.ReadI32(); return true;
                case 10 when type == CompactType.Struct: e.LogicalType = LogicalType.Read(r); return true;
                default: return false;
            }
        });
        return e;
    }

    public void Write(CompactWriter w)
    {
        w.WriteStructBegin();
        if (Type is { } t)
        {
            w.WriteI32Field(1, (int)t);
        }

        if (TypeLength is { } len)
        {
            w.WriteI32Field(2, len);
        }

        if (RepetitionType is { } rep)
        {
            w.WriteI32Field(3, (int)rep);
        }

        w.WriteStringField(4, Name);
        if (NumChildren is { } n)
        {
            w.WriteI32Field(5, n);
        }

        if (ConvertedType is { } ct)
        {
            w.WriteI32Field(6, (int)ct);
        }

        if (Scale is { } scale)
        {
            w.WriteI32Field(7, scale);
        }

        if (Precision is { } precision)
        {
            w.WriteI32Field(8, precision);
        }

        if (FieldId is { } fid)
        {
            w.WriteI32Field(9, fid);
        }

        if (LogicalType is not null)
        {
            w.WriteFieldBegin(10, CompactType.Struct);
            LogicalType.Write(w);
        }

        w.WriteStructEnd();
    }
}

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

internal sealed class DataPageHeader
{
    public int NumValues { get; set; }
    public ParquetEncoding Encoding { get; set; }
    public ParquetEncoding DefinitionLevelEncoding { get; set; } = ParquetEncoding.Rle;
    public ParquetEncoding RepetitionLevelEncoding { get; set; } = ParquetEncoding.Rle;
    public Statistics? Statistics { get; set; }
}

internal sealed class DataPageHeaderV2
{
    public int NumValues { get; set; }
    public int NumNulls { get; set; }
    public int NumRows { get; set; }
    public ParquetEncoding Encoding { get; set; }
    public int DefinitionLevelsByteLength { get; set; }
    public int RepetitionLevelsByteLength { get; set; }
    public bool IsCompressed { get; set; } = true;
}

internal sealed class DictionaryPageHeader
{
    public int NumValues { get; set; }
    public ParquetEncoding Encoding { get; set; }
}

internal sealed class PageHeader
{
    public PageType Type { get; set; }
    public int UncompressedPageSize { get; set; }
    public int CompressedPageSize { get; set; }
    public DataPageHeader? DataPage { get; set; }
    public DictionaryPageHeader? DictionaryPage { get; set; }
    public DataPageHeaderV2? DataPageV2 { get; set; }

    public static PageHeader Read(CompactReader r)
    {
        var h = new PageHeader();
        LogicalType.ReadStruct(r, (id, type) =>
        {
            switch (id)
            {
                case 1: h.Type = (PageType)r.ReadI32(); return true;
                case 2: h.UncompressedPageSize = r.ReadI32(); return true;
                case 3: h.CompressedPageSize = r.ReadI32(); return true;
                case 5 when type == CompactType.Struct:
                {
                    var d = new DataPageHeader();
                    LogicalType.ReadStruct(r, (fid, _) =>
                    {
                        switch (fid)
                        {
                            case 1: d.NumValues = r.ReadI32(); return true;
                            case 2: d.Encoding = (ParquetEncoding)r.ReadI32(); return true;
                            case 3: d.DefinitionLevelEncoding = (ParquetEncoding)r.ReadI32(); return true;
                            case 4: d.RepetitionLevelEncoding = (ParquetEncoding)r.ReadI32(); return true;
                            default: return false;
                        }
                    });
                    h.DataPage = d;
                    return true;
                }

                case 7 when type == CompactType.Struct:
                {
                    var d = new DictionaryPageHeader();
                    LogicalType.ReadStruct(r, (fid, _) =>
                    {
                        switch (fid)
                        {
                            case 1: d.NumValues = r.ReadI32(); return true;
                            case 2: d.Encoding = (ParquetEncoding)r.ReadI32(); return true;
                            default: return false;
                        }
                    });
                    h.DictionaryPage = d;
                    return true;
                }

                case 8 when type == CompactType.Struct:
                {
                    var d = new DataPageHeaderV2();
                    LogicalType.ReadStruct(r, (fid, _) =>
                    {
                        switch (fid)
                        {
                            case 1: d.NumValues = r.ReadI32(); return true;
                            case 2: d.NumNulls = r.ReadI32(); return true;
                            case 3: d.NumRows = r.ReadI32(); return true;
                            case 4: d.Encoding = (ParquetEncoding)r.ReadI32(); return true;
                            case 5: d.DefinitionLevelsByteLength = r.ReadI32(); return true;
                            case 6: d.RepetitionLevelsByteLength = r.ReadI32(); return true;
                            case 7: d.IsCompressed = r.ReadBool(); return true;
                            default: return false;
                        }
                    });
                    h.DataPageV2 = d;
                    return true;
                }

                default: return false;
            }
        });
        return h;
    }

    public byte[] Serialize()
    {
        var w = new CompactWriter();
        w.WriteStructBegin();
        w.WriteI32Field(1, (int)Type);
        w.WriteI32Field(2, UncompressedPageSize);
        w.WriteI32Field(3, CompressedPageSize);
        if (DataPage is { } d)
        {
            w.WriteFieldBegin(5, CompactType.Struct);
            w.WriteStructBegin();
            w.WriteI32Field(1, d.NumValues);
            w.WriteI32Field(2, (int)d.Encoding);
            w.WriteI32Field(3, (int)d.DefinitionLevelEncoding);
            w.WriteI32Field(4, (int)d.RepetitionLevelEncoding);
            if (d.Statistics is not null)
            {
                w.WriteFieldBegin(5, CompactType.Struct);
                d.Statistics.Write(w);
            }

            w.WriteStructEnd();
        }

        if (DictionaryPage is { } dict)
        {
            w.WriteFieldBegin(7, CompactType.Struct);
            w.WriteStructBegin();
            w.WriteI32Field(1, dict.NumValues);
            w.WriteI32Field(2, (int)dict.Encoding);
            w.WriteStructEnd();
        }

        w.WriteStructEnd();
        return w.ToArray();
    }
}
