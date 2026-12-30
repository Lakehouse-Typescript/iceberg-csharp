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
