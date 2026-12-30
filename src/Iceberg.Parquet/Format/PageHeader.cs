using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Format;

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
