using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Format;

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
