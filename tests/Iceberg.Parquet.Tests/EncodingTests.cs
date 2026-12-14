using Iceberg.Parquet.Encodings;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Thrift;

namespace Iceberg.Parquet.Tests;

/// <summary>Low-level codecs: the RLE/bit-packing hybrid, deprecated BIT_PACKED, and the Thrift compact protocol.</summary>
public class EncodingTests
{
    [Fact]
    public void BitPackingMatchesSpecExamples()
    {
        // Parquet Encodings.md: 0..7 with bit width 3.
        var lsb = new ByteBuffer();
        RleBitPacked.PackLsb([0, 1, 2, 3, 4, 5, 6, 7], 3, 8, lsb);
        Assert.Equal(new byte[] { 0x88, 0xC6, 0xFA }, lsb.ToArray());

        var msb = new int[8];
        RleBitPacked.DecodeBitPackedMsb([0x05, 0x39, 0x77], 3, msb);
        Assert.Equal([0, 1, 2, 3, 4, 5, 6, 7], msb);
    }

    [Theory]
    [InlineData(0, 100)]
    [InlineData(1, 1)]
    [InlineData(1, 1000)]
    [InlineData(3, 77)]
    [InlineData(7, 513)]
    [InlineData(12, 999)]
    [InlineData(20, 300)]
    [InlineData(32, 64)]
    public void HybridRoundTrips(int bitWidth, int count)
    {
        var rng = new Random(bitWidth * 1000 + count);
        var max = bitWidth == 32 ? int.MaxValue : (1 << bitWidth) - 1;
        var values = new int[count];
        for (var i = 0; i < count;)
        {
            // Mix long runs (RLE) with noise (bit-packed groups).
            var run = rng.Next(4) == 0 ? rng.Next(8, 40) : 1;
            var v = bitWidth == 0 ? 0 : rng.Next(0, max) + (bitWidth == 32 && rng.Next(2) == 0 ? int.MinValue : 0);
            for (var k = 0; k < run && i < count; k++)
            {
                values[i++] = v;
            }
        }

        var buffer = new ByteBuffer();
        RleBitPacked.Encode(values, bitWidth, buffer);
        var decoded = new int[count];
        RleBitPacked.Decode(buffer.Span, bitWidth, decoded);
        Assert.Equal(values, decoded);
    }

    [Fact]
    public void RunsUseRleEncoding()
    {
        var buffer = new ByteBuffer();
        RleBitPacked.Encode(Enumerable.Repeat(5, 1000).ToArray(), 3, buffer);
        Assert.Equal(new byte[] { 0xD0, 0x0F, 0x05 }, buffer.ToArray());
    }

    [Fact]
    public void ThriftMetadataRoundTrips()
    {
        var meta = new FileMetaData
        {
            Version = 2,
            NumRows = -1,
            CreatedBy = "test ü",
            Schema =
            [
                new SchemaElement { Name = "root", NumChildren = 1 },
                new SchemaElement
                {
                    Name = "c", Type = PhysicalType.FixedLenByteArray, TypeLength = 16, RepetitionType = Repetition.Optional, FieldId = 1_000_000,
                    LogicalType = new LogicalType(LogicalKind.Geography) { Crs = "srid:1", Algorithm = EdgeAlgorithm.Karney },
                },
            ],
            KeyValueMetadata = [.. Enumerable.Range(0, 20).Select(i => new KeyValue { Key = $"k{i}", Value = i % 2 == 0 ? null : new string('v', i * 100) })],
            ColumnOrderCount = 1,
            RowGroups =
            [
                new RowGroup
                {
                    NumRows = long.MaxValue, TotalByteSize = 5, Ordinal = -3,
                    Columns = [new ColumnChunk { FileOffset = 4, MetaData = new ColumnMetaData
                    {
                        Type = PhysicalType.Int96, Codec = CompressionCodecKind.Lz4Raw, NumValues = 3, DataPageOffset = 4, DictionaryPageOffset = 0,
                        PathInSchema = ["c"], Encodings = [ParquetEncoding.RleDictionary, ParquetEncoding.ByteStreamSplit],
                        Statistics = new Statistics { NullCount = 7, MinValue = [1, 2], MaxValue = [], IsMinValueExact = false },
                    } }],
                },
            ],
        };
        var bytes = meta.Serialize();
        var read = FileMetaData.Read(new CompactReader(bytes));
        Assert.Equal(meta.Version, read.Version);
        Assert.Equal(meta.NumRows, read.NumRows);
        Assert.Equal(meta.CreatedBy, read.CreatedBy);
        Assert.Equal(1_000_000, read.Schema[1].FieldId);
        Assert.Equal(meta.Schema[1].LogicalType, read.Schema[1].LogicalType);
        Assert.Equal(20, read.KeyValueMetadata!.Count);
        Assert.Null(read.KeyValueMetadata[0].Value);
        Assert.Equal(1900, read.KeyValueMetadata[19].Value!.Length);
        Assert.Equal(1, read.ColumnOrderCount);
        var group = read.RowGroups.Single();
        Assert.Equal(long.MaxValue, group.NumRows);
        Assert.Equal((short)-3, group.Ordinal);
        var column = group.Columns.Single().MetaData!;
        Assert.Equal(PhysicalType.Int96, column.Type);
        Assert.Equal(CompressionCodecKind.Lz4Raw, column.Codec);
        Assert.Equal([ParquetEncoding.RleDictionary, ParquetEncoding.ByteStreamSplit], column.Encodings);
        Assert.Equal(4, column.StartOffset);
        Assert.Equal(7, column.Statistics!.NullCount);
        Assert.Equal(new byte[] { 1, 2 }, column.Statistics.MinValue);
        Assert.Equal([], column.Statistics.MaxValue!);
        Assert.False(column.Statistics.IsMinValueExact);
    }

    [Fact]
    public void ThriftReaderSkipsUnknownFields()
    {
        var w = new CompactWriter();
        w.WriteStructBegin();
        w.WriteI32Field(1, 7);
        // Unknown nested struct, list, map-like binary and bool fields must be skipped.
        w.WriteFieldBegin(40, CompactType.Struct);
        w.WriteStructBegin();
        w.WriteBoolField(1, true);
        w.WriteFieldBegin(2, CompactType.List);
        w.WriteListBegin(CompactType.BooleanTrue, 3);
        w.WriteVarint(1);
        w.WriteVarint(2);
        w.WriteVarint(1);
        w.WriteStructEnd();
        w.WriteBinaryField(41, new byte[300]);
        w.WriteI64Field(3, 99);
        w.WriteStructEnd();
        var read = FileMetaData.Read(new CompactReader(w.ToArray()));
        Assert.Equal(7, read.Version);
        Assert.Equal(99, read.NumRows);
    }

    [Fact]
    public void TruncatedThriftFails()
    {
        var bytes = new FileMetaData { Version = 1, Schema = [new SchemaElement { Name = "x" }] }.Serialize();
        Assert.Throws<ParquetException>(() => FileMetaData.Read(new CompactReader(bytes, 0, bytes.Length - 3)));
    }
}
