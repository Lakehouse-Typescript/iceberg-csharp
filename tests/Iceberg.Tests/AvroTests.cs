using System.IO.Compression;
using System.Text;
using Iceberg.Avro;
using Iceberg.IO;

namespace Iceberg.Tests;

public class AvroTests
{
    private const string Schema = """
        {"type": "record", "name": "r", "fields": [
          {"name": "i", "type": "int", "field-id": 1},
          {"name": "s", "type": "string"},
          {"name": "opt", "type": ["null", "long"]},
          {"name": "arr", "type": {"type": "array", "items": "int", "element-id": 9}},
          {"name": "m", "type": {"type": "map", "values": "double"}},
          {"name": "fx", "type": {"type": "fixed", "name": "f4", "size": 4}},
          {"name": "e", "type": {"type": "enum", "name": "color", "symbols": ["RED", "GREEN"]}},
          {"name": "again", "type": ["null", "f4"]},
          {"name": "nested", "type": {"type": "record", "name": "inner", "fields": [{"name": "b", "type": "boolean"}]}}
        ]}
        """;

    [Theory]
    [InlineData("null")]
    [InlineData("deflate")]
    public void Reads_container_files(string codec)
    {
        var file = AvroFile.Read(BuildContainer(codec, blocks: 2, recordsPerBlock: 3));

        Assert.Equal(codec, file.Codec);
        Assert.Equal("yes", file.MetadataString("iceberg.test"));
        Assert.Equal(6, file.Records.Count);

        var r = file.Records[4];
        Assert.Equal(4, r["i"]);
        Assert.Equal("row-4-ü", r["s"]);
        Assert.Null(file.Records[0]["opt"]);
        Assert.Equal(-4L * 1_000_000_000_000, r["opt"]);
        Assert.Equal(new List<object?> { 0, 1, 2, 3 }, r["arr"]);
        Assert.Equal(4.5, ((Dictionary<string, object?>)r["m"]!)["k"]);
        Assert.Equal(new byte[] { 4, 4, 4, 4 }, r["fx"]);
        Assert.Equal("RED", r["e"]);
        Assert.Equal("GREEN", file.Records[5]["e"]);
        Assert.Equal(new byte[] { 4, 4, 4, 4 }, r["again"]);
        Assert.Equal(true, ((AvroRecord)r["nested"]!)["b"]);

        var schema = (AvroRecordSchema)file.Schema;
        Assert.Equal(1, schema.Fields[0].FieldId);
        Assert.Equal(9, schema.Fields[3].Schema.IntProperty("element-id"));
    }

    [Fact]
    public void Detects_corruption()
    {
        var bytes = BuildContainer("null", 1, 1);
        bytes[^1] ^= 0xFF; // break the trailing sync marker
        Assert.Throws<IcebergException>(() => AvroFile.Read(bytes));
        Assert.Throws<IcebergException>(() => AvroFile.Read("nope"u8.ToArray()));
    }

    [Fact]
    public void Snappy_decodes_reference_output()
    {
        // Produced by pyarrow.compress(data, codec="snappy") (Google's snappy library).
        var compressed = Convert.FromHexString(
            "f4018849636562657267206d616e69666573747320617265204176726f2066696c65732e2049fe2200fe2200a222009c000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2021222324252627");
        var expected = Encoding.ASCII.GetBytes(string.Concat(Enumerable.Repeat("Iceberg manifests are Avro files. ", 6)))
            .Concat(Enumerable.Range(0, 40).Select(i => (byte)i)).ToArray();

        Assert.Equal(expected, Snappy.Decompress(compressed));
    }

    [Fact]
    public void Snappy_handles_overlapping_copies()
    {
        // "abc" literal, then copy 9 bytes from offset 3 (1-byte-offset form).
        Assert.Equal("abcabcabcabc"u8.ToArray(), Snappy.Decompress([0x0C, 0x08, (byte)'a', (byte)'b', (byte)'c', 0x15, 0x03]));
        Assert.Throws<IcebergException>(() => Snappy.Decompress([0x05, 0x15, 0x03]));
    }

    // ---- a tiny Avro writer, enough to produce test containers ----

    private static byte[] BuildContainer(string codec, int blocks, int recordsPerBlock)
    {
        var sync = Enumerable.Range(100, 16).Select(i => (byte)i).ToArray();
        var output = new MemoryStream();
        output.Write("Obj\u0001"u8);
        WriteLong(output, 3);
        WriteString(output, "avro.schema");
        WriteBytes(output, Encoding.UTF8.GetBytes(Schema));
        WriteString(output, "avro.codec");
        WriteBytes(output, Encoding.UTF8.GetBytes(codec));
        WriteString(output, "iceberg.test");
        WriteBytes(output, "yes"u8.ToArray());
        WriteLong(output, 0);
        output.Write(sync);

        var row = 0;
        for (var b = 0; b < blocks; b++)
        {
            var block = new MemoryStream();
            for (var i = 0; i < recordsPerBlock; i++, row++)
            {
                WriteRecord(block, row);
            }

            var payload = block.ToArray();
            if (codec == "deflate")
            {
                var deflated = new MemoryStream();
                using (var d = new DeflateStream(deflated, CompressionLevel.Optimal, leaveOpen: true))
                {
                    d.Write(payload);
                }

                payload = deflated.ToArray();
            }

            WriteLong(output, recordsPerBlock);
            WriteLong(output, payload.Length);
            output.Write(payload);
            output.Write(sync);
        }

        return output.ToArray();
    }

    private static void WriteRecord(Stream s, int row)
    {
        WriteLong(s, row);                                    // i
        WriteString(s, $"row-{row}-ü");                       // s
        if (row == 0)
        {
            WriteLong(s, 0);                                  // opt = null branch
        }
        else
        {
            WriteLong(s, 1);
            WriteLong(s, -row * 1_000_000_000_000L);          // opt = long branch
        }

        // arr: one block of `row` items, then the terminator (negative count form with byte size).
        if (row > 0)
        {
            var items = new MemoryStream();
            for (var i = 0; i < row; i++)
            {
                WriteLong(items, i);
            }

            WriteLong(s, -row);
            WriteLong(s, items.Length);
            s.Write(items.ToArray());
        }

        WriteLong(s, 0);

        WriteLong(s, 1);                                      // m: {"k": row + 0.5}
        WriteString(s, "k");
        s.Write(BitConverter.GetBytes(row + 0.5));
        WriteLong(s, 0);

        s.Write(Enumerable.Repeat((byte)row, 4).ToArray());   // fx
        WriteLong(s, row % 2);                                // e
        WriteLong(s, 1);                                      // again = f4 branch
        s.Write(Enumerable.Repeat((byte)row, 4).ToArray());
        s.WriteByte(1);                                       // nested.b = true
    }

    private static void WriteLong(Stream s, long value)
    {
        var n = (ulong)((value << 1) ^ (value >> 63));
        while (n >= 0x80)
        {
            s.WriteByte((byte)(n | 0x80));
            n >>= 7;
        }

        s.WriteByte((byte)n);
    }

    private static void WriteBytes(Stream s, byte[] bytes)
    {
        WriteLong(s, bytes.Length);
        s.Write(bytes);
    }

    private static void WriteString(Stream s, string value) => WriteBytes(s, Encoding.UTF8.GetBytes(value));
}
