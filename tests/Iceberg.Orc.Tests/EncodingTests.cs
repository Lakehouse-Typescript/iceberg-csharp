using System.Numerics;
using Iceberg.Orc.Encodings;
using Iceberg.Orc.Proto;

namespace Iceberg.Orc.Tests;

public class EncodingTests
{
    public static TheoryData<string> Patterns() => ["random", "small", "runs", "sequence", "descending", "extremes", "mixed", "constant"];

    private static long[] Values(string pattern, bool signed, int count, int seed)
    {
        var r = new Random(seed);
        var values = new long[count];
        for (var i = 0; i < count; i++)
        {
            values[i] = pattern switch
            {
                "random" => r.NextInt64(),
                "small" => r.Next(0, 16),
                "runs" => (i / (1 + (i % 13))) % 5,
                "sequence" => 1000 + (i * 7L),
                "descending" => 1_000_000 - (i * 3L),
                "extremes" => (i % 4) switch { 0 => long.MaxValue, 1 => signed ? long.MinValue : 0, 2 => 0, _ => signed ? -1 : 1 },
                "constant" => 42,
                _ => i % 50 < 25 ? r.Next(-100, 100) : (long)i * i,
            };
            if (!signed && values[i] < 0)
            {
                values[i] &= long.MaxValue;
            }
        }

        return values;
    }

    [Theory]
    [MemberData(nameof(Patterns))]
    public void RleV2RoundTrips(string pattern)
    {
        foreach (var signed in new[] { true, false })
        {
            foreach (var count in new[] { 1, 2, 3, 9, 10, 11, 511, 512, 513, 5000 })
            {
                var values = Values(pattern, signed, count, count);
                var buffer = new ByteBuffer();
                RleV2Encoder.Encode(values, signed, buffer);
                var reader = new RleV2Reader(new ByteInput(buffer.Span.ToArray()), signed);
                var decoded = Enumerable.Range(0, count).Select(_ => reader.Next()).ToArray();
                Assert.Equal(values, decoded);
            }
        }
    }

    [Fact]
    public void RleV2DecodesSpecExamples()
    {
        // Examples from the ORC specification (unsigned).
        AssertDecodes([0x0a, 0x27, 0x10], [10000, 10000, 10000, 10000, 10000], signed: false); // SHORT_REPEAT
        AssertDecodes([0x5e, 0x03, 0x5c, 0xa1, 0xab, 0x1e, 0xde, 0xad, 0xbe, 0xef], [23713, 43806, 57005, 48879], signed: false); // DIRECT
        AssertDecodes([0xc6, 0x09, 0x02, 0x02, 0x22, 0x42, 0x42, 0x46], [2, 3, 5, 7, 11, 13, 17, 19, 23, 29], signed: false); // DELTA
        // PATCHED_BASE
        AssertDecodes(
            [0x8e, 0x13, 0x2b, 0x21, 0x07, 0xd0, 0x1e, 0x00, 0x14, 0x70, 0x28, 0x32, 0x3c, 0x46, 0x50, 0x5a, 0x64, 0x6e, 0x78, 0x82, 0x8c, 0x96, 0xa0, 0xaa, 0xb4, 0xbe, 0xfc, 0xe8],
            [2030, 2000, 2020, 1000000, 2040, 2050, 2060, 2070, 2080, 2090, 2100, 2110, 2120, 2130, 2140, 2150, 2160, 2170, 2180, 2190], signed: false);
    }

    private static void AssertDecodes(byte[] bytes, long[] expected, bool signed)
    {
        var reader = new RleV2Reader(new ByteInput(bytes), signed);
        Assert.Equal(expected, expected.Select(_ => reader.Next()));
    }

    [Fact]
    public void RleV1Decodes()
    {
        // Spec examples: a run of 100 sevens, and literals 2, 3, 6, 7, 11 (unsigned).
        var run = new RleV1Reader(new ByteInput([0x61, 0x00, 0x07]), signed: false);
        Assert.All(Enumerable.Range(0, 100), _ => Assert.Equal(7, run.Next()));
        var literals = new RleV1Reader(new ByteInput([0xfb, 0x02, 0x03, 0x06, 0x07, 0x0b]), signed: false);
        Assert.Equal([2L, 3, 6, 7, 11], Enumerable.Range(0, 5).Select(_ => literals.Next()));
        var delta = new RleV1Reader(new ByteInput([0x00, 0xff, 0x0a]), signed: true); // 3 values from 5 with delta -1
        Assert.Equal([5L, 4, 3], Enumerable.Range(0, 3).Select(_ => delta.Next()));
    }

    [Fact]
    public void ByteRleAndBooleansRoundTrip()
    {
        var r = new Random(3);
        var bytes = Enumerable.Range(0, 3000).Select(i => (byte)(i % 300 < 150 ? r.Next(256) : i / 100)).ToArray();
        var buffer = new ByteBuffer();
        ByteRleEncoder.Encode(bytes, buffer);
        var reader = new ByteRleReader(new ByteInput(buffer.Span.ToArray()));
        Assert.Equal(bytes, bytes.Select(_ => reader.Next()));

        var bits = new BitBuffer();
        var flags = Enumerable.Range(0, 1001).Select(i => i % 17 == 0 || (i > 500 && i < 900)).ToArray();
        foreach (var f in flags)
        {
            bits.Add(f);
        }

        var encoded = new ByteBuffer();
        ByteRleEncoder.EncodeBits(bits, encoded);
        var bools = new BooleanReader(new ByteInput(encoded.Span.ToArray()));
        Assert.Equal(flags, flags.Select(_ => bools.Next()));
    }

    [Fact]
    public void DecimalVarintsRoundTrip()
    {
        BigInteger[] values =
        [
            0, 1, -1, 63, -64, long.MaxValue, long.MinValue, (BigInteger)long.MaxValue + 1, (BigInteger)long.MinValue - 1,
            BigInteger.Pow(10, 38) - 1, -(BigInteger.Pow(10, 38) - 1), BigInteger.Pow(2, 126), -BigInteger.Pow(2, 126),
        ];
        var buffer = new ByteBuffer();
        foreach (var v in values)
        {
            buffer.AddBigSignedVarint(v);
        }

        var input = new ByteInput(buffer.Span.ToArray());
        Assert.Equal(values, values.Select(_ => input.ReadBigSignedVarint()));
        Assert.True(input.AtEnd);
    }

    [Theory]
    [InlineData("zlib")]
    [InlineData("snappy")]
    [InlineData("lz4")]
    [InlineData("zstd")]
    [InlineData("brotli")]
    public void CompressionFramingRoundTrips(string codec)
    {
        var kind = OrcCompression.ParseProperty(codec);
        var r = new Random(1);
        var data = new byte[300_000];
        for (var i = 0; i < data.Length; i++)
        {
            data[i] = i < 100_000 ? (byte)(i % 7) : (byte)r.Next(256); // compressible, then incompressible chunks
        }

        var framed = OrcCompression.Compress(kind, 64 * 1024, data);
        Assert.Equal(data, OrcCompression.Decompress(kind, 64 * 1024, framed));
        Assert.True(framed.Length < data.Length + (3 * 10));
    }

    [Fact]
    public void ProtobufRoundTripsFooter()
    {
        var footer = new Footer { HeaderLength = 3, ContentLength = 100, NumberOfRows = 5, RowIndexStride = 0, Writer = 7, Calendar = 2, SoftwareVersion = "x" };
        footer.Types.Add(new OrcTypeProto { Kind = OrcTypeKind.Struct });
        footer.Types[0].Subtypes.Add(1);
        footer.Types[0].FieldNames.Add("a");
        footer.Types.Add(new OrcTypeProto { Kind = OrcTypeKind.Decimal, Precision = 10, Scale = 2 });
        footer.Types[1].Attributes.Add(new("iceberg.id", "1"));
        footer.Stripes.Add(new StripeInformation { Offset = 3, DataLength = 50, FooterLength = 20, NumberOfRows = 5 });
        footer.Metadata.Add(new("k", [1, 2, 3]));
        footer.Statistics.Add(new ColumnStatistics { NumberOfValues = 5, HasNull = false, Int = new IntegerStatistics { Minimum = -9, Maximum = 9, Sum = 0 } });

        var parsed = Footer.Parse(footer.ToBytes());
        Assert.Equal((3UL, 100UL, 5UL, 7u, 2, "x"), (parsed.HeaderLength, parsed.ContentLength, parsed.NumberOfRows, parsed.Writer!.Value, parsed.Calendar!.Value, parsed.SoftwareVersion));
        Assert.Equal([1], parsed.Types[0].Subtypes);
        Assert.Equal(("iceberg.id", "1"), (parsed.Types[1].Attributes[0].Key, parsed.Types[1].Attributes[0].Value));
        Assert.Equal((10u, 2u), (parsed.Types[1].Precision!.Value, parsed.Types[1].Scale!.Value));
        Assert.Equal(50UL, parsed.Stripes[0].DataLength);
        Assert.Equal([1, 2, 3], parsed.Metadata[0].Value);
        Assert.Equal((-9L, 9L), (parsed.Statistics[0].Int!.Minimum!.Value, parsed.Statistics[0].Int!.Maximum!.Value));
    }
}
