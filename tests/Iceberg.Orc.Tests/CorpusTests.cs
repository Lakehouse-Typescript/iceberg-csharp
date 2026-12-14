using Iceberg.Data;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>
/// Reads ORC files from several writers (Java ORC, C++ ORC, Go) and compares every value with pyarrow's
/// reading of the same file (Fixtures/corpus/*.expected, made by tools/orc/generate_expected.py).
/// </summary>
public class CorpusTests
{
    public static TheoryData<string> CorpusFiles()
    {
        var data = new TheoryData<string>();
        foreach (var expected in Directory.GetFiles(Fixtures.Corpus, "*.expected").Order(StringComparer.Ordinal))
        {
            data.Add(Path.GetFileNameWithoutExtension(expected) + ".orc");
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(CorpusFiles))]
    public void MatchesPyArrow(string name)
    {
        var path = Fixtures.CorpusFile(name);
        var expected = ExpectedFile.Load(Path.ChangeExtension(path, ".expected"));
        var inferred = InferSchema(path);

        // Columns pyarrow skipped (unions, known reader divergences) are left out of the projection.
        var schema = new Schema(0, inferred.Columns.Where(c => !expected.Skipped.Contains(c.Name)));

        var rows = OrcTestUtil.ReadAll(path, schema);
        var lines = new List<string>(rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.Equal(i, rows[i].Position);
            lines.Add(Canonical.Row(schema.AsStruct, rows[i].Row));
        }

        expected.AssertMatches(lines, name);
    }

    private static Schema InferSchema(string path)
    {
        using var stream = File.OpenRead(path);
        return OrcSchemaConversion.ToIcebergSchema(OrcFileReader.Open(stream).Schema, skipUnsupported: true);
    }

    [Fact]
    public void CorpusCoversAllCodecsAndWriters()
    {
        var codecs = new HashSet<OrcCompressionKind>();
        var writers = new HashSet<uint?>();
        var encodings = new HashSet<OrcEncodingKind>();
        foreach (var path in Directory.GetFiles(Fixtures.Corpus, "*.orc"))
        {
            try
            {
                using var stream = File.OpenRead(path);
                var file = OrcFileReader.Open(stream);
                codecs.Add(file.Compression);
                writers.Add(file.Footer.Writer ?? 0);
                for (var i = 0; i < file.Footer.Stripes.Count; i++)
                {
                    foreach (var e in file.OpenStripe(i).Footer.Columns)
                    {
                        encodings.Add(e.Kind);
                    }
                }
            }
            catch (NotSupportedException)
            {
                // Non-struct roots and unions are covered by their own tests.
            }
        }

        Assert.Superset(new HashSet<OrcCompressionKind>
        {
            OrcCompressionKind.None, OrcCompressionKind.Zlib, OrcCompressionKind.Snappy, OrcCompressionKind.Lz4,
            OrcCompressionKind.Lzo, OrcCompressionKind.Zstd, OrcCompressionKind.Brotli,
        }, codecs);
        Assert.Superset(new HashSet<uint?> { 0, 1 }, writers);
        Assert.Superset(new HashSet<OrcEncodingKind>
        {
            OrcEncodingKind.Direct, OrcEncodingKind.Dictionary, OrcEncodingKind.DirectV2, OrcEncodingKind.DictionaryV2,
        }, encodings);
    }

    [Theory]
    [InlineData("go-root.orc")]
    [InlineData("apache-TestOrcFile.testTimestamp.orc")]
    [InlineData("apache-TestOrcFile.testWithoutCompressionBlockSize.orc")]
    public void NonStructRootFailsClearly(string name)
    {
        using var stream = File.OpenRead(Fixtures.CorpusFile(name));
        var e = Assert.Throws<NotSupportedException>(() => OrcFormat.Instance.Read(stream, new Schema(), ReadOptions.Default));
        Assert.Contains("not a struct", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("go-union.orc", "u")]
    [InlineData("apache-TestOrcFile.testUnionAndTimestamp.orc", "union")]
    [InlineData("current-indexed-nested.orc", "s")]
    public void ProjectingUnionColumnsFailsClearly(string name, string column)
    {
        using var stream = File.OpenRead(Fixtures.CorpusFile(name));
        var projection = new Schema(NestedField.Optional(1, column, IcebergTypes.String));
        var mapping = new Mapping.NameMapping([new Mapping.MappedField(1, [column])]);
        var e = Assert.Throws<NotSupportedException>(() =>
            OrcFormat.Instance.Read(stream, projection, new ReadOptions { NameMapping = mapping }));
        Assert.Contains("union", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void TimestampRootColumnDecodesJavaTimestamps()
    {
        // TestOrcFile.testTimestamp (Java ORC) writes these wall-clock values as a bare timestamp column.
        string[] expected =
        [
            "2037-01-01 00:00:00.000999", "2003-01-01 00:00:00.000000222", "1999-01-01 00:00:00.999999999",
            "1995-01-01 00:00:00.688888888", "2002-01-01 00:00:00.1", "2010-03-02 00:00:00.000009001",
            "2005-01-01 00:00:00.000002229", "2006-01-01 00:00:00.900203003", "2003-01-01 00:00:00.800000007",
            "1996-08-02 00:00:00.723100809", "1998-11-02 00:00:00.857340643", "2008-10-02 00:00:00",
        ];
        using var stream = File.OpenRead(Fixtures.CorpusFile("apache-TestOrcFile.testTimestamp.orc"));
        var file = OrcFileReader.Open(stream);
        Assert.Equal(OrcTypeKind.Timestamp, file.Schema.Kind);
        var stripe = file.OpenStripe(0);
        var reader = new TimestampColumnReader(stripe, file.Schema, instant: false, nanosOutput: true);
        var actual = Enumerable.Range(0, (int)stripe.Info.NumberOfRows).Select(_ => (long)reader.Read()!).ToList();
        Assert.Equal(expected.Select(ParseNanos), actual);
    }

    private static long ParseNanos(string text)
    {
        var parts = text.Split('.');
        var whole = DateTime.ParseExact(parts[0], "yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal);
        var nanos = parts.Length > 1 ? long.Parse(parts[1].PadRight(9, '0'), System.Globalization.CultureInfo.InvariantCulture) : 0;
        return ((whole - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerSecond * 1_000_000_000L) + nanos;
    }

    [Fact]
    public void NativeGeometryColumnsReadAsWkb()
    {
        // The Go writer's spatial-shapes fixture: a big-endian LINESTRING Z and a little-endian POLYGON.
        var line = Wkb(bigEndian: true, 1002u, 2u, new[] { 1.0, -2, 3, 5, 7, -9 });
        var polygon = Wkb(bigEndian: false, 3u, 1u, 4u, new[] { -4.0, 0, 2, 0, 2, 6, -4, 0 });
        var path = Fixtures.CorpusFile("current-spatial-shapes.orc");
        using (var stream = File.OpenRead(path))
        {
            var schema = OrcFormat.ReadSchema(stream);
            var field = Assert.Single(schema.Columns);
            Assert.Equal(TypeId.Geometry, field.Type.TypeId);
            var rows = OrcTestUtil.ReadAll(path, schema);
            Assert.Equal([line, polygon], rows.Select(r => (byte[])r.Row[0]!));
        }

        using (var stream = File.OpenRead(Fixtures.CorpusFile("current-spatial.orc")))
        {
            var columns = OrcFormat.ReadSchema(stream).Columns;
            var geometry = Assert.IsType<GeoType>(columns[0].Type);
            Assert.Equal((TypeId.Geometry, "EPSG:3857"), (geometry.TypeId, geometry.Crs));
            var geography = Assert.IsType<GeoType>(columns[1].Type);
            Assert.Equal((TypeId.Geography, null, "karney"), (geography.TypeId, geography.Crs, geography.Algorithm));
        }

        var collection = Fixtures.CorpusFile("current-spatial-collection.orc");
        using (var stream = File.OpenRead(collection))
        {
            var schema = OrcFormat.ReadSchema(stream);
            var rows = OrcTestUtil.ReadAll(collection, schema);
            Assert.Equal(3, rows.Count);
            var box = new Geo.BoundingBox();
            foreach (var (_, row) in rows)
            {
                box.AddWkb((byte[])row[0]!);
            }

            // Matches the bounding box ORC Java recorded in the file statistics.
            Assert.Equal((-4.0, 20.0, -2.0, 30.0), (box.XMin, box.XMax, box.YMin, box.YMax));
        }
    }

    private static byte[] Wkb(bool bigEndian, params object[] parts)
    {
        using var ms = new MemoryStream();
        ms.WriteByte(bigEndian ? (byte)0 : (byte)1);
        Span<byte> b = stackalloc byte[8];
        foreach (var part in parts)
        {
            switch (part)
            {
                case uint u:
                    if (bigEndian)
                    {
                        System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(b, u);
                    }
                    else
                    {
                        System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(b, u);
                    }

                    ms.Write(b[..4]);
                    break;
                case double[] ds:
                    foreach (var d in ds)
                    {
                        if (bigEndian)
                        {
                            System.Buffers.Binary.BinaryPrimitives.WriteDoubleBigEndian(b, d);
                        }
                        else
                        {
                            System.Buffers.Binary.BinaryPrimitives.WriteDoubleLittleEndian(b, d);
                        }

                        ms.Write(b);
                    }

                    break;
            }
        }

        return ms.ToArray();
    }

    [Fact]
    public void Hive011DecimalWithoutPrecisionUsesJavaDefaults()
    {
        // Hive 0.11 decimals carry no precision/scale; like ORC Java (and Iceberg Java) read them as decimal(38,10).
        var path = Fixtures.CorpusFile("apache-orc-file-11-format.orc");
        using var stream = File.OpenRead(path);
        var schema = OrcFormat.ReadSchema(stream);
        Assert.Equal(IcebergTypes.Decimal(38, 10), schema.FindField("decimal1")!.Type);
        var projection = new Schema(schema.FindField("decimal1")!);
        var rows = OrcTestUtil.ReadAll(path, projection);
        Assert.Equal(7500, rows.Count);
        Assert.Equal("12345678.6547456000", rows[0].Row[0]!.ToString());
    }

    [Fact]
    public void BrotliCompressedFileReads()
    {
        var path = Fixtures.CorpusFile("apache-orc-brotli.orc");
        using var stream = File.OpenRead(path);
        var schema = OrcFormat.ReadSchema(stream);
        var rows = OrcTestUtil.ReadAll(path, schema);
        Assert.Equal(8192, rows.Count);
        Assert.All(rows, r => Assert.NotNull(r.Row[0]));
    }

    [Fact]
    public void IcebergWrittenFileUsesFieldIds()
    {
        // complextypes_iceberg.orc was written by Iceberg Java: fields carry iceberg.id attributes.
        var path = Fixtures.CorpusFile("apache-complextypes_iceberg.orc");
        using var stream = File.OpenRead(path);
        var schema = OrcFormat.ReadSchema(stream);
        Assert.Equal(1, schema.FindField("id")!.Id);
        Assert.Equal(7, ((ListType)schema.FindField("int_array")!.Type).ElementId);
        Assert.Equal(29, schema.FindField("nested_struct.g.value.h.i.element")!.Id);

        // Project by id with renamed fields and a reordered nested struct; names in the file are ignored.
        var projection = new Schema(
            NestedField.Optional(6, "renamed", new StructType(
                NestedField.Optional(16, "bb", new ListType(19, IcebergTypes.Int, false)),
                NestedField.Optional(15, "aa", IcebergTypes.Int),
                NestedField.Optional(99, "missing", IcebergTypes.String))),
            NestedField.Optional(1, "ident", IcebergTypes.Long));
        var row = Assert.Single(OrcTestUtil.ReadAll(path, projection)).Row;
        Assert.Equal(8L, row["ident"]);
        var nested = (Record)row["renamed"]!;
        Assert.Equal(-1, nested["aa"]);
        Assert.Equal(new List<object?> { -1 }, (List<object?>)nested["bb"]!);
        Assert.Null(nested["missing"]);
    }
}
