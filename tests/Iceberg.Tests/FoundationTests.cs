using System.Globalization;
using System.Text;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Geo;
using Iceberg.IO;
using Iceberg.Mapping;
using Iceberg.Types;
using Iceberg.Variants;
using Record = Iceberg.Data.Record;

namespace Iceberg.Tests;

public class VariantTests
{
    private static string Dir => Path.Combine(Fixtures.Root, "variant");

    private static Variant Load(string name) =>
        new(File.ReadAllBytes(Path.Combine(Dir, name + ".metadata")), File.ReadAllBytes(Path.Combine(Dir, name + ".value")));

    private static JsonObject Expected()
    {
        // The corpus' dictionary has trailing commas; strip them before parsing.
        var text = System.Text.RegularExpressions.Regex.Replace(File.ReadAllText(Path.Combine(Dir, "data_dictionary.json")), @",(\s*[}\]])", "$1");
        return JsonNode.Parse(text)!.AsObject();
    }

    public static TheoryData<string> Cases()
    {
        var data = new TheoryData<string>();
        foreach (var f in Directory.GetFiles(Path.Combine(AppContext.BaseDirectory, "Fixtures", "variant"), "*.value"))
        {
            data.Add(Path.GetFileNameWithoutExtension(f));
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Decodes_and_losslessly_reencodes_the_reference_corpus(string name)
    {
        var v = Load(name);
        var json = v.ToJson();
        Assert.False(string.IsNullOrEmpty(json));

        var reencoded = Variant.Of(v.Root.ToClrTyped());
        Assert.Equal(json, reencoded.ToJson());
        Assert.Equal(v.Root.Type, reencoded.Root.Type);
    }

    [Theory]
    [InlineData("array_empty")]
    [InlineData("array_nested")]
    [InlineData("array_primitive")]
    [InlineData("object_empty")]
    [InlineData("primitive_boolean_true")]
    [InlineData("primitive_boolean_false")]
    [InlineData("primitive_int8")]
    [InlineData("primitive_int16")]
    [InlineData("primitive_int32")]
    [InlineData("primitive_int64")]
    [InlineData("primitive_null")]
    [InlineData("primitive_string")]
    [InlineData("short_string")]
    [InlineData("primitive_uuid")]
    [InlineData("primitive_date")]
    [InlineData("primitive_double")]
    [InlineData("primitive_timestamp_nanos")]
    [InlineData("primitive_timestampntz_nanos")]
    public void Matches_the_corpus_json(string name)
    {
        var expected = Expected()[name];
        var actual = JsonNode.Parse(Load(name).ToJson());
        Assert.True(JsonNode.DeepEquals(expected, actual), $"expected {expected?.ToJsonString()} got {actual?.ToJsonString()}");
    }

    [Fact]
    public void Decodes_typed_primitives()
    {
        Assert.Equal(VariantType.Decimal4, Load("primitive_decimal4").Root.Type);
        Assert.Equal("12.34", Load("primitive_decimal4").Root.GetPrimitive()!.ToString());
        Assert.Equal("12345678.90", Load("primitive_decimal8").Root.GetPrimitive()!.ToString());
        Assert.Equal(1234567940f, Load("primitive_float").Root.GetPrimitive());
        Assert.Equal(Convert.FromBase64String("AxM33q2+78r+"), Load("primitive_binary").Root.GetPrimitive());

        // 2025-04-16 12:34:56.78-04:00 → UTC 16:34:56.78
        var ts = (long)Load("primitive_timestamp").Root.GetPrimitive()!;
        Assert.Equal(new DateTime(2025, 4, 16, 16, 34, 56, 780, DateTimeKind.Utc), Values.TimestampFromMicros(ts));
        Assert.Equal(VariantType.TimestampTz, Load("primitive_timestamp").Root.Type);
        Assert.Equal(VariantType.TimestampNtz, Load("primitive_timestampntz").Root.Type);
        Assert.Equal(VariantType.Time, Load("primitive_time").Root.Type);
    }

    [Fact]
    public void Navigates_objects_and_unsorted_metadata()
    {
        var root = Load("object_primitive").Root;
        Assert.False(root.Metadata.SortedStrings);
        Assert.True(root.TryGetField("string_field", out var s));
        Assert.Equal("Apache Parquet", s.GetPrimitive());
        Assert.True(root.TryGetField("null_field", out var n));
        Assert.True(n.IsNull);
        Assert.False(root.TryGetField("missing", out _));
        Assert.Equal(7, root.Count);

        var nested = Load("object_nested").Root;
        Assert.True(nested.TryGetField("observation", out var obs));
        Assert.True(obs.TryGetField("value", out var val));
        Assert.True(val.TryGetField("humidity", out var hum));
        Assert.Equal(456, Convert.ToInt32(hum.GetPrimitive(), CultureInfo.InvariantCulture));
    }

    [Fact]
    public void Encodes_values_with_narrowest_types_and_large_containers()
    {
        var v = Variant.Of(new Dictionary<string, object?>
        {
            ["b"] = 300L,
            ["a"] = new List<object?> { 1L, "x", null, 2.5d, true },
            ["big"] = Enumerable.Range(0, 300).Select(i => (object?)(long)i).ToList(),
            ["dec"] = new IcebergDecimal(-12345, 2),
            ["s"] = new string('z', 100),
        });

        var root = v.Root;
        Assert.Equal(["a", "b", "big", "dec", "s"], root.Fields.Select(f => f.Key));
        Assert.True(root.TryGetField("b", out var b));
        Assert.Equal(VariantType.Int16, b.Type);
        Assert.True(root.TryGetField("big", out var big));
        Assert.Equal(300, big.Count);
        Assert.Equal((sbyte)99, big[99].GetPrimitive());
        Assert.True(root.TryGetField("dec", out var dec));
        Assert.Equal("-123.45", dec.GetPrimitive()!.ToString());
        Assert.True(v.Root.Metadata.SortedStrings);

        // Object fields are stored in key order, so they come back sorted.
        var json = """{"name":"iceberg","tags":["a","b"],"n":{"y":null,"x":1.5}}""";
        Assert.Equal("""{"n":{"x":1.5,"y":null},"name":"iceberg","tags":["a","b"]}""", Variant.FromJson(json).ToJson());

        var concatenated = v.ToConcatenated();
        Assert.Equal(v, Variant.FromConcatenated(concatenated));
    }
}

public class CodecTests
{
    public static TheoryData<CompressionCodec> Codecs => new()
    {
        CompressionCodec.None, CompressionCodec.Snappy, CompressionCodec.Gzip, CompressionCodec.Deflate,
        CompressionCodec.Zlib, CompressionCodec.Zstd, CompressionCodec.Brotli, CompressionCodec.Lz4Raw,
    };

    [Theory]
    [MemberData(nameof(Codecs))]
    public void Codecs_round_trip(CompressionCodec codec)
    {
        var random = new Random(42);
        var noise = new byte[5000];
        random.NextBytes(noise);
        var text = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("iceberg tables are fun; ", 400)));
        foreach (var data in new[] { Array.Empty<byte>(), new byte[] { 7 }, noise, text, noise.Concat(text).Concat(noise).ToArray() })
        {
            var compressed = Compression.Compress(codec, data);
            Assert.Equal(data, Compression.Decompress(codec, compressed, data.Length));
            if (codec != CompressionCodec.None && data == text)
            {
                Assert.True(compressed.Length < data.Length / 4, $"{codec} did not compress repetitive text");
            }
        }
    }

    [Fact]
    public void Snappy_encoder_output_is_decodable_by_the_reference_decoder_logic()
    {
        // Long matches and long literals exercise every tag form.
        var data = Enumerable.Range(0, 100_000).Select(i => (byte)(i % 251 < 200 ? i % 7 : i % 251)).ToArray();
        Assert.Equal(data, Snappy.Decompress(Snappy.Compress(data)));
    }

    [Fact]
    public void Crc32_matches_the_standard_check_value() =>
        Assert.Equal(0xCBF43926u, Crc32.Compute("123456789"u8));

    [Fact]
    public void In_memory_file_io_supports_atomic_rename()
    {
        var io = new InMemoryFileIO();
        using (var s = io.Create("mem://a/1"))
        {
            s.Write([1, 2, 3]);
        }

        using (var s = io.Create("mem://a/2"))
        {
            s.WriteByte(9);
        }

        Assert.Throws<IOException>(() => io.Create("mem://a/1"));
        Assert.False(io.RenameIfAbsent("mem://a/2", "mem://a/1"));
        Assert.True(io.RenameIfAbsent("mem://a/2", "mem://a/3"));
        Assert.Equal(3, io.GetLength("mem://a/1"));
        Assert.Equal(["mem://a/1", "mem://a/3"], io.List("mem://a").Order());
    }
}

public class GeoTests
{
    [Theory]
    [InlineData("POINT (30 10)")]
    [InlineData("POINT Z (1 2 3)")]
    [InlineData("POINT M (1 2 4)")]
    [InlineData("POINT ZM (1 2 3 4)")]
    [InlineData("POINT EMPTY")]
    [InlineData("LINESTRING (30 10, 10 30, 40 40)")]
    [InlineData("POLYGON ((35 10, 45 45, 15 40, 10 20, 35 10), (20 30, 35 35, 30 20, 20 30))")]
    [InlineData("MULTIPOINT ((10 40), (40 30), (20 20), (30 10))")]
    [InlineData("MULTILINESTRING ((10 10, 20 20, 10 40), (40 40, 30 30, 40 20, 30 10))")]
    [InlineData("MULTIPOLYGON (((30 20, 45 40, 10 40, 30 20)), ((15 5, 40 10, 10 20, 5 10, 15 5)))")]
    [InlineData("GEOMETRYCOLLECTION (POINT (40 10), LINESTRING (10 10, 20 20, 10 40))")]
    public void Wkt_and_wkb_round_trip(string wkt)
    {
        var wkb = Wkt.ToWkb(wkt);
        Assert.Equal(wkt, Wkt.FromWkb(wkb));
    }

    [Fact]
    public void Accepts_unwrapped_multipoints_and_big_endian_wkb()
    {
        Assert.Equal("MULTIPOINT ((10 40), (40 30))", Wkt.Format(Wkt.Parse("MULTIPOINT (10 40, 40 30)")));
        // Big-endian POINT(1 2)
        var be = Convert.FromHexString("00000000013FF00000000000004000000000000000");
        Assert.Equal("POINT (1 2)", Wkt.FromWkb(be));
    }

    [Fact]
    public void Bounding_boxes_skip_nan_and_encode_bound_points()
    {
        var box = new BoundingBox();
        box.AddWkb(Wkt.ToWkb("LINESTRING (1 5, 3 2)"));
        box.AddWkb(Wkb.Write(new Geometry(GeometryKind.Point, false, false, [new Coordinate(-4, double.NaN)], [])));
        Assert.Equal((-4d, 3d, 2d, 5d), (box.XMin, box.XMax, box.YMin, box.YMax));
        Assert.Equal(16, box.LowerBound()!.Length);
        Assert.Equal(new Coordinate(-4, 2), BoundingBox.DecodePoint(box.LowerBound()));

        var zm = new BoundingBox();
        zm.AddWkb(Wkt.ToWkb("POINT M (1 2 9)"));
        var lower = zm.LowerBound()!;
        Assert.Equal(32, lower.Length); // x:y:NaN:m when only z is unset
        Assert.True(double.IsNaN(BoundingBox.DecodePoint(lower).Z));
        Assert.Equal(9, BoundingBox.DecodePoint(lower).M);

        var onlyX = new BoundingBox();
        onlyX.AddWkb(Wkb.Write(new Geometry(GeometryKind.Point, false, false, [new Coordinate(1, double.NaN)], [])));
        Assert.Null(onlyX.LowerBound());
    }
}

public class SingleValueJsonTests
{
    public static TheoryData<IcebergType, object, string> SpecExamples => new()
    {
        { IcebergTypes.Boolean, true, "true" },
        { IcebergTypes.Int, 34, "34" },
        { IcebergTypes.Long, 34L, "34" },
        { IcebergTypes.Double, 1.0d, "1" },
        { IcebergTypes.Decimal(4, 2), new IcebergDecimal(1420, 2), "\"14.20\"" },
        { IcebergTypes.Decimal(21, -20), new IcebergDecimal(2, -20), "\"2E+20\"" },
        { IcebergTypes.Date, 17486, "\"2017-11-16\"" },
        { IcebergTypes.Time, 81068123456L, "\"22:31:08.123456\"" },
        { IcebergTypes.Timestamp, 1510871468123456L, "\"2017-11-16T22:31:08.123456\"" },
        { IcebergTypes.TimestampTz, 1510871468123456L, "\"2017-11-16T22:31:08.123456+00:00\"" },
        { IcebergTypes.TimestampNs, 1510871468123456789L, "\"2017-11-16T22:31:08.123456789\"" },
        { IcebergTypes.TimestampTzNs, 1510871468123456789L, "\"2017-11-16T22:31:08.123456789+00:00\"" },
        { IcebergTypes.String, "iceberg", "\"iceberg\"" },
        { IcebergTypes.Uuid, Guid.Parse("f79c3e09-677c-4bbd-a479-3f349cb785e7"), "\"f79c3e09-677c-4bbd-a479-3f349cb785e7\"" },
        { IcebergTypes.Fixed(4), new byte[] { 0, 1, 2, 0xff }, "\"000102ff\"" },
        { IcebergTypes.Binary, new byte[] { 0, 1, 2, 0xff }, "\"000102ff\"" },
        { new GeoType(TypeId.Geometry, null, null), Wkt.ToWkb("POINT (30 10)"), "\"POINT (30 10)\"" },
    };

    [Theory]
    [MemberData(nameof(SpecExamples))]
    public void Serializes_spec_examples(IcebergType type, object value, string json)
    {
        Assert.Equal(json, SingleValueJson.ToJson(type, value)!.ToJsonString(Iceberg.Json.JsonUtil.SerializerOptions));
        Assert.True(DataValues.DeepEquals(value, SingleValueJson.FromJson(type, JsonNode.Parse(json))));
    }

    [Fact]
    public void Serializes_nested_values_by_field_id()
    {
        var structType = new StructType(NestedField.Optional(1, "a", IcebergTypes.Int), NestedField.Optional(2, "b", IcebergTypes.String, null));
        var record = new Record(structType, 1, "bar");
        Assert.Equal("""{"1":1,"2":"bar"}""", SingleValueJson.ToJson(structType, record)!.ToJsonString());
        Assert.Equal(record, SingleValueJson.FromJson(structType, JsonNode.Parse("""{"1":1,"2":"bar"}""")));

        var list = new ListType(3, IcebergTypes.Int, true);
        Assert.Equal("[1,2,3]", SingleValueJson.ToJson(list, new List<object?> { 1, 2, 3 })!.ToJsonString());

        var map = new MapType(4, IcebergTypes.String, 5, IcebergTypes.Int, true);
        var entries = new List<KeyValuePair<object?, object?>> { new("a", 1), new("b", 2) };
        Assert.Equal("""{"keys":["a","b"],"values":[1,2]}""", SingleValueJson.ToJson(map, entries)!.ToJsonString());
        Assert.True(DataValues.DeepEquals(entries, SingleValueJson.FromJson(map, JsonNode.Parse("""{"keys":["a","b"],"values":[1,2]}"""))));
    }

    [Fact]
    public void Missing_struct_fields_use_their_initial_default()
    {
        var structType = new StructType(new NestedField(1, "a", IcebergTypes.Int, false, initialDefault: JsonValue.Create(7)));
        Assert.Equal(7, ((Record)SingleValueJson.FromJson(structType, new JsonObject())!)[0]);
    }

    [Fact]
    public void Rejects_zone_mismatches()
    {
        Assert.Throws<ValidationException>(() => SingleValueJson.FromJson(IcebergTypes.Timestamp, JsonValue.Create("2017-11-16T22:31:08+00:00")));
        Assert.Throws<ValidationException>(() => SingleValueJson.FromJson(IcebergTypes.TimestampTz, JsonValue.Create("2017-11-16T22:31:08")));
    }
}

public class NameMappingTests
{
    [Fact]
    public void Parses_spec_example_and_round_trips()
    {
        const string json = """
            [ { "field-id": 1, "names": ["id", "record_id"] },
               { "field-id": 2, "names": ["data"] },
               { "field-id": 3, "names": ["location"], "fields": [
                   { "field-id": 4, "names": ["latitude", "lat"] },
                   { "field-id": 5, "names": ["longitude", "long"] }
                 ] } ]
            """;
        var mapping = NameMapping.Parse(json);
        Assert.Equal(1, mapping.Find("record_id")!.FieldId);
        Assert.Equal(4, mapping.Find("location", "lat")!.FieldId);
        Assert.Null(mapping.Find("location", "alt"));
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(json), JsonNode.Parse(mapping.ToJson())));
    }

    [Fact]
    public void Builds_from_schema_including_list_and_map_children()
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "tags", new ListType(3, IcebergTypes.String, false)),
            NestedField.Optional(4, "props", new MapType(5, IcebergTypes.String, 6, IcebergTypes.Int, false)));
        var mapping = NameMapping.FromSchema(schema);
        Assert.Equal(3, mapping.Find("tags", "element")!.FieldId);
        Assert.Equal(6, mapping.Find("props", "value")!.FieldId);
    }
}

public class MetricsTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "name", IcebergTypes.String),
        NestedField.Optional(3, "score", IcebergTypes.Double),
        NestedField.Optional(4, "blob", IcebergTypes.Binary),
        NestedField.Optional(5, "tags", new ListType(6, IcebergTypes.Int, false)),
        NestedField.Optional(7, "loc", new GeoType(TypeId.Geometry, null, null)),
        NestedField.Optional(8, "v", IcebergTypes.Variant));

    [Fact]
    public void Collects_counts_bounds_and_nans()
    {
        var c = new MetricsCollector(Schema, MetricsConfig.Default);
        c.Add(new Record(Schema, 5L, "abcdefghijklmnopqrstuvwxyz", 0.0d, new byte[] { 1, 2 }, new List<object?> { 3, 1 }, Wkt.ToWkb("POINT (1 2)"), Variant.Of(1L)));
        c.Add(new Record(Schema, 2L, null, -0.0d, null, null, Wkt.ToWkb("POINT (5 -1)"), null));
        c.Add(new Record(Schema, 9L, "b", double.NaN, null, new List<object?> { 10, null }, null, null));
        var m = c.Build(new Dictionary<int, long> { [1] = 100 });

        Assert.Equal(3, m.RecordCount);
        Assert.Equal(3, m.ValueCounts![1]);
        Assert.Equal(1, m.NullValueCounts![2]);
        Assert.Equal(1, m.NanValueCounts![3]);
        Assert.Equal(4, m.ValueCounts[6]); // list elements
        Assert.Equal(1, m.NullValueCounts[6]);
        Assert.Equal(100, m.ColumnSizes![1]);

        Assert.Equal(2L, Conversions.FromBytes(IcebergTypes.Long, m.LowerBounds![1]));
        Assert.Equal(9L, Conversions.FromBytes(IcebergTypes.Long, m.UpperBounds![1]));

        // -0.0 sorts before +0.0; NaN is never a bound.
        Assert.True(double.IsNegative((double)Conversions.FromBytes(IcebergTypes.Double, m.LowerBounds[3])));
        Assert.Equal(0.0d, Conversions.FromBytes(IcebergTypes.Double, m.UpperBounds[3]));

        // truncate(16): lower truncated, upper truncated and incremented.
        Assert.Equal("abcdefghijklmnop", Conversions.FromBytes(IcebergTypes.String, m.LowerBounds[2]));
        Assert.Equal("b", Conversions.FromBytes(IcebergTypes.String, m.UpperBounds[2]));

        Assert.Equal(new Coordinate(1, -1), BoundingBox.DecodePoint(m.LowerBounds[7]));
        Assert.Equal(new Coordinate(5, 2), BoundingBox.DecodePoint(m.UpperBounds[7]));
        // Variant bounds: the root path "$" for primitive variants.
        Assert.Equal("""{"$":1}""", Variant.FromConcatenated(m.LowerBounds[8]).ToJson());
    }

    [Fact]
    public void Truncated_upper_bounds_increment_or_drop()
    {
        Assert.Equal("abd", Encoding.UTF8.GetString(MetricsCollector.TruncateUpper(IcebergTypes.String, "abcz", 3)!));
        Assert.Equal("b", Encoding.UTF8.GetString(MetricsCollector.TruncateUpper(IcebergTypes.String, "a\U0010FFFFzz", 2)!));
        Assert.Null(MetricsCollector.TruncateUpper(IcebergTypes.String, "\U0010FFFF\U0010FFFFz", 2));
        Assert.Equal(new byte[] { 1, 3 }, MetricsCollector.TruncateUpper(IcebergTypes.Binary, new byte[] { 1, 2, 9 }, 2));
        Assert.Equal(new byte[] { 2 }, MetricsCollector.TruncateUpper(IcebergTypes.Binary, new byte[] { 1, 0xFF, 9 }, 2));
        Assert.Null(MetricsCollector.TruncateUpper(IcebergTypes.Binary, new byte[] { 0xFF, 0xFF, 9 }, 2));
    }

    [Fact]
    public void Metrics_modes_come_from_table_properties()
    {
        var props = new Dictionary<string, string>
        {
            [MetricsConfig.DefaultModeProperty] = "counts",
            [MetricsConfig.ColumnModePrefix + "name"] = "full",
            [MetricsConfig.ColumnModePrefix + "tags.element"] = "none",
        };
        var config = MetricsConfig.FromProperties(props, Schema, new SortOrder(1, [new SortField(1, Transforms.Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)]));
        Assert.Equal(MetricsMode.Counts, config.ModeFor(3));
        Assert.Equal(MetricsMode.Full, config.ModeFor(2));
        Assert.Equal(MetricsMode.None, config.ModeFor(6));
        Assert.Equal(MetricsMode.Truncate(16), config.ModeFor(1)); // sorted column keeps bounds

        var c = new MetricsCollector(Schema, config);
        c.Add(new Record(Schema, 1L, new string('x', 40), 1.0d, null, new List<object?> { 1 }, null, null));
        var m = c.Build();
        Assert.Equal(40, ((string)Conversions.FromBytes(IcebergTypes.String, m.UpperBounds![2])).Length);
        Assert.False(m.LowerBounds!.ContainsKey(3));
        Assert.False(m.ValueCounts!.ContainsKey(6));
        Assert.Throws<ValidationException>(() => MetricsMode.Parse("truncate(0)"));
    }
}

public class VariantBoundsTests
{
    [Fact]
    public void Bounds_track_paths_types_and_truncation()
    {
        var schema = new Schema(NestedField.Optional(1, "v", IcebergTypes.Variant));
        var c = new MetricsCollector(schema, MetricsConfig.Default);
        c.Add(new Record(schema, Variant.FromJson("""{"user.name":"zed","tags":["b","a"],"n":5,"mixed":1,"loc":{"lat":1.5}}""")));
        c.Add(new Record(schema, Variant.FromJson("""{"user.name":"abcdefghijklmnopqrstuvwxyz","tags":["c"],"n":-300,"mixed":"x","loc":{"lat":-2.25}}""")));
        c.Add(new Record(schema, Variant.FromJson("null")));
        var m = c.Build();

        var lower = Variant.FromConcatenated(m.LowerBounds![1]).Root;
        var upper = Variant.FromConcatenated(m.UpperBounds![1]).Root;
        string Get(VariantValue v, string path) => v.TryGetField(path, out var f) ? f.ToJson() : "<none>";

        Assert.Equal("\"a\"", Get(lower, "$['tags']"));
        Assert.Equal("\"c\"", Get(upper, "$['tags']"));
        Assert.Equal("-300", Get(lower, "$['n']"));
        Assert.Equal("5", Get(upper, "$['n']"));
        Assert.Equal("-2.25", Get(lower, "$['loc']['lat']"));
        Assert.Equal("\"abcdefghijklmnop\"", Get(lower, "$['user.name']")); // truncated to 16
        Assert.Equal("\"zed\"", Get(upper, "$['user.name']"));
        Assert.Equal("<none>", Get(lower, "$['mixed']"));                // int and string mixed
        Assert.True(lower.Metadata.SortedStrings);
    }
}

public class GeographyBoundsTests
{
    [Fact]
    public void Geography_bounds_are_only_written_when_no_geodesic_edges_exist()
    {
        var schema = new Schema(NestedField.Optional(1, "g", new GeoType(TypeId.Geography, null, null)));

        var points = new MetricsCollector(schema, MetricsConfig.Default);
        points.Add(new Record(schema, Wkt.ToWkb("POINT (170 10)")));
        points.Add(new Record(schema, Wkt.ToWkb("MULTIPOINT ((-170 -5), (0 0))")));
        var pm = points.Build();
        Assert.Equal(new Coordinate(-170, -5), BoundingBox.DecodePoint(pm.LowerBounds![1]));
        Assert.Equal(new Coordinate(170, 10), BoundingBox.DecodePoint(pm.UpperBounds![1]));

        // A geodesic from 170 to -170 crosses the antimeridian; a vertex box [-170, 170] would not contain it.
        var lines = new MetricsCollector(schema, MetricsConfig.Default);
        lines.Add(new Record(schema, Wkt.ToWkb("LINESTRING (170 0, -170 0)")));
        var lm = lines.Build();
        Assert.False(lm.LowerBounds!.ContainsKey(1));
        Assert.Equal(1, lm.ValueCounts![1]);
    }
}

public class Utf8StringTests
{
    [Fact]
    public void Utf8_strings_behave_like_the_equivalent_string_everywhere()
    {
        const string text = "héllo wörld 😀 iceberg tables";
        var u = new Utf8String(Encoding.UTF8.GetBytes(text));

        Assert.Equal(0, Values.Compare(IcebergTypes.String, u, text));
        Assert.True(Values.Compare(IcebergTypes.String, u, "zzz") < 0);
        Assert.True(DataValues.DeepEquals(u, text));
        Assert.Equal(Transforms.Murmur3.HashValue(IcebergTypes.String, text), Transforms.Murmur3.HashValue(IcebergTypes.String, u));
        Assert.Equal(Transforms.Transform.Bucket(16).Apply(IcebergTypes.String, text), Transforms.Transform.Bucket(16).Apply(IcebergTypes.String, u));
        Assert.Equal("héllo", Transforms.Transform.Truncate(5).Apply(IcebergTypes.String, u));
        Assert.Equal("héllo wörld 😀", u.Prefix(13));
        Assert.Equal(Conversions.ToBytes(IcebergTypes.String, text), Conversions.ToBytes(IcebergTypes.String, u));
        Assert.True(u.StartsWith("héllo"));
        Assert.Equal(Utf8String.MaxDotNetStringLength >= text.Length ? text : null, Utf8String.FromUtf8(u.Bytes));

        // Metrics and filters accept it.
        var schema = new Schema(NestedField.Optional(1, "s", IcebergTypes.String));
        var c = new MetricsCollector(schema, MetricsConfig.Default);
        c.Add(new Record(schema, u));
        c.Add(new Record(schema, "abc"));
        var m = c.Build();
        Assert.Equal("abc", Conversions.FromBytes(IcebergTypes.String, m.LowerBounds![1]));
        Assert.Equal("héllo wörld 😀 ic", Conversions.FromBytes(IcebergTypes.String, MetricsCollector.TruncateLower(IcebergTypes.String, u, 16)));
        Assert.Equal("héllo wörld 😀 id", Conversions.FromBytes(IcebergTypes.String, MetricsCollector.TruncateUpper(IcebergTypes.String, u, 16)!));
        var bound = Expressions.Binder.Bind(schema, Expressions.Expr.StartsWith("s", "hél"));
        Assert.True(Expressions.Evaluator.Evaluate(bound, id => u));

        // Avro data files write Utf8String values and read them back.
        using var buffer = new MemoryStream();
        using (var appender = Avro.AvroFormat.Instance.CreateAppender(buffer, schema, new WriteOptions()))
        {
            appender.Add(new Record(schema, u));
            appender.Close();
        }

        buffer.Position = 0;
        Assert.Equal(text, Avro.AvroFormat.Instance.Read(buffer, schema, ReadOptions.Default).Single().Row[0]);
    }
}
