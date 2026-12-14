using System.Text.Json.Nodes;
using Iceberg.Types;

namespace Iceberg.Tests;

public class TypeAndSchemaTests
{
    [Theory]
    [InlineData("boolean", TypeId.Boolean)]
    [InlineData("int", TypeId.Int)]
    [InlineData("long", TypeId.Long)]
    [InlineData("float", TypeId.Float)]
    [InlineData("double", TypeId.Double)]
    [InlineData("date", TypeId.Date)]
    [InlineData("time", TypeId.Time)]
    [InlineData("timestamp", TypeId.Timestamp)]
    [InlineData("timestamptz", TypeId.TimestampTz)]
    [InlineData("timestamp_ns", TypeId.TimestampNs)]
    [InlineData("timestamptz_ns", TypeId.TimestampTzNs)]
    [InlineData("string", TypeId.String)]
    [InlineData("uuid", TypeId.Uuid)]
    [InlineData("binary", TypeId.Binary)]
    [InlineData("unknown", TypeId.Unknown)]
    [InlineData("variant", TypeId.Variant)]
    public void Primitive_types_round_trip(string text, TypeId expected)
    {
        var type = TypeJson.ParsePrimitive(text);
        Assert.Equal(expected, type.TypeId);
        Assert.Equal(text, type.ToString());
        Assert.Same(type, TypeJson.ParsePrimitive(type.ToString()));
    }

    [Fact]
    public void Parameterized_types_parse_with_or_without_spaces()
    {
        var dec = Assert.IsType<DecimalType>(TypeJson.ParsePrimitive("decimal(9,2)"));
        Assert.Equal((9, 2), (dec.Precision, dec.Scale));
        Assert.Equal(dec, TypeJson.ParsePrimitive("decimal( 9 , 2 )"));
        Assert.Equal("decimal(9, 2)", dec.ToString());

        var fixedType = Assert.IsType<FixedType>(TypeJson.ParsePrimitive("fixed[16]"));
        Assert.Equal(16, fixedType.Length);

        var geo = Assert.IsType<GeoType>(TypeJson.ParsePrimitive("geography(EPSG:4326, karney)"));
        Assert.Equal(("EPSG:4326", "karney"), (geo.Crs, geo.Algorithm));
        Assert.Equal(TypeId.Geometry, TypeJson.ParsePrimitive("geometry").TypeId);
    }

    [Theory]
    [InlineData("decimal(39,2)")]
    [InlineData("decimal(5,6)")]
    [InlineData("fixed[0]")]
    [InlineData("varchar")]
    [InlineData("geography(OGC:CRS84, flat)")]
    [InlineData("geometry(OGC:CRS84, karney)")]
    public void Invalid_primitive_types_are_rejected(string text) =>
        Assert.Throws<ValidationException>(() => TypeJson.ParsePrimitive(text));

    private const string NestedSchemaJson = """
        {
          "type": "struct", "schema-id": 7, "identifier-field-ids": [1],
          "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "location", "required": false, "type": {
              "type": "struct", "fields": [
                {"id": 3, "name": "lat", "required": true, "type": "double", "doc": "latitude"},
                {"id": 4, "name": "lon", "required": true, "type": "double"}
              ]}},
            {"id": 5, "name": "tags", "required": false, "type": {
              "type": "list", "element-id": 6, "element": "string", "element-required": false}},
            {"id": 7, "name": "props", "required": false, "type": {
              "type": "map", "key-id": 8, "key": "string", "value-id": 9, "value": {
                "type": "struct", "fields": [{"id": 10, "name": "x", "required": false, "type": "int"}]
              }, "value-required": true}},
            {"id": 11, "name": "flag", "required": false, "type": "boolean", "initial-default": true, "write-default": false}
          ]
        }
        """;

    [Fact]
    public void Schema_indexes_nested_fields_by_id_and_dotted_name()
    {
        var schema = Schema.FromJson(NestedSchemaJson);

        Assert.Equal(7, schema.SchemaId);
        Assert.Equal([1], schema.IdentifierFieldIds);
        Assert.Equal(11, schema.HighestFieldId);
        Assert.Equal("latitude", schema.FindField("location.lat")!.Doc);
        Assert.Equal(6, schema.FindFieldId("tags.element"));
        Assert.Equal(10, schema.FindFieldId("props.value.x"));
        Assert.Equal(3, schema.FindFieldId("LOCATION.LAT", caseSensitive: false));
        Assert.Null(schema.FindFieldId("LOCATION.LAT"));
        Assert.Equal(2, schema.ParentId(3));
        Assert.Null(schema.ParentId(1));

        Assert.False(schema.IsInRepeatedField(3));
        Assert.True(schema.IsInRepeatedField(6));
        Assert.True(schema.IsInRepeatedField(10));

        var flag = schema.FindField(11)!;
        Assert.True(flag.InitialDefault!.GetValue<bool>());
        Assert.False(flag.WriteDefault!.GetValue<bool>());
    }

    [Fact]
    public void Schema_json_round_trips()
    {
        var schema = Schema.FromJson(NestedSchemaJson);
        var again = Schema.FromJson(schema.ToJson());

        Assert.True(schema.SameSchema(again));
        Assert.Equal(schema.SchemaId, again.SchemaId);
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(schema.ToJson()), JsonNode.Parse(again.ToJson())));
    }

    [Fact]
    public void Schema_rejects_duplicate_ids_and_unknown_identifier_fields()
    {
        Assert.Throws<ValidationException>(() => new Schema(
            NestedField.Required(1, "a", IcebergTypes.Int),
            NestedField.Required(1, "b", IcebergTypes.Int)));

        Assert.Throws<ValidationException>(() => new Schema(0, [NestedField.Required(1, "a", IcebergTypes.Int)], [9]));
    }

    [Fact]
    public void Nested_type_equality_is_structural()
    {
        var a = new ListType(1, new StructType(NestedField.Optional(2, "x", IcebergTypes.Int)), true);
        var b = new ListType(1, new StructType(NestedField.Optional(2, "x", IcebergTypes.Int)), true);
        var c = new ListType(1, new StructType(NestedField.Optional(2, "x", IcebergTypes.Long)), true);

        Assert.Equal(a, b);
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.NotEqual(a, c);
        Assert.Equal("list<struct<2: x: optional int>>", a.ToString());
    }
}
