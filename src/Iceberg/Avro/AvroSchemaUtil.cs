using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Mapping;
using Iceberg.Types;

namespace Iceberg.Avro;

/// <summary>Converts between Iceberg schemas and Avro schemas (spec Appendix A, Avro).</summary>
public static class AvroSchemaUtil
{
    /// <summary>The Avro schema JSON for writing rows of <paramref name="type"/>.</summary>
    public static string ToAvroJson(StructType type, string recordName = "table") =>
        new Converter().Record(type, recordName).ToJsonString();

    public static string ToAvroJson(Schema schema, string recordName = "table") => ToAvroJson(schema.AsStruct, recordName);

    /// <summary>Minimum bytes of a two's-complement fixed that can hold any unscaled value of precision <paramref name="precision"/>.</summary>
    public static int DecimalBytes(int precision)
    {
        var max = BigInteger.Pow(10, precision) - 1;
        var bytes = 1;
        while (BigInteger.Pow(2, (8 * bytes) - 1) <= max)
        {
            bytes++;
        }

        return bytes;
    }

    /// <summary>Avro names are <c>[A-Za-z_][A-Za-z0-9_]*</c>; other characters become <c>_x</c> + hex code.</summary>
    public static string SanitizeName(string name)
    {
        static bool Valid(char c, bool first) => c == '_' || char.IsAsciiLetter(c) || (!first && char.IsAsciiDigit(c));
        if (name.Length > 0 && name.Select((c, i) => Valid(c, i == 0)).All(v => v))
        {
            return name;
        }

        var sb = new StringBuilder();
        for (var i = 0; i < name.Length; i++)
        {
            var c = name[i];
            if (Valid(c, i == 0))
            {
                sb.Append(c);
            }
            else if (i == 0 && char.IsAsciiDigit(c))
            {
                sb.Append('_').Append(c);
            }
            else
            {
                sb.Append("_x").Append(((int)c).ToString("X", CultureInfo.InvariantCulture));
            }
        }

        return sb.ToString();
    }

    private sealed class Converter
    {
        private readonly HashSet<string> _names = new(StringComparer.Ordinal);

        public JsonObject Record(StructType type, string name)
        {
            _names.Add(name);
            var fields = new JsonArray();
            foreach (var f in type.Fields)
            {
                var field = new JsonObject { ["name"] = SanitizeName(f.Name) };
                var schema = TypeSchema(f.Type, f.Id);
                var defaultValue = f.InitialDefault is null ? null : AvroDefault(f.Type, SingleValueJson.FromJson(f.Type, f.InitialDefault));
                if (f.Type.TypeId == TypeId.Unknown)
                {
                    field["type"] = "null";
                    field["default"] = null;
                }
                else if (f.IsOptional)
                {
                    // A non-null default must match the first union branch.
                    field["type"] = defaultValue is null ? new JsonArray("null", schema) : new JsonArray(schema, "null");
                    field["default"] = defaultValue?.DeepClone();
                }
                else
                {
                    field["type"] = schema;
                    if (defaultValue is not null)
                    {
                        field["default"] = defaultValue.DeepClone();
                    }
                }

                if (f.Doc is not null)
                {
                    field["doc"] = f.Doc;
                }

                field["field-id"] = f.Id;
                fields.Add(field);
            }

            return new JsonObject { ["type"] = "record", ["name"] = name, ["fields"] = fields };
        }

        private JsonNode Optional(JsonNode schema, bool optional, IcebergType type) =>
            type.TypeId == TypeId.Unknown ? "null" : optional ? new JsonArray("null", schema) : schema;

        private JsonNode Named(string name, Func<JsonObject> create)
        {
            if (!_names.Add(name))
            {
                return name;
            }

            return create();
        }

        private JsonNode TypeSchema(IcebergType type, int fieldId)
        {
            switch (type)
            {
                case StructType s:
                    return Record(s, "r" + fieldId.ToString(CultureInfo.InvariantCulture));
                case ListType l:
                    return new JsonObject
                    {
                        ["type"] = "array",
                        ["items"] = Optional(TypeSchema(l.ElementType, l.ElementId), l.ElementField.IsOptional, l.ElementType),
                        ["element-id"] = l.ElementId,
                    };
                case MapType m when m.KeyType.TypeId == TypeId.String:
                    return new JsonObject
                    {
                        ["type"] = "map",
                        ["values"] = Optional(TypeSchema(m.ValueType, m.ValueId), m.ValueField.IsOptional, m.ValueType),
                        ["key-id"] = m.KeyId,
                        ["value-id"] = m.ValueId,
                    };
                case MapType m:
                {
                    var name = $"k{m.KeyId}_v{m.ValueId}";
                    _names.Add(name);
                    return new JsonObject
                    {
                        ["type"] = "array",
                        ["logicalType"] = "map",
                        ["items"] = new JsonObject
                        {
                            ["type"] = "record",
                            ["name"] = name,
                            ["fields"] = new JsonArray(
                                new JsonObject { ["name"] = "key", ["type"] = TypeSchema(m.KeyType, m.KeyId), ["field-id"] = m.KeyId },
                                new JsonObject { ["name"] = "value", ["type"] = Optional(TypeSchema(m.ValueType, m.ValueId), m.ValueField.IsOptional, m.ValueType), ["field-id"] = m.ValueId }),
                        },
                    };
                }
            }

            switch (type.TypeId)
            {
                case TypeId.Unknown: return "null";
                case TypeId.Boolean: return "boolean";
                case TypeId.Int: return "int";
                case TypeId.Long: return "long";
                case TypeId.Float: return "float";
                case TypeId.Double: return "double";
                case TypeId.String: return "string";
                case TypeId.Binary or TypeId.Geometry or TypeId.Geography: return "bytes";
                case TypeId.Date: return new JsonObject { ["type"] = "int", ["logicalType"] = "date" };
                case TypeId.Time: return new JsonObject { ["type"] = "long", ["logicalType"] = "time-micros" };
                case TypeId.Timestamp or TypeId.TimestampTz:
                    return new JsonObject { ["type"] = "long", ["logicalType"] = "timestamp-micros", ["adjust-to-utc"] = type.TypeId == TypeId.TimestampTz };
                case TypeId.TimestampNs or TypeId.TimestampTzNs:
                    return new JsonObject { ["type"] = "long", ["logicalType"] = "timestamp-nanos", ["adjust-to-utc"] = type.TypeId == TypeId.TimestampTzNs };
                case TypeId.Uuid:
                    return Named("uuid_fixed", () => new JsonObject { ["type"] = "fixed", ["name"] = "uuid_fixed", ["size"] = 16, ["logicalType"] = "uuid" });
                case TypeId.Fixed:
                {
                    var length = ((FixedType)type).Length;
                    return Named($"fixed_{length}", () => new JsonObject { ["type"] = "fixed", ["name"] = $"fixed_{length}", ["size"] = length });
                }

                case TypeId.Decimal:
                {
                    var d = (DecimalType)type;
                    var name = $"decimal_{d.Precision}_{d.Scale}".Replace('-', 'n');
                    return Named(name, () => new JsonObject
                    {
                        ["type"] = "fixed",
                        ["name"] = name,
                        ["size"] = DecimalBytes(d.Precision),
                        ["logicalType"] = "decimal",
                        ["precision"] = d.Precision,
                        ["scale"] = d.Scale,
                    });
                }

                case TypeId.Variant:
                    return new JsonObject
                    {
                        ["type"] = "record",
                        ["name"] = "r" + fieldId.ToString(CultureInfo.InvariantCulture),
                        ["fields"] = new JsonArray(
                            new JsonObject { ["name"] = "metadata", ["type"] = "bytes" },
                            new JsonObject { ["name"] = "value", ["type"] = "bytes" }),
                    };
                default:
                    throw new NotSupportedException($"Cannot convert {type} to Avro");
            }
        }

        /// <summary>The Avro JSON default for an Iceberg value (bytes/fixed use ISO-8859-1 strings).</summary>
        private static JsonNode? AvroDefault(IcebergType type, object? value)
        {
            if (value is null)
            {
                return null;
            }

            static string Latin1(byte[] b) => new(b.Select(x => (char)x).ToArray());
            return type.TypeId switch
            {
                TypeId.Boolean => JsonValue.Create((bool)value),
                TypeId.Int or TypeId.Date => JsonValue.Create((int)value),
                TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs => JsonValue.Create((long)value),
                TypeId.Float => JsonValue.Create((float)value),
                TypeId.Double => JsonValue.Create((double)value),
                TypeId.String => JsonValue.Create((string)value),
                TypeId.Uuid => JsonValue.Create(Latin1(Values.UuidToBytes((Guid)value))),
                TypeId.Fixed or TypeId.Binary or TypeId.Geometry or TypeId.Geography => JsonValue.Create(Latin1((byte[])value)),
                TypeId.Decimal => JsonValue.Create(Latin1(AvroValues.DecimalToFixed((IcebergDecimal)value, DecimalBytes(((DecimalType)type).Precision)))),
                _ => null, // nested defaults are applied by Iceberg readers from initial-default
            };
        }
    }

    /// <summary>
    /// Derives the Iceberg schema of an Avro file. Fields need <c>field-id</c> attributes, or a
    /// <paramref name="mapping"/> to assign them; fields that cannot be identified are skipped.
    /// </summary>
    public static Schema ToIceberg(AvroRecordSchema record, NameMapping? mapping = null) =>
        new(0, StructFields(record, mapping));

    private static List<NestedField> StructFields(AvroRecordSchema record, NameMapping? mapping)
    {
        var fields = new List<NestedField>();
        foreach (var f in record.Fields)
        {
            var mapped = mapping?.Find(f.Name);
            var id = f.FieldId ?? mapped?.FieldId;
            if (id is null)
            {
                continue;
            }

            var (inner, optional) = Unwrap(f.Schema);
            var type = ToIcebergType(inner, mapped?.Nested);
            if (type is null)
            {
                continue;
            }

            fields.Add(new NestedField(id.Value, f.Name, type, !optional && type.TypeId != TypeId.Unknown));
        }

        return fields;
    }

    /// <summary>Strips a <c>["null", T]</c> union, returning T and whether it was nullable.</summary>
    public static (AvroSchema Schema, bool Optional) Unwrap(AvroSchema schema)
    {
        if (schema is AvroUnionSchema u)
        {
            var nonNull = u.Branches.Where(b => b.Kind != AvroKind.Null).ToList();
            if (nonNull.Count == 1)
            {
                return (nonNull[0], u.Branches.Count > 1);
            }

            if (nonNull.Count == 0)
            {
                return (u.Branches[0], true);
            }

            throw new NotSupportedException("Iceberg only supports unions of null and one other type");
        }

        return (schema, schema.Kind == AvroKind.Null);
    }

    private static IcebergType? ToIcebergType(AvroSchema schema, NameMapping? mapping)
    {
        switch (schema)
        {
            case AvroRecordSchema r when IsVariant(r):
                return IcebergTypes.Variant;
            case AvroRecordSchema r:
                return new StructType(StructFields(r, mapping));
            case AvroArraySchema a when a.LogicalType == "map" && a.Items is AvroRecordSchema kv && kv.Fields.Count == 2:
            {
                var keyId = kv.Fields[0].FieldId ?? mapping?.Find("key")?.FieldId;
                var valueId = kv.Fields[1].FieldId ?? mapping?.Find("value")?.FieldId;
                var (valueSchema, valueOptional) = Unwrap(kv.Fields[1].Schema);
                var keyType = ToIcebergType(kv.Fields[0].Schema, mapping?.Find("key")?.Nested);
                var valueType = ToIcebergType(valueSchema, mapping?.Find("value")?.Nested);
                return keyId is null || valueId is null || keyType is null || valueType is null
                    ? null
                    : new MapType(keyId.Value, keyType, valueId.Value, valueType, !valueOptional);
            }

            case AvroArraySchema a:
            {
                var elementId = a.IntProperty("element-id") ?? mapping?.Find("element")?.FieldId;
                var (items, optional) = Unwrap(a.Items);
                var elementType = ToIcebergType(items, mapping?.Find("element")?.Nested);
                return elementId is null || elementType is null ? null : new ListType(elementId.Value, elementType, !optional);
            }

            case AvroMapSchema m:
            {
                var keyId = m.IntProperty("key-id") ?? mapping?.Find("key")?.FieldId;
                var valueId = m.IntProperty("value-id") ?? mapping?.Find("value")?.FieldId;
                var (values, optional) = Unwrap(m.Values);
                var valueType = ToIcebergType(values, mapping?.Find("value")?.Nested);
                return keyId is null || valueId is null || valueType is null
                    ? null
                    : new MapType(keyId.Value, IcebergTypes.String, valueId.Value, valueType, !optional);
            }

            case AvroFixedSchema f:
                return f.LogicalType switch
                {
                    "decimal" => new DecimalType(f.IntProperty("precision")!.Value, f.IntProperty("scale") ?? 0),
                    "uuid" => IcebergTypes.Uuid,
                    _ => IcebergTypes.Fixed(f.Size),
                };
            case AvroEnumSchema:
                return IcebergTypes.String;
        }

        var utc = schema.Properties?["adjust-to-utc"] is JsonValue v && v.GetValueKind() == JsonValueKind.True;
        return (schema.Kind, schema.LogicalType) switch
        {
            (AvroKind.Null, _) => IcebergTypes.Unknown,
            (AvroKind.Boolean, _) => IcebergTypes.Boolean,
            (AvroKind.Int, "date") => IcebergTypes.Date,
            (AvroKind.Int, "time-millis") => IcebergTypes.Time,
            (AvroKind.Int, _) => IcebergTypes.Int,
            (AvroKind.Long, "time-micros") => IcebergTypes.Time,
            (AvroKind.Long, "timestamp-micros" or "timestamp-millis") => utc ? IcebergTypes.TimestampTz : IcebergTypes.Timestamp,
            (AvroKind.Long, "local-timestamp-micros" or "local-timestamp-millis") => IcebergTypes.Timestamp,
            (AvroKind.Long, "timestamp-nanos") => utc ? IcebergTypes.TimestampTzNs : IcebergTypes.TimestampNs,
            (AvroKind.Long, "local-timestamp-nanos") => IcebergTypes.TimestampNs,
            (AvroKind.Long, _) => IcebergTypes.Long,
            (AvroKind.Float, _) => IcebergTypes.Float,
            (AvroKind.Double, _) => IcebergTypes.Double,
            (AvroKind.Bytes, "decimal") => new DecimalType(schema.IntProperty("precision")!.Value, schema.IntProperty("scale") ?? 0),
            (AvroKind.Bytes, _) => IcebergTypes.Binary,
            (AvroKind.String, "uuid") => IcebergTypes.Uuid,
            (AvroKind.String, _) => IcebergTypes.String,
            _ => null,
        };
    }

    internal static bool IsVariant(AvroRecordSchema r) =>
        r.Fields.Count == 2 && r.Fields.All(f => f.FieldId is null)
        && r.Position("metadata") is not null && r.Position("value") is not null
        && r.Fields.All(f => f.Schema.Kind == AvroKind.Bytes);
}
