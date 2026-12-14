using System.Numerics;
using Iceberg.Data;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Writing;

/// <summary>
/// Validates a row against the write schema and converts CLR values (DateOnly, DateTimeOffset, decimal,
/// Guid strings, WKT, plain objects for variants…) into the canonical Iceberg representation, before any
/// column is touched — so a bad row is rejected without leaving the file half-written. Rows that are
/// already canonical are returned unchanged without copying.
/// </summary>
internal static class RowNormalizer
{
    private static readonly BigInteger[] PowersOfTen = [.. Enumerable.Range(0, 39).Select(i => BigInteger.Pow(10, i))];

    public static Record Normalize(StructType type, Record row) =>
        IsNormalized(type, row) ? row : (Record)NormalizeStruct(type, row, "");

    /// <summary>
    /// True when every value of the row is valid and already canonical, so that <see cref="NormalizeStruct"/> would
    /// return the row unchanged. Rows are almost always like this; checking first avoids building the field paths
    /// that are only needed for error messages.
    /// </summary>
    private static bool IsNormalized(StructType type, Record record)
    {
        var fields = type.Fields;
        if (record.Count != fields.Count)
        {
            return false;
        }

        for (var i = 0; i < fields.Count; i++)
        {
            if (!IsNormalized(fields[i], record[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsNormalized(NestedField field, object? value)
    {
        if (value is null)
        {
            return !field.IsRequired || field.Type.TypeId == TypeId.Unknown;
        }

        switch (field.Type)
        {
            case StructType s:
                return value is Record r && IsNormalized(s, r);
            case ListType l:
            {
                if (value is not List<object?> list)
                {
                    return false;
                }

                foreach (var e in list)
                {
                    if (!IsNormalized(l.ElementField, e))
                    {
                        return false;
                    }
                }

                return true;
            }

            case MapType m:
            {
                if (value is not List<KeyValuePair<object?, object?>> entries)
                {
                    return false;
                }

                foreach (var entry in entries)
                {
                    if (!IsNormalized(m.KeyField, entry.Key) || !IsNormalized(m.ValueField, entry.Value))
                    {
                        return false;
                    }
                }

                return true;
            }
        }

        var type = field.Type;
        if (!IsCanonical(type, value))
        {
            return false;
        }

        // The checks of Validate, as conditions: the full pass reports any failure with its path.
        return type switch
        {
            DecimalType d => BigInteger.Abs(((IcebergDecimal)value).Unscaled) < PowersOfTen[d.Precision],
            FixedType f => ((byte[])value).Length == f.Length,
            { TypeId: TypeId.Variant } => false,
            _ => true,
        };
    }

    private static object NormalizeStruct(StructType type, Record record, string path)
    {
        if (record.Count != type.Fields.Count)
        {
            throw new ValidationException($"Record has {record.Count} values but {(path.Length == 0 ? "the schema" : path)} has {type.Fields.Count} fields");
        }

        object?[]? copy = null;
        for (var i = 0; i < type.Fields.Count; i++)
        {
            var field = type.Fields[i];
            var value = record[i];
            var normalized = Field(field, value, path.Length == 0 ? field.Name : $"{path}.{field.Name}");
            if (!ReferenceEquals(normalized, value))
            {
                copy ??= record.Values.ToArray();
                copy[i] = normalized;
            }
        }

        return copy is null ? record : new Record(record.Type, copy);
    }

    private static object? Field(NestedField field, object? value, string path)
    {
        if (value is null)
        {
            if (field.IsRequired && field.Type.TypeId != TypeId.Unknown)
            {
                throw new ValidationException($"Null value for required field {path}");
            }

            return null;
        }

        return Normalize(field.Type, value, path);
    }

    private static object? Normalize(IcebergType type, object value, string path)
    {
        switch (type)
        {
            case StructType s:
                return value is Record r
                    ? NormalizeStruct(s, r, path)
                    : throw new ValidationException($"Expected a Record for {path}, got {value.GetType().Name}");
            case ListType l:
            {
                List<object?>? copy = null;
                var index = 0;
                foreach (var e in DataValues.ListElements(value))
                {
                    var n = Field(l.ElementField, e, path + ".element");
                    if (copy is null && !ReferenceEquals(n, e))
                    {
                        copy = DataValues.ListElements(value).Take(index).ToList();
                    }

                    copy?.Add(n);
                    index++;
                }

                return copy ?? value;
            }

            case MapType m:
            {
                List<KeyValuePair<object?, object?>>? copy = null;
                var index = 0;
                foreach (var (k, v) in DataValues.MapEntries(value))
                {
                    var nk = Field(m.KeyField, k, path + ".key");
                    var nv = Field(m.ValueField, v, path + ".value");
                    if (copy is null && (!ReferenceEquals(nk, k) || !ReferenceEquals(nv, v)))
                    {
                        copy = DataValues.MapEntries(value).Take(index).ToList();
                    }

                    copy?.Add(new KeyValuePair<object?, object?>(nk, nv));
                    index++;
                }

                return copy ?? value;
            }
        }

        var result = IsCanonical(type, value) ? value : NormalizePrimitive(type, value, path);
        Validate(type, result, path);
        return result;
    }

    private static bool IsCanonical(IcebergType type, object value) => type.TypeId switch
    {
        TypeId.Boolean => value is bool,
        TypeId.Int or TypeId.Date => value is int,
        TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs => value is long,
        TypeId.Float => value is float,
        TypeId.Double => value is double,
        TypeId.String => value is string or Utf8String,
        TypeId.Uuid => value is Guid,
        TypeId.Fixed or TypeId.Binary or TypeId.Geometry or TypeId.Geography => value is byte[],
        TypeId.Decimal => value is IcebergDecimal d && d.Scale == ((DecimalType)type).Scale,
        TypeId.Variant => value is Variant { Metadata: not null },
        _ => true,
    };

    private static object NormalizePrimitive(IcebergType type, object value, string path)
    {
        try
        {
            return type.TypeId switch
            {
                TypeId.Variant => value switch
                {
                    Variant => throw new ValidationException("Cannot write an uninitialized Variant"),
                    VariantValue vv => new Variant(VariantMetadata.Encode(vv.Metadata.Keys, vv.Metadata.SortedStrings), vv.ValueBytes()),
                    _ => Variant.Of(value),
                },
                TypeId.Geometry or TypeId.Geography => value switch
                {
                    string wkt => Geo.Wkt.ToWkb(wkt),
                    ReadOnlyMemory<byte> m => m.ToArray(),
                    _ => throw new ValidationException($"Expected WKB bytes, got {value.GetType().Name}"),
                },
                _ => Values.Normalize(type, value),
            };
        }
        catch (Exception e) when (e is not ValidationException)
        {
            throw new ValidationException($"Invalid value for {path} ({type}): {e.Message}", e);
        }
        catch (ValidationException e)
        {
            throw new ValidationException($"Invalid value for {path} ({type}): {e.Message}", e);
        }
    }

    private static void Validate(IcebergType type, object value, string path)
    {
        switch (type)
        {
            case DecimalType d when BigInteger.Abs(((IcebergDecimal)value).Unscaled) >= PowersOfTen[d.Precision]:
                throw new ValidationException($"Decimal value {value} of {path} does not fit {type}");
            case FixedType f when ((byte[])value).Length != f.Length:
                throw new ValidationException($"Value of {((byte[])value).Length} bytes for {path} does not fit {type}");
            case { TypeId: TypeId.Variant } when value is Variant v:
                try
                {
                    Reading.VariantValidator.Validate(v.Metadata, v.Value);
                }
                catch (ParquetException e)
                {
                    throw new ValidationException($"{e.Message} (in {path})", e);
                }

                break;
        }
    }
}
