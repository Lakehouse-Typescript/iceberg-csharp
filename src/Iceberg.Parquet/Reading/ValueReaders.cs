using Iceberg.Data;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Reading;

/// <summary>The column iterators of the row group being read, indexed by leaf column index.</summary>
internal sealed class ReadContext(ColumnIterator?[] columns)
{
    public ColumnIterator Column(int index) => columns[index] ?? throw new InvalidOperationException($"Column {index} is not open");
}

/// <summary>
/// Assembles one value from the current position of its leaf columns (Dremel record assembly).
/// A reader is only called when its value is defined; optional values are guarded by <see cref="OptionReader"/>.
/// </summary>
internal abstract class ValueReader
{
    protected ValueReader(IReadOnlyList<int> columns)
    {
        Columns = columns;
    }

    /// <summary>Leaf columns read by this reader, in schema order.</summary>
    public IReadOnlyList<int> Columns { get; }

    public abstract object? Read(ReadContext ctx);

    /// <summary>Consumes one (null/empty) triple from every column of this reader.</summary>
    public void SkipNull(ReadContext ctx)
    {
        foreach (var c in Columns)
        {
            ctx.Column(c).NextNull();
        }
    }
}

internal sealed class ConstantReader(object? value) : ValueReader([])
{
    public override object? Read(ReadContext ctx) => value;
}

internal sealed class PrimitiveReader(int column, LeafConverter converter) : ValueReader([column])
{
    private PageValues? _cachedDictionary;
    private object?[]? _cache;

    public override object? Read(ReadContext ctx)
    {
        var it = ctx.Column(column);
        if (converter.Cacheable && it.IsDictionaryEncoded)
        {
            var dictionary = it.Dictionary!;
            if (!ReferenceEquals(dictionary, _cachedDictionary))
            {
                _cachedDictionary = dictionary;
                _cache = new object?[dictionary.Count];
            }

            var index = it.NextDictionaryIndex();
            return _cache![index] ??= converter.FromDictionary(dictionary, index);
        }

        return converter.Read(it);
    }
}

/// <summary>Reads its inner value when the optional node is defined, otherwise consumes the null and returns null.</summary>
internal sealed class OptionReader(int definitionLevel, ValueReader inner) : ValueReader(inner.Columns)
{
    public override object? Read(ReadContext ctx)
    {
        if (ctx.Column(Columns[0]).CurrentDefinitionLevel >= definitionLevel)
        {
            return inner.Read(ctx);
        }

        SkipNull(ctx);
        return null;
    }
}

/// <summary>
/// Reads a struct. Fields missing from the file are constants; <paramref name="probe"/> (when no projected
/// field has a column) reads and discards one file field so the struct's levels are still consumed.
/// </summary>
internal sealed class StructReader(StructType type, IReadOnlyList<ValueReader> fields, ValueReader? probe)
    : ValueReader([.. fields.SelectMany(f => f.Columns), .. probe?.Columns ?? []])
{
    public StructType Type => type;

    public override object? Read(ReadContext ctx)
    {
        var values = new object?[fields.Count];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = fields[i].Read(ctx);
        }

        probe?.Read(ctx);
        return new Record(type, values);
    }
}

/// <summary>Reads a repeated node as a list: elements until the repetition level drops below the node's.</summary>
internal sealed class ListReader(int definitionLevel, int repetitionLevel, ValueReader element) : ValueReader(element.Columns)
{
    public override object? Read(ReadContext ctx)
    {
        var list = new List<object?>();
        var first = ctx.Column(Columns[0]);
        do
        {
            if (first.CurrentDefinitionLevel >= definitionLevel)
            {
                list.Add(element.Read(ctx));
            }
            else
            {
                // The list is defined but empty: one placeholder triple per column.
                SkipNull(ctx);
                break;
            }
        }
        while (first.HasNext && first.CurrentRepetitionLevel >= repetitionLevel);

        return list;
    }
}

internal sealed class MapReader(int definitionLevel, int repetitionLevel, ValueReader key, ValueReader value)
    : ValueReader([.. key.Columns, .. value.Columns])
{
    public override object? Read(ReadContext ctx)
    {
        var entries = new List<KeyValuePair<object?, object?>>();
        var first = ctx.Column(Columns[0]);
        do
        {
            if (first.CurrentDefinitionLevel >= definitionLevel)
            {
                var k = key.Read(ctx);
                var v = value.Read(ctx);
                entries.Add(new KeyValuePair<object?, object?>(k, v));
            }
            else
            {
                SkipNull(ctx);
                break;
            }
        }
        while (first.HasNext && first.CurrentRepetitionLevel >= repetitionLevel);

        return entries;
    }
}

// ---------------------------------------------------------------- variants

/// <summary>Reads a Variant group: the shared metadata plus the (possibly shredded) value.</summary>
/// <remarks>
/// Metadata and every encoded value (residuals included) are validated (<see cref="VariantValidator"/>) before
/// they are parsed or returned, so malformed variants fail with a <see cref="ParquetException"/>.
/// </remarks>
internal sealed class VariantReader(int metadataColumn, ShreddedReader value) : ValueReader([metadataColumn, .. value.Columns])
{
    // Dictionary-encoded metadata hands out the same array for many rows: validate it once.
    private byte[]? _lastMetadata;
    private long _lastDictionarySize;

    public override object? Read(ReadContext ctx)
    {
        var metadataBytes = ctx.Column(metadataColumn).NextBinary();
        if (!ReferenceEquals(metadataBytes, _lastMetadata))
        {
            _lastDictionarySize = VariantValidator.ValidateMetadata(metadataBytes);
            _lastMetadata = metadataBytes;
        }

        var metadata = new VariantContext(metadataBytes, _lastDictionarySize);
        var bytes = value.Read(ctx, metadata) ?? VariantBytes.Null;
        return new Variant(metadataBytes, bytes);
    }
}

/// <summary>The (validated) metadata of the variant being assembled (parsed on first use).</summary>
internal sealed class VariantContext(byte[] bytes, long dictionarySize)
{
    private VariantMetadata? _metadata;

    public byte[] Bytes => bytes;

    public VariantMetadata Value => _metadata ??= VariantMetadata.Parse(bytes);

    /// <summary>Validates an encoded value read from a <c>value</c> column against this metadata.</summary>
    public byte[] Check(byte[] value)
    {
        if (VariantValidator.ValidateValue(value, dictionarySize, 0) != value.Length)
        {
            throw new ParquetException("Invalid variant: a value has trailing bytes");
        }

        return value;
    }
}

/// <summary>Readers of the shredded representation: they return encoded variant values.</summary>
internal abstract class ShreddedNode(IReadOnlyList<int> columns)
{
    public IReadOnlyList<int> Columns { get; } = columns;

    public void SkipNull(ReadContext ctx)
    {
        foreach (var c in Columns)
        {
            ctx.Column(c).NextNull();
        }
    }
}

/// <summary>
/// A <c>value</c>/<c>typed_value</c> pair. Returns the encoded variant value, or null when the value is
/// missing (both columns null), which is only meaningful for shredded object fields.
/// </summary>
internal sealed class ShreddedReader : ShreddedNode
{
    private readonly int _valueColumn;
    private readonly int _valueDefinitionLevel;
    private readonly TypedReader? _typed;
    private readonly int _typedDefinitionLevel;
    private readonly int _groupDefinitionLevel;

    /// <param name="groupDefinitionLevel">For optional field groups: the level at which the group is defined; -1 if required.</param>
    public ShreddedReader(int valueColumn, int valueDefinitionLevel, TypedReader? typed, int typedDefinitionLevel, int groupDefinitionLevel)
        : base([.. valueColumn >= 0 ? [valueColumn] : Array.Empty<int>(), .. typed?.Columns ?? []])
    {
        _valueColumn = valueColumn;
        _valueDefinitionLevel = valueDefinitionLevel;
        _typed = typed;
        _typedDefinitionLevel = typedDefinitionLevel;
        _groupDefinitionLevel = groupDefinitionLevel;
    }

    public byte[]? Read(ReadContext ctx, VariantContext metadata)
    {
        if (Columns.Count == 0)
        {
            return null;
        }

        if (_groupDefinitionLevel >= 0 && ctx.Column(Columns[0]).CurrentDefinitionLevel < _groupDefinitionLevel)
        {
            SkipNull(ctx);
            return null;
        }

        byte[]? value = null;
        if (_valueColumn >= 0)
        {
            var it = ctx.Column(_valueColumn);
            if (it.CurrentDefinitionLevel >= _valueDefinitionLevel)
            {
                value = metadata.Check(it.NextBinary());
            }
            else
            {
                it.NextNull();
            }
        }

        object? typed = null;
        if (_typed is not null)
        {
            if (ctx.Column(_typed.Columns[0]).CurrentDefinitionLevel >= _typedDefinitionLevel)
            {
                typed = _typed.Read(ctx, metadata);
            }
            else
            {
                _typed.SkipNull(ctx);
            }
        }

        switch (typed)
        {
            case null:
                return value;
            case List<(string Name, byte[]? Value)> fields:
                return MergeObject(fields, value, metadata);
            default:
                if (value is not null)
                {
                    throw new ParquetException("Invalid variant, conflicting value and typed_value");
                }

                return (byte[])typed;
        }
    }

    private static byte[] MergeObject(List<(string Name, byte[]? Value)> shredded, byte[]? residual, VariantContext metadata)
    {
        var meta = metadata.Value;
        var result = new List<(string Name, int Id, byte[] Value)>();
        foreach (var (name, v) in shredded)
        {
            if (v is not null)
            {
                result.Add((name, IdOf(meta, name), v));
            }
        }

        if (residual is not null)
        {
            var root = new Variant(metadata.Bytes, residual).Root;
            if (root.Type != VariantType.Object)
            {
                throw new ParquetException("Invalid variant, non-object value with shredded fields");
            }

            var shreddedNames = new HashSet<string>(shredded.Select(s => s.Name), StringComparer.Ordinal);
            foreach (var (name, v) in root.Fields)
            {
                // A residual field that is also shredded is invalid; the shredded column wins.
                if (!shreddedNames.Contains(name))
                {
                    result.Add((name, IdOf(meta, name), v.ValueBytes()));
                }
            }
        }

        result.Sort((a, b) => Values.CompareStrings(a.Name, b.Name));
        return VariantBytes.Object(result.Select(r => (r.Id, r.Value)).ToList());
    }

    private static int IdOf(VariantMetadata metadata, string name)
    {
        var id = metadata.IdOf(name);
        return id >= 0 ? id : throw new ParquetException($"Invalid variant, field '{name}' is missing from the metadata");
    }
}

/// <summary>The <c>typed_value</c> of a shredded variant: a primitive, an array or an object.</summary>
internal abstract class TypedReader(IReadOnlyList<int> columns) : ShreddedNode(columns)
{
    /// <summary>Returns encoded bytes (primitives, arrays) or the list of object fields (objects).</summary>
    public abstract object Read(ReadContext ctx, VariantContext metadata);
}

internal sealed class TypedPrimitiveReader(int column, LeafConverter converter) : TypedReader([column])
{
    public override object Read(ReadContext ctx, VariantContext metadata) => converter.Read(ctx.Column(column))!;
}

internal sealed class TypedArrayReader(int definitionLevel, int repetitionLevel, ShreddedReader element) : TypedReader(element.Columns)
{
    public override object Read(ReadContext ctx, VariantContext metadata)
    {
        var elements = new List<byte[]>();
        var first = ctx.Column(Columns[0]);
        do
        {
            if (first.CurrentDefinitionLevel >= definitionLevel)
            {
                elements.Add(element.Read(ctx, metadata) ?? VariantBytes.Null);
            }
            else
            {
                SkipNull(ctx);
                break;
            }
        }
        while (first.HasNext && first.CurrentRepetitionLevel >= repetitionLevel);

        return VariantBytes.Array(elements);
    }
}

internal sealed class TypedObjectReader(IReadOnlyList<(string Name, ShreddedReader Reader)> fields)
    : TypedReader([.. fields.SelectMany(f => f.Reader.Columns)])
{
    public override object Read(ReadContext ctx, VariantContext metadata)
    {
        var result = new List<(string Name, byte[]? Value)>(fields.Count);
        foreach (var (name, reader) in fields)
        {
            result.Add((name, reader.Read(ctx, metadata)));
        }

        return result;
    }
}
