using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using Iceberg.Data;
using Iceberg.Orc.Encodings;
using Iceberg.Orc.Proto;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Orc;

/// <summary>Creates a column reader bound to one stripe's streams.</summary>
internal delegate ColumnReader ReaderFactory(StripeReader stripe);

/// <summary>
/// Reads one ORC column of a stripe slot by slot. Children of compound columns only have slots for the
/// non-null values of their parent, so each reader consumes its own PRESENT stream.
/// </summary>
internal abstract class ColumnReader
{
    private readonly BooleanReader? _present;
    private readonly StripeReader? _stripe;
    private readonly OrcType? _column;

    protected ColumnReader(StripeReader stripe, OrcType column)
    {
        _stripe = stripe;
        _column = column;
        var present = stripe.Get(column.Id, OrcStreamKind.Present);
        _present = present is null ? null : new BooleanReader(present);
    }

    /// <summary>For constant (missing) columns that have no ORC column.</summary>
    protected ColumnReader()
    {
    }

    public object? Read() => _present is null || _present.Next() ? ReadValue() : null;

    protected abstract object? ReadValue();

    protected virtual IEnumerable<ColumnReader> Children => [];

    /// <summary>True when this column and all its children have row index entries for <paramref name="rowGroups"/> groups.</summary>
    public bool CanSeek(int rowGroups) =>
        (_column is null || _stripe!.RowIndex(_column.Id) is { } entries && entries.Count >= rowGroups)
        && Children.All(c => c.CanSeek(rowGroups));

    /// <summary>Positions every stream of this column (and its children) at the start of a row group.</summary>
    public void Seek(int rowGroup)
    {
        if (_column is not null)
        {
            var entries = _stripe!.RowIndex(_column.Id) ?? throw new InvalidDataException($"ORC column {_column.Id} has no row index");
            var positions = new PositionCursor(entries[rowGroup].Positions);
            _present?.Seek(positions);
            SeekData(positions);
        }

        foreach (var child in Children)
        {
            child.Seek(rowGroup);
        }
    }

    /// <summary>Seeks the column's data streams in ORC's position order (after PRESENT).</summary>
    protected virtual void SeekData(PositionCursor positions)
    {
    }
}

internal sealed class ConstantReader(Func<object?> value) : ColumnReader
{
    protected override object? ReadValue() => value();
}

internal sealed class BooleanColumnReader : ColumnReader
{
    private static readonly object True = true;
    private static readonly object False = false;
    private readonly BooleanReader _data;

    public BooleanColumnReader(StripeReader stripe, OrcType column) : base(stripe, column)
    {
        _data = new BooleanReader(stripe.GetOrEmpty(column.Id, OrcStreamKind.Data));
    }

    protected override object ReadValue() => _data.Next() ? True : False;

    protected override void SeekData(PositionCursor positions) => _data.Seek(positions);
}

internal enum IntegerOutput
{
    Int,
    Long,
}

internal sealed class ByteColumnReader : ColumnReader
{
    private readonly ByteRleReader _data;
    private readonly IntegerOutput _output;

    public ByteColumnReader(StripeReader stripe, OrcType column, IntegerOutput output) : base(stripe, column)
    {
        _data = new ByteRleReader(stripe.GetOrEmpty(column.Id, OrcStreamKind.Data));
        _output = output;
    }

    protected override object ReadValue()
    {
        var v = (sbyte)_data.Next();
        return _output == IntegerOutput.Int ? (object)(int)v : (long)v;
    }

    protected override void SeekData(PositionCursor positions) => _data.Seek(positions);
}

internal sealed class IntegerColumnReader : ColumnReader
{
    private readonly IIntReader _data;
    private readonly IntegerOutput _output;

    public IntegerColumnReader(StripeReader stripe, OrcType column, IntegerOutput output) : base(stripe, column)
    {
        _data = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Data), signed: true, stripe.Encoding(column.Id).IsV2);
        _output = output;
    }

    protected override object ReadValue()
    {
        var v = _data.Next();
        return _output == IntegerOutput.Int ? (object)unchecked((int)v) : v;
    }

    protected override void SeekData(PositionCursor positions) => _data.Seek(positions);
}

internal sealed class FloatColumnReader : ColumnReader
{
    private readonly ByteInput _data;
    private readonly bool _asDouble;

    public FloatColumnReader(StripeReader stripe, OrcType column, bool asDouble) : base(stripe, column)
    {
        _data = stripe.GetOrEmpty(column.Id, OrcStreamKind.Data);
        _asDouble = asDouble;
    }

    protected override object ReadValue()
    {
        var f = BinaryPrimitives.ReadSingleLittleEndian(_data.ReadSpan(4));
        return _asDouble ? (object)(double)f : f;
    }

    protected override void SeekData(PositionCursor positions) => _data.Seek(positions);
}

internal sealed class DoubleColumnReader : ColumnReader
{
    private readonly ByteInput _data;

    public DoubleColumnReader(StripeReader stripe, OrcType column) : base(stripe, column)
    {
        _data = stripe.GetOrEmpty(column.Id, OrcStreamKind.Data);
    }

    protected override object ReadValue() => BinaryPrimitives.ReadDoubleLittleEndian(_data.ReadSpan(8));

    protected override void SeekData(PositionCursor positions) => _data.Seek(positions);
}

/// <summary>string/varchar/char columns, DIRECT or DICTIONARY encoded (v1 or v2).</summary>
internal sealed class StringColumnReader : ColumnReader
{
    private readonly IIntReader _lengthsOrIndexes;
    private readonly ByteInput _data;
    private readonly object[]? _dictionary;

    public StringColumnReader(StripeReader stripe, OrcType column) : base(stripe, column)
    {
        var encoding = stripe.Encoding(column.Id);
        if (encoding.IsDictionary)
        {
            var size = checked((int)encoding.DictionarySize);
            var lengths = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Length), signed: false, encoding.IsV2);
            var blob = stripe.GetOrEmpty(column.Id, OrcStreamKind.DictionaryData);
            _dictionary = new object[size];
            for (var i = 0; i < size; i++)
            {
                _dictionary[i] = OrcStrings.Decode(blob.ReadSpan(checked((int)lengths.Next())));
            }

            _lengthsOrIndexes = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Data), signed: false, encoding.IsV2);
            _data = ByteInput.Empty;
        }
        else
        {
            _lengthsOrIndexes = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Length), signed: false, encoding.IsV2);
            _data = stripe.GetOrEmpty(column.Id, OrcStreamKind.Data);
        }
    }

    protected override object ReadValue()
    {
        if (_dictionary is not null)
        {
            var index = _lengthsOrIndexes.Next();
            if ((ulong)index >= (ulong)_dictionary.Length)
            {
                throw new InvalidDataException($"Corrupt ORC stream: dictionary index {index} out of range");
            }

            return _dictionary[index];
        }

        return OrcStrings.Decode(_data.ReadSpan(checked((int)_lengthsOrIndexes.Next())));
    }

    protected override void SeekData(PositionCursor positions)
    {
        if (_dictionary is null)
        {
            _data.Seek(positions);
        }

        _lengthsOrIndexes.Seek(positions);
    }
}

internal enum BinaryOutput
{
    Bytes,
    Uuid,
}

/// <summary>binary columns (also uuid, fixed, geometry, geography).</summary>
internal sealed class BinaryColumnReader : ColumnReader
{
    private readonly IIntReader _lengths;
    private readonly ByteInput _data;
    private readonly BinaryOutput _output;
    private readonly int? _fixedLength;
    private readonly string _path;

    public BinaryColumnReader(StripeReader stripe, OrcType column, BinaryOutput output, int? fixedLength, string path) : base(stripe, column)
    {
        var encoding = stripe.Encoding(column.Id);
        _lengths = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Length), signed: false, encoding.IsV2);
        _data = stripe.GetOrEmpty(column.Id, OrcStreamKind.Data);
        _output = output;
        _fixedLength = fixedLength;
        _path = path;
    }

    protected override object ReadValue()
    {
        var bytes = _data.ReadBytes(checked((int)_lengths.Next()));
        if (_fixedLength is { } length && bytes.Length != length)
        {
            throw new InvalidDataException($"ORC column {_path}: expected {length} bytes but found {bytes.Length}");
        }

        return _output == BinaryOutput.Uuid ? Values.UuidFromBytes(bytes) : bytes;
    }

    protected override void SeekData(PositionCursor positions)
    {
        _data.Seek(positions);
        _lengths.Seek(positions);
    }
}

/// <summary>Decimal columns: unbounded zigzag varints plus a per-value scale stream, or decimal64 (RLE v2 only).</summary>
internal sealed class DecimalColumnReader : ColumnReader
{
    private readonly ByteInput _data;
    private readonly IIntReader? _scales;
    private readonly IIntReader? _decimal64;
    private readonly int _fileScale;
    private readonly int _readScale;

    public DecimalColumnReader(StripeReader stripe, OrcType column, int fileScale, int readScale) : base(stripe, column)
    {
        var encoding = stripe.Encoding(column.Id);
        _data = stripe.GetOrEmpty(column.Id, OrcStreamKind.Data);
        var secondary = stripe.Get(column.Id, OrcStreamKind.Secondary);
        if (secondary is not null)
        {
            _scales = IntReaders.Create(secondary, signed: true, encoding.IsV2);
        }
        else
        {
            // ORC 2.0 decimal64: unscaled values as signed RLE v2 (whatever the encoding kind says), scale fixed by the type.
            _decimal64 = IntReaders.Create(_data, signed: true, v2: true);
        }

        _fileScale = fileScale;
        _readScale = readScale;
    }

    protected override object ReadValue()
    {
        BigInteger unscaled;
        int scale;
        if (_decimal64 is not null)
        {
            unscaled = _decimal64.Next();
            scale = _fileScale;
        }
        else
        {
            unscaled = _data.ReadBigSignedVarint();
            scale = checked((int)_scales!.Next());
        }

        return DecimalUtil.ToScale(unscaled, scale, _readScale);
    }

    protected override void SeekData(PositionCursor positions)
    {
        if (_decimal64 is not null)
        {
            _decimal64.Seek(positions);
            return;
        }

        _data.Seek(positions);
        _scales!.Seek(positions);
    }
}

internal static class DecimalUtil
{
    /// <summary>Rescales exactly, or rounds half away from zero (Hive semantics) when the value has more digits.</summary>
    public static IcebergDecimal ToScale(BigInteger unscaled, int scale, int targetScale)
    {
        if (scale == targetScale)
        {
            return new IcebergDecimal(unscaled, scale);
        }

        if (scale < targetScale)
        {
            return new IcebergDecimal(unscaled * BigInteger.Pow(10, targetScale - scale), targetScale);
        }

        var divisor = BigInteger.Pow(10, scale - targetScale);
        var quotient = BigInteger.DivRem(unscaled, divisor, out var remainder);
        if (BigInteger.Abs(remainder) * 2 >= divisor)
        {
            quotient += unscaled.Sign;
        }

        return new IcebergDecimal(quotient, targetScale);
    }
}

internal enum TemporalOutput
{
    Days,
    Micros,
    Nanos,
}

internal sealed class DateColumnReader : ColumnReader
{
    private readonly IIntReader _data;
    private readonly TemporalOutput _output;

    public DateColumnReader(StripeReader stripe, OrcType column, TemporalOutput output) : base(stripe, column)
    {
        _data = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Data), signed: true, stripe.Encoding(column.Id).IsV2);
        _output = output;
    }

    protected override object ReadValue()
    {
        var days = _data.Next();
        return _output switch
        {
            TemporalOutput.Days => (object)checked((int)days),
            TemporalOutput.Micros => checked(days * Values.MicrosPerDay),
            _ => checked(days * Values.MicrosPerDay * 1000),
        };
    }

    protected override void SeekData(PositionCursor positions) => _data.Seek(positions);
}

/// <summary>timestamp / timestamp with local time zone: seconds since 2015-01-01 plus encoded nanoseconds.</summary>
internal sealed class TimestampColumnReader : ColumnReader
{
    private static readonly long[] Powers = [1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000];
    private readonly IIntReader _seconds;
    private readonly IIntReader _nanos;
    private readonly OrcTimezone _zone;
    private readonly bool _nanosOutput;

    public TimestampColumnReader(StripeReader stripe, OrcType column, bool instant, bool nanosOutput) : base(stripe, column)
    {
        var v2 = stripe.Encoding(column.Id).IsV2;
        _seconds = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Data), signed: true, v2);
        _nanos = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Secondary), signed: false, v2);
        _zone = instant ? OrcTimezone.Utc : stripe.Timezone;
        _nanosOutput = nanosOutput;
    }

    public static long DecodeNanos(long encoded)
    {
        var zeros = (int)(encoded & 7);
        var nanos = (long)((ulong)encoded >> 3);
        return zeros == 0 ? nanos : nanos * Powers[zeros + 1];
    }

    protected override object ReadValue()
    {
        var seconds = unchecked(_seconds.Next() + _zone.EpochSeconds);
        var nanos = DecodeNanos(_nanos.Next());
        if (nanos is < 0 or > 999_999_999)
        {
            throw new InvalidDataException($"Corrupt ORC timestamp: {nanos} nanoseconds");
        }

        if (!_zone.IsUtc)
        {
            seconds = _zone.ToWallClock(seconds);
        }

        // Writers store seconds truncated toward zero, so negative values with a fraction are one second high.
        if (seconds < 0 && nanos > 999_999)
        {
            seconds--;
        }

        return _nanosOutput ? (seconds * 1_000_000_000L) + nanos : (seconds * 1_000_000L) + (nanos / 1000);
    }

    protected override void SeekData(PositionCursor positions)
    {
        _seconds.Seek(positions);
        _nanos.Seek(positions);
    }
}

internal sealed class ListColumnReader : ColumnReader
{
    private readonly IIntReader _lengths;
    private readonly ColumnReader _element;

    public ListColumnReader(StripeReader stripe, OrcType column, ColumnReader element) : base(stripe, column)
    {
        _lengths = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Length), signed: false, stripe.Encoding(column.Id).IsV2);
        _element = element;
    }

    protected override object ReadValue()
    {
        var count = checked((int)_lengths.Next());
        var list = new List<object?>(count);
        for (var i = 0; i < count; i++)
        {
            list.Add(_element.Read());
        }

        return list;
    }

    protected override IEnumerable<ColumnReader> Children => [_element];

    protected override void SeekData(PositionCursor positions) => _lengths.Seek(positions);
}

internal sealed class MapColumnReader : ColumnReader
{
    private readonly IIntReader _lengths;
    private readonly ColumnReader _key;
    private readonly ColumnReader _value;

    public MapColumnReader(StripeReader stripe, OrcType column, ColumnReader key, ColumnReader value) : base(stripe, column)
    {
        _lengths = IntReaders.Create(stripe.GetOrEmpty(column.Id, OrcStreamKind.Length), signed: false, stripe.Encoding(column.Id).IsV2);
        _key = key;
        _value = value;
    }

    protected override object ReadValue()
    {
        var count = checked((int)_lengths.Next());
        var entries = new List<KeyValuePair<object?, object?>>(count);
        for (var i = 0; i < count; i++)
        {
            var key = _key.Read();
            entries.Add(new KeyValuePair<object?, object?>(key, _value.Read()));
        }

        return entries;
    }

    protected override IEnumerable<ColumnReader> Children => [_key, _value];

    protected override void SeekData(PositionCursor positions) => _lengths.Seek(positions);
}

internal sealed class StructColumnReader : ColumnReader
{
    private readonly StructType _type;
    private readonly ColumnReader[] _fields;

    public StructColumnReader(StripeReader stripe, OrcType column, StructType type, ColumnReader[] fields) : base(stripe, column)
    {
        _type = type;
        _fields = fields;
    }

    protected override object ReadValue()
    {
        var values = new object?[_fields.Length];
        for (var i = 0; i < _fields.Length; i++)
        {
            values[i] = _fields[i].Read();
        }

        return new Record(_type, values);
    }

    protected override IEnumerable<ColumnReader> Children => _fields;
}

/// <summary>Variant: a struct of <c>metadata</c> and <c>value</c> binary columns.</summary>
internal sealed class VariantColumnReader : ColumnReader
{
    private readonly ColumnReader _metadata;
    private readonly ColumnReader _value;

    public VariantColumnReader(StripeReader stripe, OrcType column, ColumnReader metadata, ColumnReader value) : base(stripe, column)
    {
        _metadata = metadata;
        _value = value;
    }

    protected override object? ReadValue()
    {
        var metadata = _metadata.Read() as byte[];
        var value = _value.Read() as byte[];
        return metadata is null || value is null ? null : new Variant(metadata, value);
    }

    protected override IEnumerable<ColumnReader> Children => [_metadata, _value];
}
