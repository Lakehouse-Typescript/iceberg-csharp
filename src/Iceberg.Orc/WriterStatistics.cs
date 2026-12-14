using System.Text;
using Iceberg.Orc.Proto;

namespace Iceberg.Orc;

internal enum StatsKind
{
    Generic,
    Boolean,
    Integer,
    Double,
    String,
    Binary,
    Date,
    Decimal,
    Timestamp,
}

/// <summary>Accumulates ORC column statistics for a stripe or the whole file.</summary>
internal sealed class StatsAccumulator(StatsKind kind)
{
    private const int MaxStringStatLength = 1024;

    public StatsKind Kind { get; } = kind;
    public long Values { get; set; }
    public bool HasNull { get; set; }
    public long? BytesOnDisk { get; set; }

    private long _trueCount;
    private bool _hasRange;
    private long _intMin, _intMax;
    private Int128 _intSum;
    private double _doubleMin, _doubleMax, _doubleSum;
    private bool _hasNaN;
    private object? _stringMin, _stringMax;
    private long _lengthSum;
    private IcebergDecimal _decimalMin, _decimalMax;
    private int _minNanos, _maxNanos = 999_999;

    public void AddBoolean(bool value)
    {
        if (value)
        {
            _trueCount++;
        }
    }

    public void AddInteger(long value)
    {
        if (!_hasRange)
        {
            _intMin = _intMax = value;
            _hasRange = true;
        }
        else
        {
            _intMin = Math.Min(_intMin, value);
            _intMax = Math.Max(_intMax, value);
        }

        _intSum += value;
    }

    public void AddDouble(double value)
    {
        if (double.IsNaN(value))
        {
            _hasNaN = true;
            return;
        }

        if (!_hasRange)
        {
            _doubleMin = _doubleMax = value;
            _hasRange = true;
        }
        else
        {
            _doubleMin = Math.Min(_doubleMin, value);
            _doubleMax = Math.Max(_doubleMax, value);
        }

        _doubleSum += value;
    }

    /// <param name="value">A <see cref="string"/> or <see cref="Utf8String"/>.</param>
    public void AddString(object value, long byteLength)
    {
        _lengthSum += byteLength;
        if (!_hasRange)
        {
            _stringMin = _stringMax = value;
            _hasRange = true;
            return;
        }

        if (OrcStrings.Compare(value, _stringMin!) < 0)
        {
            _stringMin = value;
        }

        if (OrcStrings.Compare(value, _stringMax!) > 0)
        {
            _stringMax = value;
        }
    }

    public void AddBinary(int length) => _lengthSum += length;

    /// <summary>A timestamp as UTC milliseconds plus the nanoseconds within the millisecond (ORC-135 statistics).</summary>
    public void AddTimestamp(long millis, int nanosWithinMillisecond)
    {
        if (!_hasRange)
        {
            _intMin = _intMax = millis;
            _minNanos = _maxNanos = nanosWithinMillisecond;
            _hasRange = true;
            return;
        }

        if (millis < _intMin || (millis == _intMin && nanosWithinMillisecond < _minNanos))
        {
            _intMin = millis;
            _minNanos = nanosWithinMillisecond;
        }

        if (millis > _intMax || (millis == _intMax && nanosWithinMillisecond > _maxNanos))
        {
            _intMax = millis;
            _maxNanos = nanosWithinMillisecond;
        }
    }

    public void AddDecimal(IcebergDecimal value)
    {
        if (!_hasRange)
        {
            _decimalMin = _decimalMax = value;
            _hasRange = true;
            return;
        }

        if (value.CompareTo(_decimalMin) < 0)
        {
            _decimalMin = value;
        }

        if (value.CompareTo(_decimalMax) > 0)
        {
            _decimalMax = value;
        }
    }

    public void Merge(StatsAccumulator other)
    {
        Values += other.Values;
        HasNull |= other.HasNull;
        if (other.BytesOnDisk is { } bytes)
        {
            BytesOnDisk = (BytesOnDisk ?? 0) + bytes;
        }

        _trueCount += other._trueCount;
        _lengthSum += other._lengthSum;
        _hasNaN |= other._hasNaN;
        _intSum += other._intSum;
        _doubleSum += other._doubleSum;
        if (!other._hasRange)
        {
            return;
        }

        var first = !_hasRange;
        _hasRange = true;
        switch (Kind)
        {
            case StatsKind.Integer or StatsKind.Date:
                _intMin = first ? other._intMin : Math.Min(_intMin, other._intMin);
                _intMax = first ? other._intMax : Math.Max(_intMax, other._intMax);
                break;
            case StatsKind.Double:
                _doubleMin = first ? other._doubleMin : Math.Min(_doubleMin, other._doubleMin);
                _doubleMax = first ? other._doubleMax : Math.Max(_doubleMax, other._doubleMax);
                break;
            case StatsKind.String:
                _stringMin = first || OrcStrings.Compare(other._stringMin!, _stringMin!) < 0 ? other._stringMin : _stringMin;
                _stringMax = first || OrcStrings.Compare(other._stringMax!, _stringMax!) > 0 ? other._stringMax : _stringMax;
                break;
            case StatsKind.Decimal:
                _decimalMin = first || other._decimalMin.CompareTo(_decimalMin) < 0 ? other._decimalMin : _decimalMin;
                _decimalMax = first || other._decimalMax.CompareTo(_decimalMax) > 0 ? other._decimalMax : _decimalMax;
                break;
            case StatsKind.Timestamp:
                if (first || other._intMin < _intMin || (other._intMin == _intMin && other._minNanos < _minNanos))
                {
                    _intMin = other._intMin;
                    _minNanos = other._minNanos;
                }

                if (first || other._intMax > _intMax || (other._intMax == _intMax && other._maxNanos > _maxNanos))
                {
                    _intMax = other._intMax;
                    _maxNanos = other._maxNanos;
                }

                break;
        }
    }

    public void Reset()
    {
        Values = 0;
        HasNull = false;
        BytesOnDisk = null;
        _trueCount = 0;
        _hasRange = false;
        _intSum = 0;
        _doubleSum = 0;
        _hasNaN = false;
        _stringMin = _stringMax = null;
        _lengthSum = 0;
    }

    public ColumnStatistics ToProto()
    {
        var s = new ColumnStatistics
        {
            NumberOfValues = (ulong)Values,
            HasNull = HasNull,
            BytesOnDisk = BytesOnDisk is { } bytes ? (ulong)bytes : null,
        };
        switch (Kind)
        {
            case StatsKind.Boolean:
                s.BucketCounts = [(ulong)_trueCount];
                break;
            case StatsKind.Integer:
                s.Int = _hasRange
                    ? new IntegerStatistics
                    {
                        Minimum = _intMin,
                        Maximum = _intMax,
                        Sum = _intSum >= long.MinValue && _intSum <= long.MaxValue ? (long)_intSum : null,
                    }
                    : new IntegerStatistics();
                break;
            case StatsKind.Date:
                s.Date = _hasRange ? new DateStatistics { Minimum = (int)_intMin, Maximum = (int)_intMax } : new DateStatistics();
                break;
            case StatsKind.Double when !_hasNaN:
                s.Double = _hasRange
                    ? new DoubleStatistics { Minimum = _doubleMin, Maximum = _doubleMax, Sum = double.IsFinite(_doubleSum) ? _doubleSum : null }
                    : new DoubleStatistics();
                break;
            case StatsKind.String:
                var fits = _hasRange && _stringMin is string && _stringMax is string
                           && OrcStrings.ByteCount(_stringMin) <= MaxStringStatLength && OrcStrings.ByteCount(_stringMax) <= MaxStringStatLength;
                s.String = new StringStatistics
                {
                    Minimum = fits ? (string)_stringMin! : null,
                    Maximum = fits ? (string)_stringMax! : null,
                    Sum = _lengthSum,
                };
                break;
            case StatsKind.Binary:
                s.BinarySum = _lengthSum;
                break;
            case StatsKind.Timestamp:
                s.Timestamp = _hasRange
                    ? new TimestampStatistics
                    {
                        MinimumUtc = _intMin,
                        MaximumUtc = _intMax,
                        MinimumNanos = _minNanos != 0 ? _minNanos + 1 : null,
                        MaximumNanos = _maxNanos != 999_999 ? _maxNanos + 1 : null,
                    }
                    : new TimestampStatistics();
                break;
            case StatsKind.Decimal:
                s.Decimal = _hasRange
                    ? new DecimalStatistics { Minimum = _decimalMin.ToString(), Maximum = _decimalMax.ToString() }
                    : new DecimalStatistics();
                break;
        }

        return s;
    }
}
