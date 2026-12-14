using System.Globalization;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using Iceberg.Data;
using Iceberg.Types;

namespace Iceberg.Orc;

/// <summary>An ORC data mask description: a name and parameters (ORC's <c>name,param,`quoted param`</c> syntax).</summary>
internal sealed record MaskDescription(string Name, IReadOnlyList<string> Parameters)
{
    /// <summary>Parses like ORC Java's ParserUtils.buildMaskDescription.</summary>
    public static MaskDescription Parse(string text)
    {
        var position = 0;
        var name = ParseName(text, ref position);
        var parameters = new List<string>();
        while (position < text.Length && text[position] == ',')
        {
            position++;
            parameters.Add(ParseName(text, ref position));
        }

        if (position != text.Length)
        {
            throw new ValidationException($"Invalid ORC mask '{text}' at position {position}");
        }

        return new MaskDescription(name.ToLowerInvariant(), parameters);
    }

    private static string ParseName(string text, ref int position)
    {
        if (position == text.Length)
        {
            throw new ValidationException($"Missing name in ORC mask '{text}'");
        }

        if (text[position] == '`')
        {
            var buffer = new StringBuilder();
            position++;
            while (position < text.Length)
            {
                var ch = text[position++];
                if (ch != '`')
                {
                    buffer.Append(ch);
                }
                else if (position < text.Length && text[position] == '`')
                {
                    buffer.Append('`');
                    position++;
                }
                else
                {
                    return buffer.Length > 0 ? buffer.ToString() : throw new ValidationException($"Empty quoted name in ORC mask '{text}'");
                }
            }

            throw new ValidationException($"Unmatched quote in ORC mask '{text}'");
        }

        var start = position;
        while (position < text.Length && (char.IsLetterOrDigit(text[position]) || text[position] == '_'))
        {
            position++;
        }

        return position > start ? text[start..position] : throw new ValidationException($"Missing name in ORC mask '{text}' at position {start}");
    }
}

/// <summary>
/// Produces the masked copy of a column that readers without the key see (ORC's DataMask). Masked values use
/// the writer's representation; nested values keep their structure (and their nulls).
/// </summary>
internal abstract class ValueMask
{
    public static ValueMask Create(MaskDescription description) => description.Name switch
    {
        "nullify" => new NullifyMask(),
        "sha256" => new Sha256Mask(),
        "redact" => new RedactMask(description.Parameters),
        _ => throw new NotSupportedException($"Unsupported ORC encryption mask '{description.Name}' (nullify, redact or sha256)"),
    };

    public object? Apply(IcebergType type, object? value)
    {
        if (value is null)
        {
            return null;
        }

        switch (type)
        {
            case StructType s when this is not NullifyMask:
            {
                var record = (Record)value;
                return new Record(s, s.Fields.Select((f, i) => Apply(f.Type, record[i])).ToArray());
            }

            case ListType l when this is not NullifyMask:
                return DataValues.ListElements(value).Select(e => Apply(l.ElementType, e)).ToList();
            case MapType m when this is not NullifyMask:
                return DataValues.MapEntries(value)
                    .Select(e => new KeyValuePair<object?, object?>(Apply(m.KeyType, e.Key), Apply(m.ValueType, e.Value))).ToList();
            case { TypeId: TypeId.Variant } when this is not NullifyMask:
                // ORC stores variants as struct<metadata:binary,value:binary>; binary is always nullified.
                return MaskedVariant.Instance;
        }

        return ApplyPrimitive(type, value);
    }

    protected abstract object? ApplyPrimitive(IcebergType type, object value);
}

/// <summary>A variant whose metadata and value were masked to null (the struct itself stays present).</summary>
internal sealed class MaskedVariant
{
    public static MaskedVariant Instance { get; } = new();
}

internal sealed class NullifyMask : ValueMask
{
    protected override object? ApplyPrimitive(IcebergType type, object value) => null;
}

/// <summary>ORC's sha256 mask: strings become the upper-case hex SHA-256 of their UTF-8 bytes, binary values their SHA-256.</summary>
internal sealed class Sha256Mask : ValueMask
{
    protected override object? ApplyPrimitive(IcebergType type, object value) => type.TypeId switch
    {
        TypeId.String => Convert.ToHexString(SHA256.HashData(OrcStrings.Bytes(value))),
        TypeId.Binary => SHA256.HashData((byte[])value),
        _ => null, // other types (and Iceberg's fixed-size binaries) are nullified
    };
}

/// <summary>
/// ORC's redact mask (a port of ORC Java's RedactMaskFactory). Parameters: replacement characters (upper,
/// lower, digit, symbol, punctuation, separator, other letter, mark, other number, other; '_' keeps the
/// original), date replacements (year month day hour minute second; '_' keeps the field), and index ranges
/// left unmasked (<c>start:end</c>, negative counts from the end).
/// </summary>
internal sealed class RedactMask : ValueMask
{
    private const int Unmasked = '_';
    private const int UnmaskedDate = -1;
    private static readonly double[] PowersOf10 = Enumerable.Range(-308, 616)
        .Select(e => double.Parse($"1e{e}", CultureInfo.InvariantCulture)).ToArray();

    private readonly int _upper, _lower, _digitCodepoint, _symbol, _punctuation, _separator, _otherLetter, _mark, _otherNumber, _other;
    private readonly int _digit;
    private readonly int _year, _month, _day, _hour, _minute, _second;
    private readonly bool _maskDate, _maskTimestamp;
    private readonly SortedDictionary<int, int> _unmaskRanges = [];

    public RedactMask(IReadOnlyList<string> parameters)
    {
        var codepoints = parameters.Count < 1 ? [] : parameters[0].EnumerateRunes().Select(r => r.Value).ToArray();
        var next = 0;
        int Next(int fallback) => next < codepoints.Length ? codepoints[next++] : fallback;
        _upper = Next('X');
        _lower = Next('x');
        _digitCodepoint = Next('9');
        _digit = DigitValue(_digitCodepoint);
        _symbol = Next('$');
        _punctuation = Next('.');
        _separator = Next(Unmasked);
        _otherLetter = Next('ª');
        _mark = Next('ः');
        _otherNumber = Next('²');
        _other = Next('۝');

        var time = parameters.Count < 2 || string.IsNullOrWhiteSpace(parameters[1])
            ? null
            : System.Text.RegularExpressions.Regex.Split(parameters[1], @"\W+");
        _year = DateParameter(time, 0, UnmaskedDate, 4000);
        _month = DateParameter(time, 1, 1, 12);
        _day = DateParameter(time, 2, 1, 31);
        _hour = DateParameter(time, 3, 0, 23);
        _minute = DateParameter(time, 4, 0, 59);
        _second = DateParameter(time, 5, 0, 59);
        _maskDate = _year != UnmaskedDate || _month != UnmaskedDate || _day != UnmaskedDate;
        _maskTimestamp = _maskDate || _hour != UnmaskedDate || _minute != UnmaskedDate || _second != UnmaskedDate;

        if (parameters.Count >= 3 && !string.IsNullOrWhiteSpace(parameters[2]))
        {
            foreach (var range in parameters[2].Split(','))
            {
                var pair = range.Trim().Split(':');
                _unmaskRanges[int.Parse(pair[0], CultureInfo.InvariantCulture)] = int.Parse(pair[1], CultureInfo.InvariantCulture);
            }
        }
    }

    private static int DigitValue(int codepoint)
    {
        var value = codepoint <= 0xFFFF ? CharUnicodeInfo.GetNumericValue((char)codepoint) : CharUnicodeInfo.GetNumericValue(char.ConvertFromUtf32(codepoint), 0);
        return value is >= 0 and <= 9 && value == Math.Floor(value) ? (int)value : 9;
    }

    private static int DateParameter(string[]? parameters, int position, int fallback, int max)
    {
        if (parameters is null || position >= parameters.Length)
        {
            return fallback;
        }

        if (parameters[position].Length > 0 && parameters[position][0] == Unmasked)
        {
            return UnmaskedDate;
        }

        var value = int.Parse(parameters[position], CultureInfo.InvariantCulture);
        return value >= -1 && value <= max ? value : throw new ValidationException($"Invalid redact date parameter {position}: {value} (at most {max})");
    }

    protected override object? ApplyPrimitive(IcebergType type, object value)
    {
        switch (type.TypeId)
        {
            case TypeId.Boolean:
                return _digitCodepoint == Unmasked ? value : _digit != 0;
            case TypeId.Int:
                // ORC Java stores the masked long as is, even outside the int range.
                return _digitCodepoint == Unmasked ? (long)(int)value : MaskLong((int)value);
            case TypeId.Long or TypeId.Time:
                return _digitCodepoint == Unmasked ? value : MaskLong((long)value);
            case TypeId.Float:
                return _digitCodepoint == Unmasked ? value : (float)MaskDouble((float)value);
            case TypeId.Double:
                return _digitCodepoint == Unmasked ? value : MaskDouble((double)value);
            case TypeId.Decimal:
                return _digitCodepoint == Unmasked ? value : MaskDecimal((IcebergDecimal)value, (DecimalType)type);
            case TypeId.String:
                return MaskString(OrcStrings.Bytes(value));
            case TypeId.Date:
                return _maskDate ? MaskDate((int)value) : value;
            case TypeId.Timestamp or TypeId.TimestampTz:
                return _maskTimestamp ? JavaSeconds(MaskTime(Values.FloorDiv((long)value, 1000))) * 1_000_000 : value;
            case TypeId.TimestampNs or TypeId.TimestampTzNs:
                return _maskTimestamp ? JavaSeconds(MaskTime(Values.FloorDiv((long)value, 1_000_000))) * 1_000_000_000 : value;
            default:
                return null; // binary-backed types (binary, fixed, uuid, geometry, geography) are nullified
        }
    }

    /// <summary>ORC Java writes masked timestamps as time / 1000 (truncated) seconds with zero nanos.</summary>
    private static long JavaSeconds(long millis) => millis / 1000;

    // ---- numbers ----

    internal long MaskLong(long value)
    {
        if (_unmaskRanges.Count > 0)
        {
            return long.TryParse(MaskNumericString(value.ToString(CultureInfo.InvariantCulture)), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : 111_111_111_111_111_111L * _digit;
        }

        long sign;
        if (_digit == 0)
        {
            return 0;
        }
        else if (value >= 0)
        {
            sign = 1;
        }
        else
        {
            sign = -1;
            value = value == long.MinValue ? long.MaxValue : -value;
        }

        // A repunit with as many digits as the value; 19-digit values use 18 ones for the digit 9 (overflow).
        var digits = value.ToString(CultureInfo.InvariantCulture).Length;
        if (digits == 19 && _digit == 9)
        {
            digits = 18;
        }

        var ones = 0L;
        for (var i = 0; i < digits; i++)
        {
            ones = (ones * 10) + 1;
        }

        return unchecked(_digit * sign * ones);
    }

    internal double MaskDouble(double value)
    {
        if (_unmaskRanges.Count > 0)
        {
            var text = MaskNumericString(JavaDouble.ToString(value));
            return double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : (double)(111_111_111_111_111_111L * _digit);
        }

        double baseValue;
        if (value == 0 || _digit == 0)
        {
            return _digit * 1.11111;
        }
        else if (value > 0)
        {
            baseValue = 1.11111;
        }
        else
        {
            baseValue = -1.11111;
            value = -value;
        }

        var position = JavaBinarySearch(PowersOf10, value);
        if (position < -PowersOf10.Length - 2)
        {
            position = PowersOf10.Length - 1;
        }
        else if (position == -1)
        {
            position = 0;
        }
        else if (position < 0)
        {
            position = -position - 2;
        }

        return _digit * baseValue * PowersOf10[position];
    }

    /// <summary>java.util.Arrays.binarySearch(double[], double), including its NaN/-0.0 ordering.</summary>
    private static int JavaBinarySearch(double[] array, double key)
    {
        int low = 0, high = array.Length - 1;
        while (low <= high)
        {
            var mid = (low + high) >>> 1;
            var midValue = array[mid];
            if (midValue < key)
            {
                low = mid + 1;
            }
            else if (midValue > key)
            {
                high = mid - 1;
            }
            else
            {
                var midBits = JavaDoubleToLongBits(midValue);
                var keyBits = JavaDoubleToLongBits(key);
                if (midBits == keyBits)
                {
                    return mid;
                }

                if (midBits < keyBits)
                {
                    low = mid + 1;
                }
                else
                {
                    high = mid - 1;
                }
            }
        }

        return -(low + 1);
    }

    /// <summary>Double.doubleToLongBits: every NaN becomes 0x7ff8000000000000 (.NET's double.NaN has the sign bit set).</summary>
    private static long JavaDoubleToLongBits(double value) =>
        double.IsNaN(value) ? 0x7ff8000000000000L : BitConverter.DoubleToInt64Bits(value);

    private IcebergDecimal MaskDecimal(IcebergDecimal value, DecimalType type)
    {
        // HiveDecimal's string: no exponent, trailing fractional zeros removed.
        var masked = MaskNumericString(OrcBloomFilter.DecimalKey(value));
        var parsed = SingleValueJson.ParseDecimal(masked, new DecimalType(38, Math.Max(type.Scale, Scale(masked))));
        return DecimalUtil.ToScale(parsed.Unscaled, parsed.Scale, type.Scale);
    }

    private static int Scale(string text)
    {
        var dot = text.IndexOf('.', StringComparison.Ordinal);
        return dot < 0 ? 0 : text.Length - dot - 1;
    }

    private string MaskNumericString(string value)
    {
        var result = new StringBuilder();
        var runes = value.EnumerateRunes().ToArray();
        for (var c = 0; c < runes.Length; c++)
        {
            var cp = runes[c].Value;
            if (IsInUnmaskRange(c, runes.Length) || Rune.GetUnicodeCategory(runes[c]) != UnicodeCategory.DecimalDigitNumber)
            {
                result.Append(runes[c].ToString());
            }
            else
            {
                result.Append(char.ConvertFromUtf32(_digitCodepoint));
            }
        }

        return result.ToString();
    }

    private bool IsInUnmaskRange(int index, int length)
    {
        foreach (var (key, value) in _unmaskRanges)
        {
            var start = key >= 0 ? key : length + key;
            var end = value >= 0 ? value : length + value;
            if (index >= start && index <= end)
            {
                return true;
            }
        }

        return false;
    }

    // ---- strings ----

    private int Replacement(int codepoint) => CharUnicodeInfo.GetUnicodeCategory(codepoint) switch
    {
        UnicodeCategory.UppercaseLetter => _upper,
        UnicodeCategory.LowercaseLetter => _lower,
        UnicodeCategory.TitlecaseLetter or UnicodeCategory.ModifierLetter or UnicodeCategory.OtherLetter => _otherLetter,
        UnicodeCategory.NonSpacingMark or UnicodeCategory.EnclosingMark or UnicodeCategory.SpacingCombiningMark => _mark,
        UnicodeCategory.DecimalDigitNumber => _digitCodepoint,
        UnicodeCategory.LetterNumber or UnicodeCategory.OtherNumber => _otherNumber,
        UnicodeCategory.SpaceSeparator or UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator => _separator,
        UnicodeCategory.MathSymbol or UnicodeCategory.CurrencySymbol or UnicodeCategory.ModifierSymbol or UnicodeCategory.OtherSymbol => _symbol,
        UnicodeCategory.DashPunctuation or UnicodeCategory.OpenPunctuation or UnicodeCategory.ClosePunctuation
            or UnicodeCategory.ConnectorPunctuation or UnicodeCategory.OtherPunctuation => _punctuation,
        _ => _other, // including initial/final quotes, controls, format characters and unassigned code points
    };

    /// <summary>Masks UTF-8 bytes code point by code point; unmask ranges count against the byte length, as in ORC Java.</summary>
    internal byte[] MaskString(byte[] source)
    {
        // Decodes the UTF-8 bytes directly, so values longer than a .NET string work too.
        var output = new Encodings.ByteBuffer(source.Length);
        var index = 0;
        for (var position = 0; position < source.Length;)
        {
            System.Buffers.OperationStatus status = Rune.DecodeFromUtf8(source.AsSpan(position), out var rune, out var consumed);
            position += consumed;
            var cp = status == System.Buffers.OperationStatus.Done ? rune.Value : 0xFFFD;
            var replacement = Replacement(cp);
            if (replacement == Unmasked || IsInUnmaskRange(index, source.Length))
            {
                replacement = cp;
            }

            index++;
            WriteCodepoint(replacement, output);
        }

        return output.Span.ToArray();
    }

    /// <summary>ORC Java's UTF-8 encoder, including its boundary quirks (U+07FF takes 3 bytes, U+FFFF takes 4).</summary>
    private static void WriteCodepoint(int cp, Encodings.ByteBuffer output)
    {
        var length = cp switch
        {
            < 0 => throw new ArgumentOutOfRangeException(nameof(cp), $"Illegal codepoint {cp}"),
            < 0x80 => 1,
            < 0x7FF => 2,
            < 0xFFFF => 3,
            < 0x10FFFF => 4,
            _ => throw new ArgumentOutOfRangeException(nameof(cp), $"Illegal codepoint {cp}"),
        };
        switch (length)
        {
            case 1:
                output.Add((byte)cp);
                break;
            case 2:
                output.Add((byte)(0xC0 | (cp >> 6)));
                output.Add((byte)(0x80 | (cp & 0x3F)));
                break;
            case 3:
                output.Add((byte)(0xE0 | (cp >> 12)));
                output.Add((byte)(0x80 | ((cp >> 6) & 0x3F)));
                output.Add((byte)(0x80 | (cp & 0x3F)));
                break;
            default:
                output.Add((byte)(0xF0 | (cp >> 18)));
                output.Add((byte)(0x80 | ((cp >> 12) & 0x3F)));
                output.Add((byte)(0x80 | ((cp >> 6) & 0x3F)));
                output.Add((byte)(0x80 | (cp & 0x3F)));
                break;
        }
    }

    // ---- dates and timestamps (java.util.GregorianCalendar field replacement, lenient) ----

    private int MaskDate(int days)
    {
        var (year, month, day, _) = Fields(days * 86_400_000L);
        return checked((int)Replace(year, month, day));
    }

    private long MaskTime(long millis)
    {
        var (year, month, day, msOfDay) = Fields(millis);
        var date = Replace(year, month, day);
        var hour = (int)(msOfDay / 3_600_000);
        var minute = (int)(msOfDay / 60_000 % 60);
        var second = (int)(msOfDay / 1000 % 60);
        var ms = (int)(msOfDay % 1000);
        if (_hour != UnmaskedDate)
        {
            hour = _hour;
        }

        if (_minute != UnmaskedDate)
        {
            minute = _minute;
        }

        if (_second != UnmaskedDate)
        {
            second = _second;
            ms = 0;
        }

        return (date * 86_400_000L) + (hour * 3_600_000L) + (minute * 60_000L) + (second * 1000L) + ms;
    }

    /// <summary>Applies the year/month/day replacements; the year keeps its era (as Calendar.YEAR does).</summary>
    private long Replace(long year, int month, int day)
    {
        if (_year != UnmaskedDate)
        {
            year = year <= 0 ? 1 - _year : _year;
        }

        if (_month != UnmaskedDate)
        {
            month = _month;
        }

        if (_day != UnmaskedDate)
        {
            day = _day;
        }

        // Lenient: months and days overflow into the following year/month.
        year += Values.FloorDiv(month - 1, 12);
        month = (int)(((month - 1) % 12 + 12) % 12) + 1;
        return CivilDays(year, month, 1) + day - 1;
    }

    private static (long Year, int Month, int Day, long MsOfDay) Fields(long millis)
    {
        var days = Values.FloorDiv(millis, 86_400_000L);
        var (year, month, day) = CivilFromDays(days);
        return (year, month, day, millis - (days * 86_400_000L));
    }

    /// <summary>Days since 1970-01-01 of a proleptic Gregorian date (any year).</summary>
    internal static long CivilDays(long year, int month, int day)
    {
        year -= month <= 2 ? 1 : 0;
        var era = Values.FloorDiv(year, 400);
        var yoe = year - (era * 400);
        var doy = ((153 * (month + (month > 2 ? -3 : 9))) + 2) / 5 + day - 1;
        var doe = (yoe * 365) + (yoe / 4) - (yoe / 100) + doy;
        return (era * 146_097) + doe - 719_468;
    }

    internal static (long Year, int Month, int Day) CivilFromDays(long days)
    {
        days += 719_468;
        var era = Values.FloorDiv(days, 146_097);
        var doe = days - (era * 146_097);
        var yoe = (doe - (doe / 1460) + (doe / 36_524) - (doe / 146_096)) / 365;
        var year = yoe + (era * 400);
        var doy = doe - ((365 * yoe) + (yoe / 4) - (yoe / 100));
        var mp = ((5 * doy) + 2) / 153;
        var day = (int)(doy - (((153 * mp) + 2) / 5) + 1);
        var month = (int)(mp < 10 ? mp + 3 : mp - 9);
        return (year + (month <= 2 ? 1 : 0), month, day);
    }
}

/// <summary>java.lang.Double.toString (JDK 19+: shortest round-trip digits, Java's layout).</summary>
internal static class JavaDouble
{
    public static string ToString(double value)
    {
        if (double.IsNaN(value))
        {
            return "NaN";
        }

        if (double.IsInfinity(value))
        {
            return value > 0 ? "Infinity" : "-Infinity";
        }

        if (value == 0)
        {
            return double.IsNegative(value) ? "-0.0" : "0.0";
        }

        // Shortest round-trip digits and the decimal exponent of the first digit. Java renders at least two
        // digits and, when one would do, picks the two-digit decimal closest to the value (4.9E-324, not 5.0E-324).
        var (digits, exponent) = Decompose(Math.Abs(value).ToString("R", CultureInfo.InvariantCulture));
        if (digits.Length == 1)
        {
            (digits, exponent) = Decompose(Math.Abs(value).ToString("E1", CultureInfo.InvariantCulture));
        }
        var sign = value < 0 ? "-" : "";
        var magnitude = Math.Abs(value);
        if (magnitude >= 1e-3 && magnitude < 1e7)
        {
            if (exponent >= 0)
            {
                var integer = digits.Length > exponent + 1 ? digits[..(exponent + 1)] : digits.PadRight(exponent + 1, '0');
                var fraction = digits.Length > exponent + 1 ? digits[(exponent + 1)..] : "0";
                return sign + integer + "." + fraction;
            }

            return sign + "0." + new string('0', -exponent - 1) + digits;
        }

        var mantissa = digits.Length == 1 ? digits + ".0" : digits[0] + "." + digits[1..];
        return sign + mantissa + "E" + exponent.ToString(CultureInfo.InvariantCulture);
    }

    private static (string Digits, int Exponent) Decompose(string text)
    {
        var e = text.IndexOfAny(['E', 'e']);
        var exponent = e < 0 ? 0 : int.Parse(text[(e + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        var mantissa = e < 0 ? text : text[..e];
        var dot = mantissa.IndexOf('.', StringComparison.Ordinal);
        var integerDigits = dot < 0 ? mantissa.Length : dot;
        var all = mantissa.Replace(".", "", StringComparison.Ordinal);
        var leading = all.Length - all.TrimStart('0').Length;
        all = all.TrimStart('0');
        var digits = all.TrimEnd('0');
        if (digits.Length == 0)
        {
            digits = "0";
        }

        return (digits, exponent + integerDigits - leading - 1);
    }
}
