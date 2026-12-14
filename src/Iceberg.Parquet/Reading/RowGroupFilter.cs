using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using System.Text.RegularExpressions;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Manifests;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Schemas;
using Iceberg.Types;

namespace Iceberg.Parquet.Reading;

/// <summary>
/// Uses a bound row filter to skip data: row groups by column statistics and bloom filters, and pages
/// by the column index. Skipping is conservative: anything that cannot be evaluated might match.
/// </summary>
internal sealed partial class RowGroupFilter
{
    private readonly ParquetFileReader _file;
    private readonly Iceberg.Schema _projection;
    private readonly Expression _filter;
    private readonly Dictionary<int, SchemaNode> _leafById = [];

    public RowGroupFilter(ParquetFileReader file, Iceberg.Schema projection, Expression filter)
    {
        _file = file;
        _projection = projection;
        _filter = Expr.RewriteNot(filter);
        foreach (var leaf in file.Schema.Leaves)
        {
            if (leaf.AssignedId is { } id && leaf.MaxRep == 0 && IsPlainStructPath(leaf) && projection.FindField(id) is { Type.IsPrimitive: true } field
                && field.Type.TypeId is not (TypeId.Variant or TypeId.Geometry or TypeId.Geography or TypeId.Unknown))
            {
                _leafById.TryAdd(id, leaf);
            }
        }
    }

    /// <summary>True when every ancestor is a plain struct (not a variant, list or map).</summary>
    private static bool IsPlainStructPath(SchemaNode leaf)
    {
        for (var n = leaf.Parent; n?.Parent is not null; n = n.Parent)
        {
            if (n.AssignedId is null || n.IsVariantAnnotated || n.IsListAnnotated || n.IsMapAnnotated)
            {
                return false;
            }
        }

        return true;
    }

    public bool MightMatch(int rowGroup, FileSources files)
    {
        try
        {
            return InclusiveMetricsEvaluator.MightMatch(_filter, _projection, RowGroupMetrics(rowGroup)) && BloomMightMatch(rowGroup, files);
        }
        catch (Exception e) when (IsEvaluationFailure(e))
        {
            return true;
        }
    }

    private static bool IsEvaluationFailure(Exception e) =>
        e is IcebergException or NotSupportedException or InvalidCastException or ArgumentException or FormatException or OverflowException
            or InvalidOperationException or IOException;

    // ---------------------------------------------------------------- row group statistics

    private DataFile RowGroupMetrics(int rowGroup)
    {
        var group = _file.Metadata.RowGroups[rowGroup];
        var valueCounts = new Dictionary<int, long>();
        var nullCounts = new Dictionary<int, long>();
        var lower = new Dictionary<int, byte[]>();
        var upper = new Dictionary<int, byte[]>();
        foreach (var (id, leaf) in _leafById)
        {
            var meta = _file.TryGetColumnMeta(rowGroup, leaf.ColumnIndex);
            if (meta?.Statistics is not { } s)
            {
                continue;
            }

            var type = _projection.FindField(id)!.Type;
            valueCounts[id] = meta.NumValues;
            if (s.NullCount is { } nc)
            {
                nullCounts[id] = nc;
            }

            if (StatisticsBounds(leaf, type, s, _file.Metadata.CreatedBy) is var (lo, hi))
            {
                lower[id] = lo;
                upper[id] = hi;
            }
        }

        return MetricsFile(group.NumRows, valueCounts, nullCounts, lower, upper);
    }

    private static DataFile MetricsFile(long rows, Dictionary<int, long> valueCounts, Dictionary<int, long> nullCounts,
        Dictionary<int, byte[]> lower, Dictionary<int, byte[]> upper) => new()
    {
        FilePath = "parquet-row-group",
        FileFormat = "PARQUET",
        SpecId = 0,
        Partition = PartitionData.Empty,
        RecordCount = rows,
        FileSizeInBytes = 0,
        ValueCounts = valueCounts,
        NullValueCounts = nullCounts,
        LowerBounds = lower,
        UpperBounds = upper,
    };

    /// <summary>
    /// Iceberg bounds from Parquet statistics, following parquet-mr's rules: <c>min_value</c>/<c>max_value</c>
    /// follow the column order; the deprecated <c>min</c>/<c>max</c> are only used when the column's sort order
    /// is signed (or min equals max) and the writer is not affected by PARQUET-251; floating-point bounds
    /// containing NaN are dropped and zero bounds are widened to cover both signed zeros.
    /// </summary>
    internal static (byte[] Lower, byte[] Upper)? StatisticsBounds(SchemaNode leaf, IcebergType type, Statistics s, string? createdBy)
    {
        byte[]? min, max;
        if (s.MinValue is not null && s.MaxValue is not null)
        {
            if (!HasTypeDefinedOrder(leaf) && !s.MinValue.AsSpan().SequenceEqual(s.MaxValue))
            {
                return null;
            }

            min = s.MinValue;
            max = s.MaxValue;
        }
        else if (s.Min is not null && s.Max is not null)
        {
            var equal = s.Min.AsSpan().SequenceEqual(s.Max);
            if (ShouldIgnoreLegacyStatistics(createdBy, leaf.PhysicalType) || !(SortOrderOf(leaf) == SortOrder.Signed || equal))
            {
                return null;
            }

            min = s.Min;
            max = s.Max;
        }
        else
        {
            return null;
        }

        if (leaf.PhysicalType == PhysicalType.Int96)
        {
            return null;
        }

        var lo = PlainValue(leaf, type, min);
        var hi = PlainValue(leaf, type, max);
        switch (lo, hi)
        {
            case (null, _) or (_, null):
                return null;
            case (float a, float b):
                if (float.IsNaN(a) || float.IsNaN(b))
                {
                    return null;
                }

                lo = a == 0 ? -0.0f : a;
                hi = b == 0 ? 0.0f : b;
                break;
            case (double a, double b):
                if (double.IsNaN(a) || double.IsNaN(b))
                {
                    return null;
                }

                lo = a == 0 ? -0.0 : a;
                hi = b == 0 ? 0.0 : b;
                break;
        }

        return (Conversions.ToBytes(type, lo), Conversions.ToBytes(type, hi));
    }

    private static bool HasTypeDefinedOrder(SchemaNode leaf) =>
        leaf.PhysicalType != PhysicalType.Int96 && leaf.Converted != ConvertedType.Interval;

    internal enum SortOrder
    {
        Signed,
        Unsigned,
        Unknown,
    }

    /// <summary>parquet-mr's sort order of a column type (the order its deprecated statistics assume).</summary>
    internal static SortOrder SortOrderOf(SchemaNode leaf)
    {
        if (leaf.Logical is { } logical)
        {
            return logical.Kind switch
            {
                LogicalKind.String or LogicalKind.Enum or LogicalKind.Json or LogicalKind.Bson or LogicalKind.Uuid => SortOrder.Unsigned,
                LogicalKind.Integer => logical.IsSigned ? SortOrder.Signed : SortOrder.Unsigned,
                LogicalKind.Date or LogicalKind.Time or LogicalKind.Timestamp or LogicalKind.Decimal or LogicalKind.Float16 => SortOrder.Signed,
                _ => SortOrder.Unknown,
            };
        }

        if (leaf.Converted is { } converted)
        {
            return converted switch
            {
                ConvertedType.Utf8 or ConvertedType.Enum or ConvertedType.Json or ConvertedType.Bson
                    or ConvertedType.Uint8 or ConvertedType.Uint16 or ConvertedType.Uint32 or ConvertedType.Uint64 => SortOrder.Unsigned,
                ConvertedType.Int8 or ConvertedType.Int16 or ConvertedType.Int32 or ConvertedType.Int64 or ConvertedType.Date
                    or ConvertedType.TimeMillis or ConvertedType.TimeMicros or ConvertedType.TimestampMillis or ConvertedType.TimestampMicros
                    or ConvertedType.Decimal => SortOrder.Signed,
                _ => SortOrder.Unknown,
            };
        }

        return leaf.PhysicalType switch
        {
            PhysicalType.Boolean or PhysicalType.Int32 or PhysicalType.Int64 or PhysicalType.Float or PhysicalType.Double => SortOrder.Signed,
            PhysicalType.ByteArray or PhysicalType.FixedLenByteArray => SortOrder.Unsigned,
            _ => SortOrder.Unknown,
        };
    }

    [GeneratedRegex(@"^(.*?)\s+version\s*(?:([^(]*?)\s*(?:\(\s*build\s*([^)]*?)\s*\))?)?$")]
    private static partial Regex CreatedByPattern();

    [GeneratedRegex(@"^(\d+)\.(\d+)\.(\d+)")]
    private static partial Regex SemverPattern();

    /// <summary>
    /// parquet-mr's CorruptStatistics.shouldIgnoreStatistics: binary min/max written by parquet-mr before 1.8.0
    /// (or by an unknown writer) used signed byte comparison (PARQUET-251).
    /// </summary>
    internal static bool ShouldIgnoreLegacyStatistics(string? createdBy, PhysicalType type)
    {
        if (type is not (PhysicalType.ByteArray or PhysicalType.FixedLenByteArray))
        {
            return false;
        }

        if (string.IsNullOrWhiteSpace(createdBy))
        {
            return true;
        }

        var m = CreatedByPattern().Match(createdBy.Trim());
        if (!m.Success)
        {
            return true;
        }

        if (!string.Equals(m.Groups[1].Value, "parquet-mr", StringComparison.Ordinal))
        {
            return false;
        }

        var version = SemverPattern().Match(m.Groups[2].Value);
        if (!version.Success)
        {
            return true;
        }

        var major = int.Parse(version.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture);
        var minor = int.Parse(version.Groups[2].Value, System.Globalization.CultureInfo.InvariantCulture);
        return major < 1 || (major == 1 && minor < 8);
    }

    /// <summary>True when <paramref name="createdBy"/> names a parquet-mr release older than the given version.</summary>
    internal static bool IsParquetMrBefore(string? createdBy, int major, int minor, int patch)
    {
        var m = CreatedByPattern().Match(createdBy?.Trim() ?? "");
        if (!m.Success || !string.Equals(m.Groups[1].Value, "parquet-mr", StringComparison.Ordinal))
        {
            return false;
        }

        var version = SemverPattern().Match(m.Groups[2].Value);
        if (!version.Success)
        {
            return false;
        }

        var parsed = (
            int.Parse(version.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture),
            int.Parse(version.Groups[2].Value, System.Globalization.CultureInfo.InvariantCulture),
            int.Parse(version.Groups[3].Value, System.Globalization.CultureInfo.InvariantCulture));
        return parsed.CompareTo((major, minor, patch)) < 0;
    }

    /// <summary>Decodes a PLAIN-encoded statistics value (no length prefix) to the projected Iceberg type.</summary>
    internal static object? PlainValue(SchemaNode leaf, IcebergType type, byte[] bytes)
    {
        if (type.TypeId == TypeId.String)
        {
            if (bytes.Length > Utf8String.MaxDotNetStringLength)
            {
                return new Utf8String(bytes);
            }

            try
            {
                return new UTF8Encoding(false, true).GetString(bytes);
            }
            catch (DecoderFallbackException)
            {
                return null;
            }
        }

        var width = leaf.PhysicalType switch
        {
            PhysicalType.Boolean => 1,
            PhysicalType.Int32 or PhysicalType.Float => 4,
            PhysicalType.Int64 or PhysicalType.Double => 8,
            PhysicalType.FixedLenByteArray => leaf.TypeLength,
            _ => -1,
        };
        if (width > 0 && bytes.Length != width)
        {
            return null;
        }

        if (leaf.PhysicalType is PhysicalType.ByteArray)
        {
            bytes = [.. BitConverter.GetBytes(bytes.Length), .. bytes];
        }

        var values = PageValues.DecodePlain(leaf.PhysicalType, leaf.TypeLength, bytes, 1, leaf.DottedPath);
        try
        {
            return Converters.Create(leaf, type).FromDictionary(values, 0);
        }
        catch (Exception e) when (e is ParquetException or OverflowException)
        {
            // A bound the read type cannot represent is no bound.
            return null;
        }
    }

    // ---------------------------------------------------------------- bloom filters

    private bool BloomMightMatch(int rowGroup, FileSources files)
    {
        var filters = new Dictionary<int, SplitBlockBloomFilter?>();
        return Eval(_filter);

        bool Eval(Expression e) => e switch
        {
            TrueExpression => true,
            FalseExpression => false,
            AndExpression a => Eval(a.Left) && Eval(a.Right),
            OrExpression o => Eval(o.Left) || Eval(o.Right),
            BoundPredicate p when p.Op is Operation.Equal or Operation.In => PredicateMightMatch(p),
            _ => true,
        };

        bool PredicateMightMatch(BoundPredicate p)
        {
            if (!_leafById.TryGetValue(p.FieldId, out var leaf))
            {
                return true;
            }

            if (!filters.TryGetValue(leaf.ColumnIndex, out var bloom))
            {
                try
                {
                    bloom = _file.TryGetColumnMeta(rowGroup, leaf.ColumnIndex)?.BloomFilterOffset is null ? null : _file.ReadBloomFilter(rowGroup, leaf.ColumnIndex, files);
                }
                catch (Exception ex) when (IsEvaluationFailure(ex))
                {
                    bloom = null;
                }

                filters[leaf.ColumnIndex] = bloom;
            }

            if (bloom is null)
            {
                return true;
            }

            foreach (var literal in p.Literals)
            {
                var candidates = BloomValues(leaf, p.Type, literal);
                if (candidates is null || candidates.Any(c => bloom.MightContain(c)))
                {
                    return true;
                }
            }

            return false;
        }
    }

    /// <summary>
    /// The PLAIN encodings an Iceberg literal can have in the file column (several for ±0.0); empty when the
    /// literal cannot occur in the column at all; null when the conversion is not supported (might match).
    /// </summary>
    internal static List<byte[]>? BloomValues(SchemaNode leaf, IcebergType literalType, object literal)
    {
        var fileType = TypeMapping.InferPrimitive(leaf);
        object? value = literal;
        if (fileType.TypeId != literalType.TypeId)
        {
            value = (fileType.TypeId, literalType.TypeId, literal) switch
            {
                (TypeId.Int, TypeId.Long, long l) => l is >= int.MinValue and <= int.MaxValue ? (int)l : null,
                (TypeId.Float, TypeId.Double, double d) => (double)(float)d == d ? (float)d : null,
                (TypeId.Date, TypeId.Timestamp or TypeId.TimestampTz, long us) => us % Values.MicrosPerDay == 0 ? (int)(us / Values.MicrosPerDay) : null,
                (TypeId.Timestamp or TypeId.TimestampTz, TypeId.Timestamp or TypeId.TimestampTz, _) => literal,
                (TypeId.TimestampNs or TypeId.TimestampTzNs, TypeId.TimestampNs or TypeId.TimestampTzNs, _) => literal,
                _ => Unsupported.Value,
            };
            if (value is Unsupported)
            {
                return null;
            }

            if (value is null)
            {
                return [];
            }
        }

        if (value is IcebergDecimal dec)
        {
            if (fileType is not DecimalType fd)
            {
                return null;
            }

            try
            {
                value = dec.Rescale(fd.Scale);
            }
            catch (ValidationException)
            {
                return [];
            }
        }

        switch (leaf.PhysicalType)
        {
            case PhysicalType.Int32:
            {
                long? v = value switch
                {
                    int i => i,
                    IcebergDecimal d when d.Unscaled >= int.MinValue && d.Unscaled <= int.MaxValue => (long)d.Unscaled,
                    IcebergDecimal => null,
                    long l when fileType.TypeId == TypeId.Time && Converters.UnitOf(leaf) == TimeUnit.Millis => l % 1000 == 0 ? l / 1000 : null,
                    long l when fileType.TypeId == TypeId.Long && leaf.Converted == ConvertedType.Uint32 => l is >= 0 and <= uint.MaxValue ? (int)(uint)l : null,
                    _ => long.MinValue,
                };
                if (v == long.MinValue)
                {
                    return null;
                }

                return v is null ? [] : [BitConverter.GetBytes((int)v.Value)];
            }

            case PhysicalType.Int64:
            {
                long? v = value switch
                {
                    long l when fileType.TypeId is TypeId.Timestamp or TypeId.TimestampTz or TypeId.Time => Exact(l, TimeUnit.Micros, Converters.UnitOf(leaf) ?? TimeUnit.Micros),
                    long l when fileType.TypeId is TypeId.TimestampNs or TypeId.TimestampTzNs => Exact(l, TimeUnit.Nanos, Converters.UnitOf(leaf) ?? TimeUnit.Nanos),
                    long l => l,
                    IcebergDecimal d when d.Unscaled >= long.MinValue && d.Unscaled <= long.MaxValue => (long)d.Unscaled,
                    _ => null,
                };
                return v is null ? (value is long or IcebergDecimal ? [] : null) : [BitConverter.GetBytes(v.Value)];
            }

            case PhysicalType.Float when value is float f:
                return f == 0 ? [BitConverter.GetBytes(0.0f), BitConverter.GetBytes(-0.0f)] : [BitConverter.GetBytes(f)];
            case PhysicalType.Double when value is double d:
                return d == 0 ? [BitConverter.GetBytes(0.0), BitConverter.GetBytes(-0.0)] : [BitConverter.GetBytes(d)];
            case PhysicalType.ByteArray:
                return value switch
                {
                    string s => [Encoding.UTF8.GetBytes(s)],
                    Utf8String u => [u.Bytes],
                    byte[] b when fileType.TypeId is TypeId.Binary or TypeId.Fixed => [b],
                    _ => null,
                };
            case PhysicalType.FixedLenByteArray:
                return value switch
                {
                    Guid g when leaf.TypeLength == 16 => [Values.UuidToBytes(g)],
                    byte[] b => b.Length == leaf.TypeLength ? [b] : [],
                    IcebergDecimal d => FixedDecimal(d.Unscaled, leaf.TypeLength),
                    string s when fileType.TypeId == TypeId.String => [Encoding.UTF8.GetBytes(s)],
                    Utf8String u when fileType.TypeId == TypeId.String => [u.Bytes],
                    _ => null,
                };
            default:
                return null;
        }
    }

    private static List<byte[]> FixedDecimal(BigInteger unscaled, int width)
    {
        var bytes = unscaled.ToByteArray(isUnsigned: false, isBigEndian: true);
        if (bytes.Length > width)
        {
            return [];
        }

        var result = new byte[width];
        if (unscaled.Sign < 0)
        {
            result.AsSpan(0, width - bytes.Length).Fill(0xFF);
        }

        bytes.CopyTo(result, width - bytes.Length);
        return [result];
    }

    private static long? Exact(long value, TimeUnit from, TimeUnit to)
    {
        try
        {
            var converted = Converters.ToUnit(value, from, to);
            return Converters.ToUnit(converted, to, from) == value ? converted : null;
        }
        catch (OverflowException)
        {
            // Not representable in the column's unit, so not in the column.
            return null;
        }
    }

    private sealed class Unsupported
    {
        public static readonly Unsupported Value = new();
    }

    // ---------------------------------------------------------------- page index

    /// <summary>
    /// Row ranges (start inclusive, end exclusive) of a row group that might match, from the column and
    /// offset indexes of the filtered columns; the whole row group when they cannot be used.
    /// </summary>
    public List<(long Start, long End)> RowRanges(int rowGroup, FileSources files)
    {
        var rows = _file.Metadata.RowGroups[rowGroup].NumRows;
        List<(long, long)> all = [(0, rows)];
        try
        {
            var pageCache = new Dictionary<int, (ColumnIndex Index, List<(long Start, long End, int Page)> Pages)?>();
            return Eval(_filter);

            List<(long, long)> Eval(Expression e) => e switch
            {
                TrueExpression => all,
                FalseExpression => [],
                AndExpression a => Intersect(Eval(a.Left), Eval(a.Right)),
                OrExpression o => Union(Eval(o.Left), Eval(o.Right)),
                BoundPredicate p => PredicateRanges(p),
                _ => all,
            };

            List<(long, long)> PredicateRanges(BoundPredicate p)
            {
                if (!_leafById.TryGetValue(p.FieldId, out var leaf))
                {
                    return all;
                }

                var pages = PagesOf(leaf);
                if (pages is null)
                {
                    return all;
                }

                var type = _projection.FindField(p.FieldId)!.Type;
                var result = new List<(long, long)>();
                foreach (var (start, end, page) in pages.Value.Pages)
                {
                    var index = pages.Value.Index;
                    var count = end - start;
                    var valueCounts = new Dictionary<int, long> { [p.FieldId] = count };
                    var nullCounts = new Dictionary<int, long>();
                    var lower = new Dictionary<int, byte[]>();
                    var upper = new Dictionary<int, byte[]>();
                    if (index.NullPages[page])
                    {
                        nullCounts[p.FieldId] = count;
                    }
                    else
                    {
                        if (index.NullCounts is { } nc && page < nc.Count)
                        {
                            nullCounts[p.FieldId] = nc[page];
                        }

                        var stats = new Statistics { MinValue = index.MinValues[page], MaxValue = index.MaxValues[page] };
                        if (StatisticsBounds(leaf, type, stats, null) is var (lo, hi))
                        {
                            lower[p.FieldId] = lo;
                            upper[p.FieldId] = hi;
                        }
                    }

                    if (InclusiveMetricsEvaluator.MightMatch(p, _projection, MetricsFile(count, valueCounts, nullCounts, lower, upper)))
                    {
                        result.Add((start, end));
                    }
                }

                return Normalize(result);
            }

            (ColumnIndex Index, List<(long Start, long End, int Page)> Pages)? PagesOf(SchemaNode leaf)
            {
                var column = leaf.ColumnIndex;
                if (pageCache.TryGetValue(column, out var cached))
                {
                    return cached;
                }

                (ColumnIndex, List<(long, long, int)>)? entry = null;
                var offsetIndex = _file.ReadOffsetIndex(rowGroup, column, files);
                var columnIndex = offsetIndex is null ? null : _file.ReadColumnIndex(rowGroup, column, files);
                if (offsetIndex is not null && columnIndex is not null && columnIndex.NullPages.Count == offsetIndex.PageLocations.Count
                    && columnIndex.MinValues.Count == offsetIndex.PageLocations.Count && columnIndex.MaxValues.Count == offsetIndex.PageLocations.Count)
                {
                    var list = new List<(long, long, int)>();
                    var locations = offsetIndex.PageLocations;
                    for (var i = 0; i < locations.Count; i++)
                    {
                        var end = i + 1 < locations.Count ? locations[i + 1].FirstRowIndex : rows;
                        list.Add((locations[i].FirstRowIndex, end, i));
                    }

                    entry = (columnIndex, list);
                }

                pageCache[column] = entry;
                return entry;
            }
        }
        catch (Exception e) when (IsEvaluationFailure(e))
        {
            return all;
        }
    }

    internal static List<(long, long)> Normalize(List<(long Start, long End)> ranges)
    {
        var sorted = ranges.Where(r => r.End > r.Start).OrderBy(r => r.Start).ToList();
        var result = new List<(long, long)>();
        foreach (var (s, e) in sorted)
        {
            if (result.Count > 0 && s <= result[^1].Item2)
            {
                result[^1] = (result[^1].Item1, Math.Max(result[^1].Item2, e));
            }
            else
            {
                result.Add((s, e));
            }
        }

        return result;
    }

    internal static List<(long, long)> Union(List<(long, long)> a, List<(long, long)> b) => Normalize([.. a, .. b]);

    internal static List<(long, long)> Intersect(List<(long Start, long End)> a, List<(long Start, long End)> b)
    {
        var result = new List<(long, long)>();
        int i = 0, j = 0;
        while (i < a.Count && j < b.Count)
        {
            var s = Math.Max(a[i].Start, b[j].Start);
            var e = Math.Min(a[i].End, b[j].End);
            if (s < e)
            {
                result.Add((s, e));
            }

            if (a[i].End < b[j].End)
            {
                i++;
            }
            else
            {
                j++;
            }
        }

        return result;
    }
}
