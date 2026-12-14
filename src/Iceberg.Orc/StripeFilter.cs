using System.Globalization;
using Iceberg.Expressions;
using Iceberg.Manifests;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc;

/// <summary>
/// Stripe and row-group skipping: converts ORC column statistics (stripe statistics or row index entries) into
/// Iceberg metrics evaluated with <see cref="InclusiveMetricsEvaluator"/>, and checks Equal/In predicates against
/// row-group bloom filters. Any doubt keeps the data.
/// </summary>
internal static class StripeFilter
{
    private const uint WriterVersionHive8732 = 1;
    private const uint WriterVersionHive12055 = 3;
    private const uint WriterVersionOrc135 = 6;
    private const uint WriterVersionOrc517 = 7;

    public static bool MightMatch(Expression filter, Schema projection, OrcFileReader file, IReadOnlyDictionary<int, int> fieldIds, int stripe)
    {
        var stats = file.StripeStatistics;
        if (stats is null || stripe >= stats.Count)
        {
            return true;
        }

        var rows = (long)file.Footer.Stripes[stripe].NumberOfRows;
        var stripeStats = stats[stripe];
        var dataFile = BuildMetrics(file, projection, fieldIds, c => c < stripeStats.Count ? stripeStats[c] : null, rows);
        return Evaluate(Expr.RewriteNot(filter), p => LeafMightMatch(p, projection, dataFile, null));
    }

    /// <summary>The row groups of a stripe that might contain matching rows (all of them when the stripe has no index).</summary>
    public static bool[] SelectRowGroups(Expression filter, Schema projection, OrcFileReader file, StripeReader stripe, IReadOnlyDictionary<int, int> fieldIds)
    {
        var stride = stripe.RowIndexStride;
        var rows = (long)stripe.Info.NumberOfRows;
        var groups = stride <= 0 ? 1 : (int)((rows + stride - 1) / stride);
        var selected = Enumerable.Repeat(true, groups).ToArray();
        if (stride <= 0 || groups == 0)
        {
            return selected;
        }

        var rewritten = Expr.RewriteNot(filter);
        var columns = file.Schema.PreOrder().ToDictionary(t => t.Id);
        for (var g = 0; g < groups; g++)
        {
            var group = g;
            var groupRows = Math.Min(stride, rows - ((long)g * stride));
            try
            {
                var dataFile = BuildMetrics(file, projection, fieldIds, c => stripe.RowIndex(c) is { } entries && group < entries.Count ? entries[group].Statistics : null, groupRows);
                selected[g] = Evaluate(rewritten, p => LeafMightMatch(p, projection, dataFile, BloomCheck(p, projection, file, stripe, fieldIds, columns, group)));
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                selected[g] = true;
            }
        }

        return selected;
    }

    private static bool Evaluate(Expression expr, Func<BoundPredicate, bool> leaf) => expr switch
    {
        TrueExpression => true,
        FalseExpression => false,
        AndExpression a => Evaluate(a.Left, leaf) && Evaluate(a.Right, leaf),
        OrExpression o => Evaluate(o.Left, leaf) || Evaluate(o.Right, leaf),
        BoundPredicate p => leaf(p),
        _ => true,
    };

    private static bool LeafMightMatch(BoundPredicate p, Schema projection, DataFile metrics, Func<bool>? bloom)
    {
        try
        {
            if (!InclusiveMetricsEvaluator.MightMatch(p, projection, metrics))
            {
                return false;
            }
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            return true;
        }

        return bloom?.Invoke() ?? true;
    }

    // ---- bloom filters ----

    private static Func<bool>? BloomCheck(BoundPredicate p, Schema projection, OrcFileReader file, StripeReader stripe,
        IReadOnlyDictionary<int, int> fieldIds, Dictionary<int, OrcType> columns, int group)
    {
        if (p.Op is not (Operation.Equal or Operation.In) || file.HasBadBloomFilters || projection.IsInRepeatedField(p.FieldId))
        {
            return null;
        }

        var columnId = fieldIds.Where(kv => kv.Value == p.FieldId).Select(kv => (int?)kv.Key).FirstOrDefault();
        if (columnId is not { } id || !columns.TryGetValue(id, out var column) || !column.Kind.IsPrimitive())
        {
            return null;
        }

        return () =>
        {
            if (stripe.BloomFilters(id) is not { } blooms || group >= blooms.Filters.Count || !Usable(column, blooms.Kind, stripe.Encoding(id), file.PostScript)
                || OrcBloomFilter.FromProto(blooms.Filters[group]) is not { } bloom)
            {
                return true;
            }

            var decimal64 = column.Kind == OrcTypeKind.Decimal && !stripe.Has(id, OrcStreamKind.Secondary);
            return p.Literals.Any(l => MightContain(bloom, column, p.Type, l, decimal64));
        };
    }

    private static bool IsPrimitive(this OrcTypeKind kind) =>
        kind is not (OrcTypeKind.Struct or OrcTypeKind.List or OrcTypeKind.Map or OrcTypeKind.Union);

    private static bool Usable(OrcType column, OrcStreamKind kind, ColumnEncoding encoding, PostScript ps)
    {
        if (kind == OrcStreamKind.BloomFilterUtf8)
        {
            var version = encoding.BloomEncoding ?? 0;
            return version <= 1 && (version == 1 || column.Kind is not (OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant));
        }

        // Original (pre-ORC-101) filters: strings hashed as UTF-8 only from HIVE-12055 on; decimals and timestamps are unusable.
        return column.Kind switch
        {
            OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char => ps.WriterVersion >= WriterVersionHive12055,
            OrcTypeKind.Decimal or OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant => false,
            _ => true,
        };
    }

    /// <summary>Whether a row group's bloom filter might contain the literal, hashing it the way ORC Java writers do.</summary>
    internal static bool MightContain(OrcBloomFilter bloom, OrcType column, IcebergType readType, object literal, bool decimal64)
    {
        switch (column.Kind)
        {
            case OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int or OrcTypeKind.Long:
                return literal is int or long ? bloom.TestLong(Convert.ToInt64(literal, CultureInfo.InvariantCulture)) : true;
            case OrcTypeKind.Date:
                return readType.TypeId == TypeId.Date && literal is int days ? bloom.TestLong(days) : true;
            case OrcTypeKind.Float or OrcTypeKind.Double:
            {
                var d = Convert.ToDouble(literal, CultureInfo.InvariantCulture);
                if (double.IsNaN(d))
                {
                    return true;
                }

                // Iceberg equality treats -0.0 and 0.0 as equal; ORC hashes their bits.
                return d == 0 ? bloom.TestDouble(0.0) || bloom.TestDouble(-0.0) : bloom.TestDouble(d);
            }

            case OrcTypeKind.String or OrcTypeKind.Varchar:
                return literal is string or Utf8String ? bloom.TestBytes(OrcStrings.Bytes(literal)) : true;
            case OrcTypeKind.Binary or OrcTypeKind.Geometry or OrcTypeKind.Geography:
                return literal switch
                {
                    byte[] b => bloom.TestBytes(b),
                    Guid g => bloom.TestBytes(Values.UuidToBytes(g)),
                    _ => true,
                };
            case OrcTypeKind.Decimal when literal is IcebergDecimal dec:
            {
                if (decimal64)
                {
                    var file = OrcSchemaConversion.DecimalOf(column);
                    var scaled = DecimalUtil.ToScale(dec.Unscaled, dec.Scale, file.Scale);
                    return scaled.CompareTo(dec) != 0 || scaled.Unscaled < long.MinValue || scaled.Unscaled > long.MaxValue || bloom.TestLong((long)scaled.Unscaled);
                }

                return bloom.TestBytes(OrcBloomFilter.Utf8(OrcBloomFilter.DecimalKey(dec)));
            }

            case OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant when literal is long ts:
            {
                var millis = readType.TypeId is TypeId.TimestampNs or TypeId.TimestampTzNs
                    ? Values.FloorDiv(ts, 1_000_000)
                    : Values.FloorDiv(ts, 1000);
                return bloom.TestLong(millis);
            }

            default:
                return true;
        }
    }

    // ---- statistics → Iceberg metrics ----

    private sealed class Collected(long rows)
    {
        public long Rows { get; } = rows;
        public Dictionary<int, long> ValueCounts { get; } = [];
        public Dictionary<int, long> NullCounts { get; } = [];
        public Dictionary<int, byte[]> Lower { get; } = [];
        public Dictionary<int, byte[]> Upper { get; } = [];
    }

    private static DataFile BuildMetrics(OrcFileReader file, Schema projection, IReadOnlyDictionary<int, int> fieldIds, Func<int, ColumnStatistics?> stats, long rows)
    {
        var metrics = new Collected(rows);
        CollectStruct(file.Schema, projection.AsStruct, stats, fieldIds, metrics, file.PostScript, ancestorsHaveNoNulls: true);
        return new DataFile
        {
            FilePath = "",
            FileFormat = "ORC",
            SpecId = 0,
            Partition = PartitionData.Empty,
            RecordCount = rows,
            FileSizeInBytes = 0,
            ValueCounts = metrics.ValueCounts,
            NullValueCounts = metrics.NullCounts,
            LowerBounds = metrics.Lower,
            UpperBounds = metrics.Upper,
        };
    }

    private static void CollectStruct(OrcType column, StructType readType, Func<int, ColumnStatistics?> stats,
        IReadOnlyDictionary<int, int> fieldIds, Collected metrics, PostScript ps, bool ancestorsHaveNoNulls)
    {
        foreach (var child in column.Children)
        {
            if (!fieldIds.TryGetValue(child.Id, out var id) || readType.Field(id) is not { } field || stats(child.Id) is not { } s)
            {
                continue;
            }

            if (field.Type is StructType nested && child.Kind == OrcTypeKind.Struct && !child.IsVariant)
            {
                CollectStruct(child, nested, stats, fieldIds, metrics, ps, ancestorsHaveNoNulls && s.HasNull == false);
                continue;
            }

            if (!field.Type.IsPrimitive)
            {
                continue;
            }

            if (s.NumberOfValues == 0 && s.HasNull != false)
            {
                // No non-null values: the column is null in every row.
                metrics.ValueCounts[id] = metrics.Rows;
                metrics.NullCounts[id] = metrics.Rows;
                continue;
            }

            if (ancestorsHaveNoNulls && s.HasNull == false && s.NumberOfValues is { } n && (long)n == metrics.Rows)
            {
                metrics.ValueCounts[id] = metrics.Rows;
                metrics.NullCounts[id] = 0;
            }

            if (Bounds(child, field.Type, s, ps) is var (lower, upper))
            {
                metrics.Lower[id] = Conversions.ToBytes(field.Type, lower);
                metrics.Upper[id] = Conversions.ToBytes(field.Type, upper);
            }
        }
    }

    private static (object Lower, object Upper)? Bounds(OrcType column, IcebergType type, ColumnStatistics s, PostScript ps)
    {
        switch (type.TypeId)
        {
            case TypeId.Boolean when s.BucketCounts is [var trues] && s.NumberOfValues is { } n and > 0:
                return (trues == n, trues > 0);
            case TypeId.Int when s.Int is { Minimum: { } min, Maximum: { } max } && column.Kind is OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int:
                return ((int)min, (int)max);
            case TypeId.Long when s.Int is { Minimum: { } min, Maximum: { } max }:
                return (min, max);
            case TypeId.Date when s.Date is { Minimum: { } min, Maximum: { } max }:
                return (min, max);
            case TypeId.Float when column.Kind == OrcTypeKind.Float && s.Double is { Minimum: { } min, Maximum: { } max } && !double.IsNaN(min) && !double.IsNaN(max):
                return ((float)min, (float)max);
            case TypeId.Double when s.Double is { Minimum: { } min, Maximum: { } max } && !double.IsNaN(min) && !double.IsNaN(max):
                return (min, max);
            case TypeId.String when ps.WriterVersion >= WriterVersionHive8732 && s.String is { } str:
            {
                var lower = str.Minimum ?? str.LowerBound;
                var upper = str.Maximum ?? str.UpperBound;
                return lower is null || upper is null ? null : (lower, upper);
            }

            case TypeId.Decimal when s.Decimal is { Minimum: { } min, Maximum: { } max }
                                     && (ps.Version is [0, ..] || ps.WriterVersion >= WriterVersionOrc517):
            {
                var d = (DecimalType)type;
                return (ParseDecimal(min, d), ParseDecimal(max, d));
            }

            case TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs
                when column.Kind is OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant
                     && ps.WriterVersion >= WriterVersionOrc135
                     && s.Timestamp is { MinimumUtc: { } minMillis, MaximumUtc: { } maxMillis } ts:
            {
                // minimumNanos/maximumNanos hold the nanoseconds within the millisecond plus one.
                var minNanos = (ts.MinimumNanos ?? 1) - 1;
                var maxNanos = (ts.MaximumNanos ?? 1_000_000) - 1;
                return type.TypeId is TypeId.TimestampNs or TypeId.TimestampTzNs
                    ? (checked((minMillis * 1_000_000) + minNanos), checked((maxMillis * 1_000_000) + maxNanos))
                    : (checked((minMillis * 1000) + (minNanos / 1000)), checked((maxMillis * 1000) + (maxNanos / 1000)));
            }

            default:
                return null;
        }
    }

    private static IcebergDecimal ParseDecimal(string text, DecimalType type)
    {
        var value = SingleValueJson.ParseDecimal(text.Trim(), new DecimalType(38, Math.Min(38, Math.Max(type.Scale, Scale(text)))));
        return DecimalUtil.ToScale(value.Unscaled, value.Scale, type.Scale) is var r && r.CompareTo(value) == 0
            ? r
            : throw new FormatException(string.Create(CultureInfo.InvariantCulture, $"Decimal statistic {text} does not fit scale {type.Scale}"));
    }

    private static int Scale(string text)
    {
        var dot = text.IndexOf('.', StringComparison.Ordinal);
        return dot < 0 ? 0 : text.Length - dot - 1;
    }
}
