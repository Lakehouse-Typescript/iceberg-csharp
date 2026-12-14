using Iceberg.Manifests;
using Iceberg.Types;

namespace Iceberg.Expressions;

/// <summary>Evaluates a bound expression against concrete values (a row or a partition tuple).</summary>
public static class Evaluator
{
    /// <param name="expr">An expression bound to the fields that <paramref name="valueOf"/> resolves.</param>
    /// <param name="valueOf">Returns the value of a field id (null for missing or null values).</param>
    public static bool Evaluate(Expression expr, Func<int, object?> valueOf) => expr switch
    {
        TrueExpression => true,
        FalseExpression => false,
        AndExpression a => Evaluate(a.Left, valueOf) && Evaluate(a.Right, valueOf),
        OrExpression o => Evaluate(o.Left, valueOf) || Evaluate(o.Right, valueOf),
        NotExpression n => !Evaluate(n.Child, valueOf),
        BoundPredicate p => Test(p, valueOf(p.FieldId)),
        _ => throw new InvalidOperationException($"Cannot evaluate unbound expression {expr}"),
    };

    public static bool Evaluate(Expression expr, PartitionData partition) => Evaluate(expr, partition.GetByFieldId);

    private static bool StartsWith(object value, string prefix) =>
        value is Utf8String u ? u.StartsWith(prefix) : ((string)value).StartsWith(prefix, StringComparison.Ordinal);

    /// <summary>
    /// Row filtering with SQL three-valued logic: comparisons involving null are unknown, NOT of unknown is
    /// unknown, and only rows for which the filter is definitely true match (as in Spark, Trino, PyIceberg).
    /// NaN is unordered and satisfies no comparison. NOT is pushed into the predicates first, as scan planning
    /// does, so <c>not(x &lt; 5)</c> is <c>x &gt;= 5</c> and does not match NaN either.
    /// </summary>
    public static bool Matches(Expression expr, Func<int, object?> valueOf) => EvaluateSql(expr, valueOf) == true;

    /// <summary><see cref="Matches(Expression, Func{int, object})"/> over a partition tuple.</summary>
    public static bool Matches(Expression expr, PartitionData partition) => Matches(expr, partition.GetByFieldId);

    private static bool? EvaluateSql(Expression expr, Func<int, object?> valueOf)
    {
        switch (expr)
        {
            case TrueExpression:
                return true;
            case FalseExpression:
                return false;
            case AndExpression a:
            {
                var l = EvaluateSql(a.Left, valueOf);
                if (l == false)
                {
                    return false;
                }

                var r = EvaluateSql(a.Right, valueOf);
                return r == false ? false : l is null || r is null ? null : true;
            }

            case OrExpression o:
            {
                var l = EvaluateSql(o.Left, valueOf);
                if (l == true)
                {
                    return true;
                }

                var r = EvaluateSql(o.Right, valueOf);
                return r == true ? true : l is null || r is null ? null : false;
            }

            case NotExpression:
                // Planning prunes on the rewritten filter, so rows are judged by the same one.
                return EvaluateSql(Expr.RewriteNot(expr), valueOf);
            case BoundPredicate p:
            {
                var value = valueOf(p.FieldId);
                if (value is null && p.Op is not (Operation.IsNull or Operation.NotNull or Operation.IsNaN or Operation.NotNaN))
                {
                    return null;
                }

                return Test(p, value);
            }

            default:
                throw new InvalidOperationException($"Cannot evaluate unbound expression {expr}");
        }
    }

    private static bool Test(BoundPredicate p, object? value)
    {
        switch (p.Op)
        {
            case Operation.IsNull: return value is null;
            case Operation.NotNull: return value is not null;
            case Operation.IsNaN: return value is double d ? double.IsNaN(d) : value is float f && float.IsNaN(f);
            case Operation.NotNaN: return !(value is double d2 ? double.IsNaN(d2) : value is float f2 && float.IsNaN(f2));
        }

        if (value is null)
        {
            // Comparisons with null never match; negative predicates stay permissive.
            return p.Op is Operation.NotEqual or Operation.NotIn or Operation.NotStartsWith;
        }

        // NaN is unordered: it satisfies no comparison and differs from every literal. The metrics evaluators
        // skip files and row groups that hold only NaN on that basis, so rows have to be judged the same way.
        if (value is double nan && double.IsNaN(nan) || value is float nanF && float.IsNaN(nanF))
        {
            return p.Op is Operation.NotEqual or Operation.NotIn;
        }

        int Cmp(object lit) => Values.Compare(p.Type, value, lit);
        return p.Op switch
        {
            Operation.LessThan => Cmp(p.Literal) < 0,
            Operation.LessThanOrEqual => Cmp(p.Literal) <= 0,
            Operation.GreaterThan => Cmp(p.Literal) > 0,
            Operation.GreaterThanOrEqual => Cmp(p.Literal) >= 0,
            Operation.Equal => Cmp(p.Literal) == 0,
            Operation.NotEqual => Cmp(p.Literal) != 0,
            Operation.In => p.Literals.Any(l => Cmp(l) == 0),
            Operation.NotIn => p.Literals.All(l => Cmp(l) != 0),
            Operation.StartsWith => StartsWith(value, (string)p.Literal),
            Operation.NotStartsWith => !StartsWith(value, (string)p.Literal),
            _ => throw new InvalidOperationException($"Unexpected operation {p.Op}"),
        };
    }
}

/// <summary>Decides from a manifest's partition summaries whether it may hold matching files.</summary>
public static class ManifestEvaluator
{
    /// <param name="partitionFilter">A projected filter bound to the spec's partition fields.</param>
    public static bool MightMatch(Expression partitionFilter, PartitionSpec spec, ManifestFile manifest)
    {
        if (manifest.Partitions is null || manifest.Partitions.Count != spec.Fields.Count)
        {
            return true;
        }

        return Eval(partitionFilter, p =>
        {
            var pos = IndexOf(spec, p.FieldId);
            return pos < 0 || MightMatch(p, manifest.Partitions[pos]);
        });
    }

    private static int IndexOf(PartitionSpec spec, int fieldId)
    {
        for (var i = 0; i < spec.Fields.Count; i++)
        {
            if (spec.Fields[i].FieldId == fieldId)
            {
                return i;
            }
        }

        return -1;
    }

    internal static bool Eval(Expression expr, Func<BoundPredicate, bool> predicate) => expr switch
    {
        TrueExpression => true,
        FalseExpression => false,
        AndExpression a => Eval(a.Left, predicate) && Eval(a.Right, predicate),
        OrExpression o => Eval(o.Left, predicate) || Eval(o.Right, predicate),
        BoundPredicate p => predicate(p),
        _ => true,
    };

    private static bool MightMatch(BoundPredicate p, PartitionFieldSummary s)
    {
        var lower = s.LowerBound is null ? null : Conversions.FromBytes(p.Type, s.LowerBound);
        var upper = s.UpperBound is null ? null : Conversions.FromBytes(p.Type, s.UpperBound);
        return MetricsMath.MightMatch(p, lower, upper, s.ContainsNull, s.ContainsNan, allNull: s.ContainsNull && lower is null && s.ContainsNan != true);
    }
}

/// <summary>Decides from a data file's column metrics whether it may contain matching rows.</summary>
public static class InclusiveMetricsEvaluator
{
    /// <param name="filter">A filter bound to the table schema.</param>
    public static bool MightMatch(Expression filter, Schema schema, DataFile file) =>
        MightMatch(filter, schema, file, nullsMatchNegations: true);

    /// <summary>
    /// With <paramref name="nullsMatchNegations"/> false, nulls match no comparison, negated or not (the rule
    /// of <see cref="Evaluator.Matches(Expression, Func{int, object})"/>), so a column holding only nulls
    /// rules the file out for <c>!=</c>, <c>NOT IN</c> and <c>NOT STARTS WITH</c> too.
    /// </summary>
    internal static bool MightMatch(Expression filter, Schema schema, DataFile file, bool nullsMatchNegations)
    {
        if (file.RecordCount == 0)
        {
            return false;
        }

        return ManifestEvaluator.Eval(Expr.RewriteNot(filter), p => MightMatch(p, schema, file, nullsMatchNegations));
    }

    private static bool MightMatch(BoundPredicate p, Schema schema, DataFile file, bool nullsMatchNegations)
    {
        var id = p.FieldId;

        // Metrics of fields inside lists/maps describe elements, not rows.
        if (schema.IsInRepeatedField(id))
        {
            return true;
        }

        long? valueCount = file.ValueCounts?.TryGetValue(id, out var vc) == true ? vc : null;
        long? nullCount = file.NullValueCounts?.TryGetValue(id, out var nc) == true ? nc : null;
        long? nanCount = file.NanValueCounts?.TryGetValue(id, out var nan) == true ? nan : null;

        var allNull = valueCount is not null && nullCount is not null && valueCount == nullCount;
        var containsNull = nullCount is null || nullCount > 0;
        bool? containsNan = nanCount is null ? null : nanCount > 0;
        var allNan = valueCount is not null && nanCount is not null && valueCount == nanCount;

        if (p.Op == Operation.NotNaN && allNan)
        {
            return false;
        }

        if (p.Op == Operation.IsNaN && allNull)
        {
            return false;
        }

        if (allNan && p.Op is Operation.LessThan or Operation.LessThanOrEqual or Operation.GreaterThan
                or Operation.GreaterThanOrEqual or Operation.Equal or Operation.In or Operation.StartsWith)
        {
            return false;
        }

        var lower = Bound(p.Type, file.LowerBounds, id);
        var upper = Bound(p.Type, file.UpperBounds, id);
        return MetricsMath.MightMatch(p, lower, upper, containsNull, containsNan, allNull, nullsMatchNegations);
    }

    private static object? Bound(IcebergType type, IReadOnlyDictionary<int, byte[]>? bounds, int id)
    {
        if (bounds is null || !bounds.TryGetValue(id, out var bytes))
        {
            return null;
        }

        var value = Conversions.FromBytes(type, bytes);

        // Older writers could emit NaN bounds; they say nothing about order, so ignore them.
        return value is double d && double.IsNaN(d) || value is float f && float.IsNaN(f) ? null : value;
    }
}

/// <summary>Shared "rows might match" logic over min/max bounds and null/NaN flags.</summary>
internal static class MetricsMath
{
    public static bool MightMatch(BoundPredicate p, object? lower, object? upper, bool containsNull, bool? containsNan, bool allNull,
        bool nullsMatchNegations = true)
    {
        var type = p.Type;
        switch (p.Op)
        {
            case Operation.IsNull:
                return containsNull;
            case Operation.NotNull:
                return !allNull;
            case Operation.IsNaN:
                return containsNan != false;
            case Operation.NotNaN:
                return true;
            case Operation.NotEqual:
            case Operation.NotIn:
            case Operation.NotStartsWith:
                return nullsMatchNegations || !allNull;
        }

        if (allNull)
        {
            return false;
        }

        int Cmp(object a, object b) => Values.Compare(type, a, b);

        switch (p.Op)
        {
            case Operation.LessThan:
                return lower is null || Cmp(lower, p.Literal) < 0;
            case Operation.LessThanOrEqual:
                return lower is null || Cmp(lower, p.Literal) <= 0;
            case Operation.GreaterThan:
                return upper is null || Cmp(upper, p.Literal) > 0;
            case Operation.GreaterThanOrEqual:
                return upper is null || Cmp(upper, p.Literal) >= 0;
            case Operation.Equal:
                return InRange(p.Literal);
            case Operation.In:
                return p.Literals.Any(InRange);
            case Operation.StartsWith:
            {
                var prefix = (string)p.Literal;
                var length = prefix.Length;
                if (lower is string lo && Values.CompareStrings(lo.Length > length ? lo[..length] : lo, prefix) > 0)
                {
                    return false;
                }

                return upper is not string hi || Values.CompareStrings(hi.Length > length ? hi[..length] : hi, prefix) >= 0;
            }

            default:
                return true;
        }

        bool InRange(object literal) =>
            (lower is null || Cmp(lower, literal) <= 0) && (upper is null || Cmp(upper, literal) >= 0);
    }
}
