using Iceberg.Manifests;
using Iceberg.Transforms;
using Iceberg.Types;

namespace Iceberg.Expressions;

/// <summary>
/// Strict projection: rewrites a row filter into a partition filter that is true only for partitions in
/// which every row matches. Used to decide whether whole files can be removed by a delete or overwrite.
/// </summary>
public static class StrictProjection
{
    public static Expression Project(Expression boundFilter, PartitionSpec spec, StructType partitionType) =>
        ProjectExpr(Expr.RewriteNot(boundFilter), spec, partitionType);

    private static Expression ProjectExpr(Expression expr, PartitionSpec spec, StructType partitionType)
    {
        switch (expr)
        {
            case TrueExpression or FalseExpression:
                return expr;
            case AndExpression a:
                return Expr.And(ProjectExpr(a.Left, spec, partitionType), ProjectExpr(a.Right, spec, partitionType));
            case OrExpression o:
                return Expr.Or(ProjectExpr(o.Left, spec, partitionType), ProjectExpr(o.Right, spec, partitionType));
            case BoundPredicate p:
            {
                // Any single partition field proving the predicate is enough.
                Expression result = Expr.AlwaysFalse;
                foreach (var pf in spec.FieldsBySourceId(p.FieldId))
                {
                    var partField = partitionType.Field(pf.FieldId);
                    if (partField is not null)
                    {
                        result = Expr.Or(result, ProjectField(p, pf.Transform, partField));
                    }
                }

                return result;
            }

            default:
                return Expr.AlwaysFalse;
        }
    }

    private static Expression ProjectField(BoundPredicate p, Transform transform, NestedField partField)
    {
        if (transform is VoidTransform or UnknownTransform)
        {
            return Expr.AlwaysFalse;
        }

        if (p.Op is Operation.IsNull or Operation.NotNull)
        {
            return new BoundPredicate(p.Op, partField, []);
        }

        if (transform is IdentityTransform)
        {
            return new BoundPredicate(p.Op, partField, p.Literals);
        }

        object T(object v) => transform.Apply(p.Type, v)!;
        switch (p.Op)
        {
            // t(x) != t(v) implies x != v for any transform.
            case Operation.NotEqual:
                return new BoundPredicate(Operation.NotEqual, partField, [T(p.Literal)]);
            case Operation.NotIn:
                return new BoundPredicate(Operation.NotIn, partField, p.Literals.Select(T).Distinct().ToList());
        }

        if (!transform.PreservesOrder)
        {
            return Expr.AlwaysFalse;
        }

        // For order-preserving t: t(x) < t(v) implies x < v, and t(x) > t(v) implies x > v.
        return p.Op switch
        {
            Operation.LessThan or Operation.LessThanOrEqual => new BoundPredicate(Operation.LessThan, partField, [T(p.Literal)]),
            Operation.GreaterThan or Operation.GreaterThanOrEqual => new BoundPredicate(Operation.GreaterThan, partField, [T(p.Literal)]),
            _ => Expr.AlwaysFalse,
        };
    }
}

/// <summary>
/// Decides from a file's column metrics whether every row matches a filter, with the null semantics of
/// <see cref="Evaluator.Matches(Expression, Func{int, object})"/>: a comparison with null is unknown, so
/// a row holding null matches neither a predicate nor its negation.
/// </summary>
public static class StrictMetricsEvaluator
{
    public static bool AllRowsMatch(Expression filter, Schema schema, DataFile file)
    {
        if (file.RecordCount <= 0)
        {
            return true;
        }

        return Eval(Expr.RewriteNot(filter), schema, file);
    }

    private static bool Eval(Expression expr, Schema schema, DataFile file) => expr switch
    {
        TrueExpression => true,
        FalseExpression => false,
        AndExpression a => Eval(a.Left, schema, file) && Eval(a.Right, schema, file),
        OrExpression o => Eval(o.Left, schema, file) || Eval(o.Right, schema, file),
        BoundPredicate p => Test(p, schema, file),
        _ => false,
    };

    private static bool Test(BoundPredicate p, Schema schema, DataFile file)
    {
        var id = p.FieldId;

        // Metrics of nested fields cannot prove that every row matches: values inside lists and maps are not
        // rows, and writers differ on whether a null struct counts toward the null counts of its fields.
        if (schema.ParentId(id) is not null)
        {
            return false;
        }

        long? valueCount = file.ValueCounts?.TryGetValue(id, out var vc) == true ? vc : null;
        long? nullCount = file.NullValueCounts?.TryGetValue(id, out var nc) == true ? nc : null;
        long? nanCount = file.NanValueCounts?.TryGetValue(id, out var nn) == true ? nn : null;
        var isFloating = p.Type.TypeId is TypeId.Float or TypeId.Double;
        var noNulls = nullCount == 0 || schema.FindField(id)?.IsRequired == true;
        var noNaNs = !isFloating || nanCount == 0;
        var allNull = valueCount is not null && nullCount == valueCount;

        switch (p.Op)
        {
            case Operation.IsNull: return allNull;
            case Operation.NotNull: return noNulls;
            case Operation.IsNaN: return isFloating && valueCount is not null && nanCount == valueCount;
            case Operation.NotNaN: return !isFloating || nanCount == 0 || allNull;
        }

        // Every remaining predicate compares values, and a comparison with null is unknown.
        if (!noNulls)
        {
            return false;
        }

        var lower = Bound(p.Type, file.LowerBounds, id);
        var upper = Bound(p.Type, file.UpperBounds, id);
        int Cmp(object a, object b) => Values.Compare(p.Type, a, b);

        switch (p.Op)
        {
            case Operation.NotEqual:
                return lower is not null && upper is not null && (Cmp(lower, p.Literal) > 0 || Cmp(upper, p.Literal) < 0);
            case Operation.NotIn:
                return lower is not null && upper is not null && p.Literals.All(l => Cmp(lower, l) > 0 || Cmp(upper, l) < 0);
        }

        if (!noNaNs || lower is null || upper is null)
        {
            return false;
        }

        // String bounds may be truncated; only the lower bound is a true lower bound of the values' prefixes,
        // and truncated upper bounds are larger than every value, so comparisons stay sound.
        return p.Op switch
        {
            Operation.LessThan => Cmp(upper, p.Literal) < 0,
            Operation.LessThanOrEqual => Cmp(upper, p.Literal) <= 0,
            Operation.GreaterThan => Cmp(lower, p.Literal) > 0,
            Operation.GreaterThanOrEqual => Cmp(lower, p.Literal) >= 0,
            Operation.Equal => Cmp(lower, p.Literal) == 0 && Cmp(upper, p.Literal) == 0,
            Operation.In => Cmp(lower, upper) == 0 && p.Literals.Any(l => Cmp(lower, l) == 0),
            Operation.StartsWith => lower is string lo && upper is string hi
                && lo.StartsWith((string)p.Literal, StringComparison.Ordinal) && hi.StartsWith((string)p.Literal, StringComparison.Ordinal),
            _ => false,
        };
    }

    private static object? Bound(IcebergType type, IReadOnlyDictionary<int, byte[]>? bounds, int id)
    {
        if (bounds is null || !bounds.TryGetValue(id, out var bytes) || !type.IsPrimitive
            || type.TypeId is TypeId.Geometry or TypeId.Geography or TypeId.Variant or TypeId.Unknown)
        {
            return null;
        }

        var value = Conversions.FromBytes(type, bytes);
        return value is double d && double.IsNaN(d) || value is float f && float.IsNaN(f) ? null : value;
    }
}
