using Iceberg.Transforms;
using Iceberg.Types;

namespace Iceberg.Expressions;

/// <summary>
/// Inclusive projection: rewrites a row filter bound to the table schema into a filter on partition
/// values that is true for every partition that might contain a matching row.
/// </summary>
public static class Projection
{
    public static Expression Inclusive(Expression boundFilter, PartitionSpec spec, StructType partitionType)
    {
        var filter = Expr.RewriteNot(boundFilter);
        return Project(filter, spec, partitionType);
    }

    private static Expression Project(Expression expr, PartitionSpec spec, StructType partitionType)
    {
        switch (expr)
        {
            case TrueExpression or FalseExpression:
                return expr;
            case AndExpression a:
                return Expr.And(Project(a.Left, spec, partitionType), Project(a.Right, spec, partitionType));
            case OrExpression o:
                return Expr.Or(Project(o.Left, spec, partitionType), Project(o.Right, spec, partitionType));
            case BoundPredicate p:
            {
                Expression result = Expr.AlwaysTrue;
                foreach (var pf in spec.FieldsBySourceId(p.FieldId))
                {
                    var partField = partitionType.Field(pf.FieldId);
                    if (partField is null)
                    {
                        continue;
                    }

                    result = Expr.And(result, ProjectField(p, pf.Transform, partField));
                }

                return result;
            }

            default:
                throw new InvalidOperationException($"Cannot project unbound or NOT expression: {expr}");
        }
    }

    private static Expression ProjectField(BoundPredicate p, Transform transform, NestedField partField)
    {
        if (p.Op is Operation.IsNull or Operation.NotNull && transform is not VoidTransform and not UnknownTransform)
        {
            return new BoundPredicate(p.Op, partField, []);
        }

        switch (transform)
        {
            case IdentityTransform:
                return new BoundPredicate(p.Op, partField, p.Literals);

            case BucketTransform:
                return p.Op switch
                {
                    Operation.Equal or Operation.In => Pred(p.Op, partField, p.Literals.Select(l => Apply(transform, p.Type, l))),
                    _ => Expr.AlwaysTrue,
                };

            case TruncateTransform t:
                return ProjectTruncate(p, t, partField);

            case TimeTransform:
                return ProjectOrdered(p, transform, partField, Adjacent(p.Type));

            default:
                return Expr.AlwaysTrue;
        }
    }

    private static Expression ProjectTruncate(BoundPredicate p, TruncateTransform t, NestedField partField)
    {
        if (p.Type.TypeId == TypeId.String && p.Op == Operation.StartsWith)
        {
            var prefix = (string)p.Literal;
            return prefix.EnumerateRunes().Count() >= t.Width
                ? new BoundPredicate(Operation.Equal, partField, [TruncateTransform.TruncateString(prefix, t.Width)])
                : new BoundPredicate(Operation.StartsWith, partField, [prefix]);
        }

        // Strings and binary have no "next value", so strict bounds project as inclusive ones.
        var adjacent = p.Type.TypeId is TypeId.Int or TypeId.Long or TypeId.Decimal ? Adjacent(p.Type) : null;
        return ProjectOrdered(p, t, partField, adjacent);
    }

    /// <summary>Projects comparisons through an order-preserving transform.</summary>
    private static Expression ProjectOrdered(BoundPredicate p, Transform transform, NestedField partField, Func<object, int, object>? adjacent)
    {
        object T(object v) => Apply(transform, p.Type, v);

        switch (p.Op)
        {
            case Operation.Equal or Operation.In:
                return Pred(p.Op, partField, p.Literals.Select(T));
            case Operation.LessThan:
                return new BoundPredicate(Operation.LessThanOrEqual, partField, [T(adjacent is null ? p.Literal : adjacent(p.Literal, -1))]);
            case Operation.LessThanOrEqual:
                return new BoundPredicate(Operation.LessThanOrEqual, partField, [T(p.Literal)]);
            case Operation.GreaterThan:
                return new BoundPredicate(Operation.GreaterThanOrEqual, partField, [T(adjacent is null ? p.Literal : adjacent(p.Literal, 1))]);
            case Operation.GreaterThanOrEqual:
                return new BoundPredicate(Operation.GreaterThanOrEqual, partField, [T(p.Literal)]);
            default:
                return Expr.AlwaysTrue;
        }
    }

    private static Expression Pred(Operation op, NestedField field, IEnumerable<object> literals)
    {
        var distinct = literals.Distinct(new BoxedComparer()).ToList();
        return distinct.Count == 1 && op == Operation.In
            ? new BoundPredicate(Operation.Equal, field, distinct)
            : new BoundPredicate(op, field, distinct);
    }

    private static object Apply(Transform transform, IcebergType sourceType, object value) =>
        transform.Apply(sourceType, value) ?? throw new InvalidOperationException($"{transform} produced null for {value}");

    /// <summary>Returns a function stepping a value by ±1 in its smallest unit (day, µs, ns, unscaled digit).</summary>
    private static Func<object, int, object> Adjacent(IcebergType type) => type.TypeId switch
    {
        TypeId.Int or TypeId.Date => (v, d) => checked((int)v + d),
        TypeId.Long or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs
            => (v, d) => checked((long)v + d),
        TypeId.Decimal => (v, d) => ((IcebergDecimal)v) with { Unscaled = ((IcebergDecimal)v).Unscaled + d },
        _ => (v, _) => v,
    };

    private sealed class BoxedComparer : IEqualityComparer<object>
    {
        public new bool Equals(object? x, object? y) => x is byte[] a && y is byte[] b ? a.AsSpan().SequenceEqual(b) : object.Equals(x, y);
        public int GetHashCode(object obj) => obj is byte[] b ? Convert.ToHexString(b).GetHashCode(StringComparison.Ordinal) : obj.GetHashCode();
    }
}
