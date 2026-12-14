using Iceberg.Types;

namespace Iceberg.Expressions;

public enum Operation
{
    True,
    False,
    IsNull,
    NotNull,
    IsNaN,
    NotNaN,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    Equal,
    NotEqual,
    In,
    NotIn,
    StartsWith,
    NotStartsWith,
    And,
    Or,
    Not,
}

/// <summary>A boolean row filter. Build with <see cref="Expr"/>; bind to a schema with <see cref="Binder"/>.</summary>
public abstract class Expression
{
    public abstract Operation Op { get; }

    /// <summary>The logical negation, with NOT pushed into the children.</summary>
    public abstract Expression Negate();

    public static Expression operator &(Expression a, Expression b) => Expr.And(a, b);
    public static Expression operator |(Expression a, Expression b) => Expr.Or(a, b);
    public static Expression operator !(Expression a) => Expr.Not(a);
}

public sealed class TrueExpression : Expression
{
    internal static readonly TrueExpression Instance = new();

    private TrueExpression() { }

    public override Operation Op => Operation.True;
    public override Expression Negate() => FalseExpression.Instance;
    public override string ToString() => "true";
}

public sealed class FalseExpression : Expression
{
    internal static readonly FalseExpression Instance = new();

    private FalseExpression() { }

    public override Operation Op => Operation.False;
    public override Expression Negate() => TrueExpression.Instance;
    public override string ToString() => "false";
}

public sealed class AndExpression(Expression left, Expression right) : Expression
{
    public Expression Left { get; } = left;
    public Expression Right { get; } = right;
    public override Operation Op => Operation.And;
    public override Expression Negate() => Expr.Or(Left.Negate(), Right.Negate());
    public override string ToString() => $"({Left} and {Right})";
}

public sealed class OrExpression(Expression left, Expression right) : Expression
{
    public Expression Left { get; } = left;
    public Expression Right { get; } = right;
    public override Operation Op => Operation.Or;
    public override Expression Negate() => Expr.And(Left.Negate(), Right.Negate());
    public override string ToString() => $"({Left} or {Right})";
}

public sealed class NotExpression(Expression child) : Expression
{
    public Expression Child { get; } = child;
    public override Operation Op => Operation.Not;
    public override Expression Negate() => Child;
    public override string ToString() => $"not({Child})";
}

/// <summary>A predicate over a single column.</summary>
public abstract class Predicate : Expression
{
    protected Predicate(Operation op, IReadOnlyList<object> literals)
    {
        Op = op;
        Literals = literals;
    }

    public override Operation Op { get; }
    public IReadOnlyList<object> Literals { get; }
    public object Literal => Literals[0];

    internal static Operation NegateOp(Operation op) => op switch
    {
        Operation.IsNull => Operation.NotNull,
        Operation.NotNull => Operation.IsNull,
        Operation.IsNaN => Operation.NotNaN,
        Operation.NotNaN => Operation.IsNaN,
        Operation.LessThan => Operation.GreaterThanOrEqual,
        Operation.LessThanOrEqual => Operation.GreaterThan,
        Operation.GreaterThan => Operation.LessThanOrEqual,
        Operation.GreaterThanOrEqual => Operation.LessThan,
        Operation.Equal => Operation.NotEqual,
        Operation.NotEqual => Operation.Equal,
        Operation.In => Operation.NotIn,
        Operation.NotIn => Operation.In,
        Operation.StartsWith => Operation.NotStartsWith,
        Operation.NotStartsWith => Operation.StartsWith,
        _ => throw new InvalidOperationException($"Not a predicate operation: {op}"),
    };

    internal static bool IsUnary(Operation op) => op is Operation.IsNull or Operation.NotNull or Operation.IsNaN or Operation.NotNaN;
    internal static bool IsSet(Operation op) => op is Operation.In or Operation.NotIn;

    protected string Describe(string term) => Op switch
    {
        Operation.IsNull => $"is_null({term})",
        Operation.NotNull => $"not_null({term})",
        Operation.IsNaN => $"is_nan({term})",
        Operation.NotNaN => $"not_nan({term})",
        Operation.LessThan => $"{term} < {Literal}",
        Operation.LessThanOrEqual => $"{term} <= {Literal}",
        Operation.GreaterThan => $"{term} > {Literal}",
        Operation.GreaterThanOrEqual => $"{term} >= {Literal}",
        Operation.Equal => $"{term} == {Literal}",
        Operation.NotEqual => $"{term} != {Literal}",
        Operation.In => $"{term} in ({string.Join(", ", Literals)})",
        Operation.NotIn => $"{term} not in ({string.Join(", ", Literals)})",
        Operation.StartsWith => $"{term} startsWith \"{Literal}\"",
        Operation.NotStartsWith => $"{term} notStartsWith \"{Literal}\"",
        _ => $"{Op}({term})",
    };
}

/// <summary>A predicate that references a column by name; bind it before evaluation.</summary>
public sealed class UnboundPredicate : Predicate
{
    public UnboundPredicate(Operation op, string column, IReadOnlyList<object> literals) : base(op, literals)
    {
        ArgumentException.ThrowIfNullOrEmpty(column);
        Column = column;
    }

    public string Column { get; }
    public override Expression Negate() => new UnboundPredicate(NegateOp(Op), Column, Literals);
    public override string ToString() => Describe(Column);
}

/// <summary>A predicate bound to a field id and type; literals are normalized to the field's type.</summary>
public sealed class BoundPredicate : Predicate
{
    public BoundPredicate(Operation op, NestedField field, IReadOnlyList<object> literals) : base(op, literals)
    {
        Field = field;
    }

    public NestedField Field { get; }
    public int FieldId => Field.Id;
    public IcebergType Type => Field.Type;
    public override Expression Negate() => new BoundPredicate(NegateOp(Op), Field, Literals);
    public override string ToString() => Describe($"ref(id={Field.Id}, name={Field.Name})");
}

/// <summary>Factory methods for building filter expressions.</summary>
public static class Expr
{
    public static Expression AlwaysTrue => TrueExpression.Instance;
    public static Expression AlwaysFalse => FalseExpression.Instance;

    public static Expression And(Expression left, Expression right)
    {
        if (left.Op == Operation.False || right.Op == Operation.False)
        {
            return AlwaysFalse;
        }

        if (left.Op == Operation.True)
        {
            return right;
        }

        return right.Op == Operation.True ? left : new AndExpression(left, right);
    }

    public static Expression And(Expression first, params Expression[] rest) => rest.Aggregate(first, And);

    public static Expression Or(Expression left, Expression right)
    {
        if (left.Op == Operation.True || right.Op == Operation.True)
        {
            return AlwaysTrue;
        }

        if (left.Op == Operation.False)
        {
            return right;
        }

        return right.Op == Operation.False ? left : new OrExpression(left, right);
    }

    public static Expression Or(Expression first, params Expression[] rest) => rest.Aggregate(first, Or);

    public static Expression Not(Expression child) => child.Op switch
    {
        Operation.True => AlwaysFalse,
        Operation.False => AlwaysTrue,
        Operation.Not => ((NotExpression)child).Child,
        _ => new NotExpression(child),
    };

    public static Expression IsNull(string column) => new UnboundPredicate(Operation.IsNull, column, []);
    public static Expression NotNull(string column) => new UnboundPredicate(Operation.NotNull, column, []);
    public static Expression IsNaN(string column) => new UnboundPredicate(Operation.IsNaN, column, []);
    public static Expression NotNaN(string column) => new UnboundPredicate(Operation.NotNaN, column, []);
    public static Expression LessThan(string column, object value) => Pred(Operation.LessThan, column, value);
    public static Expression LessThanOrEqual(string column, object value) => Pred(Operation.LessThanOrEqual, column, value);
    public static Expression GreaterThan(string column, object value) => Pred(Operation.GreaterThan, column, value);
    public static Expression GreaterThanOrEqual(string column, object value) => Pred(Operation.GreaterThanOrEqual, column, value);
    public static Expression Equal(string column, object value) => Pred(Operation.Equal, column, value);
    public static Expression NotEqual(string column, object value) => Pred(Operation.NotEqual, column, value);
    public static Expression StartsWith(string column, string prefix) => Pred(Operation.StartsWith, column, prefix);
    public static Expression NotStartsWith(string column, string prefix) => Pred(Operation.NotStartsWith, column, prefix);

    public static Expression In(string column, params object[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        return values.Length == 0 ? AlwaysFalse : new UnboundPredicate(Operation.In, column, values);
    }

    public static Expression NotIn(string column, params object[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        return values.Length == 0 ? AlwaysTrue : new UnboundPredicate(Operation.NotIn, column, values);
    }

    private static UnboundPredicate Pred(Operation op, string column, object value)
    {
        ArgumentNullException.ThrowIfNull(value, nameof(value));
        return new UnboundPredicate(op, column, [value]);
    }

    /// <summary>Removes NOT nodes by pushing negation down to the predicates.</summary>
    public static Expression RewriteNot(Expression expr) => expr switch
    {
        NotExpression n => RewriteNot(n.Child.Negate()),
        AndExpression a => And(RewriteNot(a.Left), RewriteNot(a.Right)),
        OrExpression o => Or(RewriteNot(o.Left), RewriteNot(o.Right)),
        _ => expr,
    };
}

/// <summary>Resolves column names to field ids and converts literals to the columns' types.</summary>
public static class Binder
{
    public static Expression Bind(Schema schema, Expression expr, bool caseSensitive = true)
    {
        switch (expr)
        {
            case TrueExpression or FalseExpression:
                return expr;
            case AndExpression a:
                return Expr.And(Bind(schema, a.Left, caseSensitive), Bind(schema, a.Right, caseSensitive));
            case OrExpression o:
                return Expr.Or(Bind(schema, o.Left, caseSensitive), Bind(schema, o.Right, caseSensitive));
            case NotExpression n:
                return Expr.Not(Bind(schema, n.Child, caseSensitive));
            case BoundPredicate:
                return expr;
            case UnboundPredicate p:
            {
                var field = schema.FindField(p.Column, caseSensitive)
                    ?? throw new ValidationException($"Cannot find field '{p.Column}' in schema {schema.SchemaId}");
                return BindPredicate(schema, field, p);
            }

            default:
                throw new NotSupportedException($"Cannot bind {expr}");
        }
    }

    private static Expression BindPredicate(Schema schema, NestedField field, UnboundPredicate p)
    {
        ValidationException.Check(field.Type.IsPrimitive, $"Cannot filter on nested column '{p.Column}' of type {field.Type}");

        if (Predicate.IsUnary(p.Op))
        {
            var isFloating = field.Type.TypeId is TypeId.Float or TypeId.Double;
            // A required field is still null when a struct that contains it is null.
            var neverNull = !schema.MayBeNull(field.Id);
            return p.Op switch
            {
                Operation.IsNull when neverNull => Expr.AlwaysFalse,
                Operation.NotNull when neverNull => Expr.AlwaysTrue,
                Operation.IsNaN when !isFloating => Expr.AlwaysFalse,
                Operation.NotNaN when !isFloating => Expr.AlwaysTrue,
                _ => new BoundPredicate(p.Op, field, []),
            };
        }

        if (p.Op is Operation.StartsWith or Operation.NotStartsWith)
        {
            ValidationException.Check(field.Type.TypeId == TypeId.String, $"startsWith requires a string column, '{p.Column}' is {field.Type}");
        }

        var literals = p.Literals.Select(l => Values.Normalize(field.Type, l)).ToList();

        // NaN is unordered, so no comparison with it can be answered from values or bounds.
        ValidationException.Check(!literals.Any(l => l is double d && double.IsNaN(d) || l is float f && float.IsNaN(f)),
            $"Cannot compare '{p.Column}' with NaN: use IsNaN or NotNaN");
        if (Predicate.IsSet(p.Op))
        {
            literals = literals.Distinct(new ValueComparer(field.Type)).ToList();
            if (literals.Count == 1)
            {
                return new BoundPredicate(p.Op == Operation.In ? Operation.Equal : Operation.NotEqual, field, literals);
            }
        }

        return new BoundPredicate(p.Op, field, literals);
    }

    private sealed class ValueComparer(IcebergType type) : IEqualityComparer<object>
    {
        public new bool Equals(object? x, object? y) => x is not null && y is not null && Values.Compare(type, x, y) == 0;
        public int GetHashCode(object obj) => obj is byte[] b ? Convert.ToHexString(b).GetHashCode(StringComparison.Ordinal) : obj.GetHashCode();
    }
}
