using Iceberg.Expressions;
using Iceberg.Manifests;
using Iceberg.Transforms;
using Iceberg.Types;

namespace Iceberg.Tests;

public class ExpressionTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "name", IcebergTypes.String),
        NestedField.Optional(3, "ts", IcebergTypes.Timestamp),
        NestedField.Optional(4, "score", IcebergTypes.Double),
        NestedField.Optional(5, "n", IcebergTypes.Int),
        NestedField.Optional(6, "tags", new ListType(7, IcebergTypes.String, false)));

    private static BoundPredicate BindPred(Expression e) => Assert.IsType<BoundPredicate>(Binder.Bind(Schema, e));

    [Fact]
    public void Binding_resolves_fields_and_converts_literals()
    {
        var p = BindPred(Expr.Equal("id", 5));
        Assert.Equal(1, p.FieldId);
        Assert.IsType<long>(p.Literal);

        var ts = BindPred(Expr.LessThan("ts", new DateTime(2024, 1, 2, 0, 0, 0, DateTimeKind.Utc)));
        Assert.Equal(1704153600000000L, ts.Literal);
        Assert.Equal(1704153600000000L, BindPred(Expr.LessThan("ts", "2024-01-02T00:00:00")).Literal);

        Assert.Equal(2, Assert.IsType<BoundPredicate>(Binder.Bind(Schema, Expr.Equal("NAME", "x"), caseSensitive: false)).FieldId);
        Assert.Throws<ValidationException>(() => Binder.Bind(Schema, Expr.Equal("NAME", "x")));
        Assert.Throws<ValidationException>(() => Binder.Bind(Schema, Expr.Equal("tags", "x")));
        Assert.Throws<ValidationException>(() => Binder.Bind(Schema, Expr.StartsWith("id", "1")));
    }

    [Fact]
    public void Binding_simplifies_trivial_predicates()
    {
        Assert.Same(Expr.AlwaysFalse, Binder.Bind(Schema, Expr.IsNull("id")));
        Assert.Same(Expr.AlwaysTrue, Binder.Bind(Schema, Expr.NotNull("id")));
        Assert.Same(Expr.AlwaysFalse, Binder.Bind(Schema, Expr.IsNaN("name")));
        Assert.Equal(Operation.IsNaN, Binder.Bind(Schema, Expr.IsNaN("score")).Op);

        var single = BindPred(Expr.In("id", 3, 3L));
        Assert.Equal(Operation.Equal, single.Op);
        Assert.Same(Expr.AlwaysFalse, Expr.In("id"));
        Assert.Same(Expr.AlwaysTrue, Expr.Or(Expr.Equal("id", 1), Expr.AlwaysTrue));
    }

    [Fact]
    public void Null_checks_fold_only_when_no_enclosing_struct_can_be_null()
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "opt", new StructType(NestedField.Required(3, "x", IcebergTypes.Int))),
            NestedField.Required(4, "req", new StructType(NestedField.Required(5, "y", IcebergTypes.Int))));

        // A required field is null whenever an optional struct around it is null.
        Assert.Equal(Operation.IsNull, Binder.Bind(schema, Expr.IsNull("opt.x")).Op);
        Assert.Equal(Operation.NotNull, Binder.Bind(schema, Expr.NotNull("opt.x")).Op);
        Assert.Same(Expr.AlwaysFalse, Binder.Bind(schema, Expr.IsNull("req.y")));
        Assert.Same(Expr.AlwaysTrue, Binder.Bind(schema, Expr.NotNull("req.y")));

        // Counts for a nested field never prove that every row matches.
        var file = new DataFile
        {
            FilePath = "f.parquet", FileFormat = "PARQUET", SpecId = 0, Partition = PartitionData.Empty,
            RecordCount = 10, FileSizeInBytes = 1024,
            ValueCounts = new Dictionary<int, long> { [3] = 10, [5] = 10 },
            NullValueCounts = new Dictionary<int, long> { [3] = 0, [5] = 0 },
        };
        Assert.False(StrictMetricsEvaluator.AllRowsMatch(Binder.Bind(schema, Expr.NotNull("opt.x")), schema, file));
    }

    [Fact]
    public void Strict_metrics_follow_row_filter_null_semantics()
    {
        bool All(Expression e, DataFile f) => StrictMetricsEvaluator.AllRowsMatch(Binder.Bind(Schema, e), Schema, f);
        bool MightSql(Expression e, DataFile f) =>
            InclusiveMetricsEvaluator.MightMatch(Binder.Bind(Schema, e), Schema, f, nullsMatchNegations: false);

        // name is "abc".."abz" with no nulls: every row differs from "zzz".
        var noNulls = FileWithStats();
        Assert.True(All(Expr.NotEqual("name", "zzz"), noNulls));
        Assert.True(All(Expr.NotIn("name", "zzz", "aaa"), noNulls));
        Assert.False(All(Expr.NotEqual("name", "abc"), noNulls));

        // A null row matches neither a comparison nor its negation, exactly as Evaluator.Matches decides.
        var someNulls = FileWithStats(nullCount: 1);
        Assert.False(All(Expr.NotEqual("name", "zzz"), someNulls));
        Assert.False(All(Expr.NotIn("name", "zzz", "aaa"), someNulls));
        Assert.True(MightSql(Expr.NotEqual("name", "zzz"), someNulls));

        var allNull = FileWithStats(nullCount: 100);
        Assert.False(All(Expr.NotEqual("name", "zzz"), allNull));
        Assert.False(All(Expr.NotIn("name", "zzz"), allNull));
        Assert.False(All(Expr.NotStartsWith("name", "z"), allNull));
        Assert.True(All(Expr.IsNull("name"), allNull));
        Assert.False(MightSql(Expr.NotEqual("name", "zzz"), allNull));
        Assert.False(MightSql(Expr.NotStartsWith("name", "z"), allNull));

        // Scan planning keeps such files: it may only skip a file when no reader could want it.
        Assert.True(Might(Expr.NotEqual("name", "zzz"), allNull));
        Assert.False(Evaluator.Matches(Binder.Bind(Schema, Expr.NotEqual("name", "zzz")), _ => null));
    }

    [Fact]
    public void RewriteNot_pushes_negation_into_predicates()
    {
        var expr = Expr.Not(Expr.And(Expr.LessThan("id", 5), Expr.Equal("name", "a")));
        var rewritten = Assert.IsType<OrExpression>(Expr.RewriteNot(expr));

        Assert.Equal(Operation.GreaterThanOrEqual, rewritten.Left.Op);
        Assert.Equal(Operation.NotEqual, rewritten.Right.Op);
        Assert.Same(Expr.AlwaysTrue, Expr.Not(Expr.AlwaysFalse));
    }

    [Fact]
    public void Evaluator_applies_comparisons_and_null_semantics()
    {
        var values = new Dictionary<int, object?> { [1] = 10L, [2] = "iceberg", [4] = double.NaN, [5] = null };
        bool Eval(Expression e) => Evaluator.Evaluate(Binder.Bind(Schema, e), id => values.GetValueOrDefault(id));

        Assert.True(Eval(Expr.GreaterThan("id", 9)));
        Assert.False(Eval(Expr.GreaterThan("id", 10)));
        Assert.True(Eval(Expr.In("id", 1, 10)));
        Assert.True(Eval(Expr.StartsWith("name", "ice")));
        Assert.True(Eval(Expr.IsNaN("score")));
        Assert.True(Eval(Expr.IsNull("n")));
        Assert.False(Eval(Expr.Equal("n", 1)));
        Assert.True(Eval(Expr.Not(Expr.Equal("id", 3)) & Expr.NotNull("name")));
    }

    [Fact]
    public void NaN_satisfies_no_comparison_in_row_filters()
    {
        var values = new Dictionary<int, object?> { [1] = 10L, [4] = double.NaN };
        bool Matches(Expression e) => Evaluator.Matches(Binder.Bind(Schema, e), id => values.GetValueOrDefault(id));

        Expression[] comparisons =
        [
            Expr.LessThan("score", 5.0), Expr.LessThanOrEqual("score", 5.0), Expr.GreaterThan("score", 5.0),
            Expr.GreaterThanOrEqual("score", 5.0), Expr.Equal("score", 5.0), Expr.In("score", 5.0, 6.0),
        ];
        Assert.All(comparisons, e => Assert.False(Matches(e)));
        Assert.All(comparisons, e => Assert.False(Evaluator.Evaluate(Binder.Bind(Schema, e), id => values.GetValueOrDefault(id))));

        Assert.True(Matches(Expr.NotEqual("score", 5.0)));
        Assert.True(Matches(Expr.NotIn("score", 5.0, 6.0)));
        Assert.True(Matches(Expr.IsNaN("score")));

        // NOT is pushed into the predicate, as scan planning does, so it cannot bring NaN rows back.
        Assert.False(Matches(Expr.Not(Expr.LessThan("score", 5.0))));
        Assert.True(Matches(Expr.Not(Expr.Equal("score", 5.0))));
        Assert.True(Matches(Expr.Not(Expr.LessThan("id", 5))));

        Assert.Throws<ValidationException>(() => Binder.Bind(Schema, Expr.Equal("score", double.NaN)));
        Assert.Throws<ValidationException>(() => Binder.Bind(Schema, Expr.GreaterThan("score", float.NaN)));
        Assert.Throws<ValidationException>(() => Binder.Bind(Schema, Expr.In("score", 1.0, double.NaN)));
    }

    // ---- inclusive projection ----

    private static PartitionSpec SpecWith(params (int Source, string Name, Transform T)[] fields) =>
        new(0, fields.Select((f, i) => new PartitionField(f.Source, 1000 + i, f.Name, f.T)));

    private static BoundPredicate ProjectOne(Expression filter, PartitionSpec spec) =>
        Assert.IsType<BoundPredicate>(Projection.Inclusive(Binder.Bind(Schema, filter), spec, spec.PartitionType(Schema)));

    [Fact]
    public void Identity_projection_keeps_the_predicate()
    {
        var p = ProjectOne(Expr.NotEqual("name", "a"), SpecWith((2, "name", Transform.Identity)));
        Assert.Equal((Operation.NotEqual, 1000, "a"), (p.Op, p.FieldId, (string)p.Literal));
    }

    [Fact]
    public void Bucket_projection_supports_equality_only()
    {
        var spec = SpecWith((1, "id_bucket", Transform.Bucket(16)));
        var eq = ProjectOne(Expr.Equal("id", 34L), spec);
        Assert.Equal(3, eq.Literal); // bucket[16](34) per PyIceberg

        var proj = Projection.Inclusive(Binder.Bind(Schema, Expr.LessThan("id", 34L)), spec, spec.PartitionType(Schema));
        Assert.Same(Expr.AlwaysTrue, proj);
    }

    [Fact]
    public void Truncate_projection_adjusts_strict_bounds()
    {
        var spec = SpecWith((5, "n_trunc", Transform.Truncate(10)));
        var lt = ProjectOne(Expr.LessThan("n", 10), spec);
        Assert.Equal((Operation.LessThanOrEqual, 0), (lt.Op, (int)lt.Literal));
        var gt = ProjectOne(Expr.GreaterThan("n", 9), spec);
        Assert.Equal((Operation.GreaterThanOrEqual, 10), (gt.Op, (int)gt.Literal));

        var strSpec = SpecWith((2, "name_trunc", Transform.Truncate(3)));
        var shortPrefix = ProjectOne(Expr.StartsWith("name", "ic"), strSpec);
        Assert.Equal((Operation.StartsWith, "ic"), (shortPrefix.Op, (string)shortPrefix.Literal));
        var longPrefix = ProjectOne(Expr.StartsWith("name", "iceberg"), strSpec);
        Assert.Equal((Operation.Equal, "ice"), (longPrefix.Op, (string)longPrefix.Literal));
    }

    [Fact]
    public void Day_projection_converts_timestamp_bounds_to_days()
    {
        var spec = SpecWith((3, "ts_day", Transform.Day));
        var midnight = "2024-01-02T00:00:00";

        var lt = ProjectOne(Expr.LessThan("ts", midnight), spec);
        Assert.Equal((Operation.LessThanOrEqual, Values.DaysFromDate(new DateOnly(2024, 1, 1))), (lt.Op, (int)lt.Literal));

        var gte = ProjectOne(Expr.GreaterThanOrEqual("ts", midnight), spec);
        Assert.Equal((Operation.GreaterThanOrEqual, Values.DaysFromDate(new DateOnly(2024, 1, 2))), (gte.Op, (int)gte.Literal));
    }

    [Fact]
    public void Projection_combines_multiple_fields_for_the_same_source()
    {
        var spec = SpecWith((3, "ts_day", Transform.Day), (3, "ts_hour", Transform.Hour));
        var projected = Projection.Inclusive(Binder.Bind(Schema, Expr.Equal("ts", 0L)), spec, spec.PartitionType(Schema));
        Assert.IsType<AndExpression>(projected);
    }

    // ---- metrics-based pruning ----

    private static DataFile FileWithStats(long? nullCount = 0, long valueCount = 100, string lower = "abc", string upper = "abz") => new()
    {
        FilePath = "f.parquet",
        FileFormat = "PARQUET",
        SpecId = 0,
        Partition = PartitionData.Empty,
        RecordCount = valueCount,
        FileSizeInBytes = 1024,
        ValueCounts = new Dictionary<int, long> { [1] = valueCount, [2] = valueCount, [7] = 500 },
        NullValueCounts = nullCount is null ? null : new Dictionary<int, long> { [1] = 0, [2] = nullCount.Value, [7] = 0 },
        LowerBounds = new Dictionary<int, byte[]>
        {
            [1] = Conversions.ToBytes(IcebergTypes.Long, 1L),
            [2] = Conversions.ToBytes(IcebergTypes.String, lower),
            [7] = Conversions.ToBytes(IcebergTypes.String, "zzz"),
        },
        UpperBounds = new Dictionary<int, byte[]>
        {
            [1] = Conversions.ToBytes(IcebergTypes.Long, 100L),
            [2] = Conversions.ToBytes(IcebergTypes.String, upper),
        },
    };

    private static bool Might(Expression e, DataFile f) => InclusiveMetricsEvaluator.MightMatch(Binder.Bind(Schema, e), Schema, f);

    [Fact]
    public void Metrics_prune_on_bounds()
    {
        var f = FileWithStats();
        Assert.True(Might(Expr.Equal("id", 50L), f));
        Assert.False(Might(Expr.Equal("id", 200L), f));
        Assert.False(Might(Expr.LessThan("id", 1L), f));
        Assert.True(Might(Expr.LessThanOrEqual("id", 1L), f));
        Assert.False(Might(Expr.GreaterThan("id", 100L), f));
        Assert.True(Might(Expr.GreaterThanOrEqual("id", 100L), f));
        Assert.False(Might(Expr.In("id", 0L, 101L), f));
        Assert.True(Might(Expr.NotEqual("id", 50L), f));
        Assert.True(Might(Expr.Not(Expr.Equal("id", 200L)), f));
        Assert.False(Might(Expr.Not(Expr.LessThanOrEqual("id", 100L)), f));
    }

    [Fact]
    public void Metrics_prune_string_prefixes_and_nulls()
    {
        var f = FileWithStats();
        Assert.True(Might(Expr.StartsWith("name", "abd"), f));
        Assert.True(Might(Expr.StartsWith("name", "ab"), f));
        Assert.False(Might(Expr.StartsWith("name", "ac"), f));
        Assert.False(Might(Expr.StartsWith("name", "aa"), f));

        Assert.False(Might(Expr.IsNull("name"), f));
        Assert.True(Might(Expr.IsNull("name"), FileWithStats(nullCount: null)));

        var allNull = FileWithStats(nullCount: 100);
        Assert.False(Might(Expr.NotNull("name"), allNull));
        Assert.False(Might(Expr.Equal("name", "abc"), allNull));
    }

    [Fact]
    public void Metrics_never_prune_on_list_elements_and_always_prune_empty_files()
    {
        // Element bounds describe list items, not rows; the evaluator consults this index to skip them.
        Assert.True(Schema.IsInRepeatedField(7));
        Assert.False(Schema.IsInRepeatedField(2));

        var empty = new DataFile
        {
            FilePath = "e.parquet", FileFormat = "PARQUET", SpecId = 0, Partition = PartitionData.Empty,
            RecordCount = 0, FileSizeInBytes = 10,
        };
        Assert.False(Might(Expr.AlwaysTrue, empty));
    }

    [Fact]
    public void Manifest_summaries_prune_partitions()
    {
        var spec = SpecWith((2, "name", Transform.Identity));
        var manifest = new ManifestFile
        {
            ManifestPath = "m.avro",
            PartitionSpecId = 0,
            Partitions = [new PartitionFieldSummary(false, null, "b"u8.ToArray(), "d"u8.ToArray())],
        };

        bool Might(Expression e) =>
            ManifestEvaluator.MightMatch(Projection.Inclusive(Binder.Bind(Schema, e), spec, spec.PartitionType(Schema)), spec, manifest);

        Assert.True(Might(Expr.Equal("name", "c")));
        Assert.False(Might(Expr.Equal("name", "a")));
        Assert.False(Might(Expr.IsNull("name")));
        Assert.True(Might(Expr.NotNull("name")));
        Assert.False(Might(Expr.GreaterThan("name", "d")));
        Assert.True(Might(Expr.Equal("id", 5L))); // not a partition column: can't prune
    }
}
