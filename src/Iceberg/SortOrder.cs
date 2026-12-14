using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Json;
using Iceberg.Transforms;

namespace Iceberg;

public enum SortDirection
{
    Asc,
    Desc,
}

public enum NullOrder
{
    NullsFirst,
    NullsLast,
}

public sealed record SortField(int SourceId, Transform Transform, SortDirection Direction, NullOrder NullOrder)
{
    /// <summary>All source ids; more than one only for v3 multi-argument transforms.</summary>
    public IReadOnlyList<int> SourceIds { get; init; } = [SourceId];

    public bool Equals(SortField? other) =>
        other is not null && SourceId == other.SourceId && Transform.Equals(other.Transform) && Direction == other.Direction
        && NullOrder == other.NullOrder && SourceIds.SequenceEqual(other.SourceIds);

    public override int GetHashCode() => HashCode.Combine(SourceId, Transform, Direction, NullOrder);

    public override string ToString() =>
        $"{Transform}({SourceId}) {(Direction == SortDirection.Asc ? "asc" : "desc")} {(NullOrder == NullOrder.NullsFirst ? "nulls-first" : "nulls-last")}";
}

/// <summary>The order rows are expected to be sorted in within data files.</summary>
public sealed class SortOrder
{
    public const int UnsortedOrderId = 0;

    public SortOrder(int orderId, IEnumerable<SortField> fields)
    {
        OrderId = orderId;
        Fields = fields.ToArray();
        ValidationException.Check(orderId != UnsortedOrderId || Fields.Count == 0, "Sort order id 0 is reserved for the unsorted order");
    }

    public static SortOrder Unsorted { get; } = new(UnsortedOrderId, []);

    public int OrderId { get; }
    public IReadOnlyList<SortField> Fields { get; }
    public bool IsUnsorted => Fields.Count == 0;

    public override string ToString() => IsUnsorted ? "[]" : $"[{string.Join(", ", Fields)}]";

    public static SortOrder FromJson(JsonNode? node)
    {
        var obj = JsonUtil.AsObject(node, "sort order");
        var fields = JsonUtil.GetArrayOrNull(obj, "fields") ?? [];
        return new SortOrder(JsonUtil.GetInt(obj, "order-id", "sort order"), fields.Select(n =>
        {
            var f = JsonUtil.AsObject(n, "sort field");
            var sourceIds = JsonUtil.GetArrayOrNull(f, "source-ids")?.Select(x => JsonUtil.ToInt(x, "source-ids")).ToList();
            var sourceId = JsonUtil.GetIntOrNull(f, "source-id") ?? sourceIds?.FirstOrDefault()
                ?? throw new ValidationException("invalid metadata: sort field is missing source-id");
            var direction = JsonUtil.GetString(f, "direction", "sort field").ToLowerInvariant() switch
            {
                "asc" => SortDirection.Asc,
                "desc" => SortDirection.Desc,
                var d => throw new ValidationException($"Invalid sort direction: {d}"),
            };
            var nullOrder = JsonUtil.GetString(f, "null-order", "sort field").ToLowerInvariant() switch
            {
                "nulls-first" => NullOrder.NullsFirst,
                "nulls-last" => NullOrder.NullsLast,
                var o => throw new ValidationException($"Invalid null order: {o}"),
            };
            return new SortField(sourceId, Transform.Parse(JsonUtil.GetString(f, "transform", "sort field")), direction, nullOrder)
            {
                SourceIds = sourceIds ?? [sourceId],
            };
        }));
    }

    public void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        w.WriteNumber("order-id", OrderId);
        w.WriteStartArray("fields");
        foreach (var f in Fields)
        {
            w.WriteStartObject();
            w.WriteString("transform", f.Transform.ToString());
            if (f.SourceIds.Count > 1)
            {
                w.WriteStartArray("source-ids");
                foreach (var id in f.SourceIds)
                {
                    w.WriteNumberValue(id);
                }

                w.WriteEndArray();
            }
            else
            {
                w.WriteNumber("source-id", f.SourceId);
            }

            w.WriteString("direction", f.Direction == SortDirection.Asc ? "asc" : "desc");
            w.WriteString("null-order", f.NullOrder == NullOrder.NullsFirst ? "nulls-first" : "nulls-last");
            w.WriteEndObject();
        }

        w.WriteEndArray();
        w.WriteEndObject();
    }
}
