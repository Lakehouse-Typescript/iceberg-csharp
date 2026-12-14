using System.Text.Json;
using System.Text.Json.Nodes;
using Iceberg.Json;
using Iceberg.Transforms;
using Iceberg.Types;

namespace Iceberg;

/// <summary>One field of a partition spec: a transform applied to a source column.</summary>
public sealed record PartitionField(int SourceId, int FieldId, string Name, Transform Transform)
{
    /// <summary>All source ids; more than one only for v3 multi-argument transforms.</summary>
    public IReadOnlyList<int> SourceIds { get; init; } = [SourceId];

    public bool Equals(PartitionField? other) =>
        other is not null && SourceId == other.SourceId && FieldId == other.FieldId && Name == other.Name
        && Transform.Equals(other.Transform) && SourceIds.SequenceEqual(other.SourceIds);

    public override int GetHashCode() => HashCode.Combine(SourceId, FieldId, Name, Transform);

    public override string ToString() => $"{FieldId}: {Name}: {Transform}({SourceId})";
}

/// <summary>How a table's rows are grouped into partitions.</summary>
public sealed class PartitionSpec
{
    public const int PartitionDataIdStart = 1000;

    public PartitionSpec(int specId, IEnumerable<PartitionField> fields)
    {
        SpecId = specId;
        Fields = fields.ToArray();
    }

    public static PartitionSpec Unpartitioned { get; } = new(0, []);

    public int SpecId { get; }
    public IReadOnlyList<PartitionField> Fields { get; }

    public bool IsUnpartitioned => Fields.All(f => f.Transform.IsVoid);
    public bool IsPartitioned => !IsUnpartitioned;

    public int LastAssignedFieldId => Fields.Count == 0 ? PartitionDataIdStart - 1 : Fields.Max(f => f.FieldId);

    public IEnumerable<PartitionField> FieldsBySourceId(int sourceId) => Fields.Where(f => f.SourceId == sourceId);

    /// <summary>The struct type of partition tuples, derived from the source schema.</summary>
    public StructType PartitionType(Schema schema) => new(Fields.Select(f =>
    {
        var source = schema.FindType(f.SourceId);
        var resultType = source is null ? IcebergTypes.Unknown : f.Transform.ResultType(source);
        return NestedField.Optional(f.FieldId, f.Name, resultType);
    }));

    /// <summary>Checks that every field references a column in <paramref name="schema"/> its transform supports.</summary>
    public void Validate(Schema schema)
    {
        foreach (var f in Fields)
        {
            var source = schema.FindType(f.SourceId)
                ?? throw new ValidationException($"Cannot find source column {f.SourceId} for partition field {f.Name}");
            ValidationException.Check(f.Transform is UnknownTransform || f.Transform.CanTransform(source),
                $"Invalid source type {source} for transform {f.Transform} in partition field {f.Name}");
        }
    }

    public bool CompatibleWith(PartitionSpec other) =>
        Fields.Count == other.Fields.Count
        && Fields.Zip(other.Fields).All(p => p.First.SourceId == p.Second.SourceId && p.First.Name == p.Second.Name && p.First.Transform.Equals(p.Second.Transform));

    public override string ToString() => Fields.Count == 0 ? "[]" : $"[\n{string.Join("\n", Fields.Select(f => "  " + f))}\n]";

    // ---- JSON ----

    public static PartitionSpec FromJson(JsonNode? node)
    {
        var obj = JsonUtil.AsObject(node, "partition spec");
        var fields = JsonUtil.GetArrayOrNull(obj, "fields") ?? throw new ValidationException("invalid metadata: partition spec is missing fields");
        return new PartitionSpec(JsonUtil.GetInt(obj, "spec-id", "partition spec"), ParseFields(fields));
    }

    /// <summary>Parses a spec's field list; v1 specs may omit field ids, which are then assigned from 1000.</summary>
    internal static List<PartitionField> ParseFields(JsonArray fields)
    {
        var result = new List<PartitionField>();
        var nextId = PartitionDataIdStart;
        foreach (var n in fields)
        {
            var f = JsonUtil.AsObject(n, "partition field");
            var sourceIds = JsonUtil.GetArrayOrNull(f, "source-ids")?.Select(x => JsonUtil.ToInt(x, "source-ids")).ToList();
            var sourceId = JsonUtil.GetIntOrNull(f, "source-id") ?? sourceIds?.FirstOrDefault()
                ?? throw new ValidationException("invalid metadata: partition field is missing source-id");
            var fieldId = JsonUtil.GetIntOrNull(f, "field-id") ?? nextId;
            nextId = fieldId + 1;
            result.Add(new PartitionField(sourceId, fieldId, JsonUtil.GetString(f, "name", "partition field"),
                Transform.Parse(JsonUtil.GetString(f, "transform", "partition field")))
            {
                SourceIds = sourceIds ?? [sourceId],
            });
        }

        return result;
    }

    public void WriteJson(Utf8JsonWriter w)
    {
        w.WriteStartObject();
        w.WriteNumber("spec-id", SpecId);
        WriteFields(w, "fields");
        w.WriteEndObject();
    }

    internal void WriteFields(Utf8JsonWriter w, string? propertyName)
    {
        if (propertyName is null)
        {
            w.WriteStartArray();
        }
        else
        {
            w.WriteStartArray(propertyName);
        }

        foreach (var f in Fields)
        {
            w.WriteStartObject();
            w.WriteString("name", f.Name);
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

            w.WriteNumber("field-id", f.FieldId);
            w.WriteEndObject();
        }

        w.WriteEndArray();
    }
}
