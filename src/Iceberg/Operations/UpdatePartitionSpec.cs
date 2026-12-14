using Iceberg.Transforms;
using Iceberg.Updates;

namespace Iceberg.Operations;

/// <summary>
/// Partition evolution (spec "Partition Evolution"). In v1 a removed field is replaced by a <c>void</c>
/// transform (field ids are positional); in v2+ it is dropped. Re-adding a field that existed in an
/// older spec reuses its field id.
/// </summary>
public sealed class UpdatePartitionSpec : PendingUpdate
{
    private readonly List<(string Column, Transform Transform, string? Name)> _adds = [];
    private readonly List<string> _removesByName = [];
    private readonly List<(string Column, Transform Transform)> _removesByTerm = [];
    private readonly Dictionary<string, string> _renames = new(StringComparer.Ordinal);
    private readonly int _baseSpecId;
    private readonly int _baseSchemaId;
    private bool _caseSensitive = true;
    private bool _setAsDefault = true;

    internal UpdatePartitionSpec(Transaction t) : base(t)
    {
        _baseSpecId = t.Current.DefaultSpecId;
        _baseSchemaId = t.Current.CurrentSchemaId;
    }

    public UpdatePartitionSpec CaseSensitive(bool value)
    {
        _caseSensitive = value;
        return this;
    }

    public UpdatePartitionSpec AddField(string column) => AddField(column, Transform.Identity);

    public UpdatePartitionSpec AddField(string column, Transform transform, string? name = null)
    {
        _adds.Add((column, transform, name));
        return this;
    }

    public UpdatePartitionSpec RemoveField(string name)
    {
        _removesByName.Add(name);
        return this;
    }

    public UpdatePartitionSpec RemoveField(string column, Transform transform)
    {
        _removesByTerm.Add((column, transform));
        return this;
    }

    public UpdatePartitionSpec RenameField(string name, string newName)
    {
        _renames[name] = newName;
        return this;
    }

    /// <summary>Adds the new spec without making it the default.</summary>
    public UpdatePartitionSpec AddNonDefaultSpec()
    {
        _setAsDefault = false;
        return this;
    }

    public static string DefaultName(string column, Transform transform) => transform switch
    {
        IdentityTransform => column,
        BucketTransform b => $"{column}_bucket_{b.NumBuckets}",
        TruncateTransform t => $"{column}_trunc_{t.Width}",
        TimeTransform tt => $"{column}_{tt.Unit.ToString().ToLowerInvariant()}",
        VoidTransform => $"{column}_null",
        _ => $"{column}_{transform}",
    };

    /// <summary>The evolved spec (spec id is assigned on commit).</summary>
    public PartitionSpec Apply(TableMetadata metadata)
    {
        var schema = metadata.CurrentSchema;
        var current = metadata.Spec;
        var fields = current.Fields.ToList();
        int SourceId(string column) => schema.FindFieldId(column, _caseSensitive) ?? throw new ValidationException($"Cannot find source column: {column}");

        var toRemove = new HashSet<int>();
        foreach (var name in _removesByName)
        {
            var f = fields.FirstOrDefault(x => x.Name == name) ?? throw new ValidationException($"Cannot find partition field to remove: {name}");
            toRemove.Add(f.FieldId);
        }

        foreach (var (column, transform) in _removesByTerm)
        {
            var sourceId = SourceId(column);
            var f = fields.FirstOrDefault(x => x.SourceId == sourceId && x.Transform.Equals(transform))
                ?? throw new ValidationException($"Cannot find partition field to remove: {transform}({column})");
            toRemove.Add(f.FieldId);
        }

        var result = new List<PartitionField>();
        foreach (var f in fields)
        {
            if (toRemove.Contains(f.FieldId))
            {
                if (metadata.FormatVersion == 1)
                {
                    // v1 field ids are positional, so keep the slot with a void transform.
                    result.Add(f with { Transform = Transform.Void, Name = f.Name });
                }

                continue;
            }

            result.Add(_renames.TryGetValue(f.Name, out var newName) ? f with { Name = newName } : f);
        }

        foreach (var rename in _renames.Keys)
        {
            ValidationException.Check(fields.Any(f => f.Name == rename), $"Cannot find partition field to rename: {rename}");
        }

        var lastId = metadata.LastPartitionId;
        var historical = metadata.PartitionSpecs.SelectMany(s => s.Fields).ToList();
        foreach (var (column, transform, name) in _adds)
        {
            var sourceId = SourceId(column);
            var type = schema.FindType(sourceId)!;
            ValidationException.Check(transform.CanTransform(type), $"Invalid transform {transform} for {column} ({type})");
            ValidationException.Check(!result.Any(f => f.SourceId == sourceId && f.Transform.Equals(transform) && !toRemove.Contains(f.FieldId)),
                $"Cannot add duplicate partition field {transform}({column})");

            var fieldName = name ?? DefaultName(schema.FindColumnName(sourceId)!, transform);
            int fieldId;
            if (metadata.FormatVersion == 1)
            {
                fieldId = PartitionSpec.PartitionDataIdStart + result.Count;
                lastId = Math.Max(lastId, fieldId);
            }
            else
            {
                // Reuse the id of an identical field from an older spec, so stats and partition values line up.
                var reused = historical.FirstOrDefault(f => f.SourceId == sourceId && f.Transform.Equals(transform) && result.All(r => r.FieldId != f.FieldId));
                fieldId = reused?.FieldId ?? ++lastId;
            }

            result.Add(new PartitionField(sourceId, fieldId, fieldName, transform));
        }

        var names = result.Select(f => f.Name).ToList();
        ValidationException.Check(names.Distinct(StringComparer.Ordinal).Count() == names.Count, "Duplicate partition field names");
        foreach (var f in result.Where(f => f.Transform is not IdentityTransform && f.Transform is not VoidTransform))
        {
            var conflict = schema.FindField(f.Name, _caseSensitive);
            ValidationException.Check(conflict is null || conflict.Id == f.SourceId,
                $"Cannot create partition field {f.Name}: conflicts with a schema column");
        }

        return new PartitionSpec(0, result);
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        ValidationException.Check(metadata.DefaultSpecId == _baseSpecId,
            "Cannot commit partition spec update: the default spec changed concurrently");
        ValidationException.Check(metadata.CurrentSchemaId == _baseSchemaId,
            "Cannot commit partition spec update: the table schema changed concurrently");
        var spec = Apply(metadata);
        var b = Builder(metadata).AddPartitionSpec(spec);
        if (_setAsDefault)
        {
            b.SetDefaultPartitionSpec(TableMetadataBuilder.LastAddedId);
        }

        return b.Build();
    }
}
