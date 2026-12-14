using System.Globalization;
using Iceberg.Transforms;
using Iceberg.Types;

namespace Iceberg.Updates;

/// <summary>A single change to table metadata (mirrors the REST catalog spec's update actions).</summary>
public abstract record MetadataUpdate
{
    public abstract void Apply(TableMetadataBuilder builder);
}

public sealed record AssignUuid(Guid Uuid) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.AssignUuid(Uuid); }
public sealed record UpgradeFormatVersion(int FormatVersion) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.UpgradeFormatVersion(FormatVersion); }
public sealed record AddSchema(Schema Schema) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.AddSchema(Schema); }
public sealed record SetCurrentSchema(int SchemaId) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetCurrentSchema(SchemaId); }
public sealed record AddPartitionSpec(PartitionSpec Spec) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.AddPartitionSpec(Spec); }
public sealed record SetDefaultSpec(int SpecId) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetDefaultPartitionSpec(SpecId); }
public sealed record AddSortOrder(SortOrder SortOrder) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.AddSortOrder(SortOrder); }
public sealed record SetDefaultSortOrder(int SortOrderId) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetDefaultSortOrder(SortOrderId); }
public sealed record AddSnapshot(Snapshot Snapshot) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.AddSnapshot(Snapshot); }
public sealed record RemoveSnapshots(IReadOnlyList<long> SnapshotIds) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemoveSnapshots(SnapshotIds); }
public sealed record SetSnapshotRef(string Name, SnapshotRef Ref) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetRef(Name, Ref); }
public sealed record RemoveSnapshotRef(string Name) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemoveRef(Name); }
public sealed record SetLocation(string Location) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetLocation(Location); }
public sealed record SetProperties(IReadOnlyDictionary<string, string> Updates) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetProperties(Updates); }
public sealed record RemoveProperties(IReadOnlyList<string> Removals) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemoveProperties(Removals); }
public sealed record SetStatistics(StatisticsFile Statistics) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetStatistics(Statistics); }
public sealed record RemoveStatistics(long SnapshotId) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemoveStatistics(SnapshotId); }
public sealed record SetPartitionStatistics(PartitionStatisticsFile Statistics) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.SetPartitionStatistics(Statistics); }
public sealed record RemovePartitionStatistics(long SnapshotId) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemovePartitionStatistics(SnapshotId); }
public sealed record AddEncryptionKey(EncryptedKey Key) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.AddEncryptionKey(Key); }
public sealed record RemoveEncryptionKey(string KeyId) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemoveEncryptionKey(KeyId); }
public sealed record RemovePartitionSpecs(IReadOnlyList<int> SpecIds) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemovePartitionSpecs(SpecIds); }
public sealed record RemoveSchemas(IReadOnlyList<int> SchemaIds) : MetadataUpdate { public override void Apply(TableMetadataBuilder b) => b.RemoveSchemas(SchemaIds); }

/// <summary>
/// Builds new table metadata from a base version by applying <see cref="MetadataUpdate"/>s, enforcing the
/// spec's rules. <see cref="Changes"/> records the effective updates.
/// </summary>
public sealed class TableMetadataBuilder
{
    public const int MaxFieldId = int.MaxValue - 200;
    public const int LastAddedId = -1;

    private readonly TableMetadata? _base;
    private readonly string? _previousFile;
    private readonly List<MetadataUpdate> _changes = [];
    private readonly HashSet<long> _addedSnapshotIds = [];

    private int _formatVersion;
    private Guid? _uuid;
    private string? _location;
    private long _lastSequenceNumber;
    private long _lastUpdatedMs;
    private int _lastColumnId;
    private readonly List<Schema> _schemas;
    private int _currentSchemaId;
    private readonly List<PartitionSpec> _specs;
    private int _defaultSpecId;
    private int _lastPartitionId;
    private readonly List<SortOrder> _orders;
    private int _defaultSortOrderId;
    private readonly Dictionary<string, string> _properties;
    private long? _currentSnapshotId;
    private readonly List<Snapshot> _snapshots;
    private readonly Dictionary<string, SnapshotRef> _refs;
    private List<SnapshotLogEntry> _snapshotLog;
    private readonly List<MetadataLogEntry> _metadataLog;
    private long? _nextRowId;
    private readonly List<StatisticsFile> _statistics;
    private readonly List<PartitionStatisticsFile> _partitionStatistics;
    private readonly List<EncryptedKey> _keys;
    private int? _lastAddedSchemaId, _lastAddedSpecId, _lastAddedOrderId;

    private TableMetadataBuilder(TableMetadata? baseMetadata, string? previousFile, int formatVersion)
    {
        _base = baseMetadata;
        _previousFile = previousFile;
        _formatVersion = baseMetadata?.FormatVersion ?? formatVersion;
        _uuid = baseMetadata?.TableUuid;
        _location = baseMetadata?.Location;
        _lastSequenceNumber = baseMetadata?.LastSequenceNumber ?? 0;
        _lastUpdatedMs = baseMetadata?.LastUpdatedMs ?? 0;
        _lastColumnId = baseMetadata?.LastColumnId ?? 0;
        _schemas = baseMetadata?.Schemas.ToList() ?? [];
        _currentSchemaId = baseMetadata?.CurrentSchemaId ?? -1;
        _specs = baseMetadata?.PartitionSpecs.ToList() ?? [];
        _defaultSpecId = baseMetadata?.DefaultSpecId ?? -1;
        _lastPartitionId = baseMetadata?.LastPartitionId ?? PartitionSpec.PartitionDataIdStart - 1;
        _orders = baseMetadata?.SortOrders.ToList() ?? [];
        _defaultSortOrderId = baseMetadata?.DefaultSortOrderId ?? -1;
        _properties = baseMetadata?.Properties.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal) ?? new(StringComparer.Ordinal);
        _currentSnapshotId = baseMetadata?.CurrentSnapshotId;
        _snapshots = baseMetadata?.Snapshots.ToList() ?? [];
        _refs = baseMetadata?.Refs.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal) ?? new(StringComparer.Ordinal);
        _snapshotLog = baseMetadata?.SnapshotLog.ToList() ?? [];
        _metadataLog = baseMetadata?.MetadataLog.ToList() ?? [];
        _nextRowId = baseMetadata?.NextRowId ?? (_formatVersion >= 3 ? 0 : null);
        _statistics = baseMetadata?.Statistics.ToList() ?? [];
        _partitionStatistics = baseMetadata?.PartitionStatistics.ToList() ?? [];
        _keys = baseMetadata?.EncryptionKeys.ToList() ?? [];
    }

    /// <param name="metadataLocation">Location of the base metadata file; recorded in the metadata log on change.</param>
    public static TableMetadataBuilder From(TableMetadata baseMetadata, string? metadataLocation = null) => new(baseMetadata, metadataLocation, baseMetadata.FormatVersion);

    public static TableMetadataBuilder Empty(int formatVersion = 2)
    {
        ValidationException.Check(formatVersion is >= 1 and <= TableMetadata.SupportedFormatVersionMax, $"Unsupported format version {formatVersion}");
        return new TableMetadataBuilder(null, null, formatVersion);
    }

    public IReadOnlyList<MetadataUpdate> Changes => _changes;
    public bool HasChanges => _changes.Count > 0;
    public int FormatVersion => _formatVersion;

    /// <summary>
    /// Metadata for a new table: field ids are re-assigned from 1, partition field ids from 1000, and the spec
    /// and sort order are re-bound to the fresh ids by column name.
    /// </summary>
    public static TableMetadata NewTable(Schema schema, PartitionSpec? spec, SortOrder? sortOrder, string location,
        IReadOnlyDictionary<string, string>? properties = null, int? formatVersion = null)
    {
        var props = new Dictionary<string, string>(properties ?? new Dictionary<string, string>(), StringComparer.Ordinal);
        var version = formatVersion ?? (props.Remove(TableMetadata.FormatVersionProperty, out var v) ? int.Parse(v, CultureInfo.InvariantCulture) : 2);
        props.Remove(TableMetadata.FormatVersionProperty);

        var (fresh, idMap) = FreshIds.Assign(schema);
        var freshSpec = new PartitionSpec(0, (spec ?? PartitionSpec.Unpartitioned).Fields.Select((f, i) =>
            new PartitionField(idMap[f.SourceId], PartitionSpec.PartitionDataIdStart + i, f.Name, f.Transform)
            {
                SourceIds = f.SourceIds.Select(s => idMap[s]).ToList(),
            }));
        var order = sortOrder is null || sortOrder.IsUnsorted
            ? SortOrder.Unsorted
            : new SortOrder(1, sortOrder.Fields.Select(f => f with { SourceId = idMap[f.SourceId] }));

        var builder = Empty(version);
        builder.AssignUuid(Guid.NewGuid());
        builder.SetLocation(location.TrimEnd('/'));
        builder.AddSchema(fresh);
        builder.SetCurrentSchema(LastAddedId);
        builder.AddPartitionSpec(freshSpec);
        builder.SetDefaultPartitionSpec(LastAddedId);
        builder.AddSortOrder(order);
        builder.SetDefaultSortOrder(LastAddedId);
        if (props.Count > 0)
        {
            builder.SetProperties(props);
        }

        return builder.Build();
    }

    // ---- updates ----

    public TableMetadataBuilder AssignUuid(Guid uuid)
    {
        if (_uuid == uuid)
        {
            return this;
        }

        ValidationException.Check(_uuid is null, $"Cannot reassign table uuid {_uuid}");
        _uuid = uuid;
        _changes.Add(new AssignUuid(uuid));
        return this;
    }

    public TableMetadataBuilder UpgradeFormatVersion(int formatVersion)
    {
        ValidationException.Check(formatVersion <= TableMetadata.SupportedFormatVersionMax, $"Unsupported format version {formatVersion}");
        ValidationException.Check(formatVersion >= _formatVersion, $"Cannot downgrade format version from {_formatVersion} to {formatVersion}");
        if (formatVersion == _formatVersion)
        {
            return this;
        }

        _formatVersion = formatVersion;
        if (formatVersion >= 3)
        {
            // Row lineage starts at 0 for upgraded tables.
            _nextRowId ??= 0;
        }

        _changes.Add(new UpgradeFormatVersion(formatVersion));
        return this;
    }

    public TableMetadataBuilder AddSchema(Schema schema)
    {
        ValidateForVersion(schema, _formatVersion);
        foreach (var id in schema.FieldIds)
        {
            ValidationException.Check(id <= MaxFieldId, $"Field id {id} is in the reserved range (> {MaxFieldId})");
        }

        var existing = _schemas.FirstOrDefault(s => s.SameSchema(schema));
        if (existing is not null)
        {
            _lastAddedSchemaId = existing.SchemaId;
            return this;
        }

        var id2 = _schemas.Count == 0 ? 0 : _schemas.Max(s => s.SchemaId) + 1;
        var added = new Schema(id2, schema.Columns, schema.IdentifierFieldIds);
        _schemas.Add(added);
        _lastColumnId = Math.Max(_lastColumnId, added.HighestFieldId);
        _lastAddedSchemaId = id2;
        _changes.Add(new AddSchema(added));
        return this;
    }

    public TableMetadataBuilder SetCurrentSchema(int schemaId)
    {
        var id = schemaId == LastAddedId
            ? _lastAddedSchemaId ?? throw new ValidationException("Cannot set last added schema: no schema has been added")
            : schemaId;
        if (id == _currentSchemaId)
        {
            return this;
        }

        var schema = _schemas.FirstOrDefault(s => s.SchemaId == id) ?? throw new ValidationException($"Cannot set current schema to unknown schema {id}");
        foreach (var spec in _specs.Where(s => s.SpecId == _defaultSpecId))
        {
            spec.Validate(schema);
        }

        _currentSchemaId = id;
        _changes.Add(new SetCurrentSchema(id));
        return this;
    }

    public TableMetadataBuilder AddPartitionSpec(PartitionSpec spec)
    {
        var schema = CurrentSchemaOrNull() ?? _schemas.LastOrDefault() ?? throw new ValidationException("Cannot add a partition spec before a schema");
        spec.Validate(schema);
        foreach (var f in spec.Fields)
        {
            ValidationException.Check(_formatVersion >= 3 || f.SourceIds.Count == 1,
                $"Multi-argument partition transforms require format version 3: {f.Name}");
        }

        if (_formatVersion == 1)
        {
            // v1 field ids are positional: 1000, 1001, ...
            ValidationException.Check(spec.Fields.Select((f, i) => f.FieldId == PartitionSpec.PartitionDataIdStart + i).All(x => x),
                "v1 partition specs must use sequential field ids starting at 1000");
        }

        var existing = _specs.FirstOrDefault(s => s.Fields.SequenceEqual(spec.Fields, PartitionFieldComparer.Instance));
        if (existing is not null)
        {
            _lastAddedSpecId = existing.SpecId;
            return this;
        }

        var id = _specs.Count == 0 ? 0 : _specs.Max(s => s.SpecId) + 1;
        var added = new PartitionSpec(id, spec.Fields);
        _specs.Add(added);
        _lastPartitionId = Math.Max(_lastPartitionId, added.LastAssignedFieldId);
        _lastAddedSpecId = id;
        _changes.Add(new AddPartitionSpec(added));
        return this;
    }

    public TableMetadataBuilder SetDefaultPartitionSpec(int specId)
    {
        var id = specId == LastAddedId
            ? _lastAddedSpecId ?? throw new ValidationException("Cannot set last added spec: no spec has been added")
            : specId;
        if (id == _defaultSpecId)
        {
            return this;
        }

        ValidationException.Check(_specs.Any(s => s.SpecId == id), $"Cannot set default spec to unknown spec {id}");
        _defaultSpecId = id;
        _changes.Add(new SetDefaultSpec(id));
        return this;
    }

    public TableMetadataBuilder AddSortOrder(SortOrder order)
    {
        if (!order.IsUnsorted)
        {
            var schema = CurrentSchemaOrNull() ?? _schemas.LastOrDefault() ?? throw new ValidationException("Cannot add a sort order before a schema");
            foreach (var f in order.Fields)
            {
                var type = schema.FindType(f.SourceId) ?? throw new ValidationException($"Sort order references unknown field {f.SourceId}");
                ValidationException.Check(f.Transform is UnknownTransform || f.Transform.CanTransform(type), $"Invalid sort transform {f.Transform} for {type}");
            }
        }

        var existing = _orders.FirstOrDefault(o => o.Fields.SequenceEqual(order.Fields));
        if (existing is not null)
        {
            _lastAddedOrderId = existing.OrderId;
            return this;
        }

        var id = order.IsUnsorted ? SortOrder.UnsortedOrderId : Math.Max(1, _orders.Count == 0 ? 1 : _orders.Max(o => o.OrderId) + 1);
        var added = new SortOrder(id, order.Fields);
        _orders.Add(added);
        _lastAddedOrderId = id;
        _changes.Add(new AddSortOrder(added));
        return this;
    }

    public TableMetadataBuilder SetDefaultSortOrder(int orderId)
    {
        var id = orderId == LastAddedId
            ? _lastAddedOrderId ?? throw new ValidationException("Cannot set last added sort order: none has been added")
            : orderId;
        if (id == _defaultSortOrderId)
        {
            return this;
        }

        ValidationException.Check(_orders.Any(o => o.OrderId == id), $"Cannot set default sort order to unknown order {id}");
        _defaultSortOrderId = id;
        _changes.Add(new SetDefaultSortOrder(id));
        return this;
    }

    public TableMetadataBuilder AddSnapshot(Snapshot snapshot)
    {
        ValidationException.Check(_snapshots.All(s => s.SnapshotId != snapshot.SnapshotId), $"Snapshot {snapshot.SnapshotId} already exists");
        ValidationException.Check(_formatVersion == 1 || snapshot.ManifestList is not null, "v2+ snapshots require a manifest list");
        if (_formatVersion >= 2)
        {
            ValidationException.Check(snapshot.SequenceNumber > _lastSequenceNumber || snapshot.ParentSnapshotId is null,
                $"Cannot add snapshot with sequence number {snapshot.SequenceNumber} older than last sequence number {_lastSequenceNumber}");
        }

        if (_formatVersion >= 3)
        {
            ValidationException.Check(snapshot.FirstRowId is not null && snapshot.AddedRows is not null, "v3 snapshots require first-row-id and added-rows");
            ValidationException.Check(snapshot.FirstRowId >= _nextRowId,
                $"Snapshot first-row-id {snapshot.FirstRowId} is behind the table's next-row-id {_nextRowId}");
            _nextRowId = snapshot.FirstRowId + snapshot.AddedRows;
        }

        _snapshots.Add(snapshot);
        _addedSnapshotIds.Add(snapshot.SnapshotId);
        _lastSequenceNumber = Math.Max(_lastSequenceNumber, snapshot.SequenceNumber);
        _lastUpdatedMs = Math.Max(_lastUpdatedMs, snapshot.TimestampMs);
        _changes.Add(new AddSnapshot(snapshot));
        return this;
    }

    public TableMetadataBuilder SetBranchSnapshot(long snapshotId, string branch = SnapshotRef.MainBranch)
    {
        var existing = _refs.GetValueOrDefault(branch);
        ValidationException.Check(existing is null || existing.Type == SnapshotRefType.Branch, $"{branch} is a tag, not a branch");
        return SetRef(branch, existing is null ? new SnapshotRef(snapshotId, SnapshotRefType.Branch) : existing with { SnapshotId = snapshotId });
    }

    public TableMetadataBuilder SetRef(string name, SnapshotRef snapshotRef)
    {
        if (_refs.TryGetValue(name, out var existing) && existing == snapshotRef)
        {
            return this;
        }

        var snapshot = _snapshots.FirstOrDefault(s => s.SnapshotId == snapshotRef.SnapshotId)
            ?? throw new ValidationException($"Cannot set {name} to unknown snapshot {snapshotRef.SnapshotId}");
        ValidationException.Check(name != SnapshotRef.MainBranch || snapshotRef.Type == SnapshotRefType.Branch, "main must be a branch");
        _refs[name] = snapshotRef;
        if (name == SnapshotRef.MainBranch && _currentSnapshotId != snapshotRef.SnapshotId)
        {
            _currentSnapshotId = snapshotRef.SnapshotId;
            var timestamp = _addedSnapshotIds.Contains(snapshot.SnapshotId) ? snapshot.TimestampMs : Now();
            _snapshotLog.Add(new SnapshotLogEntry(snapshot.SnapshotId, timestamp));
            _lastUpdatedMs = Math.Max(_lastUpdatedMs, timestamp);
        }

        _changes.Add(new SetSnapshotRef(name, snapshotRef));
        return this;
    }

    public TableMetadataBuilder RemoveRef(string name)
    {
        if (!_refs.Remove(name))
        {
            return this;
        }

        if (name == SnapshotRef.MainBranch)
        {
            _currentSnapshotId = null;
        }

        _changes.Add(new RemoveSnapshotRef(name));
        return this;
    }

    public TableMetadataBuilder RemoveSnapshots(IEnumerable<long> snapshotIds)
    {
        var ids = snapshotIds.ToHashSet();
        var removed = _snapshots.RemoveAll(s => ids.Contains(s.SnapshotId));
        if (removed == 0)
        {
            return this;
        }

        _statistics.RemoveAll(s => ids.Contains(s.SnapshotId));
        _partitionStatistics.RemoveAll(s => ids.Contains(s.SnapshotId));
        foreach (var name in _refs.Where(r => ids.Contains(r.Value.SnapshotId)).Select(r => r.Key).ToList())
        {
            RemoveRef(name);
        }

        // Keep the snapshot log consistent: drop entries up to and including the last removed snapshot.
        var log = new List<SnapshotLogEntry>();
        foreach (var e in _snapshotLog)
        {
            if (ids.Contains(e.SnapshotId))
            {
                log.Clear();
            }
            else
            {
                log.Add(e);
            }
        }

        _snapshotLog = log;
        _changes.Add(new RemoveSnapshots(ids.ToList()));
        return this;
    }

    public TableMetadataBuilder SetLocation(string location)
    {
        if (_location == location)
        {
            return this;
        }

        _location = location;
        _changes.Add(new SetLocation(location));
        return this;
    }

    public TableMetadataBuilder SetProperties(IReadOnlyDictionary<string, string> updates)
    {
        var changed = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (k, v) in updates)
        {
            if (k == TableMetadata.FormatVersionProperty)
            {
                UpgradeFormatVersion(int.Parse(v, CultureInfo.InvariantCulture));
                continue;
            }

            if (!_properties.TryGetValue(k, out var old) || old != v)
            {
                _properties[k] = v;
                changed[k] = v;
            }
        }

        if (changed.Count > 0)
        {
            _changes.Add(new SetProperties(changed));
        }

        return this;
    }

    public TableMetadataBuilder RemoveProperties(IEnumerable<string> keys)
    {
        var removed = keys.Where(_properties.Remove).ToList();
        if (removed.Count > 0)
        {
            _changes.Add(new RemoveProperties(removed));
        }

        return this;
    }

    public TableMetadataBuilder SetStatistics(StatisticsFile statistics)
    {
        _statistics.RemoveAll(s => s.SnapshotId == statistics.SnapshotId);
        _statistics.Add(statistics);
        _changes.Add(new SetStatistics(statistics));
        return this;
    }

    public TableMetadataBuilder RemoveStatistics(long snapshotId)
    {
        if (_statistics.RemoveAll(s => s.SnapshotId == snapshotId) > 0)
        {
            _changes.Add(new RemoveStatistics(snapshotId));
        }

        return this;
    }

    public TableMetadataBuilder SetPartitionStatistics(PartitionStatisticsFile statistics)
    {
        _partitionStatistics.RemoveAll(s => s.SnapshotId == statistics.SnapshotId);
        _partitionStatistics.Add(statistics);
        _changes.Add(new SetPartitionStatistics(statistics));
        return this;
    }

    public TableMetadataBuilder RemovePartitionStatistics(long snapshotId)
    {
        if (_partitionStatistics.RemoveAll(s => s.SnapshotId == snapshotId) > 0)
        {
            _changes.Add(new RemovePartitionStatistics(snapshotId));
        }

        return this;
    }

    public TableMetadataBuilder AddEncryptionKey(EncryptedKey key)
    {
        ValidationException.Check(_formatVersion >= 3, "Encryption keys require format version 3");
        _keys.RemoveAll(k => k.KeyId == key.KeyId);
        _keys.Add(key);
        _changes.Add(new AddEncryptionKey(key));
        return this;
    }

    public TableMetadataBuilder RemoveEncryptionKey(string keyId)
    {
        if (_keys.RemoveAll(k => k.KeyId == keyId) > 0)
        {
            _changes.Add(new RemoveEncryptionKey(keyId));
        }

        return this;
    }

    public TableMetadataBuilder RemovePartitionSpecs(IEnumerable<int> specIds)
    {
        var ids = specIds.ToList();
        ValidationException.Check(!ids.Contains(_defaultSpecId), "Cannot remove the default partition spec");
        if (_specs.RemoveAll(s => ids.Contains(s.SpecId)) > 0)
        {
            _changes.Add(new RemovePartitionSpecs(ids));
        }

        return this;
    }

    public TableMetadataBuilder RemoveSchemas(IEnumerable<int> schemaIds)
    {
        var ids = schemaIds.ToList();
        ValidationException.Check(!ids.Contains(_currentSchemaId), "Cannot remove the current schema");
        if (_schemas.RemoveAll(s => ids.Contains(s.SchemaId)) > 0)
        {
            _changes.Add(new RemoveSchemas(ids));
        }

        return this;
    }

    public TableMetadataBuilder Apply(MetadataUpdate update)
    {
        update.Apply(this);
        return this;
    }

    // ---- build ----

    public TableMetadata Build()
    {
        ValidationException.Check(_location is not null, "Table location is required");
        ValidationException.Check(_currentSchemaId >= 0 && _schemas.Any(s => s.SchemaId == _currentSchemaId), "Table must have a current schema");
        ValidationException.Check(_specs.Any(s => s.SpecId == _defaultSpecId), "Table must have a default partition spec");
        ValidationException.Check(_orders.Any(o => o.OrderId == _defaultSortOrderId), "Table must have a default sort order");
        ValidationException.Check(_formatVersion == 1 || _uuid is not null, "Table uuid is required for format version 2+");

        if (_base is not null && !HasChanges)
        {
            return _base;
        }

        var lastUpdated = _changes.Any(c => c is not Updates.AddSnapshot and not Updates.SetSnapshotRef) ? Math.Max(_lastUpdatedMs, Now()) : _lastUpdatedMs;
        var metadataLog = _metadataLog.ToList();
        if (_previousFile is not null && _base is not null)
        {
            metadataLog.Add(new MetadataLogEntry(_previousFile, _base.LastUpdatedMs));
            var max = _properties.TryGetValue(TableMetadata.PreviousVersionsMaxProperty, out var m) ? int.Parse(m, CultureInfo.InvariantCulture) : 100;
            if (metadataLog.Count > max)
            {
                metadataLog = metadataLog.Skip(metadataLog.Count - Math.Max(1, max)).ToList();
            }
        }

        // Schema/spec compatibility with the final format version (e.g. after an upgrade).
        foreach (var schema in _schemas.Where(s => s.SchemaId == _currentSchemaId))
        {
            ValidateForVersion(schema, _formatVersion);
        }

        return new TableMetadata
        {
            FormatVersion = _formatVersion,
            TableUuid = _uuid,
            Location = _location!,
            LastSequenceNumber = _formatVersion >= 2 ? _lastSequenceNumber : 0,
            LastUpdatedMs = lastUpdated,
            LastColumnId = _lastColumnId,
            Schemas = _schemas.ToList(),
            CurrentSchemaId = _currentSchemaId,
            PartitionSpecs = _specs.ToList(),
            DefaultSpecId = _defaultSpecId,
            LastPartitionId = _lastPartitionId,
            SortOrders = _orders.ToList(),
            DefaultSortOrderId = _defaultSortOrderId,
            Properties = new Dictionary<string, string>(_properties, StringComparer.Ordinal),
            CurrentSnapshotId = _currentSnapshotId,
            Snapshots = _snapshots.ToList(),
            Refs = new Dictionary<string, SnapshotRef>(_refs, StringComparer.Ordinal),
            SnapshotLog = _snapshotLog.ToList(),
            MetadataLog = metadataLog,
            NextRowId = _formatVersion >= 3 ? _nextRowId ?? 0 : null,
            Statistics = _statistics.ToList(),
            PartitionStatistics = _partitionStatistics.ToList(),
            EncryptionKeys = _keys.ToList(),
            Changes = _changes.ToArray(),
        };
    }

    private Schema? CurrentSchemaOrNull() => _schemas.FirstOrDefault(s => s.SchemaId == _currentSchemaId);

    internal static long Now() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    /// <summary>Rejects v3-only types and non-null defaults in tables below format version 3.</summary>
    public static void ValidateForVersion(Schema schema, int formatVersion)
    {
        if (formatVersion >= 3)
        {
            return;
        }

        foreach (var id in schema.FieldIds)
        {
            var f = schema.FindField(id)!;
            ValidationException.Check(f.Type.TypeId is not (TypeId.TimestampNs or TypeId.TimestampTzNs or TypeId.Variant or TypeId.Unknown or TypeId.Geometry or TypeId.Geography),
                $"Invalid type for {schema.FindColumnName(id)}: {f.Type} is not supported until v3");
            ValidationException.Check(f.InitialDefault is null && f.WriteDefault is null,
                $"Invalid default for {schema.FindColumnName(id)}: default values are not supported until v3");
        }
    }

    private sealed class PartitionFieldComparer : IEqualityComparer<PartitionField>
    {
        public static readonly PartitionFieldComparer Instance = new();

        public bool Equals(PartitionField? x, PartitionField? y) =>
            x is not null && y is not null && x.FieldId == y.FieldId && x.Name == y.Name && x.Transform.Equals(y.Transform)
            && x.SourceIds.SequenceEqual(y.SourceIds);

        public int GetHashCode(PartitionField obj) => HashCode.Combine(obj.FieldId, obj.Name);
    }
}

/// <summary>Assigns fresh field ids (breadth-first per struct, as the reference implementation does).</summary>
public static class FreshIds
{
    public static (Schema Schema, Dictionary<int, int> IdMap) Assign(Schema schema, int startAfter = 0)
    {
        var next = startAfter;
        var map = new Dictionary<int, int>();
        int Next(int old)
        {
            var id = ++next;
            map[old] = id;
            return id;
        }

        StructType AssignStruct(StructType s)
        {
            var ids = s.Fields.Select(f => Next(f.Id)).ToList();
            return new StructType(s.Fields.Select((f, i) =>
                new NestedField(ids[i], f.Name, AssignType(f.Type), f.IsRequired, f.Doc, f.InitialDefault, f.WriteDefault)));
        }

        IcebergType AssignType(IcebergType t) => t switch
        {
            StructType s => AssignStruct(s),
            ListType l => AssignList(l),
            MapType m => AssignMap(m),
            _ => t,
        };

        ListType AssignList(ListType l)
        {
            var id = Next(l.ElementId);
            return new ListType(id, AssignType(l.ElementType), l.ElementRequired);
        }

        MapType AssignMap(MapType m)
        {
            var k = Next(m.KeyId);
            var v = Next(m.ValueId);
            return new MapType(k, AssignType(m.KeyType), v, AssignType(m.ValueType), m.ValueRequired);
        }

        var fresh = AssignStruct(schema.AsStruct);
        var identifiers = schema.IdentifierFieldIds.Select(id => map[id]).ToList();
        return (new Schema(0, fresh.Fields, identifiers), map);
    }
}
