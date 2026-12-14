using Iceberg.Expressions;
using Iceberg.Manifests;
using Iceberg.Types;

namespace Iceberg;

/// <summary>A data file to read, with the delete files that must be applied to it.</summary>
public sealed record FileScanTask(DataFile File, IReadOnlyList<DataFile> Deletes, PartitionSpec Spec)
{
    public long Length => File.FileSizeInBytes;
    public long RecordCount => File.RecordCount;
}

/// <summary>
/// Plans a read of a table: picks a snapshot, prunes manifests and files with the filter
/// (partition summaries, partition values, and column metrics), and pairs data files with deletes.
/// Scans are immutable; each refinement returns a new scan.
/// </summary>
public sealed class TableScan
{
    private readonly Table _table;
    private readonly long? _snapshotId;
    private readonly Expression _filter;
    private readonly bool _caseSensitive;

    internal TableScan(Table table, long? snapshotId = null, Expression? filter = null, bool caseSensitive = true)
    {
        _table = table;
        _snapshotId = snapshotId;
        _filter = filter ?? Expr.AlwaysTrue;
        _caseSensitive = caseSensitive;
    }

    public Expression Filter => _filter;

    internal Expression BindFilter(Schema schema) => Binder.Bind(schema, _filter, _caseSensitive);

    /// <summary>The snapshot this scan reads, or null for an empty table.</summary>
    public Snapshot? Snapshot => _snapshotId is { } id
        ? _table.Metadata.SnapshotById(id) ?? throw new IcebergException($"Cannot find snapshot {id}")
        : _table.Metadata.CurrentSnapshot;

    /// <summary>The schema rows are bound against: the snapshot's schema when time-traveling.</summary>
    public Schema Schema => _snapshotId is null ? _table.Metadata.CurrentSchema : _table.Metadata.SchemaFor(Snapshot);

    public TableScan Where(Expression filter) =>
        new(_table, _snapshotId, Expr.And(_filter, filter), _caseSensitive);

    public TableScan CaseSensitive(bool caseSensitive) => new(_table, _snapshotId, _filter, caseSensitive);

    public TableScan UseSnapshot(long snapshotId)
    {
        ValidationException.Check(_table.Metadata.SnapshotById(snapshotId) is not null, $"Cannot find snapshot {snapshotId}");
        return new TableScan(_table, snapshotId, _filter, _caseSensitive);
    }

    public TableScan UseRef(string name)
    {
        var snapshot = _table.Metadata.SnapshotByRef(name) ?? throw new IcebergException($"Cannot find ref {name}");
        return new TableScan(_table, snapshot.SnapshotId, _filter, _caseSensitive);
    }

    public TableScan AsOfTime(DateTimeOffset time)
    {
        var snapshot = _table.Metadata.SnapshotAsOf(time.ToUnixTimeMilliseconds())
            ?? throw new IcebergException($"No snapshot is older than {time:O}");
        return new TableScan(_table, snapshot.SnapshotId, _filter, _caseSensitive);
    }

    public IReadOnlyList<FileScanTask> PlanFiles()
    {
        var snapshot = Snapshot;
        if (snapshot is null)
        {
            return [];
        }

        var metadata = _table.Metadata;
        var schema = Schema;
        var bound = Expr.RewriteNot(BindFilter(schema));
        var perSpec = new Dictionary<int, (PartitionSpec Spec, StructType Type, Expression Filter)>();

        (PartitionSpec Spec, StructType Type, Expression Filter) ForSpec(int specId)
        {
            if (!perSpec.TryGetValue(specId, out var entry))
            {
                var spec = metadata.SpecById(specId) ?? throw new ValidationException($"Unknown partition spec {specId}");
                var type = PartitionTypeOf(spec, metadata);
                entry = (spec, type, Projection.Inclusive(bound, spec, type));
                perSpec[specId] = entry;
            }

            return entry;
        }

        var dataFiles = new List<DataFile>();
        var deleteFiles = new List<DataFile>();

        foreach (var manifest in _table.Manifests(snapshot))
        {
            if (manifest.PartitionSpecId >= 0)
            {
                var (spec, _, partFilter) = ForSpec(manifest.PartitionSpecId);
                if (!ManifestEvaluator.MightMatch(partFilter, spec, manifest))
                {
                    continue;
                }

                if (manifest.Content == ManifestContent.Data && !manifest.HasAddedFiles && !manifest.HasExistingFiles)
                {
                    continue;
                }
            }

            foreach (var entry in _table.ReadManifest(manifest))
            {
                if (!entry.IsLive)
                {
                    continue;
                }

                var file = entry.DataFile;
                var (_, _, filter) = ForSpec(file.SpecId);
                if (!Evaluator.Evaluate(filter, file.Partition))
                {
                    continue;
                }

                if (file.Content == FileContent.Data)
                {
                    if (InclusiveMetricsEvaluator.MightMatch(bound, schema, file))
                    {
                        dataFiles.Add(file);
                    }
                }
                else
                {
                    deleteFiles.Add(file);
                }
            }
        }

        var index = new DeleteFileIndex(deleteFiles, metadata);
        return dataFiles.Select(f => new FileScanTask(f, index.For(f), ForSpec(f.SpecId).Spec)).ToList();
    }

    private static StructType PartitionTypeOf(PartitionSpec spec, TableMetadata metadata) =>
        new(spec.Fields.Select(f =>
        {
            var source = metadata.Schemas.Reverse().Select(s => s.FindType(f.SourceId)).FirstOrDefault(t => t is not null);
            return NestedField.Optional(f.FieldId, f.Name, source is null ? IcebergTypes.Unknown : f.Transform.ResultType(source));
        }));
}

/// <summary>Matches delete files to the data files they apply to, following the spec's scoping rules.</summary>
internal sealed class DeleteFileIndex
{
    private readonly List<DataFile> _globalEquality = [];
    private readonly Dictionary<(int SpecId, PartitionData Partition), List<DataFile>> _byPartition = [];
    private readonly Dictionary<string, List<DataFile>> _byPath = new(StringComparer.Ordinal);

    public DeleteFileIndex(IEnumerable<DataFile> deletes, TableMetadata metadata)
    {
        foreach (var d in deletes)
        {
            if (d.ReferencedDataFile is { } path)
            {
                Add(_byPath, path, d);
            }
            else if (d.Content == FileContent.EqualityDeletes && metadata.SpecById(d.SpecId)?.IsUnpartitioned != false)
            {
                _globalEquality.Add(d);
            }
            else
            {
                Add(_byPartition, (d.SpecId, d.Partition), d);
            }
        }
    }

    private static void Add<TKey>(Dictionary<TKey, List<DataFile>> map, TKey key, DataFile file)
        where TKey : notnull
    {
        if (!map.TryGetValue(key, out var list))
        {
            map[key] = list = [];
        }

        list.Add(file);
    }

    public IReadOnlyList<DataFile> For(DataFile data)
    {
        var dataSeq = data.DataSequenceNumber ?? 0;
        var candidates = _globalEquality
            .Concat(_byPartition.GetValueOrDefault((data.SpecId, data.Partition)) ?? [])
            .Concat(_byPath.GetValueOrDefault(data.FilePath) ?? []);

        return candidates.Where(d => d.Content switch
        {
            // Position deletes apply to data written in the same or an earlier commit.
            FileContent.PositionDeletes => (d.DataSequenceNumber ?? 0) >= dataSeq,

            // Equality deletes apply only to data written strictly before them.
            FileContent.EqualityDeletes => (d.DataSequenceNumber ?? 0) > dataSeq,
            _ => false,
        }).Distinct().ToList();
    }
}
