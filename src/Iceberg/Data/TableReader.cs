using Iceberg.Encryption;
using Iceberg.Expressions;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Mapping;
using Iceberg.Types;

namespace Iceberg.Data;

/// <summary>
/// Reads table rows for a scan: projects columns by field id, applies position deletes, deletion vectors and
/// equality deletes, evaluates the row filter, and fills metadata columns (incl. v3 row lineage).
/// </summary>
public sealed class TableReader
{
    private readonly Table _table;
    private readonly TableScan _scan;
    private readonly Schema _projection;
    private readonly NameMapping? _nameMapping;
    private readonly bool _includeDeleted;

    /// <param name="columns">Columns to return (default: all). Metadata columns such as <c>_file</c>, <c>_pos</c>,
    /// <c>_spec_id</c>, <c>_partition</c>, <c>_deleted</c>, <c>_row_id</c> and <c>_last_updated_sequence_number</c> may be listed.</param>
    /// <param name="includeDeleted">Return deleted rows too, flagged by <c>_deleted</c>.</param>
    public TableReader(Table table, TableScan? scan = null, IReadOnlyList<string>? columns = null, bool includeDeleted = false)
    {
        _table = table;
        _scan = scan ?? table.NewScan();
        _includeDeleted = includeDeleted;
        var schema = _scan.Schema;
        var metadata = table.Metadata;
        var metaColumns = new Dictionary<string, NestedField>(StringComparer.Ordinal)
        {
            [MetadataColumns.File.Name] = MetadataColumns.File,
            [MetadataColumns.RowPosition.Name] = MetadataColumns.RowPosition,
            [MetadataColumns.IsDeleted.Name] = MetadataColumns.IsDeleted,
            [MetadataColumns.SpecId.Name] = MetadataColumns.SpecId,
            ["_partition"] = MetadataColumns.Partition(metadata),
            [MetadataColumns.RowId.Name] = MetadataColumns.RowId,
            [MetadataColumns.LastUpdatedSequenceNumber.Name] = MetadataColumns.LastUpdatedSequenceNumber,
        };

        if (columns is null)
        {
            _projection = schema;
        }
        else
        {
            var fields = columns.Select(c => metaColumns.TryGetValue(c, out var mf) ? mf
                : schema.FindField(c) is { } f && schema.ParentId(f.Id) is null ? f
                : throw new ValidationException($"Cannot project column {c} (top-level or metadata columns only)")).ToList();
            _projection = new Schema(schema.SchemaId, fields);
        }

        if (metadata.Properties.TryGetValue(NameMapping.DefaultMappingProperty, out var mappingJson))
        {
            _nameMapping = NameMapping.Parse(mappingJson);
        }
    }

    public Schema Schema => _projection;

    public IEnumerable<Record> Read() => Read(CancellationToken.None);

    /// <summary>Streams rows, checking cancellation while planning and between records.</summary>
    public IEnumerable<Record> Read(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var schema = _scan.Schema;
        var filter = _scan.BindFilter(schema);
        foreach (var task in _scan.EnumerateFiles(cancellationToken))
        {
            foreach (var row in ReadTask(task, schema, filter, cancellationToken))
            {
                yield return row;
            }
        }
    }

    public IEnumerable<Record> ReadTask(FileScanTask task, Schema schema, Expression boundFilter) =>
        ReadTask(task, schema, boundFilter, CancellationToken.None);

    public IEnumerable<Record> ReadTask(FileScanTask task, Schema schema, Expression boundFilter, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        // Rows are matched against the same NOT-free filter that planning and the format readers prune with.
        boundFilter = Expr.RewriteNot(boundFilter);
        var file = task.File;
        var format = FileFormats.Get(file.FileFormat);

        // Columns to read: projected table columns, filter columns, equality-delete keys, and stored lineage columns.
        var needed = new Dictionary<int, NestedField>();
        foreach (var f in _projection.Columns.Where(f => !MetadataColumns.IsMetadataColumn(f.Id)))
        {
            needed[f.Id] = f;
        }

        var filterIds = ReferencedIds(boundFilter).Distinct().ToArray();
        foreach (var id in filterIds)
        {
            var top = TopLevelField(schema, id);
            if (top is not null)
            {
                needed.TryAdd(top.Id, top);
            }
        }

        var wantsRowId = _projection.FindField(MetadataColumns.RowId.Id) is not null;
        var wantsSeq = _projection.FindField(MetadataColumns.LastUpdatedSequenceNumber.Id) is not null;
        if (wantsRowId)
        {
            needed.TryAdd(MetadataColumns.RowId.Id, MetadataColumns.RowId);
        }

        if (wantsSeq)
        {
            needed.TryAdd(MetadataColumns.LastUpdatedSequenceNumber.Id, MetadataColumns.LastUpdatedSequenceNumber);
        }

        using var stream = EncryptedFiles.OpenRead(_table.IO, file.FilePath, file.KeyMetadata, out var nativeKey);
        var directory = file.FilePath[..(file.FilePath.LastIndexOf('/') + 1)];
        var options = new ReadOptions
        {
            NameMapping = _nameMapping,
            Encryption = nativeKey,
            // Formats may skip row groups/pages/stripes with it; deleted rows are only skipped when not returned.
            Filter = _includeDeleted || boundFilter.Op == Operation.True ? null : boundFilter,
            OpenRelatedFile = path => _table.IO.OpenRead(path.Contains("://", StringComparison.Ordinal) || path.StartsWith('/') ? path : directory + path),
        };
        var equalityFiles = task.Deletes.Where(d => d.Content == FileContent.EqualityDeletes &&
            (d.DataSequenceNumber ?? 0) > (file.DataSequenceNumber ?? 0)).ToArray();
        var readProjection = equalityFiles.Length == 0 && format.ReturnsIndependentRecords && needed.Count == _projection.Columns.Count
            && _projection.Columns.All(f => !MetadataColumns.IsMetadataColumn(f.Id) && schema.FindField(f.Id) == f && schema.ParentId(f.Id) is null);
        var readFields = readProjection ? [] : schema.Columns.Where(c => needed.ContainsKey(c.Id))
            .Concat(needed.Values.Where(f => MetadataColumns.IsMetadataColumn(f.Id))).ToList();
        var equalityDeletes = equalityFiles.Length == 0 ? null
            : new EqualityDeleteReader(_table.IO, _table.Metadata, schema, equalityFiles, _nameMapping, ReadPhysicalSchema, readFields, cancellationToken);
        var readSchema = readProjection ? _projection : new Schema(0, readFields);
        var reshaped = equalityDeletes is null ? null : _projection.Columns
            .Where(f => f.Type is StructType && readSchema.FindType(f.Id) != f.Type).Select(f => f.Id).ToHashSet();
        var deletedPositions = LoadPositionDeletes(_table.IO, task.File.FilePath, task.Deletes, cancellationToken);
        var partitionValue = UnifiedPartition(task);
        var filterPaths = boundFilter.Op == Operation.True ? null : filterIds.ToDictionary(id => id, id => FieldPath(readSchema, id));
        Record? filterRow = null;
        Func<int, object?>? filterValue = filterPaths is null ? null : id => ValueOf(filterRow!, filterPaths[id]);

        foreach (var (pos, raw) in format.Read(stream, readSchema, options))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var deleted = deletedPositions.Contains(pos) || equalityDeletes?.Matches(raw) == true;
            if (deleted && !_includeDeleted)
            {
                continue;
            }

            if (filterValue is not null)
            {
                filterRow = raw;
                if (!Evaluator.Matches(boundFilter, filterValue))
                {
                    continue;
                }
            }

            yield return readProjection && ReferenceEquals(raw.Type, _projection.AsStruct)
                ? raw : Project(pos, raw, deleted);
            // A caller can cancel while holding the current row, before the next file read.
            cancellationToken.ThrowIfCancellationRequested();
        }

        Record Project(long pos, Record raw, bool deleted)
        {
            var values = new object?[_projection.Columns.Count];
            for (var i = 0; i < values.Length; i++)
            {
                var f = _projection.Columns[i];
                values[i] = f.Id switch
                {
                    _ when f.Id == MetadataColumns.File.Id => file.FilePath,
                    _ when f.Id == MetadataColumns.RowPosition.Id => pos,
                    _ when f.Id == MetadataColumns.IsDeleted.Id => deleted,
                    _ when f.Id == MetadataColumns.SpecId.Id => file.SpecId,
                    _ when f.Id == MetadataColumns.PartitionId => partitionValue,
                    _ when f.Id == MetadataColumns.RowId.Id => file.FirstRowId is { } first ? raw.GetById(f.Id) ?? first + pos : null,
                    _ when f.Id == MetadataColumns.LastUpdatedSequenceNumber.Id => file.FirstRowId is not null ? raw.GetById(f.Id) ?? file.DataSequenceNumber : null,
                    _ when reshaped?.Contains(f.Id) == true && raw.GetById(f.Id) is Record nested =>
                        DeleteProjection.ProjectRecord(nested, (StructType)f.Type),
                    _ => raw.GetById(f.Id),
                };
            }

            return new Record(_projection.AsStruct, values);
        }

        Schema ReadPhysicalSchema()
        {
            var position = stream.Position;
            try
            {
                return format.ReadFileSchema(stream, options)
                    ?? throw new ValidationException($"Cannot resolve historical equality fields in {file.FilePath}");
            }
            finally
            {
                stream.Position = position;
            }
        }
    }

    private static NestedField? TopLevelField(Schema schema, int id)
    {
        var current = id;
        while (schema.ParentId(current) is { } parent)
        {
            current = parent;
        }

        return schema.FindField(current);
    }

    private static int[] FieldPath(Schema schema, int fieldId)
    {
        var path = new List<int>();
        for (int? id = fieldId; id is not null; id = schema.ParentId(id.Value))
        {
            path.Add(id.Value);
        }

        path.Reverse();
        return path.ToArray();
    }

    private static object? ValueOf(Record row, int[] path)
    {
        object? value = row;
        foreach (var id in path)
        {
            value = (value as Record)?.GetById(id);
        }

        return value;
    }

    private static IEnumerable<int> ReferencedIds(Expression e) => e switch
    {
        AndExpression a => ReferencedIds(a.Left).Concat(ReferencedIds(a.Right)),
        OrExpression o => ReferencedIds(o.Left).Concat(ReferencedIds(o.Right)),
        NotExpression n => ReferencedIds(n.Child),
        BoundPredicate p => [p.FieldId],
        _ => [],
    };

    private Record? UnifiedPartition(FileScanTask task)
    {
        if (_projection.FindField(MetadataColumns.PartitionId) is not { } field)
        {
            return null;
        }

        var type = (StructType)field.Type;
        return new Record(type, type.Fields.Select(f => task.File.Partition.Type.Field(f.Id) is null ? null : task.File.Partition.GetByFieldId(f.Id)).ToArray());
    }

    /// <summary>Deleted positions from the DV (preferred) or v2 position delete files.</summary>
    internal static HashSet<long> LoadPositionDeletes(IFileIO io, string dataPath, IReadOnlyList<DataFile> deletes,
        CancellationToken cancellationToken = default)
    {
        var positions = new HashSet<long>();
        var dvs = deletes.Where(d => d.IsDeletionVector).ToList();
        if (dvs.Count > 0)
        {
            // Spec: readers can ignore position delete files when a DV exists for the data file.
            foreach (var dv in dvs)
            {
                cancellationToken.ThrowIfCancellationRequested();
                positions.UnionWith(DeletionVectors.Required.Read(io, dv));
            }

            return positions;
        }

        foreach (var d in deletes.Where(d => d.Content == FileContent.PositionDeletes))
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach (var (path, position) in ReadPositionDeletes(io, d))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (path == dataPath)
                {
                    positions.Add(position);
                }
            }
        }

        return positions;
    }

    internal static IEnumerable<(string Path, long Position)> ReadPositionDeletes(IFileIO io, DataFile file)
    {
        var format = FileFormats.Get(file.FileFormat);
        using var stream = EncryptedFiles.OpenRead(io, file.FilePath, file.KeyMetadata, out var nativeKey);
        foreach (var (_, row) in format.Read(stream, MetadataColumns.PositionDeleteSchema(), new ReadOptions { Encryption = nativeKey }))
        {
            yield return ((string)row[0]!, (long)row[1]!);
        }
    }
}

public static class TableReadExtensions
{
    /// <summary>Reads all rows of the table (or of a configured scan).</summary>
    public static IEnumerable<Record> ReadRows(this Table table, TableScan? scan = null, IReadOnlyList<string>? columns = null) =>
        new TableReader(table, scan, columns).Read();

    public static IEnumerable<Record> ReadRows(this TableScan scan, Table table, IReadOnlyList<string>? columns = null) =>
        new TableReader(table, scan, columns).Read();

    /// <summary>Streams rows with cooperative cancellation during planning and reading.</summary>
    public static IEnumerable<Record> ReadRows(this Table table, CancellationToken cancellationToken,
        TableScan? scan = null, IReadOnlyList<string>? columns = null) =>
        new TableReader(table, scan, columns).Read(cancellationToken);

    public static IEnumerable<Record> ReadRows(this TableScan scan, Table table, CancellationToken cancellationToken,
        IReadOnlyList<string>? columns = null) =>
        table.ReadRows(cancellationToken, scan, columns);
}
