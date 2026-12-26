using System.Globalization;
using Iceberg.Catalog;
using Iceberg.Expressions;
using Iceberg.Manifests;

namespace Iceberg.Operations;

/// <summary>
/// Appends data files (operation <c>append</c>). The merging variant compacts small data manifests per
/// <c>commit.manifest.*</c> properties; the fast variant only adds a new manifest.
/// </summary>
public sealed class AppendFiles : SnapshotUpdate<AppendFiles>
{
    private readonly bool _merge;
    private readonly List<DataFile> _files = [];
    private readonly List<ManifestFile> _appendedManifests = [];
    private List<ManifestFile>? _newManifests;

    internal AppendFiles(Transaction t, bool merge) : base(t)
    {
        _merge = merge;
    }

    protected override string Operation => "append";

    public AppendFiles AppendFile(DataFile file)
    {
        ValidationException.Check(file.Content == FileContent.Data, "Only data files can be appended");
        _files.Add(file);
        _newManifests = null;
        return this;
    }

    /// <summary>Appends all ADDED entries of an existing manifest (it is copied, so it can be reused).</summary>
    public AppendFiles AppendManifest(ManifestFile manifest)
    {
        ValidationException.Check(manifest.Content == ManifestContent.Data, "Only data manifests can be appended");
        _appendedManifests.Add(manifest);
        _newManifests = null;
        return this;
    }

    private protected override List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts)
    {
        var appended = _appendedManifests
            .SelectMany(m => Transaction.Table.ReadManifest(m, metadata).Where(e => e.Status == ManifestEntryStatus.Added).Select(e => e.DataFile));

        // New manifests are written once and reused across commit retries.
        if (_newManifests is null)
        {
            var scratch = new SummaryCounts();
            _newManifests = WriteNewFiles(metadata, _files.Concat(appended), scratch);
        }

        foreach (var f in _files.Concat(appended))
        {
            counts.Added(f);
        }

        var parentManifests = parent is null ? [] : Transaction.Table.Manifests(parent).ToList();
        var all = _newManifests.Concat(parentManifests).ToList();
        return _merge ? ManifestMerger.Merge(this, metadata, all, counts) : all;
    }
}

/// <summary>Bin-packs small data manifests into larger ones (commit.manifest-merge.enabled and friends).</summary>
internal static class ManifestMerger
{
    public static List<ManifestFile> Merge(SnapshotProducer producer, TableMetadata metadata, List<ManifestFile> manifests, SummaryCounts counts)
    {
        var props = metadata.Properties;
        if (!bool.TryParse(props.GetValueOrDefault("commit.manifest-merge.enabled", "true"), out var enabled) || !enabled)
        {
            return manifests;
        }

        var minCount = int.Parse(props.GetValueOrDefault("commit.manifest.min-count-to-merge", "100"), CultureInfo.InvariantCulture);
        var targetSize = long.Parse(props.GetValueOrDefault("commit.manifest.target-size-bytes", (8L * 1024 * 1024).ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);
        var result = new List<ManifestFile>();
        foreach (var group in manifests.GroupBy(m => (m.Content, m.PartitionSpecId)))
        {
            var list = group.ToList();
            if (group.Key.Content != ManifestContent.Data || list.Count < minCount)
            {
                result.AddRange(list);
                continue;
            }

            var bin = new List<ManifestFile>();
            long binSize = 0;
            foreach (var m in list)
            {
                if (bin.Count > 0 && binSize + m.ManifestLength > targetSize)
                {
                    result.AddRange(WriteBin(producer, metadata, bin, counts));
                    bin = [];
                    binSize = 0;
                }

                bin.Add(m);
                binSize += m.ManifestLength;
            }

            result.AddRange(WriteBin(producer, metadata, bin, counts));
        }

        return result;
    }

    private static List<ManifestFile> WriteBin(SnapshotProducer producer, TableMetadata metadata, List<ManifestFile> bin, SummaryCounts counts)
    {
        if (bin.Count <= 1)
        {
            return bin;
        }

        var spec = LocationProvider.SpecOf(metadata, bin[0]);
        using var writer = producer.NewMergeWriter(metadata, spec);
        foreach (var m in bin)
        {
            counts.ManifestsReplaced++;
            var isNew = m.SequenceNumber == ManifestFile.Unassigned;
            foreach (var e in producer.Transaction.Table.ReadManifest(m, metadata))
            {
                if (isNew && e.Status == ManifestEntryStatus.Added)
                {
                    writer.Add(e.DataFile);
                }
                else if (e.Status == ManifestEntryStatus.Deleted && e.SnapshotId == producer.SnapshotId)
                {
                    writer.Delete(e);
                }
                else if (e.IsLive)
                {
                    writer.Existing(e);
                }
            }
        }

        return [writer.Close()];
    }

    internal static ManifestWriter NewMergeWriter(this SnapshotProducer producer, TableMetadata metadata, PartitionSpec spec) =>
        producer.NewManifestWriterInternal(metadata, spec);
}

/// <summary>Removes data files by path or by row filter (operation <c>delete</c>).</summary>
public sealed class DeleteFiles : SnapshotUpdate<DeleteFiles>
{
    private readonly HashSet<string> _paths = new(StringComparer.Ordinal);
    private Expression? _filter;
    private bool _caseSensitive = true;
    // Spec: delete operations must verify that the specific files they delete are still in the table.
    private bool _validateFilesExist = true;

    internal DeleteFiles(Transaction t) : base(t) { }

    protected override string Operation => "delete";

    public DeleteFiles DeleteFile(string path)
    {
        _paths.Add(path);
        return this;
    }

    public DeleteFiles DeleteFile(DataFile file) => DeleteFile(file.FilePath);

    /// <summary>Deletes every file whose rows all match; fails if a file matches only partially.</summary>
    public DeleteFiles DeleteFromRowFilter(Expression filter)
    {
        _filter = _filter is null ? filter : Expr.Or(_filter, filter);
        return this;
    }

    public DeleteFiles CaseSensitive(bool value)
    {
        _caseSensitive = value;
        return this;
    }

    /// <summary>Whether to fail the commit if an explicitly listed file is no longer in the table (default: true).</summary>
    public DeleteFiles ValidateFilesExist(bool validate = true)
    {
        _validateFilesExist = validate;
        return this;
    }

    private protected override List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts)
    {
        var bound = _filter is null ? null : Binder.Bind(metadata.CurrentSchema, _filter, _caseSensitive);
        var (manifests, removed) = FilterManifests(metadata, parent,
            (e, spec) => _paths.Contains(e.DataFile.FilePath) || FilterDeletes(bound, metadata, e, spec, _caseSensitive), counts);
        if (_validateFilesExist)
        {
            var missing = _paths.Except(removed.Select(f => f.FilePath)).ToList();
            ValidationException.Check(missing.Count == 0, $"Missing required files to delete: {string.Join(", ", missing)}");
        }

        return manifests;
    }
}

/// <summary>
/// Adds and removes data files, optionally by row filter (operation <c>overwrite</c>), with optional
/// serializable-isolation validation against files added since a starting snapshot.
/// </summary>
public sealed class OverwriteFiles : SnapshotUpdate<OverwriteFiles>
{
    private readonly List<DataFile> _added = [];
    private readonly HashSet<string> _deleted = new(StringComparer.Ordinal);
    private Expression? _rowFilter;
    private Expression? _conflictFilter;
    private long? _startingSnapshotId;
    private bool _caseSensitive = true;
    private bool _validateAddedMatchFilter;
    private bool _validateNoConflictingData;
    private bool _validateNoConflictingDeletes;
    private List<ManifestFile>? _newManifests;

    internal OverwriteFiles(Transaction t) : base(t) { }

    protected override string Operation => _deleted.Count == 0 && _rowFilter is null ? "append" : "overwrite";

    public OverwriteFiles AddFile(DataFile file)
    {
        _added.Add(file);
        _newManifests = null;
        return this;
    }

    public OverwriteFiles DeleteFile(DataFile file)
    {
        _deleted.Add(file.FilePath);
        return this;
    }

    public OverwriteFiles OverwriteByRowFilter(Expression filter)
    {
        _rowFilter = filter;
        return this;
    }

    public OverwriteFiles CaseSensitive(bool value)
    {
        _caseSensitive = value;
        return this;
    }

    /// <summary>Checks that every added file matches the overwrite filter.</summary>
    public OverwriteFiles ValidateAddedFilesMatchOverwriteFilter()
    {
        _validateAddedMatchFilter = true;
        return this;
    }

    public OverwriteFiles ValidateFromSnapshot(long snapshotId)
    {
        _startingSnapshotId = snapshotId;
        return this;
    }

    public OverwriteFiles ConflictDetectionFilter(Expression filter)
    {
        _conflictFilter = filter;
        return this;
    }

    public OverwriteFiles ValidateNoConflictingData()
    {
        _validateNoConflictingData = true;
        return this;
    }

    public OverwriteFiles ValidateNoConflictingDeletes()
    {
        _validateNoConflictingDeletes = true;
        return this;
    }

    private protected override void Validate(TableMetadata metadata, Snapshot? parent)
    {
        var filter = _conflictFilter ?? _rowFilter;
        if (_validateNoConflictingData)
        {
            ValidateNoNewFiles(metadata, parent, _startingSnapshotId, filter, _caseSensitive, ManifestContent.Data);
        }

        if (_validateNoConflictingDeletes)
        {
            ValidateNoNewFiles(metadata, parent, _startingSnapshotId, filter, _caseSensitive, ManifestContent.Deletes);
        }

        if (_validateAddedMatchFilter && _rowFilter is not null)
        {
            var bound = Binder.Bind(metadata.CurrentSchema, _rowFilter, _caseSensitive);
            foreach (var f in _added)
            {
                var spec = metadata.SpecById(f.SpecId)!;
                var partitionType = ManifestSchemas.PartitionType(spec, metadata.Schemas);
                var all = Evaluator.Matches(StrictProjection.Project(bound, spec, partitionType), f.Partition)
                    || StrictMetricsEvaluator.AllRowsMatch(bound, metadata.CurrentSchema, f);
                ValidationException.Check(all, $"Cannot append file with rows that do not match filter {_rowFilter}: {f.FilePath}");
            }
        }
    }

    private protected override List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts)
    {
        var bound = _rowFilter is null ? null : Binder.Bind(metadata.CurrentSchema, _rowFilter, _caseSensitive);
        var (manifests, removed) = FilterManifests(metadata, parent,
            (e, spec) => _deleted.Contains(e.DataFile.FilePath) || FilterDeletes(bound, metadata, e, spec, _caseSensitive), counts);
        var missing = _deleted.Except(removed.Select(f => f.FilePath)).ToList();
        ValidationException.Check(missing.Count == 0, $"Missing required files to delete: {string.Join(", ", missing)}");

        _newManifests ??= WriteNewFiles(metadata, _added, new SummaryCounts());
        foreach (var f in _added)
        {
            counts.Added(f);
        }

        return [.. _newManifests, .. manifests];
    }
}

/// <summary>
/// Row-level changes (v2+): adds data files and delete files (position, equality, or v3 deletion vectors),
/// with validation that referenced data files still exist and no conflicting files were added.
/// </summary>
public sealed class RowDelta : SnapshotUpdate<RowDelta>
{
    private readonly List<DataFile> _addedRows = [];
    private readonly List<DataFile> _addedDeletes = [];
    private readonly HashSet<string> _removedRows = new(StringComparer.Ordinal);
    private readonly HashSet<ContentFileId> _removedDeletes = [];
    private readonly HashSet<string> _referencedDataFiles = new(StringComparer.Ordinal);
    private string? _vectorBranch;
    private Expression? _conflictFilter;
    private long? _startingSnapshotId;
    private bool _caseSensitive = true;
    private bool _validateDeletedFiles;
    private bool _validateNoConflictingData;
    private bool _validateNoConflictingDeletes;
    private List<ManifestFile>? _newManifests;

    internal RowDelta(Transaction t) : base(t) { }

    internal Snapshot? DeletionVectorSnapshot()
    {
        // DeletePositions materializes its vectors before commit, using this branch's prior deletes.
        _vectorBranch ??= TargetBranch;
        return ParentSnapshot(Transaction.Current);
    }

    protected override string Operation =>
        _addedDeletes.Count > 0 || _removedRows.Count > 0 || _removedDeletes.Count > 0
            ? (_addedRows.Count > 0 ? "overwrite" : "delete")
            : "append";

    public RowDelta AddRows(DataFile file)
    {
        ValidationException.Check(file.Content == FileContent.Data, "AddRows expects a data file");
        _addedRows.Add(file);
        _newManifests = null;
        return this;
    }

    public RowDelta AddDeletes(DataFile deleteFile)
    {
        ValidationException.Check(deleteFile.Content != FileContent.Data, "AddDeletes expects a delete file");
        _addedDeletes.Add(deleteFile);
        _newManifests = null;
        return this;
    }

    public RowDelta RemoveRows(DataFile file)
    {
        ValidationException.Check(file.Content == FileContent.Data, "RemoveRows expects a data file");
        _removedRows.Add(file.FilePath);
        return this;
    }

    /// <summary>Removes a delete file, e.g. a DV or position delete file being replaced by a merged DV.</summary>
    public RowDelta RemoveDeletes(DataFile deleteFile)
    {
        ValidationException.Check(deleteFile.Content != FileContent.Data, "RemoveDeletes expects a delete file");
        _removedDeletes.Add(deleteFile.Identity);
        return this;
    }

    public RowDelta CaseSensitive(bool value)
    {
        _caseSensitive = value;
        return this;
    }

    public RowDelta ValidateFromSnapshot(long snapshotId)
    {
        _startingSnapshotId = snapshotId;
        return this;
    }

    /// <summary>Fails if any of these data files (referenced by new position deletes) were removed concurrently.</summary>
    public RowDelta ValidateDataFilesExist(IEnumerable<string> paths)
    {
        _referencedDataFiles.UnionWith(paths);
        return this;
    }

    public RowDelta ValidateDeletedFiles()
    {
        _validateDeletedFiles = true;
        return this;
    }

    public RowDelta ConflictDetectionFilter(Expression filter)
    {
        _conflictFilter = filter;
        return this;
    }

    public RowDelta ValidateNoConflictingDataFiles()
    {
        _validateNoConflictingData = true;
        return this;
    }

    public RowDelta ValidateNoConflictingDeleteFiles()
    {
        _validateNoConflictingDeletes = true;
        return this;
    }

    private protected override void Validate(TableMetadata metadata, Snapshot? parent)
    {
        ValidationException.Check(metadata.FormatVersion >= 2 || _addedDeletes.Count == 0, "Delete files require format version 2");
        ValidationException.Check(_vectorBranch is null || _vectorBranch == TargetBranch, "Call ToBranch before DeletePositions");
        if (_validateNoConflictingData)
        {
            ValidateNoNewFiles(metadata, parent, _startingSnapshotId, _conflictFilter, _caseSensitive, ManifestContent.Data);
        }

        if (_validateNoConflictingDeletes)
        {
            ValidateNoNewFiles(metadata, parent, _startingSnapshotId, _conflictFilter, _caseSensitive, ManifestContent.Deletes);
        }

        var addsVectors = _addedDeletes.Any(d => d.IsDeletionVector);
        if (!addsVectors && !_validateDeletedFiles && _referencedDataFiles.Count == 0)
        {
            return;
        }

        var live = LiveEntries(metadata, parent);
        if (_referencedDataFiles.Count > 0)
        {
            var liveData = live.Where(x => x.Entry.DataFile.Content == FileContent.Data).Select(x => x.Entry.DataFile.FilePath).ToHashSet(StringComparer.Ordinal);
            var missing = _referencedDataFiles.Where(p => !liveData.Contains(p) && _addedRows.All(a => a.FilePath != p)).ToList();
            ValidationException.Check(missing.Count == 0, $"Cannot commit, missing data files: {string.Join(", ", missing)}");
        }

        if (_validateDeletedFiles)
        {
            var liveFiles = live.Select(x => x.Entry.DataFile.Identity).ToHashSet();
            var missing = _removedRows.Select(p => new ContentFileId(p)).Concat(_removedDeletes)
                .Where(id => !liveFiles.Contains(id)).Select(id => id.Path).ToList();
            ValidationException.Check(missing.Count == 0, $"Cannot commit, files to remove are missing: {string.Join(", ", missing)}");
        }

        if (addsVectors)
        {
            ValidateNewVectors(_addedDeletes, live.Select(x => x.Entry.DataFile).Where(f => !Removes(f)), _addedRows);
        }
    }

    private bool Removes(DataFile file) => file.Content == FileContent.Data
        ? _removedRows.Contains(file.FilePath)
        : _removedDeletes.Contains(file.Identity);

    private protected override List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts)
    {
        var (manifests, _) = FilterManifests(metadata, parent, (e, _) => Removes(e.DataFile), counts);
        _newManifests ??= WriteNewFiles(metadata, _addedRows.Concat(_addedDeletes), new SummaryCounts());
        foreach (var f in _addedRows.Concat(_addedDeletes))
        {
            counts.Added(f);
        }

        return [.. _newManifests, .. manifests];
    }
}

/// <summary>
/// Replaces files with others holding the same rows, e.g. compaction (operation <c>replace</c>). Added data
/// files can keep an older data sequence number so earlier equality deletes still apply.
/// </summary>
public sealed class RewriteFiles : SnapshotUpdate<RewriteFiles>
{
    private readonly List<DataFile> _addedData = [];
    private readonly List<DataFile> _addedDeletes = [];
    private readonly HashSet<ContentFileId> _deletedFiles = [];
    private long? _dataSequenceNumber;
    private long? _startingSnapshotId;
    private long? _firstAppliedTo;
    private bool _applied;
    private List<ManifestFile>? _newManifests;

    internal RewriteFiles(Transaction t) : base(t) { }

    protected override string Operation => "replace";

    public RewriteFiles DeleteFile(DataFile file)
    {
        _deletedFiles.Add(file.Identity);
        return this;
    }

    public RewriteFiles AddFile(DataFile file)
    {
        (file.Content == FileContent.Data ? _addedData : _addedDeletes).Add(file);
        _newManifests = null;
        return this;
    }

    public RewriteFiles RewriteFilesWith(IEnumerable<DataFile> toDelete, IEnumerable<DataFile> toAdd)
    {
        foreach (var f in toDelete)
        {
            DeleteFile(f);
        }

        foreach (var f in toAdd)
        {
            AddFile(f);
        }

        return this;
    }

    /// <summary>Data sequence number for the added data files (defaults to the new snapshot's).</summary>
    public RewriteFiles DataSequenceNumber(long sequenceNumber)
    {
        _dataSequenceNumber = sequenceNumber;
        _newManifests = null;
        return this;
    }

    /// <summary>
    /// Fails if delete files that could apply to the rewritten data were added after this snapshot. Set it to
    /// the snapshot the replaced files were read from. Without it, the check covers the commits that land
    /// after this rewrite is first applied, which is only enough if the files were read from that same state.
    /// </summary>
    public RewriteFiles ValidateFromSnapshot(long snapshotId)
    {
        _startingSnapshotId = snapshotId;
        return this;
    }

    private protected override void Validate(TableMetadata metadata, Snapshot? parent)
    {
        if (_addedDeletes.Any(d => d.IsDeletionVector))
        {
            var retained = LiveEntries(metadata, parent).Select(x => x.Entry.DataFile).Where(f => !_deletedFiles.Contains(f.Identity));
            ValidateNewVectors(_addedDeletes, retained, _addedData);
        }

        var head = parent;
        var start = _startingSnapshotId;
        if (start is null)
        {
            // Snapshots staged earlier in this transaction are the caller's own changes, not concurrent ones.
            while (head is not null && Transaction.Base?.SnapshotById(head.SnapshotId) is null)
            {
                head = head.ParentSnapshotId is { } parentId ? metadata.SnapshotById(parentId) : null;
            }

            if (!_applied)
            {
                _firstAppliedTo = head?.SnapshotId;
                _applied = true;
            }

            start = _firstAppliedTo;
        }

        if (head is null || head.SnapshotId == start)
        {
            return;
        }

        // A delete added since then for a replaced file would be dropped with it and its rows would come back.
        var deletedPartitions = LiveEntries(metadata, parent, ManifestContent.Data)
            .Where(x => _deletedFiles.Contains(x.Entry.DataFile.Identity))
            .Select(x => (x.Entry.DataFile.SpecId, x.Entry.DataFile.Partition)).ToHashSet();
        ValidateNoNewFiles(metadata, head, start, null, true, ManifestContent.Deletes,
            d => (d.ReferencedDataFile is null || _deletedFiles.Contains(new ContentFileId(d.ReferencedDataFile)))
                && (deletedPartitions.Contains((d.SpecId, d.Partition)) || metadata.SpecById(d.SpecId)?.IsUnpartitioned == true));
    }

    private protected override List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts)
    {
        var (manifests, removed) = FilterManifests(metadata, parent, (e, _) => _deletedFiles.Contains(e.DataFile.Identity), counts);
        var missing = _deletedFiles.Except(removed.Select(f => f.Identity)).Select(id => id.Path).ToList();
        ValidationException.Check(missing.Count == 0, $"Missing required files to delete: {string.Join(", ", missing)}");

        if (_newManifests is null)
        {
            _newManifests = WriteNewFiles(metadata, _addedData, new SummaryCounts(), _dataSequenceNumber);
            _newManifests.AddRange(WriteNewFiles(metadata, _addedDeletes, new SummaryCounts()));
        }

        foreach (var f in _addedData.Concat(_addedDeletes))
        {
            counts.Added(f);
        }

        return [.. _newManifests, .. manifests];
    }
}

/// <summary>Dynamic partition overwrite: replaces every partition that receives new files (operation <c>overwrite</c>).</summary>
public sealed class ReplacePartitions : SnapshotUpdate<ReplacePartitions>
{
    private readonly List<DataFile> _added = [];
    private long? _startingSnapshotId;
    private bool _validateNoConflictingData;
    private bool _validateNoConflictingDeletes;
    private List<ManifestFile>? _newManifests;

    internal ReplacePartitions(Transaction t) : base(t) { }

    protected override string Operation => "overwrite";

    public ReplacePartitions AddFile(DataFile file)
    {
        _added.Add(file);
        _newManifests = null;
        return this;
    }

    public ReplacePartitions ValidateFromSnapshot(long snapshotId)
    {
        _startingSnapshotId = snapshotId;
        return this;
    }

    public ReplacePartitions ValidateNoConflictingData()
    {
        _validateNoConflictingData = true;
        return this;
    }

    public ReplacePartitions ValidateNoConflictingDeletes()
    {
        _validateNoConflictingDeletes = true;
        return this;
    }

    private bool Replaced(TableMetadata metadata, DataFile f) =>
        metadata.SpecById(f.SpecId)?.IsUnpartitioned == true && _added.Any(a => a.SpecId == f.SpecId)
        || _added.Any(a => a.SpecId == f.SpecId && a.Partition.Equals(f.Partition));

    private protected override void Validate(TableMetadata metadata, Snapshot? parent)
    {
        if (_validateNoConflictingData)
        {
            ValidateNoNewFiles(metadata, parent, _startingSnapshotId, null, true, ManifestContent.Data, f => Replaced(metadata, f));
        }

        if (_validateNoConflictingDeletes)
        {
            ValidateNoNewFiles(metadata, parent, _startingSnapshotId, null, true, ManifestContent.Deletes, f => Replaced(metadata, f));
        }
    }

    private protected override List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts)
    {
        var (manifests, _) = FilterManifests(metadata, parent, (e, _) => Replaced(metadata, e.DataFile), counts);
        _newManifests ??= WriteNewFiles(metadata, _added, new SummaryCounts());
        foreach (var f in _added)
        {
            counts.Added(f);
        }

        return [.. _newManifests, .. manifests];
    }
}

/// <summary>
/// Applies the changes of another snapshot (typically a staged WAP append) to the current branch: fast-forwards
/// when possible, otherwise re-commits its added files as a new snapshot (summary <c>source-snapshot-id</c>).
/// </summary>
public sealed class CherryPick : SnapshotUpdate<CherryPick>
{
    private long? _sourceId;

    internal CherryPick(Transaction t) : base(t) { }

    protected override string Operation => "append";

    public CherryPick Cherrypick(long snapshotId)
    {
        _sourceId = snapshotId;
        return this;
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        var source = metadata.SnapshotById(_sourceId ?? throw new ValidationException("No snapshot to cherry-pick"))
            ?? throw new ValidationException($"Cannot cherry-pick unknown snapshot {_sourceId}");
        var current = metadata.SnapshotByRef(TargetBranch);
        if (source.ParentSnapshotId == current?.SnapshotId)
        {
            // Fast-forward: the staged snapshot was built on the branch head.
            return Builder(metadata).SetBranchSnapshot(source.SnapshotId, TargetBranch).Build();
        }

        ValidationException.Check(source.Operation == "append", $"Can only cherry-pick append snapshots, not {source.Operation}");
        if (source.Summary.TryGetValue("wap.id", out var wapId))
        {
            SetSummaryProperty("published-wap-id", wapId);
        }

        SetSummaryProperty("source-snapshot-id", source.SnapshotId.ToString(CultureInfo.InvariantCulture));
        return base.ApplyTo(metadata);
    }

    private protected override List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts)
    {
        var source = metadata.SnapshotById(_sourceId!.Value)!;
        var added = Transaction.Table.Manifests(source)
            .Where(m => m.Content == ManifestContent.Data && m.AddedSnapshotId == source.SnapshotId)
            .SelectMany(m => Transaction.Table.ReadManifest(m, metadata))
            .Where(e => e.Status == ManifestEntryStatus.Added && e.SnapshotId == source.SnapshotId)
            .Select(e => e.DataFile with { DataSequenceNumber = null, FileSequenceNumber = null })
            .ToList();
        var newManifests = WriteNewFiles(metadata, added, counts);
        return [.. newManifests, .. parent is null ? [] : Transaction.Table.Manifests(parent)];
    }
}
