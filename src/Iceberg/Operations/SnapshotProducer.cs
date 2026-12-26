using System.Globalization;
using Iceberg.Catalog;
using Iceberg.Encryption;
using Iceberg.Expressions;
using Iceberg.Manifests;
using Iceberg.Types;
using Iceberg.Updates;

namespace Iceberg.Operations;

/// <summary>Counts of file and row changes, rendered into the snapshot summary (spec Appendix F).</summary>
internal sealed class SummaryCounts
{
    public long AddedDataFiles, DeletedDataFiles, AddedRecords, DeletedRecords, AddedFilesSize, RemovedFilesSize;
    public long AddedDeleteFiles, RemovedDeleteFiles, AddedEqDeleteFiles, RemovedEqDeleteFiles, AddedPosDeleteFiles, RemovedPosDeleteFiles;
    public long AddedDvs, RemovedDvs, AddedPositionDeletes, RemovedPositionDeletes, AddedEqualityDeletes, RemovedEqualityDeletes;
    public long ManifestsCreated, ManifestsKept, ManifestsReplaced, EntriesProcessed;
    public readonly HashSet<(int, PartitionData)> ChangedPartitions = [];

    public void Added(DataFile f)
    {
        ChangedPartitions.Add((f.SpecId, f.Partition));
        AddedFilesSize += f.FileSizeInBytes;
        switch (f.Content)
        {
            case FileContent.Data:
                AddedDataFiles++;
                AddedRecords += f.RecordCount;
                break;
            case FileContent.PositionDeletes:
                AddedDeleteFiles++;
                AddedPositionDeletes += f.RecordCount;
                if (f.IsDeletionVector)
                {
                    AddedDvs++;
                }
                else
                {
                    AddedPosDeleteFiles++;
                }

                break;
            default:
                AddedDeleteFiles++;
                AddedEqDeleteFiles++;
                AddedEqualityDeletes += f.RecordCount;
                break;
        }
    }

    public void Removed(DataFile f)
    {
        ChangedPartitions.Add((f.SpecId, f.Partition));
        RemovedFilesSize += f.FileSizeInBytes;
        switch (f.Content)
        {
            case FileContent.Data:
                DeletedDataFiles++;
                DeletedRecords += f.RecordCount;
                break;
            case FileContent.PositionDeletes:
                RemovedDeleteFiles++;
                RemovedPositionDeletes += f.RecordCount;
                if (f.IsDeletionVector)
                {
                    RemovedDvs++;
                }
                else
                {
                    RemovedPosDeleteFiles++;
                }

                break;
            default:
                RemovedDeleteFiles++;
                RemovedEqDeleteFiles++;
                RemovedEqualityDeletes += f.RecordCount;
                break;
        }
    }

    public Dictionary<string, string> ToSummary(string operation, Snapshot? parent, IReadOnlyDictionary<string, string> extra)
    {
        var s = new Dictionary<string, string>(StringComparer.Ordinal) { ["operation"] = operation };
        void Put(string key, long value)
        {
            if (value != 0)
            {
                s[key] = value.ToString(CultureInfo.InvariantCulture);
            }
        }

        Put("added-data-files", AddedDataFiles);
        Put("deleted-data-files", DeletedDataFiles);
        Put("added-delete-files", AddedDeleteFiles);
        Put("removed-delete-files", RemovedDeleteFiles);
        Put("added-equality-delete-files", AddedEqDeleteFiles);
        Put("removed-equality-delete-files", RemovedEqDeleteFiles);
        Put("added-position-delete-files", AddedPosDeleteFiles);
        Put("removed-position-delete-files", RemovedPosDeleteFiles);
        Put("added-dvs", AddedDvs);
        Put("removed-dvs", RemovedDvs);
        Put("added-records", AddedRecords);
        Put("deleted-records", DeletedRecords);
        Put("added-files-size", AddedFilesSize);
        Put("removed-files-size", RemovedFilesSize);
        Put("added-position-deletes", AddedPositionDeletes);
        Put("removed-position-deletes", RemovedPositionDeletes);
        Put("added-equality-deletes", AddedEqualityDeletes);
        Put("removed-equality-deletes", RemovedEqualityDeletes);
        s["changed-partition-count"] = ChangedPartitions.Count.ToString(CultureInfo.InvariantCulture);

        // Totals carry forward from the parent's summary (absent → computed from zero for the first snapshot).
        void Total(string key, long delta)
        {
            long previous = 0;
            if (parent is not null && !(parent.Summary.TryGetValue(key, out var p) && long.TryParse(p, CultureInfo.InvariantCulture, out previous)))
            {
                return;
            }

            s[key] = Math.Max(0, previous + delta).ToString(CultureInfo.InvariantCulture);
        }

        Total("total-records", AddedRecords - DeletedRecords);
        Total("total-files-size", AddedFilesSize - RemovedFilesSize);
        Total("total-data-files", AddedDataFiles - DeletedDataFiles);
        Total("total-delete-files", AddedDeleteFiles - RemovedDeleteFiles);
        Total("total-position-deletes", AddedPositionDeletes - RemovedPositionDeletes);
        Total("total-equality-deletes", AddedEqualityDeletes - RemovedEqualityDeletes);
        s["manifests-created"] = ManifestsCreated.ToString(CultureInfo.InvariantCulture);
        s["manifests-kept"] = ManifestsKept.ToString(CultureInfo.InvariantCulture);
        s["manifests-replaced"] = ManifestsReplaced.ToString(CultureInfo.InvariantCulture);
        s["entries-processed"] = EntriesProcessed.ToString(CultureInfo.InvariantCulture);
        foreach (var (k, v) in extra)
        {
            s[k] = v;
        }

        return s;
    }
}

/// <summary>
/// Base for operations that produce a snapshot: writes manifests and the manifest list, assigns the
/// sequence number and (v3) row-id range, and adds the snapshot to the target branch.
/// </summary>
public abstract class SnapshotProducer : PendingUpdate
{
    private readonly Dictionary<string, string> _summaryProperties = new(StringComparer.Ordinal);
    private readonly List<string> _manifestLists = [];
    private readonly List<string> _writtenManifests = [];
    private int _attempt;
    private long? _snapshotId;

    private protected SnapshotProducer(Transaction t) : base(t) { }

    protected string TargetBranch { get; private set; } = SnapshotRef.MainBranch;
    protected bool StagedOnly { get; private set; }

    /// <summary>The id of the snapshot this operation produces (stable across retries).</summary>
    public long SnapshotId => _snapshotId ??= NewSnapshotId(Transaction.Current);

    protected abstract string Operation { get; }

    private protected abstract List<ManifestFile> ProduceManifests(TableMetadata metadata, Snapshot? parent, SummaryCounts counts);

    /// <summary>Checks the operation can still be applied to <paramref name="metadata"/> (conflict detection).</summary>
    private protected virtual void Validate(TableMetadata metadata, Snapshot? parent) { }

    private protected void SetSummaryProperty(string key, string value) => _summaryProperties[key] = value;

    private protected void SetBranch(string branch) => TargetBranch = branch;

    private protected void SetStageOnly() => StagedOnly = true;

    /// <summary>Spec: snapshot ids are random positive longs (uuid halves XOR'd), unique within the table.</summary>
    public static long NewSnapshotId(TableMetadata metadata)
    {
        while (true)
        {
            var g = Guid.NewGuid().ToByteArray();
            var id = (BitConverter.ToInt64(g, 0) ^ BitConverter.ToInt64(g, 8)) & long.MaxValue;
            if (id != 0 && metadata.SnapshotById(id) is null)
            {
                return id;
            }
        }
    }

    private protected Snapshot? ParentSnapshot(TableMetadata metadata) =>
        metadata.SnapshotByRef(TargetBranch) ?? (metadata.Refs.ContainsKey(TargetBranch) ? null : metadata.CurrentSnapshot);

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        if (metadata.SnapshotById(SnapshotId) is not null)
        {
            _snapshotId = NewSnapshotId(metadata);
        }

        var parent = ParentSnapshot(metadata);
        Validate(metadata, parent);
        var counts = new SummaryCounts();
        var manifests = ProduceManifests(metadata, parent, counts);
        counts.ManifestsCreated = manifests.Count(m => _writtenManifests.Contains(m.ManifestPath));
        counts.ManifestsKept = manifests.Count - counts.ManifestsCreated;

        var version = metadata.FormatVersion;
        var sequenceNumber = version >= 2 ? metadata.LastSequenceNumber + 1 : 0;
        long? firstRowId = version >= 3 ? metadata.NextRowId ?? 0 : null;
        var listLocation = new LocationProvider(metadata).NewMetadataLocation(LocationProvider.ManifestListName(SnapshotId, _attempt++));
        _manifestLists.Add(listLocation);
        var (_, nextRowId, key) = ManifestListWriter.Write(Transaction.Table.IO, listLocation, version, SnapshotId, parent?.SnapshotId,
            sequenceNumber, firstRowId, manifests, AvroCodec(metadata), TableEncryption.For(metadata));

        var snapshot = new Snapshot
        {
            SnapshotId = SnapshotId,
            ParentSnapshotId = parent?.SnapshotId,
            SequenceNumber = sequenceNumber,
            TimestampMs = Math.Max(TableMetadataBuilder.Now(), (parent?.TimestampMs ?? 0) + 1),
            ManifestList = listLocation,
            Summary = counts.ToSummary(Operation, parent, _summaryProperties),
            SchemaId = metadata.CurrentSchemaId,
            FirstRowId = firstRowId,
            AddedRows = version >= 3 ? nextRowId - firstRowId : null,
            KeyId = key?.KeyId,
        };

        var builder = Builder(metadata);
        if (key is not null)
        {
            builder.AddEncryptionKey(key);
        }

        builder.AddSnapshot(snapshot);
        if (!StagedOnly)
        {
            builder.SetBranchSnapshot(snapshot.SnapshotId, TargetBranch);
        }

        return builder.Build();
    }

    internal static string AvroCodec(TableMetadata metadata) =>
        metadata.Properties.GetValueOrDefault("write.avro.compression-codec", "gzip").ToLowerInvariant() switch
        {
            "gzip" => "deflate",
            "zstd" => "zstandard",
            "uncompressed" => "null",
            var c => c,
        };

    // ---- manifest helpers ----

    private protected ManifestWriter NewManifestWriter(TableMetadata metadata, PartitionSpec spec, ManifestContent content)
    {
        var location = new LocationProvider(metadata).NewMetadataLocation(LocationProvider.ManifestName(SnapshotId, _writtenManifests.Count));
        _writtenManifests.Add(location);
        return new ManifestWriter(Transaction.Table.IO, location, metadata.FormatVersion, spec, metadata.CurrentSchema, metadata.Schemas,
            SnapshotId, content, AvroCodec(metadata), TableEncryption.For(metadata));
    }

    internal ManifestWriter NewManifestWriterInternal(TableMetadata metadata, PartitionSpec spec) =>
        NewManifestWriter(metadata, spec, ManifestContent.Data);

    /// <summary>Writes new files into one manifest per (spec, content).</summary>
    private protected List<ManifestFile> WriteNewFiles(TableMetadata metadata, IEnumerable<DataFile> files, SummaryCounts counts, long? dataSequenceNumber = null)
    {
        var result = new List<ManifestFile>();
        foreach (var group in files.GroupBy(f => (f.SpecId, Content: f.Content == FileContent.Data ? ManifestContent.Data : ManifestContent.Deletes)))
        {
            var spec = metadata.SpecById(group.Key.SpecId) ?? throw new ValidationException($"Unknown partition spec {group.Key.SpecId}");
            using var writer = NewManifestWriter(metadata, spec, group.Key.Content);
            foreach (var f in group)
            {
                ValidateFile(metadata, spec, f);
                writer.Add(f, dataSequenceNumber);
                counts.Added(f);
            }

            result.Add(writer.Close());
        }

        return result;
    }

    private static void ValidateFile(TableMetadata metadata, PartitionSpec spec, DataFile f)
    {
        ValidationException.Check(f.Partition.Count == spec.Fields.Count,
            $"File {f.FilePath} has {f.Partition.Count} partition values but spec {spec.SpecId} has {spec.Fields.Count} fields");
        var version = metadata.FormatVersion;
        switch (f.Content)
        {
            case FileContent.Data:
                break;
            case FileContent.PositionDeletes when f.IsDeletionVector:
                ValidationException.Check(version >= 3, "Deletion vectors require format version 3");
                ValidationException.Check(f.ReferencedDataFile is not null && f.ContentOffset is not null && f.ContentSizeInBytes is not null,
                    "Deletion vectors require referenced_data_file, content_offset, and content_size_in_bytes");
                break;
            case FileContent.PositionDeletes:
                ValidationException.Check(version == 2, version < 2
                    ? "Delete files require format version 2"
                    : "Position delete files cannot be added to v3 tables; use deletion vectors");
                break;
            case FileContent.EqualityDeletes:
                ValidationException.Check(version >= 2, "Delete files require format version 2");
                ValidationException.Check(f.EqualityIds is { Count: > 0 }, "Equality delete files require equality_ids");
                break;
        }
    }

    /// <summary>Check each new DV against the files that will survive this commit, including on retries.</summary>
    private protected static void ValidateNewVectors(IEnumerable<DataFile> addedDeletes, IEnumerable<DataFile> retained, IEnumerable<DataFile> addedData)
    {
        var vectors = new Dictionary<string, DataFile>(StringComparer.Ordinal);
        foreach (var vector in addedDeletes.Where(d => d.IsDeletionVector))
        {
            var target = vector.ReferencedDataFile ?? throw new ValidationException($"Missing referenced data file for deletion vector {vector.FilePath}");
            ValidationException.Check(vectors.TryAdd(target, vector), $"Found more than one deletion vector for data file {target}");
        }

        var missing = vectors.Keys.ToHashSet(StringComparer.Ordinal);
        foreach (var file in retained.Concat(addedData))
        {
            if (file.Content == FileContent.Data && vectors.TryGetValue(file.FilePath, out var vector))
            {
                DeleteFileIndex.ValidatePartition(vector, file);
                missing.Remove(file.FilePath);
            }
            else if (file.IsDeletionVector && file.ReferencedDataFile is { } target)
            {
                ValidationException.Check(!vectors.ContainsKey(target), $"Found more than one deletion vector for data file {target}");
            }
        }

        ValidationException.Check(missing.Count == 0, $"Missing data files for deletion vectors: {string.Join(", ", missing)}");
    }

    /// <summary>All live entries of the parent snapshot, with their manifest.</summary>
    private protected List<(ManifestFile Manifest, ManifestEntry Entry)> LiveEntries(TableMetadata metadata, Snapshot? parent, ManifestContent? content = null)
    {
        if (parent is null)
        {
            return [];
        }

        var result = new List<(ManifestFile, ManifestEntry)>();
        foreach (var m in Transaction.Table.Manifests(parent))
        {
            if (content is not null && m.Content != content)
            {
                continue;
            }

            foreach (var e in Transaction.Table.ReadManifest(m, metadata).Where(e => e.IsLive))
            {
                result.Add((m, e));
            }
        }

        return result;
    }

    /// <summary>
    /// Copies the parent's manifests, rewriting those containing entries <paramref name="shouldDelete"/> selects
    /// (kept entries become EXISTING, removed ones DELETED). Returns the new list and the removed files.
    /// </summary>
    private protected (List<ManifestFile> Manifests, List<DataFile> Removed) FilterManifests(
        TableMetadata metadata, Snapshot? parent, Func<ManifestEntry, PartitionSpec, bool> shouldDelete, SummaryCounts counts)
    {
        var manifests = new List<ManifestFile>();
        var removed = new List<DataFile>();
        if (parent is null)
        {
            return (manifests, removed);
        }

        // Delete manifests may precede data manifests. Resolve the removed paths first so that
        // dropping a data file always retires its vector, even for a delete by filter or path.
        var inputs = Transaction.Table.Manifests(parent);
        var removedData = new HashSet<string>(StringComparer.Ordinal);
        var ordered = metadata.FormatVersion < 3 ? inputs : inputs.Where(m => m.Content == ManifestContent.Data)
            .Concat(inputs.Where(m => m.Content == ManifestContent.Deletes));
        foreach (var m in ordered)
        {
            var spec = LocationProvider.SpecOf(metadata, m);
            var entries = Transaction.Table.ReadManifest(m, metadata);
            counts.EntriesProcessed += entries.Count;
            var deletes = entries.Where(e => e.IsLive && (shouldDelete(e, spec)
                || (e.DataFile.IsDeletionVector && e.DataFile.ReferencedDataFile is { } path && removedData.Contains(path)))).ToHashSet();
            if (deletes.Count == 0)
            {
                manifests.Add(m);
                continue;
            }

            counts.ManifestsReplaced++;
            using var writer = NewManifestWriter(metadata, spec, m.Content);
            foreach (var e in entries)
            {
                if (deletes.Contains(e))
                {
                    writer.Delete(e);
                    counts.Removed(e.DataFile);
                    removed.Add(e.DataFile);
                    if (metadata.FormatVersion >= 3 && e.DataFile.Content == FileContent.Data)
                    {
                        removedData.Add(e.DataFile.FilePath);
                    }
                }
                else if (e.IsLive)
                {
                    writer.Existing(e);
                }
            }

            manifests.Add(writer.Close());
        }

        return (manifests, removed);
    }

    /// <summary>
    /// Delete-by-filter rule: whole files whose rows all match are removed; partial matches are an error.
    /// Rows match as they do for a scan (<see cref="Evaluator.Matches(Expression, PartitionData)"/>), so a
    /// file is never removed for rows the same filter would not return.
    /// </summary>
    private protected static bool FilterDeletes(Expression? boundFilter, TableMetadata metadata, ManifestEntry e, PartitionSpec spec, bool caseSensitive)
    {
        if (boundFilter is null)
        {
            return false;
        }

        var partitionType = ManifestSchemas.PartitionType(spec, metadata.Schemas);
        var file = e.DataFile;
        var strict = Evaluator.Matches(StrictProjection.Project(boundFilter, spec, partitionType), file.Partition);
        if (file.Content != FileContent.Data)
        {
            return strict;
        }

        if (strict || StrictMetricsEvaluator.AllRowsMatch(boundFilter, metadata.CurrentSchema, file))
        {
            return true;
        }

        var might = Evaluator.Matches(Projection.Inclusive(boundFilter, spec, partitionType), file.Partition)
            && InclusiveMetricsEvaluator.MightMatch(boundFilter, metadata.CurrentSchema, file, nullsMatchNegations: false);
        if (might)
        {
            throw new ValidationException($"Cannot delete file where some, but not all, rows match filter {boundFilter}: {file.FilePath}");
        }

        return false;
    }

    /// <summary>
    /// Fails if a snapshot committed after <paramref name="startingSnapshotId"/> added files of the given
    /// <paramref name="content"/> that could match <paramref name="filter"/> (null filter: any file conflicts).
    /// </summary>
    private protected void ValidateNoNewFiles(TableMetadata metadata, Snapshot? parent, long? startingSnapshotId, Expression? filter,
        bool caseSensitive, ManifestContent content, Func<DataFile, bool>? relevant = null)
    {
        if (parent is null || startingSnapshotId == parent.SnapshotId)
        {
            return;
        }

        var bound = filter is null ? null : Binder.Bind(metadata.CurrentSchema, filter, caseSensitive);
        foreach (var snapshot in metadata.Ancestors(parent))
        {
            if (snapshot.SnapshotId == startingSnapshotId)
            {
                break;
            }

            if (snapshot.Operation == "replace")
            {
                continue;
            }

            foreach (var m in Transaction.Table.Manifests(snapshot).Where(m => m.Content == content && m.AddedSnapshotId == snapshot.SnapshotId))
            {
                var spec = LocationProvider.SpecOf(metadata, m);
                var partitionType = ManifestSchemas.PartitionType(spec, metadata.Schemas);
                foreach (var e in Transaction.Table.ReadManifest(m, metadata).Where(e => e.Status == ManifestEntryStatus.Added && e.SnapshotId == snapshot.SnapshotId))
                {
                    var matches = bound is null
                        || (Evaluator.Evaluate(Projection.Inclusive(bound, spec, partitionType), e.DataFile.Partition)
                            && (content != ManifestContent.Data || InclusiveMetricsEvaluator.MightMatch(bound, metadata.CurrentSchema, e.DataFile)));
                    if (matches && (relevant is null || relevant(e.DataFile)))
                    {
                        throw new ValidationException(
                            $"Found conflicting {(content == ManifestContent.Data ? "data" : "delete")} file added in snapshot {snapshot.SnapshotId}: {e.DataFile.FilePath}");
                    }
                }
            }
        }
    }

    internal override void Committed(TableMetadata committed)
    {
        var snapshot = committed.SnapshotById(SnapshotId);
        var kept = snapshot is null ? new HashSet<string>() : Transaction.Table.Manifests(snapshot).Select(m => m.ManifestPath).ToHashSet(StringComparer.Ordinal);
        foreach (var path in _writtenManifests.Where(p => !kept.Contains(p)))
        {
            Transaction.Table.IO.Delete(path);
        }

        foreach (var list in _manifestLists.Where(l => l != snapshot?.ManifestList))
        {
            Transaction.Table.IO.Delete(list);
        }
    }

    internal override void Aborted()
    {
        foreach (var path in _writtenManifests.Concat(_manifestLists))
        {
            Transaction.Table.IO.Delete(path);
        }
    }
}

/// <summary>Common fluent options for snapshot-producing operations.</summary>
public abstract class SnapshotUpdate<TSelf> : SnapshotProducer where TSelf : SnapshotUpdate<TSelf>
{
    private protected SnapshotUpdate(Transaction t) : base(t) { }

    /// <summary>Commits to <paramref name="branch"/> instead of main (the branch is created from main if new).</summary>
    public TSelf ToBranch(string branch)
    {
        SetBranch(branch);
        return (TSelf)this;
    }

    /// <summary>Adds a custom snapshot summary property (e.g. <c>engine-name</c>).</summary>
    public TSelf Set(string property, string value)
    {
        SetSummaryProperty(property, value);
        return (TSelf)this;
    }

    /// <summary>Adds the snapshot without updating any branch (write-audit-publish staging).</summary>
    public TSelf StageOnly()
    {
        SetStageOnly();
        return (TSelf)this;
    }
}
