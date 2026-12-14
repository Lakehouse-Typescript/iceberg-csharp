using System.Globalization;
using Iceberg.Encryption;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Updates;

namespace Iceberg.Operations;

/// <summary>Branch and tag management, rollback, and per-reference retention settings.</summary>
public sealed class ManageSnapshots : PendingUpdate
{
    private readonly List<Func<TableMetadata, TableMetadataBuilder, TableMetadataBuilder>> _ops = [];

    internal ManageSnapshots(Transaction t) : base(t) { }

    private ManageSnapshots Add(Func<TableMetadata, TableMetadataBuilder, TableMetadataBuilder> op)
    {
        _ops.Add(op);
        return this;
    }

    private static SnapshotRef Require(TableMetadata m, string name, SnapshotRefType? type = null)
    {
        var r = m.Refs.GetValueOrDefault(name) ?? throw new ValidationException($"Ref does not exist: {name}");
        ValidationException.Check(type is null || r.Type == type, $"Ref {name} is a {r.Type.ToString().ToLowerInvariant()}, not a {type?.ToString().ToLowerInvariant()}");
        return r;
    }

    /// <summary>Creates a branch at <paramref name="snapshotId"/> (default: the current snapshot).</summary>
    public ManageSnapshots CreateBranch(string name, long? snapshotId = null) => Add((m, b) =>
    {
        ValidationException.Check(!m.Refs.ContainsKey(name), $"Ref {name} already exists");
        var id = snapshotId ?? m.CurrentSnapshotId ?? throw new ValidationException("Cannot create a branch of an empty table");
        return b.SetRef(name, new SnapshotRef(id, SnapshotRefType.Branch));
    });

    public ManageSnapshots CreateTag(string name, long snapshotId) => Add((m, b) =>
    {
        ValidationException.Check(!m.Refs.ContainsKey(name), $"Ref {name} already exists");
        return b.SetRef(name, new SnapshotRef(snapshotId, SnapshotRefType.Tag));
    });

    public ManageSnapshots RemoveBranch(string name) => Add((m, b) =>
    {
        ValidationException.Check(name != SnapshotRef.MainBranch, "Cannot remove the main branch");
        Require(m, name, SnapshotRefType.Branch);
        return b.RemoveRef(name);
    });

    public ManageSnapshots RemoveTag(string name) => Add((m, b) =>
    {
        Require(m, name, SnapshotRefType.Tag);
        return b.RemoveRef(name);
    });

    public ManageSnapshots RenameBranch(string name, string newName) => Add((m, b) =>
    {
        ValidationException.Check(name != SnapshotRef.MainBranch, "Cannot rename the main branch");
        var r = Require(m, name, SnapshotRefType.Branch);
        ValidationException.Check(!m.Refs.ContainsKey(newName), $"Ref {newName} already exists");
        return b.RemoveRef(name).SetRef(newName, r);
    });

    public ManageSnapshots ReplaceBranch(string name, long snapshotId) => Add((m, b) =>
    {
        var r = Require(m, name, SnapshotRefType.Branch);
        return b.SetRef(name, r with { SnapshotId = snapshotId });
    });

    public ManageSnapshots ReplaceTag(string name, long snapshotId) => Add((m, b) =>
    {
        var r = Require(m, name, SnapshotRefType.Tag);
        return b.SetRef(name, r with { SnapshotId = snapshotId });
    });

    /// <summary>Moves <paramref name="branch"/> to the head of <paramref name="to"/>; the branch head must be an ancestor.</summary>
    public ManageSnapshots FastForwardBranch(string branch, string to) => Add((m, b) =>
    {
        var target = Require(m, to);
        var source = m.Refs.GetValueOrDefault(branch);
        if (source is not null)
        {
            ValidationException.Check(source.Type == SnapshotRefType.Branch, $"{branch} is not a branch");
            var head = m.SnapshotById(target.SnapshotId)!;
            ValidationException.Check(m.Ancestors(head).Any(s => s.SnapshotId == source.SnapshotId),
                $"Cannot fast-forward: {branch} is not an ancestor of {to}");
        }

        return b.SetRef(branch, (source ?? new SnapshotRef(target.SnapshotId, SnapshotRefType.Branch)) with { SnapshotId = target.SnapshotId });
    });

    /// <summary>Sets main to any snapshot.</summary>
    public ManageSnapshots SetCurrentSnapshot(long snapshotId) => Add((m, b) =>
    {
        ValidationException.Check(m.SnapshotById(snapshotId) is not null, $"Unknown snapshot {snapshotId}");
        return b.SetBranchSnapshot(snapshotId);
    });

    /// <summary>Rolls main back to an ancestor of the current snapshot.</summary>
    public ManageSnapshots RollbackTo(long snapshotId) => Add((m, b) =>
    {
        var current = m.CurrentSnapshot ?? throw new ValidationException("Cannot roll back an empty table");
        ValidationException.Check(m.Ancestors(current).Any(s => s.SnapshotId == snapshotId),
            $"Cannot roll back to snapshot {snapshotId}: not an ancestor of the current state");
        return b.SetBranchSnapshot(snapshotId);
    });

    /// <summary>Rolls main back to the last ancestor committed strictly before <paramref name="timestampMs"/>.</summary>
    public ManageSnapshots RollbackToTime(long timestampMs) => Add((m, b) =>
    {
        var current = m.CurrentSnapshot ?? throw new ValidationException("Cannot roll back an empty table");
        var target = m.Ancestors(current).FirstOrDefault(s => s.TimestampMs < timestampMs)
            ?? throw new ValidationException($"No ancestor older than {timestampMs}");
        return b.SetBranchSnapshot(target.SnapshotId);
    });

    public ManageSnapshots SetMinSnapshotsToKeep(string branch, int count) => Add((m, b) =>
        b.SetRef(branch, Require(m, branch, SnapshotRefType.Branch) with { MinSnapshotsToKeep = count }));

    public ManageSnapshots SetMaxSnapshotAgeMs(string branch, long ageMs) => Add((m, b) =>
        b.SetRef(branch, Require(m, branch, SnapshotRefType.Branch) with { MaxSnapshotAgeMs = ageMs }));

    public ManageSnapshots SetMaxRefAgeMs(string name, long ageMs) => Add((m, b) =>
        b.SetRef(name, Require(m, name) with { MaxRefAgeMs = ageMs }));

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        var b = Builder(metadata);
        var current = metadata;
        foreach (var op in _ops)
        {
            b = op(current, b);
            current = b.Build();
            b = TableMetadataBuilder.From(current);
        }

        // Rebuild from the original base so the metadata log records the previous file once.
        var result = Builder(metadata);
        foreach (var name in metadata.Refs.Keys.Except(current.Refs.Keys).ToList())
        {
            result.RemoveRef(name);
        }

        foreach (var (name, r) in current.Refs)
        {
            result.SetRef(name, r);
        }

        if (current.CurrentSnapshotId is null)
        {
            result.RemoveRef(SnapshotRef.MainBranch);
        }

        return result.Build();
    }
}

/// <summary>
/// Expires snapshots per the spec's retention policy (refs' and table <c>history.expire.*</c> settings) and
/// deletes files that are no longer reachable from any retained snapshot.
/// </summary>
public sealed class ExpireSnapshots : PendingUpdate
{
    public const string MaxSnapshotAgeProperty = "history.expire.max-snapshot-age-ms";
    public const string MinSnapshotsToKeepProperty = "history.expire.min-snapshots-to-keep";
    public const string MaxRefAgeProperty = "history.expire.max-ref-age-ms";

    private readonly HashSet<long> _explicit = [];
    private long? _olderThan;
    private int? _retainLast;
    private bool _cleanFiles = true;
    private bool _cleanMetadata;
    private Action<string>? _deleteWith;
    private TableMetadata? _before;

    internal ExpireSnapshots(Transaction t) : base(t) { }

    public ExpireSnapshots ExpireSnapshotId(long snapshotId)
    {
        _explicit.Add(snapshotId);
        return this;
    }

    public ExpireSnapshots ExpireOlderThan(long timestampMs)
    {
        _olderThan = timestampMs;
        return this;
    }

    public ExpireSnapshots RetainLast(int count)
    {
        ValidationException.Check(count >= 1, "Must retain at least one snapshot");
        _retainLast = count;
        return this;
    }

    public ExpireSnapshots CleanExpiredFiles(bool clean)
    {
        _cleanFiles = clean;
        return this;
    }

    /// <summary>Also removes partition specs and schemas no longer used by the current state or any retained snapshot.</summary>
    public ExpireSnapshots CleanExpiredMetadata(bool clean)
    {
        _cleanMetadata = clean;
        return this;
    }

    public ExpireSnapshots DeleteWith(Action<string> delete)
    {
        _deleteWith = delete;
        return this;
    }

    /// <summary>The snapshot ids that would be expired from <paramref name="metadata"/>.</summary>
    public IReadOnlyList<long> Apply(TableMetadata metadata)
    {
        long Prop(string key, long def) => metadata.Properties.TryGetValue(key, out var v) ? long.Parse(v, CultureInfo.InvariantCulture) : def;
        var now = TableMetadataBuilder.Now();
        var defaultMaxAge = Prop(MaxSnapshotAgeProperty, 5L * 24 * 3600 * 1000);
        var defaultMinKeep = (int)Prop(MinSnapshotsToKeepProperty, 1);
        var defaultMaxRefAge = Prop(MaxRefAgeProperty, long.MaxValue);
        var cutoff = _olderThan ?? now - defaultMaxAge;

        var retained = new HashSet<long>();
        var refs = new Dictionary<string, SnapshotRef>(metadata.Refs);

        // 2. drop refs (other than main) whose snapshot is older than their max ref age
        foreach (var (name, r) in metadata.Refs)
        {
            var snapshot = metadata.SnapshotById(r.SnapshotId);
            var maxRefAge = r.MaxRefAgeMs ?? defaultMaxRefAge;
            if (name != SnapshotRef.MainBranch && snapshot is not null && maxRefAge != long.MaxValue && now - snapshot.TimestampMs > maxRefAge)
            {
                refs.Remove(name);
            }
        }

        // 3–4. keep ref heads and, for branches, their ancestors within the age / count limits
        foreach (var (name, r) in refs)
        {
            retained.Add(r.SnapshotId);
            if (r.Type != SnapshotRefType.Branch || metadata.SnapshotById(r.SnapshotId) is not { } head)
            {
                continue;
            }

            var minKeep = _retainLast ?? r.MinSnapshotsToKeep ?? defaultMinKeep;
            var branchCutoff = _olderThan ?? (r.MaxSnapshotAgeMs is { } age ? now - age : cutoff);
            var kept = 0;
            foreach (var s in metadata.Ancestors(head))
            {
                if (s.TimestampMs < branchCutoff && kept >= minKeep)
                {
                    break;
                }

                retained.Add(s.SnapshotId);
                kept++;
            }
        }

        // Snapshots outside every ref's history (e.g. staged WAP snapshots) are kept until they age out.
        var reachable = refs.Values.SelectMany(r => metadata.SnapshotById(r.SnapshotId) is { } h ? metadata.Ancestors(h).Select(s => s.SnapshotId) : []).ToHashSet();
        foreach (var s in metadata.Snapshots.Where(s => !reachable.Contains(s.SnapshotId) && s.TimestampMs >= cutoff))
        {
            retained.Add(s.SnapshotId);
        }

        foreach (var id in _explicit)
        {
            ValidationException.Check(!refs.Values.Any(r => r.SnapshotId == id), $"Cannot expire snapshot {id}: it is referenced by a branch or tag");
            retained.Remove(id);
        }

        return metadata.Snapshots.Select(s => s.SnapshotId).Where(id => !retained.Contains(id)).ToList();
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        _before = metadata;
        var expired = Apply(metadata);
        var b = Builder(metadata);
        foreach (var name in metadata.Refs.Where(r => r.Key != SnapshotRef.MainBranch && expired.Contains(r.Value.SnapshotId)).Select(r => r.Key))
        {
            b.RemoveRef(name);
        }

        b.RemoveSnapshots(expired);
        if (_cleanMetadata)
        {
            var retained = metadata.Snapshots.Where(s => !expired.Contains(s.SnapshotId)).ToList();
            var usedSchemas = retained.Select(s => s.SchemaId).OfType<int>().Append(metadata.CurrentSchemaId).ToHashSet();
            var manifests = retained.SelectMany(s => ManifestLists.Read(Transaction.Table.IO, s, metadata))
                .DistinctBy(m => m.ManifestPath).ToList();
            var usedSpecs = manifests.Select(m => m.PartitionSpecId).Append(metadata.DefaultSpecId).ToHashSet();
            var equalityIds = manifests.Where(m => m.Content == ManifestContent.Deletes)
                .SelectMany(m => Transaction.Table.ReadManifest(m, metadata))
                .Where(e => e.IsLive && e.DataFile.Content == FileContent.EqualityDeletes)
                .SelectMany(e => e.DataFile.EqualityIds ?? []).ToHashSet();
            foreach (var oldSchema in metadata.Schemas.OrderByDescending(s => s.SchemaId))
            {
                if (equalityIds.RemoveWhere(id => oldSchema.FindField(id) is not null) != 0)
                {
                    usedSchemas.Add(oldSchema.SchemaId);
                }
            }

            b.RemoveSchemas(metadata.Schemas.Select(s => s.SchemaId).Where(id => !usedSchemas.Contains(id)).ToList());
            b.RemovePartitionSpecs(metadata.PartitionSpecs.Select(s => s.SpecId).Where(id => !usedSpecs.Contains(id)).ToList());
        }

        return b.Build();
    }

    internal override void Committed(TableMetadata committed)
    {
        if (_cleanFiles && _before is not null)
        {
            Maintenance.DeleteUnreachableFiles(Transaction.Table.IO, _before, committed, _deleteWith);
        }
    }
}

/// <summary>File cleanup helpers shared by snapshot expiration and table purge.</summary>
public static class Maintenance
{
    private sealed record Reachable(HashSet<string> ManifestLists, HashSet<string> Manifests, HashSet<string> ContentFiles, HashSet<string> Statistics);

    private static Reachable Collect(IFileIO io, TableMetadata metadata, IEnumerable<Snapshot> snapshots, bool liveOnly)
    {
        var r = new Reachable(new(StringComparer.Ordinal), new(StringComparer.Ordinal), new(StringComparer.Ordinal), new(StringComparer.Ordinal));
        foreach (var s in snapshots)
        {
            if (s.ManifestList is not null)
            {
                r.ManifestLists.Add(s.ManifestList);
            }

            foreach (var m in ManifestLists.Read(io, s, metadata))
            {
                if (!r.Manifests.Add(m.ManifestPath))
                {
                    continue;
                }

                using var stream = EncryptedFiles.OpenRead(io, m.ManifestPath, m.KeyMetadata);
                foreach (var e in ManifestReader.Read(stream, m, metadata))
                {
                    if (!liveOnly || e.IsLive)
                    {
                        r.ContentFiles.Add(e.DataFile.FilePath);
                    }
                }
            }
        }

        foreach (var st in metadata.Statistics.Where(st => snapshots.Any(s => s.SnapshotId == st.SnapshotId)))
        {
            r.Statistics.Add(st.StatisticsPath);
        }

        foreach (var st in metadata.PartitionStatistics.Where(st => snapshots.Any(s => s.SnapshotId == st.SnapshotId)))
        {
            r.Statistics.Add(st.StatisticsPath);
        }

        return r;
    }

    /// <summary>Deletes files referenced by snapshots removed between <paramref name="before"/> and <paramref name="after"/> that no retained snapshot still uses.</summary>
    public static IReadOnlyList<string> DeleteUnreachableFiles(IFileIO io, TableMetadata before, TableMetadata after, Action<string>? deleteWith = null)
    {
        var retainedIds = after.Snapshots.Select(s => s.SnapshotId).ToHashSet();
        var expired = before.Snapshots.Where(s => !retainedIds.Contains(s.SnapshotId)).ToList();
        if (expired.Count == 0)
        {
            return [];
        }

        var keep = Collect(io, after, after.Snapshots, liveOnly: true);
        var keepManifests = Collect(io, after, after.Snapshots, liveOnly: false);
        var gone = Collect(io, before, expired, liveOnly: false);
        var delete = new List<string>();
        delete.AddRange(gone.ContentFiles.Where(f => !keep.ContentFiles.Contains(f)));
        delete.AddRange(gone.Manifests.Where(f => !keepManifests.Manifests.Contains(f)));
        delete.AddRange(gone.ManifestLists.Where(f => !keepManifests.ManifestLists.Contains(f)));
        var keptStats = after.Statistics.Select(s => s.StatisticsPath).Concat(after.PartitionStatistics.Select(s => s.StatisticsPath)).ToHashSet(StringComparer.Ordinal);
        delete.AddRange(gone.Statistics.Where(f => !keptStats.Contains(f)));

        foreach (var f in delete.Distinct(StringComparer.Ordinal))
        {
            (deleteWith ?? io.Delete)(f);
        }

        return delete;
    }

    /// <summary>Deletes every file of a table: content files, manifests, manifest lists, statistics, and metadata files.</summary>
    public static void PurgeTable(IFileIO io, TableMetadata metadata, string? metadataLocation)
    {
        var all = Collect(io, metadata, metadata.Snapshots, liveOnly: false);
        foreach (var f in all.ContentFiles.Concat(all.Manifests).Concat(all.ManifestLists).Concat(all.Statistics))
        {
            io.Delete(f);
        }

        foreach (var m in metadata.MetadataLog)
        {
            io.Delete(m.MetadataFile);
        }

        if (metadataLocation is not null)
        {
            io.Delete(metadataLocation);
        }
    }
}
