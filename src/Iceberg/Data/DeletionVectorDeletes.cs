using Iceberg.Catalog;
using Iceberg.Manifests;
using Iceberg.Operations;

namespace Iceberg.Data;

/// <summary>
/// Writes one v3 deletion vector per target, merging all applicable position deletes. Shared v2 files
/// remain live for other data files, as do unrelated vectors in the same Puffin file.
/// </summary>
public static class DeletionVectorDeletes
{
    /// <summary>Stages deletes of <paramref name="positionsByDataFile"/> (data file path → row positions) into <paramref name="delta"/>.</summary>
    public static RowDelta DeletePositions(this RowDelta delta, Table table, IReadOnlyDictionary<string, IEnumerable<long>> positionsByDataFile)
    {
        var metadata = delta.Transaction.Current;
        ValidationException.Check(metadata.FormatVersion >= 3, "Deletion vectors require format version 3");
        var snapshot = delta.DeletionVectorSnapshot() ?? throw new ValidationException("Cannot delete rows from an empty table");

        var manifests = ManifestLists.Read(table.IO, snapshot, metadata);
        IEnumerable<DataFile> LiveFiles(ManifestContent content) => manifests
            .Where(m => m.Content == content)
            .SelectMany(m => table.ReadManifest(m, metadata))
            .Where(e => e.IsLive)
            .Select(e => e.DataFile);

        var dataFiles = LiveFiles(ManifestContent.Data)
            .Where(f => positionsByDataFile.ContainsKey(f.FilePath))
            .ToDictionary(f => f.FilePath, StringComparer.Ordinal);
        var deletes = LiveFiles(ManifestContent.Deletes)
            .Where(f => f.Content == FileContent.PositionDeletes)
            .ToList();
        var scoped = new DeleteFileIndex(deletes.Where(f => f.IsDeletionVector || f.ReferencedDataFile is not null), metadata);
        var shared = deletes.Where(f => !f.IsDeletionVector && f.ReferencedDataFile is null).ToLookup(f => (f.SpecId, f.Partition));

        var merged = new Dictionary<DataFile, IReadOnlySet<long>>();
        var replaced = new List<DataFile>();
        var legacyTargets = new List<(DataFile File, HashSet<long> Positions)>();
        foreach (var (path, positions) in positionsByDataFile)
        {
            var data = dataFiles.GetValueOrDefault(path) ?? throw new ValidationException($"Data file is not in the table: {path}");
            var existing = scoped.For(data);
            var all = TableReader.LoadPositionDeletes(table.IO, path, existing);
            all.UnionWith(positions);
            if (shared.Contains((data.SpecId, data.Partition)) && !existing.Any(f => f.IsDeletionVector))
            {
                legacyTargets.Add((data, all));
            }

            replaced.AddRange(existing);
            merged.Add(data, all);
        }

        MergeSharedDeletes(table, shared, legacyTargets);
        var location = new LocationProvider(metadata).NewDataLocation($"dv-{Guid.NewGuid()}.puffin");
        var vectors = DeletionVectors.Required.Write(table.IO, location, merged);
        foreach (var file in replaced)
        {
            delta.RemoveDeletes(file);
        }

        foreach (var dv in vectors)
        {
            delta.AddDeletes(dv);
        }

        return delta.ValidateDataFilesExist(positionsByDataFile.Keys);
    }

    // Read each shared v2 file once, even when a large batch of targets belongs to one partition.
    private static void MergeSharedDeletes(Table table, ILookup<(int SpecId, PartitionData Partition), DataFile> shared,
        List<(DataFile File, HashSet<long> Positions)> targets)
    {
        foreach (var group in targets.GroupBy(t => (t.File.SpecId, t.File.Partition)))
        {
            var byPath = group.ToDictionary(t => t.File.FilePath, StringComparer.Ordinal);
            var oldest = group.Min(t => t.File.DataSequenceNumber ?? 0);
            foreach (var file in shared[group.Key])
            {
                var sequence = file.DataSequenceNumber ?? 0;
                if (sequence < oldest)
                {
                    continue;
                }

                foreach (var (path, position) in TableReader.ReadPositionDeletes(table.IO, file))
                {
                    if (byPath.TryGetValue(path, out var target) && (target.File.DataSequenceNumber ?? 0) <= sequence)
                    {
                        target.Positions.Add(position);
                    }
                }
            }
        }
    }
}
