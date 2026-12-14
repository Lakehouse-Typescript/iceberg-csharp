using Iceberg.Catalog;
using Iceberg.Manifests;
using Iceberg.Operations;

namespace Iceberg.Data;

/// <summary>
/// Writes v3 row deletes as deletion vectors, keeping the spec's "at most one DV per data file" invariant: the
/// new DV for a data file is merged with its existing DV and with v2 position deletes that reference only that
/// file, and the replaced delete files are removed in the same commit.
/// </summary>
public static class DeletionVectorDeletes
{
    /// <summary>Stages deletes of <paramref name="positionsByDataFile"/> (data file path → row positions) into <paramref name="delta"/>.</summary>
    public static RowDelta DeletePositions(this RowDelta delta, Table table, IReadOnlyDictionary<string, IEnumerable<long>> positionsByDataFile)
    {
        var metadata = table.Metadata;
        ValidationException.Check(metadata.FormatVersion >= 3, "Deletion vectors require format version 3");
        var snapshot = metadata.CurrentSnapshot ?? throw new ValidationException("Cannot delete rows from an empty table");

        var live = table.Manifests(snapshot).SelectMany(table.ReadManifest).Where(e => e.IsLive).Select(e => e.DataFile).ToList();
        var dataFiles = live.Where(f => f.Content == FileContent.Data).ToDictionary(f => f.FilePath, StringComparer.Ordinal);
        var merged = new Dictionary<DataFile, IReadOnlySet<long>>();
        foreach (var (path, positions) in positionsByDataFile)
        {
            var data = dataFiles.GetValueOrDefault(path) ?? throw new ValidationException($"Data file is not in the table: {path}");
            var all = new HashSet<long>(positions);
            foreach (var existing in live.Where(f => f.Content == FileContent.PositionDeletes && f.ReferencedDataFile == path))
            {
                if (existing.IsDeletionVector)
                {
                    all.UnionWith(DeletionVectors.Required.Read(table.IO, existing));
                }
                else
                {
                    all.UnionWith(ReadPositionDeletes(table, existing, path));
                }

                delta.RemoveDeletes(existing);
            }

            merged[data] = all;
        }

        var location = new LocationProvider(metadata).NewDataLocation($"dv-{Guid.NewGuid()}.puffin");
        foreach (var dv in DeletionVectors.Required.Write(table.IO, location, merged))
        {
            delta.AddDeletes(dv);
        }

        return delta.ValidateDataFilesExist(positionsByDataFile.Keys);
    }

    private static IEnumerable<long> ReadPositionDeletes(Table table, DataFile deleteFile, string dataPath)
    {
        using var stream = Encryption.EncryptedFiles.OpenRead(table.IO, deleteFile.FilePath, deleteFile.KeyMetadata);
        return FileFormats.Get(deleteFile.FileFormat).Read(stream, MetadataColumns.PositionDeleteSchema(), ReadOptions.Default)
            .Where(r => (string?)r.Row[0] == dataPath).Select(r => (long)r.Row[1]!).ToList();
    }
}
