using System.Runtime.CompilerServices;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.IO;
using Iceberg.Manifests;

namespace Iceberg.Puffin;

/// <summary>Deletion vectors for the core table reader/writers, backed by Puffin and Roaring bitmaps.</summary>
public sealed class PuffinDeletionVectorCodec : IDeletionVectorCodec
{
    public static PuffinDeletionVectorCodec Instance { get; } = new();

    public IReadOnlySet<long> Read(IFileIO io, DataFile deletionVector) => new HashSet<long>(DeletionVector.Read(io, deletionVector));

    public IReadOnlyList<DataFile> Write(IFileIO io, string location, IReadOnlyDictionary<DataFile, IReadOnlySet<long>> deletesByDataFile)
    {
        var byPath = deletesByDataFile.Keys.ToDictionary(f => f.FilePath, StringComparer.Ordinal);
        using var writer = DeletionVectorWriter.Create(io, location);
        foreach (var (dataFile, positions) in deletesByDataFile)
        {
            var bitmap = new RoaringPositionBitmap();
            foreach (var p in positions)
            {
                bitmap.Add(p);
            }

            writer.Delete(dataFile.FilePath, bitmap);
        }

        return writer.Close().Select(dv =>
        {
            var data = byPath[dv.ReferencedDataFile];
            return dv.ToDataFile(data.SpecId, data.Partition);
        }).ToList();
    }
}

/// <summary>Registers the Puffin module with the core library.</summary>
public static class PuffinModule
{
    public static void Register() => DeletionVectors.Codec ??= PuffinDeletionVectorCodec.Instance;

    // Self-registration when the module loads is the intended use: core cannot reference this assembly.
#pragma warning disable CA2255
    [ModuleInitializer]
    internal static void Initialize() => Register();
#pragma warning restore CA2255
}

/// <summary>
/// Computes table statistics (NDV theta sketches) into a Puffin file and describes it for table metadata, the way
/// Iceberg's Spark <c>ComputeTableStatsSparkAction</c> does: one Alpha-family theta sketch per column, finished
/// through a theta union, zstd-compressed <c>apache-datasketches-theta-v1</c> blobs with a truncated <c>ndv</c>.
/// </summary>
public static class TableStatisticsWriter
{
    /// <summary>
    /// Reads the table at <paramref name="snapshot"/> (default: current), sketches <paramref name="columns"/> (default:
    /// every top-level primitive column, as Iceberg Java does; names may address struct fields), writes the Puffin file
    /// under the metadata directory, and returns the entry to register with
    /// <c>table.UpdateStatistics().SetStatistics(...)</c>.
    /// </summary>
    public static Iceberg.StatisticsFile Write(Table table, Snapshot? snapshot = null, IEnumerable<string>? columns = null)
    {
        ArgumentNullException.ThrowIfNull(table);
        snapshot ??= table.CurrentSnapshot ?? throw new IcebergException("Cannot compute statistics of an empty table");
        var metadata = table.Metadata;
        var schema = metadata.SchemaFor(snapshot);
        var ids = columns?.Select(c => schema.FindFieldId(c) ?? throw new ValidationException($"Unknown column {c}")).ToList()
            ?? schema.Columns.Where(f => f.Type.IsPrimitive && NdvSketches.IsSupported(f.Type)).Select(f => f.Id).ToList();
        if (ids.Count == 0)
        {
            throw new ValidationException("No columns found to compute stats");
        }

        var collector = new NdvSketchCollector(schema, ids);
        collector.AddAll(new TableReader(table, table.NewScan().UseSnapshot(snapshot.SnapshotId)).Read());

        var location = new LocationProvider(metadata).NewMetadataLocation($"{snapshot.SnapshotId}-{Guid.NewGuid()}.stats");
        PuffinWriteResult result;
        using (var output = table.IO.Create(location))
        {
            result = collector.WriteTo(output, snapshot.SnapshotId, snapshot.SequenceNumber, PuffinCompressionCodec.Zstd);
        }

        return result.ToStatisticsFile(snapshot.SnapshotId, location);
    }
}
