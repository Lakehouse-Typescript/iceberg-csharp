using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
using System.Text;
using System.Text.RegularExpressions;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Transforms;
using Iceberg.Types;
using Iceberg.Updates;

namespace Iceberg.Catalog;

/// <summary>A commit lost an optimistic-concurrency race; it can be retried against refreshed metadata.</summary>
public class CommitFailedException : IcebergException
{
    public CommitFailedException() { }
    public CommitFailedException(string message) : base(message) { }
    public CommitFailedException(string message, Exception inner) : base(message, inner) { }
}

/// <summary>The catalog or filesystem may have published the commit before the operation failed.</summary>
public sealed class CommitStateUnknownException(string message, Exception inner) : IcebergException(message, inner);

/// <summary>The table does not exist.</summary>
public class NoSuchTableException : IcebergException
{
    public NoSuchTableException() { }
    public NoSuchTableException(string message) : base(message) { }
    public NoSuchTableException(string message, Exception inner) : base(message, inner) { }
}

/// <summary>Table-level storage and commit access (the reference implementation's TableOperations).</summary>
public interface ITableOperations
{
    TableMetadata? Current { get; }

    string? CurrentMetadataLocation { get; }

    IFileIO IO { get; }

    TableMetadata? Refresh();

    /// <summary>
    /// Atomically replaces <paramref name="baseMetadata"/> (the version the change was built on) with
    /// <paramref name="metadata"/>; throws <see cref="CommitFailedException"/> if the table changed since.
    /// Throws <see cref="CommitStateUnknownException"/> if publication could not be confirmed.
    /// </summary>
    void Commit(TableMetadata? baseMetadata, TableMetadata metadata);
}

internal interface IUpdateTableOperations
{
    TableMetadata CommitUpdates(TableMetadata baseMetadata, TableMetadata stagedMetadata, IReadOnlyList<MetadataUpdate> changes);
}

/// <summary>Common logic for writing metadata JSON files.</summary>
public static class MetadataFiles
{
    public const string CompressionProperty = "write.metadata.compression-codec";

    public static string MetadataDirectory(TableMetadata metadata) =>
        metadata.Properties.TryGetValue("write.metadata.path", out var path)
            ? LocationProvider.Resolve(metadata.Location, path)
            : metadata.Location.TrimEnd('/') + "/metadata";

    /// <summary>Writes metadata JSON, compressed when the destination ends in <c>.gz.metadata.json</c>.</summary>
    public static void Write(IFileIO io, TableMetadata metadata, string location)
    {
        using var output = io.Create(location);
        if (location.EndsWith(".gz.metadata.json", StringComparison.Ordinal))
        {
            using var gz = new GZipStream(output, CompressionLevel.Optimal);
            TableMetadataParser.Write(metadata, gz);
        }
        else
        {
            TableMetadataParser.Write(metadata, output);
        }
    }

    public static string Extension(TableMetadata metadata) =>
        metadata.Properties.GetValueOrDefault(CompressionProperty, "none").Equals("gzip", StringComparison.OrdinalIgnoreCase)
            ? ".gz.metadata.json"
            : ".metadata.json";

    public static TableMetadata Read(IFileIO io, string location)
    {
        using var stream = io.OpenRead(location);
        return TableMetadataParser.Read(stream);
    }

    /// <summary>After a commit, attempts to delete metadata files that fell off the metadata log.</summary>
    public static void DeleteRemovedMetadataFiles(IFileIO io, TableMetadata? baseMetadata, TableMetadata metadata)
    {
        if (baseMetadata is null || !bool.TryParse(metadata.Properties.GetValueOrDefault(TableMetadata.DeleteAfterCommitProperty, "false"), out var enabled) || !enabled)
        {
            return;
        }

        var retained = metadata.MetadataLog.Select(e => e.MetadataFile).ToHashSet(StringComparer.Ordinal);
        foreach (var removed in baseMetadata.MetadataLog.Where(e => !retained.Contains(e.MetadataFile)))
        {
            TryFileMaintenance(() => io.Delete(removed.MetadataFile), $"delete old metadata {removed.MetadataFile}");
        }
    }

    internal static void TryFileMaintenance(Action action, string description)
    {
        try
        {
            action();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            Trace.TraceWarning("Could not {0}: {1}", description, ex.Message);
        }
    }

    internal static bool Publish(string location, Func<bool> publish)
    {
        try
        {
            return publish();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or HttpRequestException or TimeoutException or OperationCanceledException)
        {
            throw new CommitStateUnknownException($"Could not confirm publication of metadata {location}", ex);
        }
    }
}

/// <summary>
/// Metastore-style tables: each version is written as <c>NNNNN-uuid.metadata.json</c> and the commit is an
/// atomic check-and-put of the table's metadata pointer (implemented by <see cref="SwapPointer"/>).
/// </summary>
public abstract partial class MetastoreTableOperations : ITableOperations
{
    private readonly Lock _metadataLock = new();

    protected MetastoreTableOperations(IFileIO io)
    {
        IO = io;
    }

    public IFileIO IO { get; }
    public TableMetadata? Current { get; private set; }
    public string? CurrentMetadataLocation { get; private set; }

    /// <summary>The metadata location the metastore currently points to, or null for a new table.</summary>
    protected abstract string? LoadPointer();

    /// <summary>Atomically swaps the pointer from <paramref name="expected"/> to <paramref name="newLocation"/>; false if it moved.</summary>
    protected abstract bool SwapPointer(string? expected, string newLocation);

    public TableMetadata? Refresh()
    {
        lock (_metadataLock)
        {
            var location = LoadPointer();
            if (location != CurrentMetadataLocation)
            {
                Current = location is null ? null : MetadataFiles.Read(IO, location);
                CurrentMetadataLocation = location;
            }

            return Current;
        }
    }

    public void Commit(TableMetadata? baseMetadata, TableMetadata metadata)
    {
        lock (_metadataLock)
        {
            if (!ReferenceEquals(baseMetadata, Current))
            {
                throw new CommitFailedException("Cannot commit: stale table metadata");
            }

            if (ReferenceEquals(baseMetadata, metadata))
            {
                return;
            }

            var expected = CurrentMetadataLocation;
            var version = checked(ParseVersion(expected) + 1);
            var location = $"{MetadataFiles.MetadataDirectory(metadata)}/{version.ToString("D5", CultureInfo.InvariantCulture)}-{Guid.NewGuid()}{MetadataFiles.Extension(metadata)}";
            try
            {
                MetadataFiles.Write(IO, metadata, location);
                if (!MetadataFiles.Publish(location, () => SwapPointer(expected, location)))
                {
                    throw new CommitFailedException("Cannot commit: the table was updated concurrently");
                }
            }
            catch (Exception ex) when (ex is not CommitStateUnknownException)
            {
                MetadataFiles.TryFileMaintenance(() => IO.Delete(location), $"delete staged metadata {location}");
                throw;
            }

            Current = metadata;
            CurrentMetadataLocation = location;
            MetadataFiles.DeleteRemovedMetadataFiles(IO, baseMetadata, metadata);
        }
    }

    [GeneratedRegex(@"(?:^|/)(\d+)-[^/]*\.metadata\.json$")]
    private static partial Regex VersionPattern();

    internal static int ParseVersion(string? location)
    {
        if (location is null)
        {
            return -1;
        }

        var m = VersionPattern().Match(location);
        return m.Success ? int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture) : -1;
    }
}

/// <summary>
/// File-system tables (spec "File System Tables"): versions are <c>metadata/vN.metadata.json</c>, committed by
/// writing a uniquely named file and atomically renaming it to the next version.
/// <c>version-hint.text</c> is maintained for readers that use it.
/// </summary>
public sealed partial class FileSystemTableOperations(IFileIO io, string tableLocation) : ITableOperations
{
    private static readonly string[] MetadataExtensions = [".metadata.json", ".gz.metadata.json", ".metadata.json.gz"];
    private readonly string _location = tableLocation.TrimEnd('/');
    private readonly Lock _metadataLock = new();
    private int _version = -1;

    public IFileIO IO { get; } = io;
    public TableMetadata? Current { get; private set; }
    public string? CurrentMetadataLocation { get; private set; }

    private string MetadataDir => _location + "/metadata";
    private string VersionHintPath => MetadataDir + "/version-hint.text";
    private string VersionFile(int version, string extension) => $"{MetadataDir}/v{version.ToString(CultureInfo.InvariantCulture)}{extension}";

    public TableMetadata? Refresh()
    {
        lock (_metadataLock)
        {
            var (version, location) = FindLatestVersion();
            if (location != CurrentMetadataLocation)
            {
                Current = location is null ? null : MetadataFiles.Read(IO, location);
                CurrentMetadataLocation = location;
                _version = version;
            }

            return Current;
        }
    }

    private (int Version, string? Location) FindLatestVersion()
    {
        // Failed hint updates and partial cleanup can leave gaps after an old hint.
        var latestVersion = -1;
        string? latestLocation = null;
        var ambiguous = false;
        foreach (var path in IO.List(MetadataDir))
        {
            var match = VersionFilePattern().Match(path);
            if (!match.Success || !int.TryParse(match.Groups["version"].ValueSpan, NumberStyles.None, CultureInfo.InvariantCulture, out var version))
            {
                continue;
            }

            var location = VersionFile(version, match.Groups["extension"].Value);
            if (version > latestVersion)
            {
                latestVersion = version;
                latestLocation = location;
                ambiguous = false;
            }
            else if (version == latestVersion && location != latestLocation)
            {
                ambiguous = true;
            }
        }

        ValidationException.Check(!ambiguous, $"Multiple metadata files exist for version {latestVersion} under {MetadataDir}");
        return (latestVersion, latestLocation);
    }

    [GeneratedRegex(@"(?:^|[/\\])v(?<version>0|[1-9][0-9]*)(?<extension>\.metadata\.json|\.gz\.metadata\.json|\.metadata\.json\.gz)\z")]
    private static partial Regex VersionFilePattern();

    public void Commit(TableMetadata? baseMetadata, TableMetadata metadata)
    {
        lock (_metadataLock)
        {
            if (baseMetadata != Current)
            {
                throw new CommitFailedException("Cannot commit: stale table metadata");
            }

            if (ReferenceEquals(baseMetadata, metadata))
            {
                return;
            }

            var next = checked(_version + 1);
            // Writers starting from the same version must race for one destination.
            var extension = baseMetadata is null ? ".metadata.json" : MetadataFiles.Extension(baseMetadata);
            var location = VersionFile(next, extension);
            var temp = $"{MetadataDir}/{Guid.NewGuid()}{extension}";
            try
            {
                MetadataFiles.Write(IO, metadata, temp);
                if (MetadataExtensions.Any(ext => IO.Exists(VersionFile(next, ext)))
                    || !MetadataFiles.Publish(location, () => IO.RenameIfAbsent(temp, location)))
                {
                    throw new CommitFailedException($"Version {next} was committed concurrently");
                }
            }
            catch (Exception ex) when (ex is not CommitStateUnknownException)
            {
                MetadataFiles.TryFileMaintenance(() => IO.Delete(temp), $"delete staged metadata {temp}");
                throw;
            }

            Current = metadata;
            CurrentMetadataLocation = location;
            _version = next;
            MetadataFiles.TryFileMaintenance(() => WriteVersionHint(next), $"write version hint {VersionHintPath}");
            MetadataFiles.DeleteRemovedMetadataFiles(IO, baseMetadata, metadata);
        }
    }

    private void WriteVersionHint(int version)
    {
        using var hint = IO.Create(VersionHintPath, overwrite: true);
        hint.Write(Encoding.UTF8.GetBytes(version.ToString(CultureInfo.InvariantCulture)));
    }
}

/// <summary>Read-only operations over one fixed metadata file.</summary>
public sealed class StaticTableOperations(IFileIO io, string metadataLocation) : ITableOperations
{
    public IFileIO IO { get; } = io;
    public TableMetadata? Current { get; } = MetadataFiles.Read(io, metadataLocation);
    public string? CurrentMetadataLocation { get; } = metadataLocation;
    public TableMetadata? Refresh() => Current;

    public void Commit(TableMetadata? baseMetadata, TableMetadata metadata) =>
        throw new NotSupportedException("Static tables are read-only");
}

/// <summary>
/// Creates locations for new files (spec Appendix F "Path Construction"): <c>write.data.path</c> /
/// <c>write.metadata.path</c>, Hive-style partition directories, and the object-storage layout
/// (<c>write.object-storage.enabled</c>) that prefixes hash-based entropy directories.
/// </summary>
public sealed class LocationProvider
{
    public const string DataPathProperty = "write.data.path";
    public const string MetadataPathProperty = "write.metadata.path";
    public const string ObjectStorageEnabledProperty = "write.object-storage.enabled";
    public const string ObjectStoragePartitionedPathsProperty = "write.object-storage.partitioned-paths";

    private readonly bool _objectStorage;
    private readonly bool _partitionedPaths;

    public LocationProvider(TableMetadata metadata)
    {
        var props = metadata.Properties;
        DataLocation = props.TryGetValue(DataPathProperty, out var data) ? Resolve(metadata.Location, data) : metadata.Location.TrimEnd('/') + "/data";
        MetadataLocation = MetadataFiles.MetadataDirectory(metadata);
        _objectStorage = bool.TryParse(props.GetValueOrDefault(ObjectStorageEnabledProperty, "false"), out var os) && os;
        _partitionedPaths = !bool.TryParse(props.GetValueOrDefault(ObjectStoragePartitionedPathsProperty, "true"), out var pp) || pp;
    }

    public string DataLocation { get; }
    public string MetadataLocation { get; }

    /// <summary>Joins relative paths to the table location; absolute paths (with a scheme or leading '/') are used as-is.</summary>
    public static string Resolve(string tableLocation, string path) =>
        path.Contains("://", StringComparison.Ordinal) || path.StartsWith('/') || path.StartsWith("file:", StringComparison.Ordinal)
            ? path.TrimEnd('/')
            : tableLocation.TrimEnd('/') + "/" + path.Trim('/');

    public string NewDataLocation(string fileName) => NewDataLocation(null, null, null, fileName);

    public string NewDataLocation(PartitionSpec? spec, StructType? partitionType, PartitionData? partition, string fileName)
    {
        var partitionPath = spec is not null && partition is not null && spec.IsPartitioned ? PartitionPath(spec, partitionType ?? partition.Type, partition) : null;
        if (_objectStorage)
        {
            var hash = ObjectStorageHash(fileName);
            return partitionPath is not null && _partitionedPaths
                ? $"{DataLocation}/{hash}/{partitionPath}/{fileName}"
                : $"{DataLocation}/{hash}/{fileName}";
        }

        return partitionPath is null ? $"{DataLocation}/{fileName}" : $"{DataLocation}/{partitionPath}/{fileName}";
    }

    public string NewMetadataLocation(string fileName) => $"{MetadataLocation}/{fileName}";

    /// <summary>The Hive-style path of a partition, e.g. <c>category=alpha/ts_day=2024-01-05</c>.</summary>
    public static string PartitionPath(PartitionSpec spec, StructType partitionType, PartitionData partition) =>
        string.Join('/', spec.Fields.Select((f, i) =>
            $"{Uri.EscapeDataString(f.Name)}={Uri.EscapeDataString(HumanString(f.Transform, partitionType.Fields[i].Type, partition[i]))}"));

    /// <summary>Human-readable partition values, as used in paths.</summary>
    public static string HumanString(Transform transform, IcebergType resultType, object? value)
    {
        if (value is null)
        {
            return "null";
        }

        if (transform is TimeTransform t)
        {
            var v = Convert.ToInt32(value, CultureInfo.InvariantCulture);
            return t.Unit switch
            {
                TimeUnit.Year => (1970 + v).ToString("D4", CultureInfo.InvariantCulture),
                TimeUnit.Month => new DateTime(1970, 1, 1).AddMonths(v).ToString("yyyy-MM", CultureInfo.InvariantCulture),
                TimeUnit.Day => Values.DateFromDays(v).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                _ => DateTime.UnixEpoch.AddHours(v).ToString("yyyy-MM-dd-HH", CultureInfo.InvariantCulture),
            };
        }

        return resultType.TypeId switch
        {
            TypeId.Binary or TypeId.Fixed => Convert.ToBase64String((byte[])value),
            _ => Values.ToHumanString(resultType, value),
        };
    }

    /// <summary>20 bits of Murmur3 over the file name, split into 4/4/4/8-bit binary directories.</summary>
    public static string ObjectStorageHash(string fileName)
    {
        var hash = Murmur3.Hash(System.Text.Encoding.UTF8.GetBytes(fileName));
        var binary = Convert.ToString(hash | int.MinValue, 2);
        var bits = binary[^20..];
        return $"{bits[..4]}/{bits[4..8]}/{bits[8..12]}/{bits[12..]}";
    }

    /// <summary>The file name for new data files: <c>{partitionId}-{taskId}-{uuid}-{fileCount}.{ext}</c>.</summary>
    public static string NewFileName(string format, int partitionId = 0, long taskId = 0, int fileCount = 1) =>
        $"{partitionId.ToString("D5", CultureInfo.InvariantCulture)}-{taskId.ToString(CultureInfo.InvariantCulture)}-{Guid.NewGuid()}-{fileCount.ToString("D5", CultureInfo.InvariantCulture)}.{format.ToLowerInvariant()}";

    internal static string ManifestName(long snapshotId, int index) => $"{Guid.NewGuid()}-m{index.ToString(CultureInfo.InvariantCulture)}.avro";
    internal static string ManifestListName(long snapshotId, int attempt) => $"snap-{snapshotId.ToString(CultureInfo.InvariantCulture)}-{attempt.ToString(CultureInfo.InvariantCulture)}-{Guid.NewGuid()}.avro";

    internal static PartitionSpec SpecOf(TableMetadata m, ManifestFile mf) => m.SpecById(mf.PartitionSpecId) ?? m.Spec;
}
