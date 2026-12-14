using System.Globalization;
using System.Text.RegularExpressions;
using Iceberg.Catalog;
using Iceberg.Encryption;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Operations;

namespace Iceberg;

/// <summary>
/// A handle on an Iceberg table. Reads use the current metadata; writes go through transactions and
/// pending updates (<see cref="NewAppend"/>, <see cref="UpdateSchema"/>, …) committed via the table's
/// <see cref="ITableOperations"/>.
/// </summary>
public sealed partial class Table
{
    public Table(string name, ITableOperations operations)
    {
        Name = name;
        Operations = operations;
        if (operations.Current is null)
        {
            operations.Refresh();
        }
    }

    public string Name { get; }
    public ITableOperations Operations { get; }
    public TableMetadata Metadata => Operations.Current ?? throw new NoSuchTableException($"Table {Name} has no metadata");
    public string MetadataLocation => Operations.CurrentMetadataLocation ?? "";
    public IFileIO IO => Operations.IO;

    public Schema Schema => Metadata.CurrentSchema;
    public PartitionSpec Spec => Metadata.Spec;
    public SortOrder SortOrder => Metadata.SortOrder;
    public Snapshot? CurrentSnapshot => Metadata.CurrentSnapshot;
    public string Location => Metadata.Location;
    public IReadOnlyDictionary<string, string> Properties => Metadata.Properties;
    public LocationProvider Locations => new(Metadata);

    public Table Refresh()
    {
        Operations.Refresh();
        return this;
    }

    public TableScan NewScan() => new(this);

    // ---- writes: each returns a pending update that commits on Commit() ----

    public Transaction NewTransaction() => new(this, autoCommit: false);

    private Transaction AutoCommit() => new(this, autoCommit: true);

    public UpdateSchema UpdateSchema() => AutoCommit().UpdateSchema();
    public UpdatePartitionSpec UpdateSpec() => AutoCommit().UpdateSpec();
    public ReplaceSortOrder ReplaceSortOrder() => AutoCommit().ReplaceSortOrder();
    public UpdateProperties UpdateProperties() => AutoCommit().UpdateProperties();
    public UpdateLocation UpdateLocation() => AutoCommit().UpdateLocation();
    public UpgradeFormatVersion UpgradeFormatVersion(int formatVersion) => AutoCommit().UpgradeFormatVersion(formatVersion);
    public UpdateStatistics UpdateStatistics() => AutoCommit().UpdateStatistics();
    public UpdatePartitionStatistics UpdatePartitionStatistics() => AutoCommit().UpdatePartitionStatistics();
    public UpdateEncryptionKeys UpdateEncryptionKeys() => AutoCommit().UpdateEncryptionKeys();
    public AppendFiles NewAppend() => AutoCommit().NewAppend();
    public AppendFiles NewFastAppend() => AutoCommit().NewFastAppend();
    public OverwriteFiles NewOverwrite() => AutoCommit().NewOverwrite();
    public DeleteFiles NewDelete() => AutoCommit().NewDelete();
    public RowDelta NewRowDelta() => AutoCommit().NewRowDelta();
    public RewriteFiles NewRewrite() => AutoCommit().NewRewrite();
    public ReplacePartitions NewReplacePartitions() => AutoCommit().NewReplacePartitions();
    public CherryPick NewCherryPick() => AutoCommit().NewCherryPick();
    public ManageSnapshots ManageSnapshots() => AutoCommit().ManageSnapshots();
    public ExpireSnapshots ExpireSnapshots() => AutoCommit().ExpireSnapshots();

    // ---- loading ----

    /// <summary>Loads a table from a specific metadata file (read-only, like PyIceberg's StaticTable).</summary>
    public static Table FromMetadataFile(string metadataLocation, IFileIO? io = null)
    {
        var ops = new StaticTableOperations(io ?? LocalFileIO.Instance, metadataLocation);
        return new Table(NameFromLocation(ops.Current!.Location), ops);
    }

    /// <summary>
    /// Loads the latest metadata of a table directory. Tables with numbered filesystem metadata
    /// (<c>vN.metadata.json</c> or its gzip variants) are writable. Other layouts are opened read-only.
    /// </summary>
    public static Table FromLocation(string tableLocation, IFileIO? io = null)
    {
        io ??= LocalFileIO.Instance;
        var fsOps = new FileSystemTableOperations(io, tableLocation);
        if (fsOps.Refresh() is not null)
        {
            return new Table(NameFromLocation(tableLocation), fsOps);
        }

        var metadataDir = tableLocation.TrimEnd('/') + "/metadata";
        var latest = io.List(metadataDir)
            .Select(path => (path, version: MetadataVersion(path)))
            .Where(x => x.version is not null)
            .OrderByDescending(x => x.version)
            .ThenByDescending(x => x.path, StringComparer.Ordinal)
            .Select(x => x.path)
            .FirstOrDefault()
            ?? throw new IcebergException($"No metadata files found under {metadataDir}");
        return FromMetadataFile(latest, io);
    }

    /// <summary>Creates a new file-system table at <paramref name="tableLocation"/>.</summary>
    public static Table Create(string tableLocation, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null,
        IReadOnlyDictionary<string, string>? properties = null, IFileIO? io = null)
    {
        var ops = new FileSystemTableOperations(io ?? LocalFileIO.Instance, tableLocation);
        if (ops.Refresh() is not null)
        {
            throw new IcebergException($"Table already exists at {tableLocation}");
        }

        ops.Commit(null, Updates.TableMetadataBuilder.NewTable(schema, spec, sortOrder, tableLocation, properties));
        return new Table(NameFromLocation(tableLocation), ops);
    }

    [GeneratedRegex(@"(?:^|/)v?(\d+)(?:-[^/]*)?\.(?:gz\.)?metadata\.json$")]
    private static partial Regex MetadataFilePattern();

    private static long? MetadataVersion(string path)
    {
        var m = MetadataFilePattern().Match(path.Replace('\\', '/'));
        return m.Success ? long.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture) : null;
    }

    private static string NameFromLocation(string location)
    {
        var trimmed = location.TrimEnd('/');
        var slash = trimmed.LastIndexOf('/');
        return slash < 0 ? trimmed : trimmed[(slash + 1)..];
    }

    // ---- metadata access ----

    /// <summary>Lists the manifests of a snapshot (from its manifest list, or embedded v1 paths).</summary>
    public IReadOnlyList<ManifestFile> Manifests(Snapshot snapshot) => ManifestLists.Read(IO, snapshot, Metadata);

    public IReadOnlyList<ManifestEntry> ReadManifest(ManifestFile manifest) => ReadManifest(manifest, Metadata);

    internal IReadOnlyList<ManifestEntry> ReadManifest(ManifestFile manifest, TableMetadata metadata)
    {
        using var stream = EncryptedFiles.OpenRead(IO, manifest.ManifestPath, manifest.KeyMetadata);
        return ManifestReader.Read(stream, manifest, metadata);
    }

    /// <summary>Snapshot history, oldest first.</summary>
    public IReadOnlyList<SnapshotLogEntry> History => Metadata.SnapshotLog;

    public override string ToString() =>
        $"{Name} (format v{Metadata.FormatVersion}, {Metadata.Snapshots.Count} snapshots)\n{Schema}\npartition by: {Spec}\nsort order: {SortOrder}";
}

/// <summary>Reads a snapshot's manifest list.</summary>
public static class ManifestLists
{
    public static IReadOnlyList<ManifestFile> Read(IFileIO io, Snapshot snapshot, TableMetadata? metadata = null)
    {
        if (snapshot.ManifestList is not null)
        {
            byte[]? keyMetadata = null;
            if (snapshot.KeyId is { } keyId)
            {
                var key = metadata?.EncryptionKeys.FirstOrDefault(k => k.KeyId == keyId)
                    ?? throw new IcebergException($"Snapshot {snapshot.SnapshotId} references unknown encryption key {keyId}");
                keyMetadata = TableEncryption.Unwrap(key).Serialize();
            }

            using var stream = EncryptedFiles.OpenRead(io, snapshot.ManifestList, keyMetadata);
            return ManifestListReader.Read(stream);
        }

        return (snapshot.V1Manifests ?? []).Select(path => new ManifestFile
        {
            ManifestPath = path,
            PartitionSpecId = -1,
            AddedSnapshotId = snapshot.SnapshotId,
        }).ToList();
    }
}
