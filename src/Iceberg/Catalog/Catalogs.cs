using System.Collections.Concurrent;
using Iceberg.IO;
using Iceberg.Operations;
using Iceberg.Updates;

namespace Iceberg.Catalog;

/// <summary>A table name within a (possibly multi-level) namespace.</summary>
public sealed record TableIdentifier(IReadOnlyList<string> Namespace, string Name)
{
    public static TableIdentifier Of(params string[] parts) => new(parts[..^1], parts[^1]);

    public static TableIdentifier Parse(string text) => Of(text.Split('.'));

    public override string ToString() => string.Join('.', Namespace.Append(Name));

    public bool Equals(TableIdentifier? other) => other is not null && Name == other.Name && Namespace.SequenceEqual(other.Namespace);

    public override int GetHashCode() => HashCode.Combine(ToString());
}

/// <summary>A catalog of tables and namespaces.</summary>
public interface ICatalog
{
    string Name { get; }

    Table CreateTable(TableIdentifier id, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null,
        string? location = null, IReadOnlyDictionary<string, string>? properties = null);

    Table LoadTable(TableIdentifier id);

    bool TableExists(TableIdentifier id);

    /// <summary>Drops the table; with <paramref name="purge"/>, also deletes all of its files.</summary>
    bool DropTable(TableIdentifier id, bool purge = false);

    void RenameTable(TableIdentifier from, TableIdentifier to);

    /// <summary>Registers an existing metadata file as a table.</summary>
    Table RegisterTable(TableIdentifier id, string metadataLocation);

    IReadOnlyList<TableIdentifier> ListTables(IReadOnlyList<string> ns);

    void CreateNamespace(IReadOnlyList<string> ns, IReadOnlyDictionary<string, string>? properties = null);

    IReadOnlyList<IReadOnlyList<string>> ListNamespaces(IReadOnlyList<string>? parent = null);

    bool DropNamespace(IReadOnlyList<string> ns);

    IReadOnlyDictionary<string, string> LoadNamespaceProperties(IReadOnlyList<string> ns);
}

/// <summary>Shared catalog behavior: table creation, purge.</summary>
public abstract class BaseCatalog : ICatalog
{
    protected BaseCatalog(string name, IFileIO io, string warehouse)
    {
        Name = name;
        IO = io;
        Warehouse = warehouse.TrimEnd('/');
    }

    public string Name { get; }
    public IFileIO IO { get; }
    public string Warehouse { get; }

    protected abstract ITableOperations NewOperations(TableIdentifier id);

    protected virtual string DefaultLocation(TableIdentifier id) =>
        $"{Warehouse}/{string.Join('/', id.Namespace.Select(n => PathSegment(n, "namespace") + ".db"))}/{PathSegment(id.Name, "table name")}";

    /// <summary>
    /// Namespace levels and table names become path segments under the warehouse. Rejects the ones that would
    /// resolve somewhere else: empty names, <c>.</c> and <c>..</c>, and names with a path separator or a
    /// control character.
    /// </summary>
    private protected static string PathSegment(string name, string kind)
    {
        ValidationException.Check(
            name.Length > 0 && name != "." && name != ".." && !name.Any(c => c is '/' or '\\' || char.IsControl(c)),
            $"Invalid {kind} '{name}': it is used as a directory name and cannot be empty, '.' or '..', or contain '/', '\\' or control characters");
        return name;
    }

    public Table CreateTable(TableIdentifier id, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null,
        string? location = null, IReadOnlyDictionary<string, string>? properties = null)
    {
        if (!NamespaceExists(id.Namespace))
        {
            throw new IcebergException($"Namespace does not exist: {string.Join('.', id.Namespace)}");
        }

        var ops = NewOperations(id);
        if (ops.Refresh() is not null)
        {
            throw new IcebergException($"Table already exists: {id}");
        }

        var metadata = TableMetadataBuilder.NewTable(schema, spec, sortOrder, location ?? DefaultLocation(id), properties);
        ops.Commit(null, metadata);
        return new Table(id.ToString(), ops);
    }

    public Table LoadTable(TableIdentifier id)
    {
        var ops = NewOperations(id);
        return ops.Refresh() is null ? throw new NoSuchTableException($"Table does not exist: {id}") : new Table(id.ToString(), ops);
    }

    public bool TableExists(TableIdentifier id) => NewOperations(id).Refresh() is not null;

    public bool DropTable(TableIdentifier id, bool purge = false)
    {
        var ops = NewOperations(id);
        var metadata = ops.Refresh();
        if (metadata is null)
        {
            return false;
        }

        if (purge)
        {
            Maintenance.PurgeTable(ops.IO, metadata, ops.CurrentMetadataLocation);
        }

        RemoveTable(id);
        return true;
    }

    protected abstract void RemoveTable(TableIdentifier id);

    public abstract void RenameTable(TableIdentifier from, TableIdentifier to);

    public abstract Table RegisterTable(TableIdentifier id, string metadataLocation);

    public abstract IReadOnlyList<TableIdentifier> ListTables(IReadOnlyList<string> ns);

    public abstract void CreateNamespace(IReadOnlyList<string> ns, IReadOnlyDictionary<string, string>? properties = null);

    public abstract IReadOnlyList<IReadOnlyList<string>> ListNamespaces(IReadOnlyList<string>? parent = null);

    public abstract bool DropNamespace(IReadOnlyList<string> ns);

    public abstract IReadOnlyDictionary<string, string> LoadNamespaceProperties(IReadOnlyList<string> ns);

    protected abstract bool NamespaceExists(IReadOnlyList<string> ns);
}

/// <summary>
/// A metastore-style catalog that keeps table pointers in memory (thread-safe check-and-put commits)
/// while metadata and data live in any <see cref="IFileIO"/>.
/// </summary>
public sealed class InMemoryCatalog(string name, IFileIO io, string warehouse) : BaseCatalog(name, io, warehouse)
{
    private readonly ConcurrentDictionary<TableIdentifier, string> _pointers = new();
    private readonly ConcurrentDictionary<string, Dictionary<string, string>> _namespaces = new(StringComparer.Ordinal);

    private static string Key(IReadOnlyList<string> ns) => string.Join('\u001f', ns);

    protected override ITableOperations NewOperations(TableIdentifier id) => new Ops(this, id);

    private sealed class Ops(InMemoryCatalog catalog, TableIdentifier id) : MetastoreTableOperations(catalog.IO)
    {
        protected override string? LoadPointer() => catalog._pointers.GetValueOrDefault(id);

        protected override bool SwapPointer(string? expected, string newLocation) =>
            expected is null ? catalog._pointers.TryAdd(id, newLocation) : catalog._pointers.TryUpdate(id, newLocation, expected);
    }

    protected override void RemoveTable(TableIdentifier id) => _pointers.TryRemove(id, out _);

    public override void RenameTable(TableIdentifier from, TableIdentifier to)
    {
        if (!_pointers.TryGetValue(from, out var location))
        {
            throw new NoSuchTableException($"Table does not exist: {from}");
        }

        if (!NamespaceExists(to.Namespace) || !_pointers.TryAdd(to, location))
        {
            throw new IcebergException($"Cannot rename {from} to {to}");
        }

        _pointers.TryRemove(from, out _);
    }

    public override Table RegisterTable(TableIdentifier id, string metadataLocation)
    {
        if (!_pointers.TryAdd(id, metadataLocation))
        {
            throw new IcebergException($"Table already exists: {id}");
        }

        return LoadTable(id);
    }

    public override IReadOnlyList<TableIdentifier> ListTables(IReadOnlyList<string> ns) =>
        _pointers.Keys.Where(k => k.Namespace.SequenceEqual(ns)).OrderBy(k => k.Name, StringComparer.Ordinal).ToList();

    public override void CreateNamespace(IReadOnlyList<string> ns, IReadOnlyDictionary<string, string>? properties = null)
    {
        if (!_namespaces.TryAdd(Key(ns), new Dictionary<string, string>(properties ?? new Dictionary<string, string>())))
        {
            throw new IcebergException($"Namespace already exists: {string.Join('.', ns)}");
        }
    }

    public override IReadOnlyList<IReadOnlyList<string>> ListNamespaces(IReadOnlyList<string>? parent = null)
    {
        var prefix = parent ?? [];
        return _namespaces.Keys.Select(k => (IReadOnlyList<string>)k.Split('\u001f'))
            .Where(n => n.Count == prefix.Count + 1 && n.Take(prefix.Count).SequenceEqual(prefix))
            .OrderBy(n => string.Join('.', n), StringComparer.Ordinal).ToList();
    }

    public override bool DropNamespace(IReadOnlyList<string> ns)
    {
        if (ListTables(ns).Count > 0)
        {
            throw new IcebergException($"Namespace is not empty: {string.Join('.', ns)}");
        }

        return _namespaces.TryRemove(Key(ns), out _);
    }

    public override IReadOnlyDictionary<string, string> LoadNamespaceProperties(IReadOnlyList<string> ns) =>
        _namespaces.TryGetValue(Key(ns), out var props) ? props : throw new IcebergException($"Namespace does not exist: {string.Join('.', ns)}");

    protected override bool NamespaceExists(IReadOnlyList<string> ns) => ns.Count == 0 || _namespaces.ContainsKey(Key(ns));
}

/// <summary>
/// A file-system catalog (Hadoop catalog layout): namespaces are directories under the warehouse and each
/// table is a directory committed with <see cref="FileSystemTableOperations"/>.
/// </summary>
public sealed class FileSystemCatalog(string name, IFileIO io, string warehouse) : BaseCatalog(name, io, warehouse)
{
    private string NamespacePath(IReadOnlyList<string> ns) =>
        ns.Count == 0 ? Warehouse : $"{Warehouse}/{string.Join('/', ns.Select(n => PathSegment(n, "namespace")))}";

    protected override string DefaultLocation(TableIdentifier id) => $"{NamespacePath(id.Namespace)}/{PathSegment(id.Name, "table name")}";

    protected override ITableOperations NewOperations(TableIdentifier id) => new FileSystemTableOperations(IO, DefaultLocation(id));

    protected override void RemoveTable(TableIdentifier id)
    {
        var metadataDir = DefaultLocation(id) + "/metadata";
        foreach (var f in IO.List(metadataDir).ToList())
        {
            IO.Delete(f);
        }
    }

    public override void RenameTable(TableIdentifier from, TableIdentifier to) =>
        throw new NotSupportedException("File-system tables cannot be renamed: their location is their identity");

    public override Table RegisterTable(TableIdentifier id, string metadataLocation)
    {
        var ops = (FileSystemTableOperations)NewOperations(id);
        if (ops.Refresh() is not null)
        {
            throw new IcebergException($"Table already exists: {id}");
        }

        ops.Commit(null, MetadataFiles.Read(IO, metadataLocation));
        return new Table(id.ToString(), ops);
    }

    public override IReadOnlyList<TableIdentifier> ListTables(IReadOnlyList<string> ns)
    {
        var root = NamespacePath(ns);
        return Directories(root)
            .Where(d => IO.Exists($"{root}/{d}/metadata/version-hint.text") || IO.List($"{root}/{d}/metadata").Any(f => f.EndsWith(".metadata.json", StringComparison.Ordinal)))
            .Select(d => new TableIdentifier(ns, d)).ToList();
    }

    private IEnumerable<string> Directories(string root)
    {
        var path = LocalFileIO.ToPath(root);
        return Directory.Exists(path) ? Directory.GetDirectories(path).Select(Path.GetFileName).OfType<string>().Order(StringComparer.Ordinal) : [];
    }

    public override void CreateNamespace(IReadOnlyList<string> ns, IReadOnlyDictionary<string, string>? properties = null)
    {
        ValidationException.Check(properties is null || properties.Count == 0, "File-system catalogs do not store namespace properties");
        var path = LocalFileIO.ToPath(NamespacePath(ns));
        if (Directory.Exists(path))
        {
            throw new IcebergException($"Namespace already exists: {string.Join('.', ns)}");
        }

        Directory.CreateDirectory(path);
    }

    public override IReadOnlyList<IReadOnlyList<string>> ListNamespaces(IReadOnlyList<string>? parent = null)
    {
        var prefix = parent ?? [];
        var root = NamespacePath(prefix);
        return Directories(root).Where(d => !ListTables(prefix).Any(t => t.Name == d))
            .Select(d => (IReadOnlyList<string>)prefix.Append(d).ToList()).ToList();
    }

    public override bool DropNamespace(IReadOnlyList<string> ns)
    {
        var path = LocalFileIO.ToPath(NamespacePath(ns));
        if (!Directory.Exists(path))
        {
            return false;
        }

        if (Directory.EnumerateFileSystemEntries(path).Any())
        {
            throw new IcebergException($"Namespace is not empty: {string.Join('.', ns)}");
        }

        Directory.Delete(path);
        return true;
    }

    public override IReadOnlyDictionary<string, string> LoadNamespaceProperties(IReadOnlyList<string> ns) =>
        NamespaceExists(ns) ? new Dictionary<string, string> { ["location"] = NamespacePath(ns) } : throw new IcebergException($"Namespace does not exist: {string.Join('.', ns)}");

    protected override bool NamespaceExists(IReadOnlyList<string> ns) => ns.Count == 0 || Directory.Exists(LocalFileIO.ToPath(NamespacePath(ns)));
}
