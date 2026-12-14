using System.Collections.Concurrent;

namespace Iceberg.IO;

/// <summary>Pluggable storage access. Implement this for S3, ADLS, GCS, etc.</summary>
public interface IFileIO
{
    /// <summary>Opens a file for reading. Returned streams are seekable.</summary>
    Stream OpenRead(string location);

    /// <summary>Creates a file for writing; fails if it exists and <paramref name="overwrite"/> is false.</summary>
    Stream Create(string location, bool overwrite = false);

    bool Exists(string location);

    long GetLength(string location);

    void Delete(string location);

    /// <summary>
    /// Atomically renames <paramref name="source"/> to <paramref name="target"/>, failing (returning false)
    /// if the target exists. Used by file-system tables to commit metadata.
    /// </summary>
    bool RenameIfAbsent(string source, string target);

    /// <summary>Lists file locations directly under a directory location.</summary>
    IEnumerable<string> List(string directoryLocation);
}

/// <summary>Local filesystem I/O. Accepts plain paths and <c>file:</c> URIs (<c>file:/x</c>, <c>file:///x</c>).</summary>
public sealed class LocalFileIO : IFileIO
{
    public static LocalFileIO Instance { get; } = new();

    public Stream OpenRead(string location) => File.OpenRead(ToPath(location));

    public Stream Create(string location, bool overwrite = false)
    {
        var path = ToPath(location);
        var dir = Path.GetDirectoryName(path);
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }

        return new FileStream(path, overwrite ? FileMode.Create : FileMode.CreateNew, FileAccess.ReadWrite);
    }

    public bool Exists(string location) => File.Exists(ToPath(location)) || Directory.Exists(ToPath(location));

    public long GetLength(string location) => new FileInfo(ToPath(location)).Length;

    public void Delete(string location)
    {
        var path = ToPath(location);
        if (File.Exists(path))
        {
            File.Delete(path);
        }
    }

    public bool RenameIfAbsent(string source, string target)
    {
        try
        {
            File.Move(ToPath(source), ToPath(target), overwrite: false);
            return true;
        }
        catch (IOException) when (File.Exists(ToPath(target)))
        {
            return false;
        }
    }

    public IEnumerable<string> List(string directoryLocation)
    {
        var dir = ToPath(directoryLocation);
        return Directory.Exists(dir) ? Directory.EnumerateFiles(dir) : [];
    }

    public static string ToPath(string location)
    {
        if (!location.StartsWith("file:", StringComparison.OrdinalIgnoreCase))
        {
            return location;
        }

        if (Uri.TryCreate(location, UriKind.Absolute, out var uri) && uri.IsFile)
        {
            return uri.LocalPath;
        }

        // Hadoop-style "file:/path" without an authority.
        var rest = location["file:".Length..];
        return rest.StartsWith("//", StringComparison.Ordinal) ? rest[2..] : rest;
    }
}

/// <summary>A thread-safe in-memory file system, for tests and ephemeral tables.</summary>
public sealed class InMemoryFileIO : IFileIO
{
    private readonly ConcurrentDictionary<string, byte[]> _files = new(StringComparer.Ordinal);

    public IReadOnlyCollection<string> Locations => _files.Keys.ToList();

    public Stream OpenRead(string location) =>
        _files.TryGetValue(location, out var data)
            ? new MemoryStream(data, writable: false)
            : throw new FileNotFoundException($"No such file: {location}", location);

    public Stream Create(string location, bool overwrite = false)
    {
        if (!overwrite && _files.ContainsKey(location))
        {
            throw new IOException($"File already exists: {location}");
        }

        return new CommitOnDisposeStream(bytes => _files[location] = bytes);
    }

    public bool Exists(string location) =>
        _files.ContainsKey(location) || _files.Keys.Any(k => k.StartsWith(location.TrimEnd('/') + "/", StringComparison.Ordinal));

    public long GetLength(string location) =>
        _files.TryGetValue(location, out var data) ? data.Length : throw new FileNotFoundException(location);

    public void Delete(string location) => _files.TryRemove(location, out _);

    public bool RenameIfAbsent(string source, string target)
    {
        if (!_files.TryGetValue(source, out var data) || !_files.TryAdd(target, data))
        {
            return false;
        }

        _files.TryRemove(source, out _);
        return true;
    }

    public IEnumerable<string> List(string directoryLocation)
    {
        var prefix = directoryLocation.TrimEnd('/') + "/";
        return _files.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal) && k.IndexOf('/', prefix.Length) < 0).ToList();
    }

    private sealed class CommitOnDisposeStream(Action<byte[]> commit) : MemoryStream
    {
        private bool _committed;

        protected override void Dispose(bool disposing)
        {
            if (disposing && !_committed)
            {
                _committed = true;
                commit(ToArray());
            }

            base.Dispose(disposing);
        }
    }
}
